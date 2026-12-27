package registry

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	regcore "github.com/oekit/registry"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/oekit/etcdx/internal/probe"
)

var log = logx.Delegating("etcdx.registry")

// Registrar 是 regcore.Registrar 的 etcd 实现：实例键绑定 Lease 并由后台
// 监护 goroutine 持续 KeepAlive；租约丢失（网络分区、etcd 重启）后自动
// 指数退避重注册，直到 Deregister/Close 显式停止。
type Registrar struct {
	cli *clientv3.Client
	opt *RegistryOption

	// registerMu 串行化 Register 的「替换旧注册」全程（#67）。Register 的
	// 三段式——锁内摘旧 → 放锁做网络 I/O（Grant+Put）→ 回锁写入——在两个
	// goroutine 并发注册同一 key 时都读到 old=nil ⇒ 各自留下一条
	// registration，map 只留后写者：先写者的 supervise goroutine 永远
	// KeepAlive 一条无人引用的租约（孤儿租约不释放），Close 也收不到它。
	// 全程串行化后，后到者必然看到并停掉先到者的完整注册。Deregister/Close
	// 只做 r.mu 下的原子摘除，不受本锁约束、也不会被慢 I/O 卡住。
	registerMu sync.Mutex

	mu        sync.Mutex
	regs      map[string]*registration // 实例键 → 监护状态
	closed    bool
	closeOnce sync.Once // 置 closed 标记的一次性守卫（条目清理仍可重试）
}

type registration struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	leaseID clientv3.LeaseID
}

func (r *registration) lease() clientv3.LeaseID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaseID
}

func (r *registration) setLease(id clientv3.LeaseID) {
	r.mu.Lock()
	r.leaseID = id
	r.mu.Unlock()
}

var _ regcore.Registrar = (*Registrar)(nil)

// NewRegistrar 创建 etcd 注册器。
//
// client 为 nil 时返回 ErrNilClient（构造期 fail-fast，避免首次注册时在
// cli.Put 上空指针崩溃）。
func NewRegistrar(cli *clientv3.Client, opts ...RegistryOptionFunc) (*Registrar, error) {
	if cli == nil {
		return nil, ErrNilClient
	}
	return &Registrar{cli: cli, opt: applyOptions(opts), regs: make(map[string]*registration)}, nil
}

// Register 注册实例：Grant 租约 → Put 带租约的实例键 → 启动监护 goroutine。
// 同一实例重复 Register 视为刷新（旧监护停止、旧租约撤销后重新注册）；
// 同 key 并发 Register 被串行化（#67，见 registerMu）——后到者整体替换
// 先到者的注册，先到者的监护 goroutine 与租约必被回收，不会孤儿化。
// 注册成功返回后，续约与重注册与调用方 ctx 无关，由 Deregister/Close 终止。
func (r *Registrar) Register(ctx context.Context, inst regcore.Instance) error {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	if err := validateInstance(inst); err != nil {
		return err
	}
	// 解析后的 group（含 WithGroup 选项值）同样过一遍层级边界校验（#110）
	group := r.opt.group(inst.Group)
	if err := checkName("group", group); err != nil {
		return err
	}
	key := instanceKey(r.opt.Prefix, group, inst.Service, inst.Addr())
	val, err := encodeInstance(inst)
	if err != nil {
		return err
	}

	r.registerMu.Lock()
	defer r.registerMu.Unlock()

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrRegistrarClosed
	}
	old := r.regs[key]
	delete(r.regs, key)
	r.mu.Unlock()
	if old != nil {
		// 替换旧注册的 stop 失败不再 `_ =` 吞错（#196，与 putWithLease / 二次
		// 落闸竞态两条 Revoke 失败路径同取 #126 口径）：这是唯一产生孤儿租约的
		// 场景——旧注册已出 regs 表（上方 delete）、其 supervise 已 cancel，
		// Deregister/Close 都收不到它，Revoke 失败若无日志痕迹，孤儿租约只能
		// 等 TTL 兜底过期且全程不可观测。记 Warn 留痕，不阻断新注册。
		if serr := r.stop(ctx, old); serr != nil {
			log.Warn("stop old registration during replace failed, left to TTL reap",
				"key", key, "lease", old.lease(), logx.ErrKey, serr)
		}
	}

	leaseID, err := r.putWithLease(ctx, key, string(val))
	if err != nil {
		return err
	}
	sctx, cancel := context.WithCancel(context.Background())
	reg := &registration{cancel: cancel, done: make(chan struct{}), leaseID: leaseID}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		cancel()
		close(reg.done)
		// 二次落闸竞态（Register 做网络 I/O 期间 Close 完成）：撤销刚写出的
		// 租约。Revoke 失败不再 `_, _` 吞错（仓规「所有 error 禁止 _ 忽略」，
		// #126）——记 Warn 留可观测痕迹；租约由 TTL 兜底自动过期、键随之
		// 删除，不会永久残留（与 distlock 侧 session.Close 回滚路径同口径）。
		if _, err := r.cli.Revoke(ctx, leaseID); err != nil {
			log.Warn("revoke lease after closed race failed, left to TTL reap",
				"key", key, "lease", leaseID, logx.ErrKey, err)
		}
		return ErrRegistrarClosed
	}
	r.regs[key] = reg
	r.mu.Unlock()

	async.GoSafe(func() { r.supervise(sctx, key, string(val), reg) })
	log.Info("instance registered", "key", key, "lease", leaseID, "ttl", r.opt.TTL)
	return nil
}

// Deregister 注销实例：停止监护 → Revoke 租约（键随租约原子删除）。
// 未注册或已注销的实例为 no-op。
//
// 失败可重试：仅在 stop（Revoke）成功后从账本移除；Revoke 失败时条目保留
// （Deregister/Close 再次调用均可重试），不会像旧实现那样删表后丢失租约。
func (r *Registrar) Deregister(ctx context.Context, inst regcore.Instance) error {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	if err := validateInstance(inst); err != nil {
		return err
	}
	group := r.opt.group(inst.Group)
	if err := checkName("group", group); err != nil {
		return err
	}
	key := instanceKey(r.opt.Prefix, group, inst.Service, inst.Addr())
	r.mu.Lock()
	reg := r.regs[key]
	r.mu.Unlock()
	if reg == nil {
		return nil
	}
	if err := r.stop(ctx, reg); err != nil {
		// 失败条目保留在 regs：后续 Deregister/Close 可重试撤销租约。
		return err
	}
	r.mu.Lock()
	if r.regs[key] == reg {
		delete(r.regs, key)
	}
	r.mu.Unlock()
	log.Info("instance deregistered", "key", key)
	return nil
}

// Close 注销全部实例并拒绝后续 Register（幂等）。
//
// 可重试（2026-12-23 审计修复）：不再先清空账本——每个条目只有在 stop
// （Revoke）成功后才从 regs 移除；Revoke 失败的条目保留在账本中，后续
// Close 再次调用或 Deregister 均可重试，避免「账本清空后失败租约永久
// 无法撤销（只能等 TTL）且 Deregister 不可达」。全部成功后重复 Close 的
// 账本为空，自然幂等返回 nil。
//
// 有界清理上下文：Close 常处于停机流程，调用方 ctx 可能已被取消；用
// context.WithoutCancel 剥离取消信号（保留 values）并套 probe.Window 上界，
// 保证撤销租约仍被尽力执行且单条清理不会无限挂起。
func (r *Registrar) Close(ctx context.Context) error {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
	})
	r.mu.Lock()
	snapshot := make(map[string]*registration, len(r.regs))
	for key, reg := range r.regs {
		snapshot[key] = reg
	}
	r.mu.Unlock()

	var errs []error
	for key, reg := range snapshot {
		// 并发 Close/Deregister 已处理或替换该条目：跳过本次清理。
		r.mu.Lock()
		if r.regs[key] != reg {
			r.mu.Unlock()
			continue
		}
		r.mu.Unlock()

		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), probe.Window)
		err := r.stop(sctx, reg)
		cancel()
		if err != nil {
			errs = append(errs, pkgerrors.Wrapf(err, "%s", key))
			continue // 失败条目保留在 regs，留给后续 Close/Deregister 重试
		}
		r.mu.Lock()
		if r.regs[key] == reg {
			delete(r.regs, key)
		}
		r.mu.Unlock()
	}
	return errors.Join(errs...)
}

// stop 终止监护并撤销租约；租约已过期（ErrLeaseNotFound）不算错误。
func (r *Registrar) stop(ctx context.Context, reg *registration) error {
	reg.cancel()
	<-reg.done
	id := reg.lease()
	if id == clientv3.NoLease {
		return nil
	}
	if _, err := r.cli.Revoke(ctx, id); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return pkgerrors.Wrapf(err, "etcdx registry: revoke lease %x", id)
	}
	return nil
}

// putWithLease 申请租约并写入实例键；Put 失败时回收刚申请的租约。
func (r *Registrar) putWithLease(ctx context.Context, key, val string) (clientv3.LeaseID, error) {
	grant, err := r.cli.Grant(ctx, r.opt.ttlSeconds())
	if err != nil {
		return clientv3.NoLease, pkgerrors.Wrapf(err, "etcdx registry: grant lease")
	}
	if _, err := r.cli.Put(ctx, key, val, clientv3.WithLease(grant.ID)); err != nil {
		// 回滚刚申请的租约：Revoke 失败不再 `_, _` 吞错（#126，同仓内
		// distlock/registry 两条回滚路径的统一口径）——Warn 留可观测痕迹；
		// 租约由 TTL 兜底自动过期，不会永久残留。
		if _, rerr := r.cli.Revoke(ctx, grant.ID); rerr != nil {
			log.Warn("revoke lease after put failed, left to TTL reap",
				"key", key, "lease", grant.ID, logx.ErrKey, rerr)
		}
		return clientv3.NoLease, pkgerrors.Wrapf(err, "etcdx registry: put %s", key)
	}
	return grant.ID, nil
}

// supervise 是每个实例的监护循环：持续消费 KeepAlive 响应，通道关闭
// （租约丢失 / 连接长期不可用）即指数退避重注册，直到 ctx 取消。
func (r *Registrar) supervise(ctx context.Context, key, val string, reg *registration) {
	defer close(reg.done)
	for {
		ch, err := r.cli.KeepAlive(ctx, reg.lease())
		if err != nil {
			log.Warn("keepalive start failed", "key", key, logx.ErrKey, err)
		} else {
			for range ch { //nolint:revive // 仅排空响应，通道关闭即退出
			}
		}
		if ctx.Err() != nil {
			return
		}
		log.Warn("lease lost, re-registering", "key", key)
		if !r.reRegister(ctx, key, val, reg) {
			return
		}
	}
}

// reRegister 退避重试直到成功或 ctx 取消；返回是否成功。
// 退避派生与 watch 重建收敛同一单源 backoffFor（#186）：1s 起、30s 封顶
// （公式与护栏单源 concurrency/retry.SaturatedBackoff，#204 收编；封顶后
// 恒 30s）。
func (r *Registrar) reRegister(ctx context.Context, key, val string, reg *registration) bool {
	for attempts := 0; ; attempts++ {
		// 单次重注册套探活窗口（#202）：supervise 的 ctx 由 WithCancel 派生、
		// 无 deadline，etcd 半开连接/网络黑洞下 Grant/Put 可能无限挂起——此前
		// 此处硬编码 5s 超时，数值游离在探活单源之外；改用 probe.Window 收口
		// （#196 watch resnap 接入的同一单源，distlock#111 立值）。窗口到期 ⇒
		// putWithLease 以 DeadlineExceeded 失败 ⇒ 走下方既有 attempts++ 退避
		// 路径，重注册闭环不变。
		rctx, cancel := context.WithTimeout(ctx, probe.Window)
		id, err := r.putWithLease(rctx, key, val)
		cancel()
		if err == nil {
			reg.setLease(id)
			log.Info("instance re-registered", "key", key, "lease", id)
			return true
		}
		backoff := backoffFor(attempts)
		log.Warn("re-register failed, will retry", "key", key, "backoff", backoff, logx.ErrKey, err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
	}
}
