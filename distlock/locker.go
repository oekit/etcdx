package distlock

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgdistlock "github.com/oekit/pkg/distlock"
	pkgerrors "github.com/oekit/pkg/errors"
	stringx "github.com/oekit/pkg/stringx"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/oekit/etcdx/internal/keyseg"
	"github.com/oekit/etcdx/internal/probe"
)

var log = logx.Delegating("etcdx.distlock")

// 哨兵错误集（#123 契约单源）：本包不再 errors.New 自有哨兵，包级变量
// **别名指向 github.com/oekit/pkg/distlock 的契约哨兵**——同一进程只此
// 一套值，errors.Is 跨包双向天然成立（errors.Is(etcdx.ErrLockTimeout,
// redisx.ErrLockTimeout) 与反方向都为 true，前提是 redisx 侧同样迁移），
// #86/#112 的 sentinel.Is 同文案等价与 IsOneOf 双向判定补丁随之失去存在
// 必要，已删除。
var (
	// ErrLockNotAcquired 表示锁被其他持有者占用，获取失败（TryLock 单次
	// 未抢到，不是通信故障）。
	ErrLockNotAcquired = pkgdistlock.ErrLockNotAcquired

	// ErrLockTimeout 表示在指定超时时间内未能获取锁。
	ErrLockTimeout = pkgdistlock.ErrLockTimeout

	// ErrLockNotHeld 表示 Unlock 时锁不存在或已易主——本次 Unlock **没有
	// 删除任何锁**（调用方不得继续假装持有）。契约名与 pkg/distlock、
	// redisx/distlock 对齐；Unlock 直接返回 pkgdistlock.ErrLockNotHeld
	// （同值），errors.Is 两侧任一写法均命中。
	ErrLockNotHeld = pkgdistlock.ErrLockNotHeld
)

// Locker 是分布式锁接口（#123 契约单源）：**类型别名**指向
// github.com/oekit/pkg/distlock.Locker（TryLock/Lock/Unlock 三方法 +
// 哨兵契约，见该包文档）——etcdx 与 redisx 的 Locker 是同一个类型，
// 两个后端的实现可直接互换，业务代码面向本接口或 pkg/distlock.Locker
// 编程完全等价。
//
// 本后端的行为口径（契约层只定形状与哨兵；「方法集同形」之外的行为差异
// 逐条列明，不再宣称无条件的「换实现不改变行为」，#86）：
//
//   - 哨兵即 pkg/distlock 哨兵（同值别名）：ErrLockNotAcquired /
//     ErrLockTimeout / ErrLockNotHeld 与 redisx 侧同一套值，errors.Is 判定
//     不再有跨包身份分裂。
//   - Unlock 非持有者**显式报错**：直接返回 pkgdistlock.ErrLockNotHeld；
//     redisx 自其对齐修复（其 #115）起同样对非持有者显式报错而非静默
//     no-op——静默会让「锁没放掉」不可观测，调用方误以为已释放。
//   - ttl 必须为正：ttl≤0 直接报错（与 redisx 的 "ttl must be positive"
//     对齐，#62）——此前 etcdx 把零值/负值静默抬成 1s，同一份代码换后端
//     一个立刻报错、一个悄悄持 1s 锁。etcd 租约秒级精度，(0, 1s) 的亚秒
//     TTL 抬升至 1s 并记 Warn（redisx 毫秒精确，此处是机制差异）。
//   - Lock 的 timeout≤0 表示**单次非阻塞尝试**（与 redisx 对齐，#66）：
//     成功或 ErrLockTimeout——redisx 的 Lock 先试一次再看 deadline，故
//     timeout=0 仍有一次尝试；此前 etcdx 用 WithTimeout(ctx, 0) 造出立即
//     过期的 ctx，一次都不试就 ErrLockTimeout。
//   - WithGracefulDegradation 的放行面（#63）：redisx 仅对「构造缺失
//     （client 为 nil）」放行；etcdx 构造期即拒绝 nil client，不存在该
//     场景，对应放行面为「运行期 etcd 传输层不可达」。除该面外的一切
//     错误（权限/认证/参数/压缩/未知业务错）两后端都显式报错，绝不
//     fail-open。
type Locker = pkgdistlock.Locker

const defaultPrefix = "/oekit/distlock"

// EtcdLocker 是基于 etcd Session + concurrency.Mutex 的分布式锁实现。
type EtcdLocker struct {
	cli                 *clientv3.Client
	prefix              string
	gracefulDegradation bool
	onLock              func(key string, acquired bool, err error)
	// maxHold 是单次持有的最大持锁时长安全网上限（负值 = 不限制）。
	maxHold time.Duration

	mu sync.Mutex
	// held 记录本进程持有的锁：业务 key → ownerID → 持有状态。
	//
	// **按 ownerID 分层**（而不是 key → 条目）：同一个 key 可能在本进程里出现
	// 多个持有者（降级放行与真实持锁并存、或上层对同一 key 重复加锁）。单层
	// 映射会让后写者**静默覆盖**前一个 ⇒ 前一个的 Session 永远不被关闭
	// （租约继续续期 ⇒ 锁不释放），且前一个 owner 的 Unlock 因 ownerID 不匹配
	// 报 ErrLockNotHeld ⇒ 它的锁也放不掉。
	held map[string]map[string]*heldLock

	// releaseFunc 仅供包内测试注入释放结果（nil = 走真实 release）。
	// 释放账本（保留/删除记录）的判据与网络实现解耦，供 data#299 的
	// 「通信失败保留记录、可重试」用例确定性覆盖。
	releaseFunc func(context.Context, string, *heldLock) error
}

type heldLock struct {
	ownerID string
	session *concurrency.Session // 降级放行时为 nil
	mutex   *concurrency.Mutex
	// stopSafety 停掉本次持有的「最大持锁时长」安全网 goroutine
	// （Unlock / Close 时调用；安全网自行触发后由它自己结束）。
	stopSafety func()
	// releasing 表示一次 Unlock/Close 的释放正在进行（l.mu 保护）。
	// 释放失败时记录保留并复位；并发的第二个 Unlock 收到 ErrLockNotHeld
	// （与「记录已删除」的单次释放语义一致），不会重复发起 Delete/Revoke。
	releasing bool
}

var _ Locker = (*EtcdLocker)(nil)

// EtcdLockerOption 配置 EtcdLocker 的可选参数。
type EtcdLockerOption struct {
	Prefix              string
	GracefulDegradation bool
	OnLock              func(key string, acquired bool, err error)
	// MaxHold 是单次持有的**最大持锁时长**（安全网，0 = 用默认 10×ttl，
	// 负值 = 不限制）。
	MaxHold time.Duration
}

// EtcdLockerOptionFunc 配置函数类型。
type EtcdLockerOptionFunc func(*EtcdLockerOption)

// WithPrefix 设置锁键命名空间：键形如 "/<prefix>/<key>"（默认 "/oekit/distlock"）。
//
// 显式传入空串或只含 "/" 的 prefix 是非法配置：NewEtcdLocker 构造期
// fail-fast 返回 error（不再静默回退默认前缀——配置缺口必须可见）。
// 需要默认命名空间时省略本选项（或传 nil option）。
func WithPrefix(prefix string) EtcdLockerOptionFunc {
	return func(o *EtcdLockerOption) { o.Prefix = prefix }
}

// WithGracefulDegradation 开启「etcd 传输层不可达」时的降级放行：TryLock/Lock
// 直接返回成功（ownerID 带 "degraded:" 前缀）。
//
// 与 redisx/distlock 的同名选项统一口径（#63）：那边只对「构造缺失
// （client 为 nil）」放行；本包构造期即拒绝 nil client（ErrNilClient），
// 不存在该场景，对应放行面就是「运行期 etcd 传输层不可达」（连接拒绝/
// 断开、gRPC Unavailable、拨号/请求超时）。**其余错误一律显式报错**：
// 权限/认证/参数/压缩等业务层故障 fail-open 会让多实例在故障窗口内同时
// 「拿到锁」并发进临界区，互斥静默失效。
//
// 即便对「不可达」放行也仅适用于单实例部署等互斥不关键的场景——多实例
// 下 etcd 重启窗口内各实例会同时降级放行，出现并发执行。
func WithGracefulDegradation() EtcdLockerOptionFunc {
	return func(o *EtcdLockerOption) { o.GracefulDegradation = true }
}

// WithOnLock 设置加锁结果回调（指标/日志钩子），在 TryLock/Lock 返回前同步调用。
func WithOnLock(fn func(key string, acquired bool, err error)) EtcdLockerOptionFunc {
	return func(o *EtcdLockerOption) { o.OnLock = fn }
}

// WithMaxHold 设置单次持有的**最大持锁时长**（安全网，#36）。
//
// 与 redisx/distlock 的 `WithMaxAutoRenew` **对称**：忘记 Unlock 时，
// 到期后安全网会**停止续租**，锁在 TTL 后自然过期 ⇒ 不会形成
// 「永久持锁 + keepalive goroutine 泄漏」。
//
//   - 0（默认）：10×ttl；
//   - 负值：不限制（兼容旧行为，需调用方保证 Unlock 一定被调用）；
//   - 正值：显式上限。
//
// 实现用的是 etcd `Session.Orphan()`：它**停止 keepalive 但不撤销租约**
// ⇒ 租约在 TTL 后自然过期、键随之删除 ⇒ 语义与 redisx 侧
// 「续期到期后锁在 TTL 后自然过期」一致（不是立刻释放）。
func WithMaxHold(d time.Duration) EtcdLockerOptionFunc {
	return func(o *EtcdLockerOption) { o.MaxHold = d }
}

// NewEtcdLocker 创建 etcd 分布式锁。
//
// client 为 nil 时返回 ErrNilClient（构造期 fail-fast，避免首次加锁时在
// cli.Get 上空指针崩溃）。显式 WithPrefix("") / 只含 "/" 的 prefix 同样
// 构造期 fail-fast 返回错误（不再静默回退默认前缀；默认前缀请省略该选项）。
func NewEtcdLocker(cli *clientv3.Client, opts ...EtcdLockerOptionFunc) (*EtcdLocker, error) {
	if cli == nil {
		return nil, ErrNilClient
	}
	o := &EtcdLockerOption{Prefix: defaultPrefix}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}
	prefix := "/" + strings.Trim(o.Prefix, "/")
	if prefix == "/" {
		return nil, pkgerrors.New("etcdx distlock: prefix is empty (set WithPrefix to a non-empty namespace, or omit WithPrefix to use the default \"/oekit/distlock\")")
	}
	return &EtcdLocker{
		cli:                 cli,
		prefix:              prefix,
		gracefulDegradation: o.GracefulDegradation,
		onLock:              o.OnLock,
		maxHold:             o.MaxHold,
		held:                make(map[string]map[string]*heldLock),
	}, nil
}

// TryLock 非阻塞尝试获取锁：新建 Session（租约 ttl + 自动续约）后 Mutex.TryLock。
func (l *EtcdLocker) TryLock(ctx context.Context, key string, ttl time.Duration) (string, error) {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	return l.acquire(ctx, key, ttl, func(ctx context.Context, m *concurrency.Mutex) error {
		if err := m.TryLock(ctx); err != nil {
			if errors.Is(err, concurrency.ErrLocked) {
				return ErrLockNotAcquired
			}
			return err
		}
		return nil
	})
}

// Lock 阻塞获取锁（revision 公平排队），timeout 内未获得返回 ErrLockTimeout。
// timeout≤0 为单次非阻塞尝试（与 redisx 对齐，#66）：忙时返回 ErrLockTimeout。
func (l *EtcdLocker) Lock(ctx context.Context, key string, ttl, timeout time.Duration) (string, error) {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	return l.acquire(ctx, key, ttl, func(ctx context.Context, m *concurrency.Mutex) error {
		// timeout≤0：单次非阻塞尝试。redisx 的 Lock 先 TryLock 一次再看
		// deadline ⇒ timeout=0 仍有一次尝试；此前这里 WithTimeout(ctx, 0)
		// 造出立即过期的 ctx ⇒ m.Lock 一次都不试就 DeadlineExceeded ⇒
		// 同接口换后端，redisx 拿得到锁、etcdx 永远拿不到。
		if timeout <= 0 {
			if err := m.TryLock(ctx); err != nil {
				if errors.Is(err, concurrency.ErrLocked) {
					return ErrLockTimeout // 单次尝试未得 ⇒ 与 redisx 超时口径一致
				}
				return err
			}
			return nil
		}
		tctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		if err := m.Lock(tctx); err != nil {
			if ctx.Err() == nil && errors.Is(tctx.Err(), context.DeadlineExceeded) {
				return ErrLockTimeout
			}
			return err
		}
		return nil
	})
}

// stageFailed 统一加锁链路各阶段（连接预检/Grant/建 Session）失败的分类与
// 路由（#124 单源，判别口径为 #54）：caller ctx 自身取消/超时 ≠ etcd 不可达
// ——前者显式报错不降级（此前把 caller deadline 误标为 etcd unreachable 后
// 降级放行：多实例同时「拿到锁」并发进临界区，互斥直接失效），后者进
// [EtcdLocker.degradeOrFail]（降级面只对「etcd 传输层不可达」放行，#63）。
// stage 进入 caller-ctx 错误文案定位环节（probing etcd / granting lease /
// creating session）；stageErr 为该阶段的原始失败（含各阶段既有文案包装），
// 降级/显式报错路径原样透传。
func (l *EtcdLocker) stageFailed(ctx context.Context, key, stage string, stageErr error) (string, error) {
	if ctx.Err() != nil {
		l.notify(key, false, ctx.Err())
		return "", pkgerrors.Wrapf(ctx.Err(), "etcdx distlock: caller context done while %s", stage)
	}
	return l.degradeOrFail(key, stageErr)
}

// acquire 统一加锁流程：连接预检 → 建 Session → 建 Mutex → 执行具体加锁
// 策略 → 记录持有。加锁失败一律关闭 Session 回收租约。阶段失败统一经
// [EtcdLocker.stageFailed] 分类路由（#124）。
func (l *EtcdLocker) acquire(ctx context.Context, key string, ttl time.Duration,
	do func(ctx context.Context, m *concurrency.Mutex) error) (string, error) {
	if key == "" {
		return "", pkgerrors.New("etcdx distlock: key is empty")
	}
	// 键层级边界校验（#138，规则单源见 internal/keyseg）：锁键经 lockKey
	// 直接拼进 etcd 分层键空间，concurrency.Mutex 的互斥判定用前缀范围查询
	// （WithFirstCreate）——键含 "/" 时 "a/b" 的 owner 键落在 "a" 的互斥前缀
	// 之内，持有 "a/b" 则 "a" 永远拿不到锁（单向过度互斥，与 registry 侧
	// #110 的同类约定对齐）。参数错误在任何网络交互前 fail-fast。
	if err := keyseg.Check("lock key", key); err != nil {
		return "", pkgerrors.Wrap(err, "etcdx distlock")
	}
	// ttl≤0 与 redisx 对齐直接报错（#62）：同接口下 redisx 的 TryLock 对
	// ttl≤0 返回 "distlock: ttl must be positive"；此前这里静默抬成 1s——
	// 同一份调用代码换后端，一个是立刻报错、一个是悄悄持 1s 锁。零值/负值
	// 是参数错误，在任何网络交互前 fail-fast。
	if ttl <= 0 {
		return "", pkgerrors.Newf("etcdx distlock: ttl must be positive, got %v", ttl)
	}
	// 连接预检：轻量读在有界窗口内探活，失败直接降级/报错，不做后续网络
	// 交互（#54 判别见 stageFailed）。窗口数值单源 internal/probe（#111 立值，
	// registry watch 重建快照重取 #196 接入同源）——预检与 Grant 之间 etcd
	// 进入黑洞时，caller 的 deadline 是唯一出口。
	pctx, pcancel := context.WithTimeout(ctx, probe.Window)
	_, perr := l.cli.Get(pctx, l.prefix)
	pcancel()
	if perr != nil {
		return l.stageFailed(ctx, key, "probing etcd",
			pkgerrors.Wrapf(perr, "etcdx distlock: etcd unreachable"))
	}
	// 租约精度：etcd 的租约以**秒**为单位 ⇒ (0, 1s) 的亚秒 TTL 抬升至 1s。
	// （redisx 侧走 SetNX 是精确毫秒 ⇒ 同一个 Locker 接口，200ms 的锁在
	// redisx 是 200ms、在 etcd 是 1s。这是租约机制的精度限制，不是 bug，
	// 但调用方按毫秒理解会误判 ⇒ 抬升时至少打 Warn 明示（#62），不再静默。）
	if ttl < time.Second {
		log.Warn("sub-second ttl raised to 1s (etcd lease granularity is seconds)",
			"key", key, "ttl", ttl)
	}
	ttlSec := max(1, int(ttl/time.Second))
	// 租约 Grant 显式化（#111）：此前 NewSession 内部的 Grant 走 Session
	// 自身的后台 ctx（无任何 deadline），防护只覆盖「探测时已不可达」——
	// 预检通过后、Grant 前 etcd 进入黑洞时 Lock 永久挂死，caller 的
	// timeout/取消与 WithGracefulDegradation 全部失效（根本没有错误返回）。
	// 现在 caller ctx 贯穿 Grant（WithRequireLeader 元数据让「无 leader」
	// 快速失败而非干等），拿到租约后以 WithLease 组装 Session：NewSession
	// 跳过内部 Grant，keepalive 仍由 Session 自身 ctx 管理，生命周期语义
	// 不变，创建全程有界，失败走与预检相同的 degradeOrFail 分类。WithTTL
	// 保留供 Session.Close 的 Revoke 窗口使用（租约实际 TTL 以服务端返回
	// 为准，与 keepalive 无关）。
	gctx, gcancel := context.WithTimeout(clientv3.WithRequireLeader(ctx), probe.Window)
	grant, gerr := l.cli.Grant(gctx, int64(ttlSec))
	gcancel()
	if gerr != nil {
		return l.stageFailed(ctx, key, "granting lease",
			pkgerrors.Wrapf(gerr, "etcdx distlock: grant lease"))
	}
	session, err := concurrency.NewSession(l.cli, concurrency.WithLease(grant.ID), concurrency.WithTTL(ttlSec))
	if err != nil {
		return l.stageFailed(ctx, key, "creating session",
			pkgerrors.Wrapf(err, "etcdx distlock: new session"))
	}
	m := concurrency.NewMutex(session, l.lockKey(key))
	if err := do(ctx, m); err != nil {
		// 加锁失败回滚：关闭 Session 撤销刚申请的租约。Close 失败不吞错
		// （仓规「所有 error 禁止 _ 忽略」，#126）——记 Warn 留可观测痕迹；
		// 租约本身由 TTL 兜底自动过期（等待者键随租约删除），不会永久占用。
		if cerr := session.Close(); cerr != nil {
			log.Warn("session close after failed acquire left lease to TTL reap",
				"key", key, logx.ErrKey, cerr)
		}
		// 哨兵错误（busy/timeout）与 caller ctx 取消/超时已是明确分类：
		// 原样上抛不再包装（#54 同口径——caller ctx 问题不进降级面）
		if errors.Is(err, ErrLockNotAcquired) || errors.Is(err, ErrLockTimeout) || ctx.Err() != nil {
			l.notify(key, false, err)
			return "", err
		}
		return l.degradeOrFail(key, pkgerrors.Wrapf(err, "etcdx distlock: lock %s", key))
	}
	ownerID := newOwnerID()
	h := &heldLock{ownerID: ownerID, session: session, mutex: m}
	h.stopSafety = l.startSafetyNet(key, ownerID, session, ttl)
	l.mu.Lock()
	l.setHeld(key, ownerID, h)
	l.mu.Unlock()
	l.notify(key, true, nil)
	return ownerID, nil
}

// startSafetyNet 启动「最大持锁时长」安全网：到期后**停止续租**
// （session.Orphan）⇒ 租约在 TTL 后自然过期、键随之删除 ⇒
// 锁不会因为调用方漏调 Unlock 而被永久持有。
//
// 与 redisx/distlock 的 WithMaxAutoRenew 对称（#36）：那边是「续期 goroutine
// 到期后退出，锁在 TTL 后自然过期」，这边是「keepalive 到期后停止，租约在
// TTL 后自然过期」——语义一致（都不是立刻释放）。
//
// 安全网自身触发后不请求关机：持锁进程可能仍在跑临界区，锁被自然过期后
// 另一个实例可以拿到锁——这正是「安全网兜底」想要的语义（对比 redisx 侧：
// 锁自然过期后同样会被别的实例拿到）。
//
// stop 返回的函数用于在 Unlock / Close 时提前终止安全网（此时锁是正常释放的，
// 不该等到期）。
func (l *EtcdLocker) startSafetyNet(key, ownerID string, session *concurrency.Session, ttl time.Duration) func() {
	// 三态口径单源:pkg/distlock.MaxLifetime(0→10×ttl、负→0 表不限、正→显式;
	// #534 照搬 redisx watchdog 语义)。MaxLifetime 返回 <=0 即「无 deadline」:
	// 仅 WithMaxHold 负值（不限）会落到这里。旧实现的防御分支「10×ttl<=0 时
	// 兜底 10s」不可达——acquire 对 ttl<=0 在任何网络交互前 fail-fast（#62）,
	// 走到本函数时 ttl>0 恒成立,10×ttl 恒为正。
	maxHold := pkgdistlock.MaxLifetime(l.maxHold, ttl)
	if maxHold <= 0 {
		return nil // 不限制：完全依赖调用方 Unlock
	}
	ctx, cancel := context.WithCancel(context.Background())
	async.GoSafe(func() {
		timer := time.NewTimer(maxHold)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return // 正常 Unlock / Close 提前终止
		case <-timer.C:
		}
		// 到期：停止续租（不撤销租约）⇒ 租约在 TTL 后自然过期。
		log.Warn("etcdx distlock max hold exceeded, stopping lease renewal",
			"key", key, "owner", ownerID, "max_hold", maxHold)
		session.Orphan()
	})
	return cancel
}

// setHeld 记录一次持有（同 key 多 ownerID 各占一条，互不覆盖）。
// 调用方需持有 l.mu。
func (l *EtcdLocker) setHeld(key, ownerID string, h *heldLock) {
	if l.held == nil {
		l.held = make(map[string]map[string]*heldLock)
	}
	if l.held[key] == nil {
		l.held[key] = make(map[string]*heldLock)
	}
	l.held[key][ownerID] = h
}

// Unlock 释放锁：ownerID 须与本进程持有记录一致；释放后 Session 关闭回收租约。
//
// # 删除账本的时机（data#299 etcdx 半边）
//
// **先释放、成功后再删除 held 记录**：通信类失败（网络瞬断 / ctx 在发
// Delete/Revoke 前到期）时锁可能仍在 etcd 里，若先把记录删掉，调用方按
// 契约重试 Unlock 只会得到 ErrLockNotHeld（终态），锁只能
// 等 TTL 自然过期。现在失败记录保留并返回可重试错误——同一 (key,
// ownerID) 可再次 Unlock；释放路径幂等（重复 Delete/Revoke 无害，
// ErrLockReleased 视作已释放），成功或判定「租约已不存在」后才删记录。
//
// 若 Session.Close（撤销租约）成功，则即便 Mutex.Unlock 失败也已达成
// 「锁键从 etcd 删除」的契约结果（撤销租约删除该会话全部键），按成功
// 处理并删除记录；仅两次操作都失败才保留记录返回错误。
func (l *EtcdLocker) Unlock(ctx context.Context, key, ownerID string) error {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	l.mu.Lock()
	h := l.held[key][ownerID]
	if h == nil || h.releasing {
		l.mu.Unlock()
		return pkgdistlock.ErrLockNotHeld
	}
	h.releasing = true
	l.mu.Unlock()

	err := l.doRelease(ctx, key, h)

	l.mu.Lock()
	defer l.mu.Unlock()
	if err == nil || errors.Is(err, ErrLockNotHeld) {
		// 释放成功 / 判定锁已不存在：记录使命结束。
		l.dropHeldLocked(key, ownerID, h)
		return err
	}
	// 通信类或未知失败：保留记录（复位 releasing），允许同一持有者重试。
	h.releasing = false
	return err
}

// Close 释放本进程持有的全部锁（幂等）。
//
// 失败条目**不回填丢失**：账本不再整体交换清空，只有释放成功（或判定
// 锁已不存在）的条目才删除；失败条目留在 l.held 中，错误经 errors.Join
// 汇总返回，下一次 Close/Unlock 可继续重试。并发 Unlock 正在释放
// （releasing）的条目跳过，由其调用方负责结果。
func (l *EtcdLocker) Close(ctx context.Context) error {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	type closeEntry struct {
		key     string
		ownerID string
		h       *heldLock
	}

	l.mu.Lock()
	entries := make([]closeEntry, 0, len(l.held))
	for key, byOwner := range l.held {
		for ownerID, h := range byOwner {
			if h.releasing {
				continue
			}
			h.releasing = true
			entries = append(entries, closeEntry{key: key, ownerID: ownerID, h: h})
		}
	}
	l.mu.Unlock()

	var errs []error
	for _, e := range entries {
		err := l.doRelease(ctx, e.key, e.h)
		l.mu.Lock()
		if err == nil || errors.Is(err, ErrLockNotHeld) {
			l.dropHeldLocked(e.key, e.ownerID, e.h)
		} else {
			// 释放失败：条目留在账本，供下一次 Close/Unlock 重试
			// （不是「先取走 held，失败条目不回填」的旧行为）。
			e.h.releasing = false
		}
		l.mu.Unlock()
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// dropHeldLocked 删除指定持有记录（调用方须持有 l.mu）。按指针身份校验，
// 避免误删同 (key, ownerID) 的新记录。
func (l *EtcdLocker) dropHeldLocked(key, ownerID string, h *heldLock) {
	byOwner := l.held[key]
	if byOwner == nil {
		return
	}
	if cur, ok := byOwner[ownerID]; !ok || cur != h {
		return
	}
	delete(byOwner, ownerID)
	if len(byOwner) == 0 {
		delete(l.held, key)
	}
}

// doRelease 执行一次释放（测试可经 releaseFunc 注入失败结果）。
func (l *EtcdLocker) doRelease(ctx context.Context, key string, h *heldLock) error {
	if l.releaseFunc != nil {
		return l.releaseFunc(ctx, key, h)
	}
	return l.release(ctx, key, h)
}

func (l *EtcdLocker) release(ctx context.Context, key string, h *heldLock) error {
	if h.stopSafety != nil {
		h.stopSafety() // 正常释放路径：停掉安全网，不让它随后再动租约
	}
	if h.session == nil { // 降级放行的锁无需释放
		return nil
	}
	var unlockErr error
	if h.mutex != nil {
		// 释放上界纪律对齐 redisx（#257 同款；pkg v0.67.0 起 ReleaseTimeout
		// 单源导出）：caller ctx 取消不吞释放动作（WithoutCancel 派生）+
		// 3s 硬上界防 etcd 半开连接/慢盘下 Unlock 永久挂起。此前直调
		// Unlock(ctx) 的消费方在 ctx 已取消时释放直接失败（靠账本保留 +
		// 租约 TTL 兜底，不孤儿但语义面不同）——同接口换后端
		// 「defer unlock(ctx) 是否安全」的答案从此一致（2026-12-01
		// 数据族审计条目 6；etcdx#250 留级的可重启语义不受影响，本条
		// 只收释放纪律）。
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pkgdistlock.ReleaseTimeout)
		defer cancel()
		uerr := h.mutex.Unlock(uctx)
		// ErrLockReleased = 上一次释放已经删过键（重试路径的正常形态）。
		if uerr != nil && !errors.Is(uerr, concurrency.ErrLockReleased) {
			unlockErr = pkgerrors.Wrapf(uerr, "etcdx distlock: unlock %s", key)
		}
	}
	// 关闭 Session 撤销租约：即便 Unlock 失败，键也随租约撤销删除。
	cerr := h.session.Close()
	if cerr == nil {
		// 撤销租约成功 ⇒ 该会话的全部键已删除，锁确实释放了。此时
		// Mutex.Unlock 的失败（典型：caller ctx 已取消）被 Revoke 覆盖，
		// 不能把成功报成可重试失败——重试反而会撞 ErrLockReleased /
		// ErrLeaseNotFound 的终态噪音。
		if unlockErr != nil {
			log.Warn("mutex unlock failed but session revoke succeeded", "key", key, logx.ErrKey, unlockErr)
		}
		return nil
	}
	err := errors.Join(unlockErr, pkgerrors.Wrapf(cerr, "etcdx distlock: close session %s", key))
	// #137：契约（pkg/distlock.Locker.Unlock）——「锁不存在或已易主（陈旧
	// 持有者解锁）返回 ErrLockNotHeld；其它 error 为后端通信故障」。陈旧
	// 持有者（租约失效后被他人重新拿锁）在 etcd 侧的表象：Mutex.Unlock 删
	// 的键早已随租约消失（Delete 幂等成功，无错误），Session.Close 的
	// Revoke 返回 ErrLeaseNotFound——此前该原始 etcd 错误直出，恰好顶替了
	// 契约点名的「锁已易主」哨兵，调用方无法用 errors.Is 判定「我已不再
	// 持有」。这里把它翻译成契约哨兵（规则单源见 pkg/distlock 契约原文）。
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		// 租约已被回收（TTL 过期 / MaxHold 安全网 / 外部撤销）：无论
		// Mutex.Unlock 的 Delete 是否幂等成功，本次调用都没有真正释放
		// 一把仍属于自己的锁 ⇒ 契约哨兵（#137）。重试路径同样收敛于此：
		// 上一次已删键、只剩撤销失败时，重试拿到本哨兵后记录被清理，
		// 调用方按「已不再持有」终止重试。
		if unlockErr != nil {
			log.Warn("unlock failed and lease already gone", "key", key, logx.ErrKey, unlockErr)
		}
		return pkgerrors.Wrapf(pkgdistlock.ErrLockNotHeld, "etcdx distlock: unlock %s", key)
	}
	return err
}

// degradeOrFail 处理加锁链路上的失败：开启 WithGracefulDegradation 且错误
// 属「etcd 传输层不可达」类（isUnreachable）时降级放行，否则显式报错。
//
// #63 收窄：此前这里对**任意**失败（预检失败/NewSession 失败/加锁期任意
// 非 busy 错误）都放行——权限被拒、认证失效、压缩冲突等业务层故障也会
// fail-open，多实例在故障窗口内同时「拿到锁」，互斥静默失效。与 redisx
// （仅构造缺失放行）的语义差被同一选项名掩盖，跨后端移植必踩。现在只有
// 明确的连接不可达才降级，口径写进 Locker 接口注释。
func (l *EtcdLocker) degradeOrFail(key string, err error) (string, error) {
	if l.gracefulDegradation && isUnreachable(err) {
		log.Warn("etcd unreachable, lock degraded to pass-through", "key", key, logx.ErrKey, err)
		ownerID := "degraded:" + newOwnerID()
		l.mu.Lock()
		l.setHeld(key, ownerID, &heldLock{ownerID: ownerID})
		l.mu.Unlock()
		l.notify(key, true, nil)
		return ownerID, nil
	}
	l.notify(key, false, err)
	return "", err
}

// isUnreachable 判断 err 是否为「etcd 传输层不可达」类故障：连接拒绝/断开、
// gRPC Unavailable、拨号/请求超时。只有这类故障进入优雅降级面（见
// degradeOrFail 的 #63 说明）；权限/认证/参数/压缩等业务层错误不属于——
// 对它们 fail-open 会静默破坏互斥。
func isUnreachable(err error) bool {
	if err == nil {
		return false
	}
	// 探活窗口（pctx 3s）超时 / grpc 把拨号超时映射为 DeadlineExceeded
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// TCP 层连接拒绝/断开（grpc 错误链里包裹的 net 错误）
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	// gRPC 状态码：Unavailable = 连接不可用（断连/无法建连/keepalive 断开）。
	// 其余码（PermissionDenied/InvalidArgument/OutOfRange(压缩)/…）是业务层
	// 错误，不降级。status.FromError 内部走 errors.As，支持 %w 包裹链。
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.Unavailable
	}
	return false
}

func (l *EtcdLocker) notify(key string, acquired bool, err error) {
	if l.onLock != nil {
		l.onLock(key, acquired, err)
	}
}

func (l *EtcdLocker) lockKey(key string) string {
	return l.prefix + "/" + key
}

// newOwnerID 生成锁 ownerID：单源 pkg/stringx.RandomTokenOrFallback
// （16B → base64.RawURLEncoding，编码值域与旧手搓实现逐形态一致，对拍
// 已验）。随机源失败按调用方显式选择退时间戳 ID（fallback 保留原降级
// 逻辑，降级成功返回 nil error——见 pkg godoc）。
func newOwnerID() string {
	ownerID, err := stringx.RandomTokenOrFallback(16, stringx.TokenBase64RawURL, func() string {
		// crypto/rand 失败极罕见；退化为时间戳保证非空且基本唯一
		return fmt.Sprintf("t%d", time.Now().UnixNano())
	})
	if err != nil {
		// RandomTokenOrFallback 仅在参数/用法错误（nBytes<=0、enc 非法、
		// fallback 为 nil）时返回 error——本调用三参全为编译期字面量合法值，
		// 此分支理论不可达；若触发即代码被改坏的确定性信号，fail-fast 不静默。
		panic("etcdx distlock: newOwnerID 参数为编译期常量，RandomTokenOrFallback 不应返回 error: " + err.Error())
	}
	return ownerID
}
