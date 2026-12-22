package registry

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
	regcore "github.com/oekit/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// flakyRevokeLease：Grant 正常、KeepAlive 挂起到 ctx 取消、Revoke 按 failures
// 前 N 次失败后再成功；可选校验 Revoke 收到的 ctx 未取消（验证 WithoutCancel）。
type flakyRevokeLease struct {
	clientv3.Lease
	failures atomic.Int32
	revokes  atomic.Int32
	checkCtx bool
	nextID   atomic.Int64
}

func (l *flakyRevokeLease) Grant(context.Context, int64) (*clientv3.LeaseGrantResponse, error) {
	id := l.nextID.Add(1)
	return &clientv3.LeaseGrantResponse{ID: clientv3.LeaseID(id), TTL: 5}, nil
}

func (l *flakyRevokeLease) Revoke(ctx context.Context, _ clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	n := l.revokes.Add(1)
	if l.checkCtx {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if n <= l.failures.Load() {
		return nil, errors.New("injected revoke failure")
	}
	return &clientv3.LeaseRevokeResponse{}, nil
}

func (l *flakyRevokeLease) KeepAlive(ctx context.Context, _ clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	ch := make(chan *clientv3.LeaseKeepAliveResponse)
	async.GoSafe(func() {
		<-ctx.Done()
		close(ch)
	})
	return ch, nil
}

func newFlakyRegistrar(t *testing.T, lease *flakyRevokeLease) (*Registrar, *clientv3.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cli := clientv3.NewCtxClient(ctx)
	cli.KV = okPutKV{}
	cli.Lease = lease
	reg, err := NewRegistrar(cli, WithPrefix("/t7"), WithTTL(5*time.Second))
	if err != nil {
		t.Fatalf("NewRegistrar: %v", err)
	}
	return reg, cli
}

func registrarRegCount(reg *Registrar) int {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return len(reg.regs)
}

// TestRegistrarCloseRetriesFailedRevokes 回归：Close 旧实现先清空账本再逐条
// Revoke，失败条目随账本丢失、closeOnce 又使二次 Close 直接返回 nil——失败
// 租约永久无法重试（只能等 TTL）。修复后失败条目保留，二次 Close 重试成功，
// 且 closed 后 Register 仍返回 ErrRegistrarClosed。
func TestRegistrarCloseRetriesFailedRevokes(t *testing.T) {
	ctx := context.Background()
	lease := &flakyRevokeLease{}
	lease.failures.Store(1)
	reg, _ := newFlakyRegistrar(t, lease)
	inst := regcore.Instance{Service: "svc", IP: "10.0.0.1", Port: 8080}
	if err := reg.Register(ctx, inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if err := reg.Close(ctx); err == nil || !strings.Contains(err.Error(), "revoke") {
		t.Fatalf("first Close should surface injected revoke failure, got %v", err)
	}
	if got := registrarRegCount(reg); got != 1 {
		t.Fatalf("failed registration must stay in ledger for retry, count=%d", got)
	}
	if err := reg.Register(ctx, inst); !errors.Is(err, ErrRegistrarClosed) {
		t.Fatalf("Register after Close err = %v, want ErrRegistrarClosed", err)
	}

	if err := reg.Close(ctx); err != nil {
		t.Fatalf("second Close should retry retained registration and succeed: %v", err)
	}
	if got := registrarRegCount(reg); got != 0 {
		t.Fatalf("ledger must be empty after retry success, count=%d", got)
	}
	if got := lease.revokes.Load(); got != 2 {
		t.Fatalf("Revoke calls = %d, want 2 (failed + retried)", got)
	}
	// 成功后的再次 Close 幂等 nil
	if err := reg.Close(ctx); err != nil {
		t.Fatalf("third Close after success: %v", err)
	}
}

// TestRegistrarDeregisterAfterCloseFailure 回归：Close 失败条目必须仍可经
// Deregister 定位并撤销（旧实现 Close 清空账本后 Deregister 恒 no-op 返回 nil，
// 租约却在 etcd 里存活到 TTL）。
func TestRegistrarDeregisterAfterCloseFailure(t *testing.T) {
	ctx := context.Background()
	lease := &flakyRevokeLease{}
	lease.failures.Store(1)
	reg, _ := newFlakyRegistrar(t, lease)
	inst := regcore.Instance{Service: "svc", IP: "10.0.0.2", Port: 8080}
	if err := reg.Register(ctx, inst); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := reg.Close(ctx); err == nil {
		t.Fatal("first Close should fail from injected revoke error")
	}

	if err := reg.Deregister(ctx, inst); err != nil {
		t.Fatalf("Deregister must be reachable for retained failed registration: %v", err)
	}
	if got := registrarRegCount(reg); got != 0 {
		t.Fatalf("ledger must be empty after Deregister success, count=%d", got)
	}
	if got := lease.revokes.Load(); got != 2 {
		t.Fatalf("Revoke calls = %d, want 2 (failed Close + Deregister retry)", got)
	}
	if err := reg.Close(ctx); err != nil {
		t.Fatalf("Close after Deregister cleanup: %v", err)
	}
	// closed 终态仍拒绝 Register
	if err := reg.Register(ctx, inst); !errors.Is(err, ErrRegistrarClosed) {
		t.Fatalf("Register after Close err = %v, want ErrRegistrarClosed", err)
	}
}

// TestRegistrarCloseWithCanceledCtxStillRevokes：停机时调用方 ctx 已取消，
// Close 必须经 WithoutCancel 有界上下文仍尝试 Revoke（stub 校验 ctx 未取消）。
func TestRegistrarCloseWithCanceledCtxStillRevokes(t *testing.T) {
	lease := &flakyRevokeLease{checkCtx: true}
	reg, _ := newFlakyRegistrar(t, lease)
	inst := regcore.Instance{Service: "svc", IP: "10.0.0.3", Port: 8080}
	if err := reg.Register(context.Background(), inst); err != nil {
		t.Fatalf("Register: %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := reg.Close(canceled); err != nil {
		t.Fatalf("Close with canceled ctx must still revoke via WithoutCancel: %v", err)
	}
	if got := lease.revokes.Load(); got != 1 {
		t.Fatalf("Revoke calls = %d, want 1", got)
	}
	if got := registrarRegCount(reg); got != 0 {
		t.Fatalf("ledger must be empty after Close, count=%d", got)
	}
}
