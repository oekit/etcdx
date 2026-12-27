package distlock

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/etcdx/internal/testutil"
)

// TestEtcdLockerNilCtx 钉住 nil ctx 兜底归一（etcdx#353）：EtcdLocker 的
// TryLock/Lock/Unlock/Close 此前把 nil ctx 直接交给 context.WithTimeout /
// context.WithoutCancel，传 nil 直接 panic「cannot create context from nil
// parent」。修复后按 Background 兜底正常工作。
func TestEtcdLockerNilCtx(t *testing.T) {
	cli := testutil.NewClient(t)
	l, err := NewEtcdLocker(cli, WithPrefix("nilctx"))
	if err != nil {
		t.Fatalf("NewEtcdLocker: %v", err)
	}

	owner, err := l.TryLock(nil, "k1", 5*time.Second) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	if err != nil || owner == "" {
		t.Fatalf("TryLock(nil) = %q, %v; want owner", owner, err)
	}
	if err := l.Unlock(nil, "k1", owner); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Unlock(nil): %v", err)
	}

	owner2, err := l.Lock(nil, "k2", 5*time.Second, time.Second) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	if err != nil || owner2 == "" {
		t.Fatalf("Lock(nil) = %q, %v; want owner", owner2, err)
	}
	// Close(nil) 释放持有中的 k2（旧代码在 release 的
	// context.WithoutCancel(ctx) 上 panic）。
	if err := l.Close(nil); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Close(nil): %v", err)
	}
	if _, err := l.TryLock(context.Background(), "k2", 5*time.Second); err != nil {
		t.Fatalf("TryLock after Close: %v", err)
	}
}

// TestWithLockNilCtx 钉住 nil ctx 兜底归一（etcdx#353）：WithLock 透传 nil
// ctx 给 pkg/distlock.WithLock → TryLock，旧代码 panic。修复后按
// Background 兜底正常加锁 → 执行 fn → 释放。
func TestWithLockNilCtx(t *testing.T) {
	cli := testutil.NewClient(t)
	l, err := NewEtcdLocker(cli, WithPrefix("nilctx-w"))
	if err != nil {
		t.Fatalf("NewEtcdLocker: %v", err)
	}
	ran := false
	if err := WithLock(nil, l, "k", 5*time.Second, time.Second, func() error { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		ran = true
		return nil
	}); err != nil {
		t.Fatalf("WithLock(nil): %v", err)
	}
	if !ran {
		t.Fatal("WithLock(nil) did not run fn")
	}
	if _, err := l.TryLock(context.Background(), "k", 5*time.Second); err != nil {
		t.Fatalf("TryLock after WithLock: %v", err)
	}
}
