package registry

import (
	"context"
	"testing"
	"time"

	regcore "github.com/oekit/registry"

	"github.com/oekit/etcdx/internal/testutil"
)

// TestDiscovererConfigStoreNilCtx 钉住 nil ctx 兜底归一（etcdx#353）：
// Discoverer.Discover/DiscoverAll 与 ConfigStore.PutConfig/GetConfig/
// ListenConfig 此前把 nil ctx 直接交给 clientv3，传 nil 直接 nil 解引用
// panic。修复后按 Background 兜底正常工作。
func TestDiscovererConfigStoreNilCtx(t *testing.T) {
	cli := testutil.NewClient(t)
	disc, err := NewDiscoverer(cli, WithPrefix("/nilctx-d"))
	if err != nil {
		t.Fatalf("NewDiscoverer: %v", err)
	}
	cs, err := NewConfigStore(cli, WithPrefix("/nilctx-c"))
	if err != nil {
		t.Fatalf("NewConfigStore: %v", err)
	}
	reg, err := NewRegistrar(cli, WithPrefix("/nilctx-d"), WithTTL(5*time.Second))
	if err != nil {
		t.Fatalf("NewRegistrar: %v", err)
	}
	inst := regcore.Instance{Service: "svc", IP: "10.0.0.1", Port: 80, Weight: 1}
	if err := reg.Register(context.Background(), inst); err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close(context.Background()) })

	if insts, err := disc.Discover(nil, "svc"); err != nil || len(insts) != 1 { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Discover(nil) = %v, %v; want 1 instance", insts, err)
	}
	if insts, err := disc.DiscoverAll(nil, "svc"); err != nil || len(insts) != 1 { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("DiscoverAll(nil) = %v, %v; want 1 instance", insts, err)
	}

	if err := cs.PutConfig(nil, "d", "g", "v1"); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("PutConfig(nil): %v", err)
	}
	if got, err := cs.GetConfig(nil, "d", "g"); err != nil || got != "v1" { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("GetConfig(nil) = %q, %v; want v1", got, err)
	}

	got := make(chan string, 4)
	if err := cs.ListenConfig(nil, "d2", "g", func(data string) { got <- data }); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("ListenConfig(nil): %v", err)
	}
	t.Cleanup(func() { _ = cs.StopListenConfig(context.Background(), "d2", "g") })
	if err := cs.PutConfig(context.Background(), "d2", "g", "v2"); err != nil {
		t.Fatalf("PutConfig: %v", err)
	}
	select {
	case v := <-got:
		if v != "v2" {
			t.Fatalf("listen callback = %q, want v2", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listen callback not fired within 5s")
	}
}

// TestRegistrarSubscriberNilCtx 钉住 nil ctx 兜底归一（etcdx#353）：
// Registrar.Register/Deregister/Close 与 Subscriber.Subscribe 此前传 nil
// ctx 直接 nil 解引用 / context.WithoutCancel(nil) panic。修复后按
// Background 兜底正常工作。
func TestRegistrarSubscriberNilCtx(t *testing.T) {
	cli := testutil.NewClient(t)
	reg, err := NewRegistrar(cli, WithPrefix("/nilctx-r"), WithTTL(5*time.Second))
	if err != nil {
		t.Fatalf("NewRegistrar: %v", err)
	}
	sub, err := NewSubscriber(cli, WithPrefix("/nilctx-r"))
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	inst := regcore.Instance{Service: "svc", IP: "10.0.0.2", Port: 80, Weight: 1}
	if err := reg.Register(nil, inst); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Register(nil): %v", err)
	}
	if err := reg.Deregister(nil, inst); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Deregister(nil): %v", err)
	}
	if err := reg.Register(context.Background(), inst); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := reg.Close(nil); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Close(nil): %v", err)
	}

	got := make(chan []regcore.Instance, 4)
	if err := sub.Subscribe(nil, "svc", func(insts []regcore.Instance) { got <- insts }); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Subscribe(nil): %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe(context.Background(), "svc") })
	select {
	case <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("subscribe callback not fired within 5s")
	}
}
