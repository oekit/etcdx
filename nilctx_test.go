package etcdx

import (
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/oekit/etcdx/internal/testutil"
)

// TestClientNilCtxEntries 钉住 nil ctx 兜底归一（etcdx#353）：Health /
// HealthDetail / NewClientFromConfig 此前把 nil ctx 直接交给
// context.WithTimeout，传 nil 直接 panic「cannot create context from nil
// parent」。修复后按 Background 兜底正常返回。
func TestClientNilCtxEntries(t *testing.T) {
	raw := testutil.NewClient(t)
	c, err := NewClient(&clientv3.Config{Endpoints: raw.Endpoints()})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	if err := c.Health(nil); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Health(nil) = %v, want nil", err)
	}
	detail, err := c.HealthDetail(nil) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	if err != nil {
		t.Fatalf("HealthDetail(nil) = %v, want nil", err)
	}
	if len(detail) != 1 || !detail[0].OK {
		t.Fatalf("HealthDetail(nil) = %+v, want 1 OK endpoint", detail)
	}

	cc, err := NewClientFromConfig(nil, EtcdConfig{Endpoints: raw.Endpoints()}) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	if err != nil {
		t.Fatalf("NewClientFromConfig(nil) = %v, want nil", err)
	}
	if err := cc.Close(nil); err != nil { //nolint:staticcheck // Close 的 ctx 参数不使用
		t.Fatalf("Close: %v", err)
	}
}
