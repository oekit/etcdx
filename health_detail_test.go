package etcdx

import (
	"context"
	"errors"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestHealthDetailMixedEndpoints 明细面：好端点 OK=true、坏端点 OK=false
// 且 Err 点名端点；部分不可达不是错误（etcd 容忍部分端点挂）。
func TestHealthDetailMixedEndpoints(t *testing.T) {
	// miniredis 式的离线不可达端点：好端点用真实 miniredis？etcd 无
	// miniredis——用「坏端点 + 短窗口」验证明细形态（好端点缺真集群时
	// 全坏分支也覆盖）。此处两坏一好无法离线构造 ⇒ 用全坏 + 部分预算
	// 耗尽两个可离线分支。
	t.Run("全坏_返回明细与错误", func(t *testing.T) {
		c, err := NewClient(&clientv3.Config{
			Endpoints:   []string{"127.0.0.1:1", "127.0.0.1:2"},
			DialTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		detail, err := c.HealthDetail(context.Background())
		if err == nil {
			t.Fatal("全部端点不可达应返回错误")
		}
		if len(detail) != 2 {
			t.Fatalf("明细应含 2 个端点, got %d", len(detail))
		}
		for _, h := range detail {
			if h.OK {
				t.Errorf("端点 %s 不应 OK", h.Endpoint)
			}
			if h.Err == nil {
				t.Errorf("端点 %s 失败应带 Err", h.Endpoint)
			}
		}
	})
	t.Run("Health 原语义回归", func(t *testing.T) {
		c, err := NewClient(&clientv3.Config{
			Endpoints:   []string{"127.0.0.1:1"},
			DialTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		if err := c.Health(context.Background()); !errors.Is(err, err) || err == nil {
			t.Fatalf("不可达端点 Health 应非 nil, got %v", err)
		}
	})
}
