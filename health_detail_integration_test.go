package etcdx

import (
	"context"
	"os"
	"strings"
	"testing"
)

// 真集群集成（env-gated，缺省跳过）：
//
//	ETCDX_TEST_ENDPOINTS="e1:2379,e2:2379,e3:2379" \
//	go test -run TestHealthDetailIntegration ./...
//
// 断言：多端点真集群下 HealthDetail 全 OK 且 error=nil（部分端点故障的
// 场景交给运维演练，自动测试不制造真故障）。
func TestHealthDetailIntegration(t *testing.T) {
	eps := os.Getenv("ETCDX_TEST_ENDPOINTS")
	if eps == "" {
		t.Skip("ETCDX_TEST_ENDPOINTS 未设置，跳过真集群集成")
	}
	var endpoints []string
	for _, e := range strings.Split(eps, ",") {
		endpoints = append(endpoints, os.ExpandEnv(e))
	}
	c, err := NewClientFromConfig(context.Background(), EtcdConfig{Endpoints: endpoints})
	if err != nil {
		t.Fatalf("构造: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	detail, err := c.HealthDetail(context.Background())
	if err != nil {
		t.Fatalf("真集群明细应全绿: %v (%+v)", err, detail)
	}
	for _, h := range detail {
		if !h.OK {
			t.Errorf("端点 %s 不应失败: %v", h.Endpoint, h.Err)
		}
	}
}
