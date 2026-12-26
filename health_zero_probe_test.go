package etcdx

import (
	"context"
	"strings"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// #345 回归：调用方 ctx 已取消/总预算在首个端点探测前耗尽（零探测）时，
// Health 不得报「no endpoints」（端点配置非空），HealthDetail 聚合错误不得
// 断言「全部端点不可达」（一个端点都没探测过）——错误文案须如实指向真实原因。
func TestHealthZeroProbeReportsBudgetNotNoEndpoints(t *testing.T) {
	c, err := NewClient(&clientv3.Config{Endpoints: []string{"127.0.0.1:2379"}})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := c.Health(ctx); err == nil {
		t.Fatal("Health(ctx canceled) = nil; want error")
	} else if strings.Contains(err.Error(), "no endpoints") {
		t.Fatalf("Health 零探测报错不得称 no endpoints（端点非空）: %v", err)
	} else if !strings.Contains(err.Error(), "before any probe") {
		t.Fatalf("Health 零探测报错应点明零探测/预算耗尽: %v", err)
	}

	detail, derr := c.HealthDetail(ctx)
	if derr == nil {
		t.Fatal("HealthDetail(ctx canceled) error = nil; want error")
	}
	if strings.Contains(derr.Error(), "全部端点不可达") {
		t.Fatalf("HealthDetail 零探测聚合错误不得断言全部端点不可达: %v", derr)
	}
	if !strings.Contains(derr.Error(), "before any probe") {
		t.Fatalf("HealthDetail 零探测聚合错误应点明零探测/预算耗尽: %v", derr)
	}
	if len(detail) != 1 || detail[0].OK || detail[0].Err == nil {
		t.Fatalf("明细应如实记 1 个未探测端点: %+v", detail)
	}
}
