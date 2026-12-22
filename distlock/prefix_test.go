package distlock

import (
	"context"
	"strings"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestNewEtcdLocker_EmptyPrefixFailFast 钉住 #deep-1222：显式 WithPrefix
// 传入空串 / 只含 "/" 是非法配置，构造期必须 fail-fast——旧实现静默回退
// 默认前缀 "/oekit/distlock"，配置缺口完全不可见。未传 WithPrefix 仍取
// 默认前缀（不破坏正常形态）。
func TestNewEtcdLocker_EmptyPrefixFailFast(t *testing.T) {
	cli := clientv3.NewCtxClient(context.Background())
	for _, prefix := range []string{"", "/", "///"} {
		locker, err := NewEtcdLocker(cli, WithPrefix(prefix))
		if err == nil {
			t.Fatalf("WithPrefix(%q) 构造成功；want fail-fast error（不再静默回退默认前缀）", prefix)
		}
		if locker != nil {
			t.Fatalf("WithPrefix(%q) 失败时应返回 nil 实例，got %v", prefix, locker)
		}
		if !strings.Contains(err.Error(), "prefix") {
			t.Fatalf("WithPrefix(%q) err = %v; want 点名 prefix", prefix, err)
		}
	}

	// 未传 WithPrefix：默认前缀保持不变
	l, err := NewEtcdLocker(cli)
	if err != nil {
		t.Fatalf("NewEtcdLocker(默认): %v", err)
	}
	if l.prefix != defaultPrefix {
		t.Fatalf("默认 prefix = %q, want %q", l.prefix, defaultPrefix)
	}

	// 非空 prefix：既有规范化规则不变
	l2, err := NewEtcdLocker(cli, WithPrefix("myapp"))
	if err != nil {
		t.Fatalf("NewEtcdLocker(WithPrefix(myapp)): %v", err)
	}
	if l2.prefix != "/myapp" {
		t.Fatalf("prefix = %q, want /myapp", l2.prefix)
	}
}
