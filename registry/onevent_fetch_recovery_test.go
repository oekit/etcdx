package registry

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	regcore "github.com/oekit/registry"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// #202 后继（事件取数失败不再静默丢弃）：订阅 onEvent 取数（fetchInstances
// 的 Get）失败时必须返回 error，由 runWatchLoop 记录 Warn 后按退避重建
// watch 并 resnap 重取快照补投递——否则最后一次变更永久不投递（旧实现只
// Warn 后继续用原 watch，后续事件不会补回缺失视图）。

// flakyFetchKV 按调用序号响应 Get：第 1 次（Subscribe 初始快照）返回旧实例；
// 第 2 次（事件批取数）返回注入错误；第 3 次起（resnap）返回新实例。
type flakyFetchKV struct {
	clientv3.KV
	gets atomic.Int32
}

func (k *flakyFetchKV) Get(_ context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	switch k.gets.Add(1) {
	case 1:
		return instanceGetResponse(1, responseInst("10.0.0.1", 8080)), nil
	case 2:
		return nil, errors.New("injected event fetch failure")
	default:
		return instanceGetResponse(7, responseInst("10.0.0.2", 9090)), nil
	}
}

func responseInst(ip string, port int) regcore.Instance {
	return regcore.Instance{Service: "svc", IP: ip, Port: port}
}

func instanceGetResponse(rev int64, inst regcore.Instance) *clientv3.GetResponse {
	val, err := encodeInstance(inst)
	if err != nil {
		panic(err)
	}
	key := serviceDir("/t", defaultGroup, "svc") + inst.Addr()
	return &clientv3.GetResponse{
		Header: &pb.ResponseHeader{Revision: rev},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte(key), Value: val}},
	}
}

// recoveryWatchWatcher 记录每次 Watch 的 revision：第 1 次返回由测试注入
// 事件批的通道，之后返回空通道（随子 ctx 取消关闭），供断言重建后的 revision。
type recoveryWatchWatcher struct {
	clientv3.Watcher
	mu     sync.Mutex
	revs   []int64
	first  chan clientv3.WatchResponse
	follow chan struct{} // 第 2 次 Watch 已发起
	once   sync.Once
}

func (w *recoveryWatchWatcher) Watch(ctx context.Context, _ string, opts ...clientv3.OpOption) clientv3.WatchChan {
	op := clientv3.OpGet("probe")
	for _, o := range opts {
		if o != nil {
			o(&op)
		}
	}
	w.mu.Lock()
	w.revs = append(w.revs, op.Rev())
	n := len(w.revs)
	w.mu.Unlock()

	if n == 1 {
		go func() {
			<-ctx.Done()
			close(w.first)
		}()
		return w.first
	}
	w.once.Do(func() {
		if w.follow != nil {
			close(w.follow)
		}
	})
	ch := make(chan clientv3.WatchResponse)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}

func (w *recoveryWatchWatcher) watchRevs() []int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]int64, len(w.revs))
	copy(out, w.revs)
	return out
}

func TestSubscriber_EventFetchFailureRebuildsAndDelivers(t *testing.T) {
	kv := &flakyFetchKV{}
	watcher := &recoveryWatchWatcher{
		first:  make(chan clientv3.WatchResponse, 1),
		follow: make(chan struct{}),
	}
	cli := clientv3.NewCtxClient(context.Background())
	cli.KV = kv
	cli.Watcher = watcher

	sub, err := NewSubscriber(cli, WithPrefix("/t"))
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	snaps := make(chan []regcore.Instance, 8)
	if err := sub.Subscribe(ctx, "svc", func(insts []regcore.Instance) {
		select {
		case snaps <- insts:
		default:
		}
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(func() {
		_ = sub.Unsubscribe(ctx, "svc")
		cancel()
	})

	// 初始快照：旧实例
	select {
	case got := <-snaps:
		if len(got) != 1 || got[0].Addr() != "10.0.0.1:8080" {
			t.Fatalf("initial snapshot = %v, want [10.0.0.1:8080]", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("initial snapshot not delivered")
	}

	// 投递事件批：onEvent 取数 Get 失败（第 2 次）⇒ 必须重建 + resnap 补投递
	// 新实例，而不是只 Warn 丢弃最后一次变更。
	watcher.first <- clientv3.WatchResponse{
		Events: []*clientv3.Event{{Kv: &mvccpb.KeyValue{Key: []byte("k"), Value: []byte("v")}}},
	}

	deadline := time.After(6 * time.Second)
	for {
		select {
		case got := <-snaps:
			if len(got) == 1 && got[0].Addr() == "10.0.0.2:9090" {
				// 断言 watch 已按 resnap 的新 revision 重建
				select {
				case <-watcher.follow:
				case <-time.After(3 * time.Second):
					t.Fatal("watch was not rebuilt after event fetch failure")
				}
				revs := watcher.watchRevs()
				// resnap 返回 Get 响应的 revision+1（7+1=8）供下一次 Watch 使用
				if len(revs) < 2 || revs[0] != 2 || revs[1] != 8 {
					t.Fatalf("watch revisions = %v, want [2 8]（resnap 后按新 revision 重建）", revs)
				}
				if n := kv.gets.Load(); n < 3 {
					t.Fatalf("Get calls = %d, want >=3 (snapshot + failed event fetch + resnap)", n)
				}
				return
			}
		case <-deadline:
			t.Fatal("last change was never delivered after event fetch failure (recovery missing)")
		}
	}
}
