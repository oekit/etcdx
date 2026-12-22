package registry

import (
	"context"
	"time"

	"github.com/oekit/logx"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/oekit/etcdx/internal/probe"
)

// runWatchLoop 是 Subscriber.Subscribe 与 ConfigStore.ListenConfig 共用的
// watch 观察循环骨架（#122 单源）：#55 的「Canceled/通道关闭 → 指数退避
// 重建」、#85 的「退避由连续重建失败次数派生、成功即归零」、#84 的「投递
// 前检查 superseded，被取代后的过期投递一律丢弃」全部只在这里实现一份——
// 此前循环本体在订阅/配置两侧各复制一份，#55/#84/#85 级别的修复每条都要
// 改两处。
//
// 差异点由参数注入：
//   - startWatch：构造 watch 通道（订阅=服务前缀、配置=单键，各自选项）；
//   - onEvent：一个 WatchResponse 到达时的投递形态（订阅=按事件批全量
//     重拉实例、配置=逐事件回调新值/删除空串）；返回 error 表示本次事件
//     处理失败（如订阅取数 Get 失败）——循环记录 Warn 后按退避重建 watch
//     并重取快照（避免最后一次变更未投递且后续 watch 无从补回）；onEvent
//     返回后若 h.ctx 已取消则整体退出（取数/回调窗口内被退订不再重建）；
//   - resnap：重建退避后的快照重取——返回新 revision 与「重建成功补投递」
//     闭包（订阅=全量快照回调、配置=当前值/删除空串回调）；失败返回
//     err，循环按 attempts++ 继续退避重试。
//
// target 仅用于日志定位（服务名 / 配置 dataID），统一记 "target" 字段。
func runWatchLoop(
	h *watchHandle,
	target string,
	rev int64,
	startWatch func(ctx context.Context, rev int64) clientv3.WatchChan,
	onEvent func(wresp clientv3.WatchResponse) error,
	resnap func(ctx context.Context) (nextRev int64, deliver func(), err error),
) {
	attempts := 0
	for h.ctx.Err() == nil {
		// 单轮 watch 用 h.ctx 的子 ctx：事件处理失败要重建时先 cancel 旧
		// watch（避免旧流继续在后台收事件/泄漏），再进入退避 + resnap。
		wctx, wcancel := context.WithCancel(h.ctx)
		wch := startWatch(wctx, rev)
		canceled := false
		for wresp := range wch {
			if wresp.Canceled {
				// Compacted 时 WithRev(rev) 会被服务端取消——clientv3 不
				// 自动重建，必须自己重建（#55）
				log.Warn("watch canceled, rebuilding with exponential backoff",
					"target", target, logx.ErrKey, wresp.Err())
				canceled = true
				break
			}
			if h.superseded.Load() {
				wcancel()
				return // 已被新订阅/退订取代：过期投递一律丢弃（#84）
			}
			if err := onEvent(wresp); err != nil {
				if h.ctx.Err() != nil {
					wcancel()
					return // 取数/事件处理窗口内被退订：正常退出，不重建
				}
				// 事件处理失败（如订阅按事件批重拉实例的 Get 失败）不能只
				// Warn 丢弃：该次变更的视图永久缺失且后续 watch 不会补回。
				// 按退避重建 watch + resnap 重取快照，成功即补投递最新视图。
				log.Warn("event handling failed, rebuilding with exponential backoff",
					"target", target, logx.ErrKey, err)
				canceled = true
				break
			}
			if h.ctx.Err() != nil {
				wcancel()
				return // 事件处理窗口内被退订/取代：正常退出，不重建
			}
		}
		wcancel()
		if h.ctx.Err() != nil {
			return // Unsubscribe/StopListenConfig：正常退出，不重建
		}
		if !canceled {
			// 通道关闭且未见 Canceled（client 断连等）：同样走重建
			log.Warn("watch channel closed, rebuilding", "target", target)
		}
		// 退避等待（可被取消打断），重取快照拿新 revision，避免重建即 Compacted
		select {
		case <-h.ctx.Done():
			return
		case <-time.After(backoffFor(attempts)):
		}
		// 快照重取套探活窗口（#196）：h.ctx 由 WithCancel(Background) 派生、
		// 无 deadline——etcd 半开连接/网络黑洞时 resnap 内的 Get 无限挂起，
		// 退避 attempts 不再推进，订阅/配置监听静默停更。窗口与 distlock
		// 加锁链路同值单源（internal/probe，#111 立值）；窗口到期 ⇒ Get 以
		// DeadlineExceeded 失败 ⇒ 走下方既有 attempts++ 退避路径，重建行为
		// 闭环不变。deliver 闭包只用已取回的数据，pctx 提前 cancel 不影响
		// 后续补投递。
		pctx, pcancel := context.WithTimeout(h.ctx, probe.Window)
		nextRev, deliver, err := resnap(pctx)
		pcancel()
		if err != nil {
			attempts++ // 每轮快照重取失败 attempts++（#85）
			log.Warn("snapshot refresh for watch rebuild failed, retrying",
				"target", target, logx.ErrKey, err, "attempts", attempts)
			continue // 快照失败：下轮再试（rev 不变，可能仍 Compacted，会再退避）
		}
		rev = nextRev
		attempts = 0 // 重建成功：退避归零（#85），单次瞬时中断不吃历史累计窗口
		if h.superseded.Load() {
			return
		}
		deliver() // 重建成功先补投递一次当前视图（形态由 resnap 闭包决定）
	}
}
