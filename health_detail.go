package etcdx

import (
	"context"
	pkgstderrors "errors"

	"github.com/oekit/pkg/contextx"
	errors "github.com/oekit/pkg/errors"
)

// EndpointHealth 是单个端点的健康明细（etcdx#317）。
//
// etcd 无哨兵/主从语义（raft 共识内建于集群，clientv3 多端点即内建故障
// 切换），多端点配置的真实运维缺口是「某个端点地址写错时静默无感知」：
// [Client.Health] 任一端点可达即绿，坏端点永远不会被点名。本明细面供
// 运维启动期自检/巡检使用。
type EndpointHealth struct {
	// Endpoint 是被探测的端点地址（原样，未归一化）。
	Endpoint string
	// OK 报告该端点 Member Status 探测是否成功。
	OK bool
	// Err 是探测失败原因（OK=true 时为 nil）。
	Err error
}

// HealthDetail 逐端点探测并返回明细（etcdx#317）。
//
// 探测预算与 [Client.Health] 完全同构（每端点独立 3s 窗口 + 总预算兜底，
// #125 口径）；判据也一致——**全部**端点不可达时返回 (明细, error)，部分
// 不可达是查询结果不是错误（etcd 容忍部分端点挂，客户端会切换到可达
// 端点；坏端点由调用方据明细自行告警）。
func (c *Client) HealthDetail(ctx context.Context) ([]EndpointHealth, error) {
	// nil ctx 兜底归一（etcdx#353）。
	ctx = contextx.OrBackground(ctx)
	total, cancel := context.WithTimeout(ctx, healthTotalBudget)
	defer cancel()
	endpoints := c.Endpoints()
	detail := make([]EndpointHealth, 0, len(endpoints))
	var lastErr error
	anyOK := false
	probed := 0
	for _, ep := range endpoints {
		if total.Err() != nil {
			// 总预算耗尽：剩余端点记为未探测（不假装探测过）。
			detail = append(detail, EndpointHealth{
				Endpoint: ep,
				Err:      pkgstderrors.New("etcdx: 健康总预算耗尽，未探测"),
			})
			continue
		}
		epCtx, epCancel := context.WithTimeout(total, healthEndpointWindow)
		_, err := c.Status(epCtx, ep)
		epCancel()
		probed++
		h := EndpointHealth{Endpoint: ep, OK: err == nil}
		if err != nil {
			h.Err = errors.Wrapf(err, "etcdx: endpoint %s status failed", ep)
			lastErr = err
		} else {
			anyOK = true
		}
		detail = append(detail, h)
	}
	if len(detail) == 0 {
		return nil, pkgstderrors.New("etcdx: no endpoints")
	}
	if !anyOK {
		if probed == 0 {
			// 零探测（调用方 ctx 已取消/总预算在首个端点前耗尽，#345）：
			// 一个端点都没探测过，不能断言「全部端点不可达」。
			cause := total.Err()
			if cause == nil {
				cause = pkgstderrors.New("etcdx: no endpoint probed")
			}
			return detail, errors.Wrapf(cause, "etcdx: health check failed: budget exhausted before any probe")
		}
		if lastErr == nil {
			lastErr = pkgstderrors.New("etcdx: all endpoints unhealthy")
		}
		if probed < len(detail) {
			// 有端点探测失败、其余因总预算耗尽未探测：同样不能断言「全部
			// 端点不可达」（全部探测过且全部失败才是该结论的前提）。
			return detail, errors.Wrapf(lastErr, "etcdx: health check failed（部分端点未探测）")
		}
		return detail, errors.Wrapf(lastErr, "etcdx: health check failed（全部端点不可达）")
	}
	return detail, nil
}
