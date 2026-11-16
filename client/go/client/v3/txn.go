package clientv3

import (
	"context"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
	"github.com/13eholder/KubeMeta/client/internal/compat"
)

// txn 是 Txn 接口的私有表达实现：If/Then/Else 只记录调用者传入的 Cmp/Op 原参数
// （包括不被支持的非零 lease、prevKV 真值、负 rev/limit），不在表达层做模板
// 合法性判定，也不复制一套执行器或元数据规则。四模板合法性由消费 DTO 的单一
// 正规化入口判定，本类型不是第二个执行器。
type txn struct {
	client *Client
	ctx    context.Context

	cmp  []Cmp
	suc  []Op
	fail []Op
}

var _ Txn = (*txn)(nil)

// If 记录比较条件；重复调用时后一次取代前一次，参数在调用时复制。
func (tx *txn) If(cs ...Cmp) Txn {
	tx.cmp = append([]Cmp(nil), cs...)
	return tx
}

// Then 记录条件成立时执行的操作；参数在调用时复制。
func (tx *txn) Then(ops ...Op) Txn {
	tx.suc = append([]Op(nil), ops...)
	return tx
}

// Else 记录条件不成立时执行的操作；参数在调用时复制。
func (tx *txn) Else(ops ...Op) Txn {
	tx.fail = append([]Op(nil), ops...)
	return tx
}

func (tx *txn) Commit() (*TxnResponse, error) {
	c := tx.client
	if c == nil {
		panic("clientv3: txn is not bound to a client")
	}
	if err := c.stickyError(); err != nil {
		return nil, err
	}
	params, err := compat.NormalizeTxnRequest(tx.toTxnRequest())
	if err != nil {
		return nil, err
	}
	callCtx, done := c.mergeContext(tx.ctx)
	defer done()

	attempts := c.attempts()
	backoff := c.backoff()
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 && !waitBackoff(callCtx, backoff) {
			break
		}
		route, err := c.route(callCtx, params)
		if err != nil {
			lastErr = err
			if !retryable(err) || callCtx.Err() != nil {
				break
			}
			c.logRetry("compare-and-mutate", attempt+1, err)
			continue
		}
		req, err := compat.BindTxnRequest(params, c.requestHeader(), c.regionContext(route))
		if err != nil {
			return nil, err
		}
		store, target, err := c.storeClient(callCtx, route.storeID)
		if err != nil {
			lastErr = err
			if !retryable(err) || callCtx.Err() != nil {
				break
			}
			c.logRetry("compare-and-mutate", attempt+1, err)
			continue
		}
		resp, err := store.CompareAndMutate(callCtx, req)
		if err != nil {
			if callCtx.Err() != context.Canceled {
				c.invalidateStoreTarget(route.storeID, target)
			}
			return nil, err
		}
		out, decision, decodeErr := compat.DecodeCasResponse(resp, c.cluster)
		if decodeErr == nil {
			return (*TxnResponse)(out), nil
		}
		if decodeErr == rpctypes.ErrClusterIDMismatch {
			c.failSticky(decodeErr)
			return nil, decodeErr
		}
		nativeErr := resp.GetHeader().GetError()
		validErrorEnvelope := resp.GetHeader().GetClusterId() == c.cluster && resp.GetExecution() == nil && resp.GetResult() == nil
		if decision.Effect != compat.EffectNotApplied {
			if validErrorEnvelope {
				if hint, ok := compat.LeaderStoreHint(nativeErr); ok {
					if hint == route.storeID {
						c.invalidateStoreTarget(route.storeID, target)
					} else {
						c.routes.applyLeaderHint(route, hint)
					}
				} else if unknown := nativeErr.GetOutcomeUnknown(); unknown != nil && unknown.GetCause() == native.OutcomeUnknown_FORWARD_TO_LEADER {
					c.routes.invalidateIfCurrent(route)
				}
			}
			return nil, decodeErr
		}
		if validErrorEnvelope {
			if hint, ok := compat.LeaderStoreHint(nativeErr); ok && hint == route.storeID {
				c.invalidateStoreTarget(route.storeID, target)
			}
		}
		lastErr = decodeErr
		if decision.Retry == compat.RetryNone {
			return nil, decodeErr
		}
		if decision.Retry == compat.RetryRefreshMetadata {
			c.refreshRouteMetadata(route, nativeErr)
		}
		if callCtx.Err() != nil {
			break
		}
		c.logRetry("compare-and-mutate", attempt+1, decodeErr)
	}
	if err := callCtx.Err(); err != nil {
		return nil, err
	}
	return nil, cause(lastErr)
}

// toTxnRequest 把记录的表达转换为兼容 DTO 请求，作为唯一正规化入口的纯输入。
// 转换不改写原参数：比较条件保持原 target/result/union（含 union 值为 0 的
// 比较），操作保持原 key 与 lease/prevKV/rev/limit/keys/count flags，供正规化
// 入口拒绝其中不被支持的值。
func (tx *txn) toTxnRequest() *pb.TxnRequest {
	req := &pb.TxnRequest{
		Compare: make([]*pb.Compare, 0, len(tx.cmp)),
		Success: make([]*pb.RequestOp, 0, len(tx.suc)),
		Failure: make([]*pb.RequestOp, 0, len(tx.fail)),
	}
	for i := range tx.cmp {
		req.Compare = append(req.Compare, (*pb.Compare)(&tx.cmp[i]))
	}
	for i := range tx.suc {
		req.Success = append(req.Success, tx.suc[i].toRequestOp())
	}
	for i := range tx.fail {
		req.Failure = append(req.Failure, tx.fail[i].toRequestOp())
	}
	return req
}
