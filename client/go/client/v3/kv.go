package clientv3

import (
	"context"

	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
	"github.com/13eholder/KubeMeta/client/internal/compat"
)

type kv struct {
	c *Client
}

var _ KV = (*kv)(nil)

func (kv *kv) Get(ctx context.Context, key string, opts ...OpOption) (*GetResponse, error) {
	c := kv.c
	if err := c.stickyError(); err != nil {
		return nil, err
	}
	params, err := compat.NormalizeRangeRequest(OpGet(key, opts...).toRangeRequest())
	if err != nil {
		return nil, err
	}
	callCtx, done := c.mergeContext(ctx)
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
			c.logRetry("range", attempt+1, err)
			continue
		}
		req, err := compat.BindRangeRequest(params, c.requestHeader(), c.regionContext(route))
		if err != nil {
			return nil, err
		}
		store, target, err := c.storeClient(callCtx, route.storeID)
		if err != nil {
			lastErr = err
			if !retryable(err) || callCtx.Err() != nil {
				break
			}
			c.logRetry("range", attempt+1, err)
			continue
		}
		resp, err := store.Range(callCtx, req)
		if err != nil {
			if callCtx.Err() != context.Canceled {
				c.invalidateStoreTarget(route.storeID, target)
			}
			lastErr = err
			if callCtx.Err() != nil {
				break
			}
			c.logRetry("range", attempt+1, err)
			continue
		}
		out, decision, decodeErr := compat.DecodeRangeResponse(resp, c.cluster)
		if decodeErr == nil {
			return (*GetResponse)(out), nil
		}
		if hint := compat.LeaderStoreHint(resp.GetHeader().GetError()); hint != 0 && hint == route.storeID {
			c.invalidateStoreTarget(route.storeID, target)
		}
		lastErr = decodeErr
		if decodeErr == rpctypes.ErrClusterIDMismatch {
			c.failSticky(decodeErr)
			break
		}
		if decision.Retry == compat.RetryRefreshMetadata {
			c.refreshRouteMetadata(route, resp.GetHeader().GetError())
		}
		if decision.Retry == compat.RetryNone || callCtx.Err() != nil {
			break
		}
		c.logRetry("range", attempt+1, decodeErr)
	}
	if err := callCtx.Err(); err != nil {
		return nil, err
	}
	return nil, cause(lastErr)
}

func (kv *kv) Txn(ctx context.Context) Txn {
	return &txn{client: kv.c, ctx: ctx}
}

func (kv *kv) Compact(ctx context.Context, rev int64, opts ...CompactOption) (*CompactResponse, error) {
	panic(unavailablePanic("KV.Compact"))
}
