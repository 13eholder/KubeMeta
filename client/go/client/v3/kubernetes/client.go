package kubernetes

import (
	"context"

	mvccpb "github.com/13eholder/KubeMeta/client/api/v3/mvccpb"
	clientv3 "github.com/13eholder/KubeMeta/client/client/v3"
)

// Client 是 Kubernetes 调用面的客户端：匿名嵌入 *clientv3.Client，保留
// Ctx/Endpoints/Close 以及 KV/Watcher/Lease/Maintenance/Cluster 字段与提升方法；
// 公开的 Kubernetes 字段是实际被调用的包装，可由调用者替换。
//
// 底层 clientv3.New 经 Scheduler 发现绑定集群与路由，包装方法经嵌入的 KV 调用面
// 执行真实网络调用（Get/List/Count 与乐观写删等返回远端结果）。
type Client struct {
	*clientv3.Client
	Kubernetes Interface
}

// 包装客户端本身实现 Interface，保证 New 成功时的自赋值条件成立。
var _ Interface = (*Client)(nil)

// New 保持签名不变：经 clientv3.New 完成 Scheduler 发现与集群绑定后，把
// Kubernetes 字段指向自己，使包装方法经公开字段被调用；这里不提前用空接口或
// 部分初始化冒充可用构造。
func New(cfg clientv3.Config) (*Client, error) {
	client, err := clientv3.New(cfg)
	if err != nil {
		return nil, err
	}
	kc := &Client{Client: client}
	kc.Kubernetes = kc
	return kc, nil
}

// Get 点读 key：WithRev(opts.Revision) 与 WithLimit(1)；KV 只在恰好一条时给出，
// 否则为 nil。Revision 恒取响应 Header 的当前 H，不用请求 Revision 覆盖，未命中
// 也不填充任何 KV。
func (kc *Client) Get(ctx context.Context, key string, opts GetOptions) (GetResponse, error) {
	resp, err := kc.KV.Get(ctx, key, clientv3.WithRev(opts.Revision), clientv3.WithLimit(1))
	if err != nil {
		return GetResponse{}, err
	}
	var kv *mvccpb.KeyValue
	if len(resp.Kvs) == 1 {
		kv = resp.Kvs[0]
	}
	return GetResponse{KV: kv, Revision: resp.Header.Revision}, nil
}

// List 前缀分页：Continue 非空时以其为起点，区间末端始终是 prefix 的结束键，不因
// 续页改变；Kvs/Count/Revision 直接取 Range 结果——Count 是当前请求区间的总匹配
// 数，不受 Limit 影响，也不是固定首屏总数。
func (kc *Client) List(ctx context.Context, prefix string, opts ListOptions) (ListResponse, error) {
	key := prefix
	if opts.Continue != "" {
		key = opts.Continue
	}
	resp, err := kc.KV.Get(ctx, key,
		clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)),
		clientv3.WithLimit(opts.Limit),
		clientv3.WithRev(opts.Revision),
	)
	if err != nil {
		return ListResponse{}, err
	}
	return ListResponse{Kvs: resp.Kvs, Count: resp.Count, Revision: resp.Header.Revision}, nil
}

// Count 统计 prefix 匹配总数：WithPrefix 与 WithCountOnly，取 Range.Count，不是
// len(Kvs)。
func (kc *Client) Count(ctx context.Context, prefix string, opts CountOptions) (int64, error) {
	resp, err := kc.KV.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}

// OptimisticPut 按 ModRevision=expectedRevision 乐观写入：条件成立执行
// OpPut(key, value, WithLease(LeaseID))，GetOnFailure 时在失败分支回读当前值。
// Succeeded 与 Revision 来自本次 Txn 响应；只有失败且要求回读才填 KV，成功时
// 响应是 Put，KV 保持 nil。
func (kc *Client) OptimisticPut(ctx context.Context, key string, value []byte, expectedRevision int64, opts PutOptions) (PutResponse, error) {
	txn := kc.KV.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", expectedRevision)).
		Then(clientv3.OpPut(key, string(value), clientv3.WithLease(opts.LeaseID)))
	if opts.GetOnFailure {
		txn = txn.Else(clientv3.OpGet(key))
	}
	resp, err := txn.Commit()
	if err != nil {
		return PutResponse{}, err
	}
	put := PutResponse{Succeeded: resp.Succeeded, Revision: resp.Header.Revision}
	if !resp.Succeeded && opts.GetOnFailure {
		put.KV = kvFromTxnResponse(resp)
	}
	return put, nil
}

// OptimisticDelete 按 ModRevision=expectedRevision 乐观删除：条件成立执行
// OpDelete(key)，GetOnFailure 时在失败分支回读当前值。与 OptimisticPut 相同，
// Succeeded 与 Revision 来自本次 Txn 响应，成功时 KV 保持 nil。
func (kc *Client) OptimisticDelete(ctx context.Context, key string, expectedRevision int64, opts DeleteOptions) (DeleteResponse, error) {
	txn := kc.KV.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", expectedRevision)).
		Then(clientv3.OpDelete(key))
	if opts.GetOnFailure {
		txn = txn.Else(clientv3.OpGet(key))
	}
	resp, err := txn.Commit()
	if err != nil {
		return DeleteResponse{}, err
	}
	del := DeleteResponse{Succeeded: resp.Succeeded, Revision: resp.Header.Revision}
	if !resp.Succeeded && opts.GetOnFailure {
		del.KV = kvFromTxnResponse(resp)
	}
	return del, nil
}

// kvFromTxnResponse 从同一次 Txn 响应中取失败回读的当前值：只认 ResponseRange，
// 且只在本响应恰含一个 ResponseRange 与其中恰一条 KV 时返回该条，其他形状（含无
// 响应）都返回 nil。无回读结果时不造 KV——成功分支的响应是 Put/Delete，天然没有
// Range 结果。
func kvFromTxnResponse(txn *clientv3.TxnResponse) *mvccpb.KeyValue {
	if len(txn.Responses) != 1 {
		return nil
	}
	rr := txn.Responses[0].GetResponseRange()
	if rr == nil || len(rr.Kvs) != 1 {
		return nil
	}
	return rr.Kvs[0]
}
