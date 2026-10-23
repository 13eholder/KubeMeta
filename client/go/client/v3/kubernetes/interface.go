// Package kubernetes 提供 Kubernetes 调用面的最小包装：在客户端 KV 之上声明并
// 实现 Get/List/Count/OptimisticPut/OptimisticDelete 五个方法及其 options/结果
// 类型。
//
// 包装只消费既有的 Core.KV 调用面（Get 等），不建立第二套连接、路由或执行器；
// Get/List 的包装 Revision 恒取响应 Header 的当前 H，CAS 失败按 GetOnFailure 在
// 同一次 Txn 内回读。本包不提供客户端连接 runtime。
package kubernetes

import (
	"context"

	mvccpb "github.com/13eholder/KubeMeta/client/api/v3/mvccpb"
	clientv3 "github.com/13eholder/KubeMeta/client/client/v3"
)

// Interface 是 Kubernetes 调用面：点读、前缀分页、计数与按 ModRevision 的乐观写。
// 调用者可以替换 Client 的公开 Kubernetes 字段来替换这五个方法的实现。
type Interface interface {
	// Get 点读 key；未命中时 KV 为 nil，Revision 是响应的当前 revision。
	Get(ctx context.Context, key string, opts GetOptions) (GetResponse, error)

	// List 按 prefix 分页读取；Continue 非空时从该 key 继续，区间末端仍是 prefix
	// 的结束键。
	List(ctx context.Context, prefix string, opts ListOptions) (ListResponse, error)

	// Count 返回 prefix 匹配总数，不是返回页长。
	Count(ctx context.Context, prefix string, opts CountOptions) (int64, error)

	// OptimisticPut 按 ModRevision=expectedRevision 乐观写入 value；GetOnFailure
	// 时失败回读当前值。
	OptimisticPut(ctx context.Context, key string, value []byte, expectedRevision int64, opts PutOptions) (PutResponse, error)

	// OptimisticDelete 按 ModRevision=expectedRevision 乐观删除；GetOnFailure 时
	// 失败回读当前值。
	OptimisticDelete(ctx context.Context, key string, expectedRevision int64, opts DeleteOptions) (DeleteResponse, error)
}

// GetOptions 是 Get 的参数：Revision 为 0 表示最新版本，非 0 读取历史版本。
type GetOptions struct {
	Revision int64
}

// ListOptions 是 List 的参数：Revision 是读取版本，Limit 是条数上限，Continue 是
// 上一页返回的续读 key（非空时用它替换 prefix 作为起点）。
type ListOptions struct {
	Revision int64
	Limit    int64
	Continue string
}

// CountOptions 是 Count 的参数；当前没有可选参数，保留声明以固定调用签名。
type CountOptions struct{}

// PutOptions 是 OptimisticPut 的参数：GetOnFailure 为真时在 CAS 失败后回读当前
// 值；LeaseID 当前仅支持 NoLease（0），非零值在正规化时以 InvalidArgument 拒绝。
type PutOptions struct {
	GetOnFailure bool
	LeaseID      clientv3.LeaseID
}

// DeleteOptions 是 OptimisticDelete 的参数：GetOnFailure 为真时在 CAS 失败后回读
// 当前值。
type DeleteOptions struct {
	GetOnFailure bool
}

// GetResponse 是 Get 的结果：命中时 KV 是当前值，未命中为 nil；Revision 是响应的
// 当前 revision（Header H），不是请求的历史 Revision。
type GetResponse struct {
	KV       *mvccpb.KeyValue
	Revision int64
}

// ListResponse 是 List 的结果：Kvs/Count/Revision 直接取 Range 结果；Count 是当前
// 请求区间的总匹配数，不受 Limit 影响。
type ListResponse struct {
	Kvs      []*mvccpb.KeyValue
	Count    int64
	Revision int64
}

// PutResponse 是 OptimisticPut 的结果：Succeeded 是 CAS 是否成立；失败且要求回读
// 时 KV 是当前值，成功时 KV 保持 nil。
type PutResponse struct {
	KV        *mvccpb.KeyValue
	Succeeded bool
	Revision  int64
}

// DeleteResponse 是 OptimisticDelete 的结果：Succeeded 是 CAS 是否成立；失败且
// 要求回读时 KV 是当前值，成功时 KV 保持 nil。
type DeleteResponse struct {
	KV        *mvccpb.KeyValue
	Succeeded bool
	Revision  int64
}
