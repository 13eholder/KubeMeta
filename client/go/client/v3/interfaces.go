package clientv3

import (
	"context"
)

// KV 是必要的键值调用面：只保留 Get/Txn/Compact。
type KV interface {
	// Get 读取 key，opts 携带 range/revision/limit 等读取参数（见 Op）。
	Get(ctx context.Context, key string, opts ...OpOption) (*GetResponse, error)

	// Txn 返回一个事务表达，用于 If/Then/Else 链式声明。
	Txn(ctx context.Context) Txn

	// Compact 压缩 rev 之前的 MVCC 历史，opts 携带 compact 参数。
	Compact(ctx context.Context, rev int64, opts ...CompactOption) (*CompactResponse, error)
}

// Txn 是受限事务的表达接口：If/Then/Else 声明单层条件与动作，Commit 执行并
// 返回结果。
type Txn interface {
	// If 设置比较条件（见 Cmp）。
	If(cs ...Cmp) Txn

	// Then 设置条件成立时执行的操作。
	Then(ops ...Op) Txn

	// Else 设置条件不成立时执行的操作。
	Else(ops ...Op) Txn

	// Commit 提交事务并返回结果。
	Commit() (*TxnResponse, error)
}

// Watcher 是必要的观察调用面：只保留 Watch/RequestProgress 与关闭。
type Watcher interface {
	// Watch 监听 key 以及 opts 给出的范围，返回只接收的响应 channel。
	Watch(ctx context.Context, key string, opts ...OpOption) WatchChan

	// RequestProgress 请求一次进度通知。
	RequestProgress(ctx context.Context) error

	Close() error
}

// Lease 是必要的租约调用面：只保留 Grant。
type Lease interface {
	// Grant 申请一个 TTL 秒的租约。
	Grant(ctx context.Context, ttl int64) (*LeaseGrantResponse, error)
}

// Maintenance 是必要的运维调用面：只保留 Status。
type Maintenance interface {
	// Status 返回指定端点的状态。
	Status(ctx context.Context, endpoint string) (*StatusResponse, error)
}

// Cluster 是必要的成员管理调用面。
type Cluster interface {
	// MemberList 列出成员。
	MemberList(ctx context.Context, opts ...OpOption) (*MemberListResponse, error)

	// MemberAdd 以给定 peer 地址加入成员。
	MemberAdd(ctx context.Context, peerAddrs []string) (*MemberAddResponse, error)

	// MemberAddAsLearner 以 learner 身份加入成员。
	MemberAddAsLearner(ctx context.Context, peerAddrs []string) (*MemberAddResponse, error)

	// MemberRemove 移除成员。
	MemberRemove(ctx context.Context, id uint64) (*MemberRemoveResponse, error)

	// MemberPromote 把 learner 提升为成员。
	MemberPromote(ctx context.Context, id uint64) (*MemberPromoteResponse, error)
}

// 以下类型是各接口在包内的唯一实现：本包没有远端执行 runtime，每个入口以
// panic 报告不可用，不返回成功空值、关闭的 channel、伪 header 或依赖 nil
// 接口的意外 panic。它们只把不可用行为写实，不构成可用能力。

type unavailableKV struct{}

var _ KV = unavailableKV{}

func (unavailableKV) Get(ctx context.Context, key string, opts ...OpOption) (*GetResponse, error) {
	panic(unavailablePanic("KV.Get"))
}

func (unavailableKV) Txn(ctx context.Context) Txn { panic(unavailablePanic("KV.Txn")) }

func (unavailableKV) Compact(ctx context.Context, rev int64, opts ...CompactOption) (*CompactResponse, error) {
	panic(unavailablePanic("KV.Compact"))
}

type unavailableWatcher struct{}

var _ Watcher = unavailableWatcher{}

func (unavailableWatcher) Watch(ctx context.Context, key string, opts ...OpOption) WatchChan {
	panic(unavailablePanic("Watcher.Watch"))
}

func (unavailableWatcher) RequestProgress(ctx context.Context) error {
	panic(unavailablePanic("Watcher.RequestProgress"))
}

func (unavailableWatcher) Close() error { panic(unavailablePanic("Watcher.Close")) }

type unavailableLease struct{}

var _ Lease = unavailableLease{}

func (unavailableLease) Grant(ctx context.Context, ttl int64) (*LeaseGrantResponse, error) {
	panic(unavailablePanic("Lease.Grant"))
}

type unavailableMaintenance struct{}

var _ Maintenance = unavailableMaintenance{}

func (unavailableMaintenance) Status(ctx context.Context, endpoint string) (*StatusResponse, error) {
	panic(unavailablePanic("Maintenance.Status"))
}

type unavailableCluster struct{}

var _ Cluster = unavailableCluster{}

func (unavailableCluster) MemberList(ctx context.Context, opts ...OpOption) (*MemberListResponse, error) {
	panic(unavailablePanic("Cluster.MemberList"))
}

func (unavailableCluster) MemberAdd(ctx context.Context, peerAddrs []string) (*MemberAddResponse, error) {
	panic(unavailablePanic("Cluster.MemberAdd"))
}

func (unavailableCluster) MemberAddAsLearner(ctx context.Context, peerAddrs []string) (*MemberAddResponse, error) {
	panic(unavailablePanic("Cluster.MemberAddAsLearner"))
}

func (unavailableCluster) MemberRemove(ctx context.Context, id uint64) (*MemberRemoveResponse, error) {
	panic(unavailablePanic("Cluster.MemberRemove"))
}

func (unavailableCluster) MemberPromote(ctx context.Context, id uint64) (*MemberPromoteResponse, error) {
	panic(unavailablePanic("Cluster.MemberPromote"))
}
