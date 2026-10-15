// Package clientv3 提供 KubeMeta 兼容调用面的必要声明：Config、Client 与
// KV/Txn/Watcher/Lease/Maintenance/Cluster 接口、结果类型，以及 Op/Cmp 与
// compact 选项的类型。
//
// 本包经 Scheduler 发现建立集群绑定与路由缓存：Client.New、KV.Get、Txn.Commit、
// Close/Ctx/Endpoints 是可用运行入口，经 Scheduler 与 Store 的真实 gRPC 调用
// 执行；未实现的方法仍是明确不可用入口，调用即 panic，不返回部分构造的客户端、
// 成功空值或关闭的 channel。
package clientv3

import (
	"context"
	"sync"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
)

// Client 是兼容调用面的客户端。
//
// 嵌入的 Cluster/KV/Lease/Watcher/Maintenance 字段给出调用者使用的方法提升
// （c.Get、c.Watch、c.Status、c.MemberList、c.Lease.Grant 等）以及替换实现的
// 位置；Close 由 Client 自身明确声明，不依赖嵌入接口的同名方法提升。
type Client struct {
	Cluster
	KV
	Lease
	Watcher
	Maintenance

	cfg       Config
	log       *zap.Logger
	endpoints []string

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	closed   bool
	sticky   error
	cluster  uint64
	conns    map[string]*grpc.ClientConn
	routes   *routeCache
	stores   map[uint64]storeTarget
	storeSeq uint64
	sched    native.SchedulerClient
}

// New 校验 Config 支持矩阵（未消费字段非零/非空即返回具名 unsupported 配置错误），
// 以 Endpoints 为 Scheduler 引导地址在 5 秒有界发现内经 GetMembers 绑定非零
// cluster_id 并建立路由缓存；发现失败关闭全部连接并返回错误，不返回半构造的
// 客户端。
func New(cfg Config) (*Client, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	logger, err := newLogger(cfg)
	if err != nil {
		return nil, err
	}
	closeCtx, cancel := context.WithCancel(context.Background())
	c := &Client{
		cfg:         cfg,
		log:         logger,
		endpoints:   append([]string(nil), cfg.Endpoints...),
		ctx:         closeCtx,
		cancel:      cancel,
		conns:       make(map[string]*grpc.ClientConn),
		routes:      newRouteCache(),
		stores:      make(map[uint64]storeTarget),
		Cluster:     unavailableCluster{},
		Lease:       unavailableLease{},
		Watcher:     unavailableWatcher{},
		Maintenance: unavailableMaintenance{},
	}
	c.KV = &kv{c: c}
	if err := c.discover(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// Close 幂等释放 Scheduler 与 Store 的全部连接，并取消后台与在途等待；重复调用
// 不产生额外副作用。关闭后 Ctx 结束，在途与后续调用都被取消。
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	cancel := c.cancel
	conns := make([]*grpc.ClientConn, 0, len(c.conns))
	for _, conn := range c.conns {
		conns = append(conns, conn)
	}
	c.conns = nil
	c.mu.Unlock()
	cancel()
	var err error
	for _, conn := range conns {
		if closeErr := conn.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
	return err
}

// Ctx 返回客户端生命周期上下文：Close 后结束。
func (c *Client) Ctx() context.Context {
	return c.ctx
}

// Endpoints 返回 Scheduler 引导地址的副本，修改返回值不影响客户端。
func (c *Client) Endpoints() []string {
	return append([]string(nil), c.endpoints...)
}

// unavailablePanic 返回未实现入口的 panic 值：调用以确定的方式失败，而不是让
// nil 接口、成功空结果或关闭的 channel 冒充结果。
func unavailablePanic(op string) string {
	return "clientv3: " + op + " is unavailable: KubeMeta client does not implement this call"
}
