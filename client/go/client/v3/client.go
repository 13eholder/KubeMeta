// Package clientv3 提供 KubeMeta 兼容调用面的必要声明：Config、Client 与
// KV/Txn/Watcher/Lease/Maintenance/Cluster 接口、结果类型，以及 Op/Cmp 与
// compact 选项的类型。
//
// 本包没有连接、自动路由与重试 runtime：Client.New 以及所有依赖远端执行的
// 方法都是明确不可用入口，调用即 panic，不返回部分构造的客户端、成功空值或
// 关闭的 channel。其余声明（类型、接口、选项表示）的正确性不表示对应能力
// 已经可运行。
package clientv3

import (
	"context"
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
}

// New 是明确不可用入口：本包没有拨号、端点同步、认证与连接生命周期 runtime，
// 无法返回成功构造的客户端。调用即 panic，而不是返回部分初始化的实例。
func New(cfg Config) (*Client, error) {
	panic(unavailablePanic("New"))
}

// Close 是明确不可用入口：不存在成功构造的客户端，没有可关闭的连接或后台资源。
func (c *Client) Close() error {
	panic(unavailablePanic("Client.Close"))
}

// Ctx 是明确不可用入口：客户端上下文随连接生命周期建立。
func (c *Client) Ctx() context.Context {
	panic(unavailablePanic("Client.Ctx"))
}

// Endpoints 是明确不可用入口：当前端点列表来自已建立的连接。
func (c *Client) Endpoints() []string {
	panic(unavailablePanic("Client.Endpoints"))
}

// unavailablePanic 返回不可用入口的 panic 值：调用在客户端 runtime 缺失时
// 以确定的方式失败，而不是让 nil 接口、成功空结果或关闭的 channel 冒充结果。
func unavailablePanic(op string) string {
	return "clientv3: " + op + " is unavailable: KubeMeta client runtime is not implemented"
}
