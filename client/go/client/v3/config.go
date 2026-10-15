package clientv3

import (
	"context"
	"crypto/tls"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// Config 是客户端配置声明，字段类型与 JSON tag 与 etcd v3.6.5 保持一致，供
// 调用者继续写 Config literal。
//
// 支持矩阵：New 消费 Endpoints、DialTimeout、Context、MaxUnaryRetries、
// BackoffWaitBetween、Logger、LogConfig；其余字段非零/非空时 New 返回具名
// unsupported 配置错误，不静默忽略（见 New 与 validateConfig）。
type Config struct {
	// Endpoints 是服务端地址列表。
	Endpoints []string `json:"endpoints"`

	// AutoSyncInterval 是与服务端同步端点列表的间隔。
	AutoSyncInterval time.Duration `json:"auto-sync-interval"`

	// DialTimeout 是建立连接的超时。
	DialTimeout time.Duration `json:"dial-timeout"`

	// DialKeepAliveTime 是 keepalive ping 的间隔。
	DialKeepAliveTime time.Duration `json:"dial-keep-alive-time"`

	// DialKeepAliveTimeout 是 keepalive ping 等待响应的超时，超时后连接关闭。
	DialKeepAliveTimeout time.Duration `json:"dial-keep-alive-timeout"`

	// MaxCallSendMsgSize 是客户端请求消息的发送上限（字节）。
	MaxCallSendMsgSize int

	// MaxCallRecvMsgSize 是客户端响应消息的接收上限（字节）。
	MaxCallRecvMsgSize int

	// TLS 是客户端安全凭证配置。
	TLS *tls.Config

	// Username 是认证用户名。
	Username string `json:"username"`

	// Password 是认证密码。
	Password string `json:"password"`

	// RejectOldCluster 为真时拒绝连接旧集群。
	RejectOldCluster bool `json:"reject-old-cluster"`

	// DialOptions 是 gRPC 拨号选项。
	DialOptions []grpc.DialOption

	// Context 是客户端默认上下文，用于取消拨号等没有显式上下文的操作。
	Context context.Context

	// Logger 是客户端日志器。
	Logger *zap.Logger

	// LogConfig 是客户端日志配置。
	LogConfig *zap.Config

	// PermitWithoutStream 为真时允许在没有活跃流时发送 keepalive ping。
	PermitWithoutStream bool `json:"permit-without-stream"`

	// MaxUnaryRetries 是一元 RPC 的最大重试次数。
	MaxUnaryRetries uint `json:"max-unary-retries"`

	// BackoffWaitBetween 是重试之间的等待时间。
	BackoffWaitBetween time.Duration `json:"backoff-wait-between"`

	// BackoffJitterFraction 是退避等待的抖动比例。
	BackoffJitterFraction float64 `json:"backoff-jitter-fraction"`
}
