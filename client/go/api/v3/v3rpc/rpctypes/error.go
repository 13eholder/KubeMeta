// Package rpctypes 提供 KubeMeta 兼容边界必要的 etcd 风格错误面。
//
// 只包含手册 §7 固定的九组 (gRPC 类别, 描述)：七个客户端 sentinel（Err*）与对应
// ErrGRPC* 基础值，以及取消/截止两项仅有 ErrGRPC 基础值的条目。不复制上游
// auth/version 等完整错误枚举；这些固定描述只服务兼容纯方法，不得用于判定原生
// （kubemeta.v1）错误类别。
package rpctypes

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MetadataRequireLeaderKey is the "hasleader" key in the context metadata.
const MetadataRequireLeaderKey = "hasleader"

// MetadataHasLeader is the value for MetadataRequireLeaderKey when the leader is required.
const MetadataHasLeader = "true"

// EtcdError 是可比较的 etcd 兼容错误值，保留 gRPC 类别与固定描述；
// 对应 sentinel 之间可用 == 直接比较。
type EtcdError struct {
	code codes.Code
	desc string
}

// Code returns the gRPC status code.
func (e EtcdError) Code() codes.Code { return e.code }

// Error implements the error interface.
func (e EtcdError) Error() string { return e.desc }

// 固定 sentinel：类别与描述来自手册 §7，不按命名规律外推新增别名。
var (
	ErrEmptyKey          = EtcdError{code: codes.InvalidArgument, desc: "etcdserver: key is not provided"}
	ErrCompacted         = EtcdError{code: codes.OutOfRange, desc: "etcdserver: mvcc: required revision has been compacted"}
	ErrFutureRev         = EtcdError{code: codes.OutOfRange, desc: "etcdserver: mvcc: required revision is a future revision"}
	ErrClusterIDMismatch = EtcdError{code: codes.FailedPrecondition, desc: "etcdserver: cluster ID mismatch"}
	ErrNoLeader          = EtcdError{code: codes.Unavailable, desc: "etcdserver: no leader"}
	ErrNotLeader         = EtcdError{code: codes.FailedPrecondition, desc: "etcdserver: not leader"}
	ErrStopped           = EtcdError{code: codes.Unavailable, desc: "etcdserver: server stopped"}

	// 取消/截止仅有 ErrGRPC 基础值，没有 ErrCanceled/ErrDeadlineExceeded 客户端别名。
	errCanceled         = EtcdError{code: codes.Canceled, desc: "etcdserver: request canceled"}
	errDeadlineExceeded = EtcdError{code: codes.DeadlineExceeded, desc: "etcdserver: context deadline exceeded"}
)

// ErrGRPC* 是固定表中的标准 gRPC Status 基础值。
var (
	ErrGRPCEmptyKey          = status.Error(ErrEmptyKey.code, ErrEmptyKey.desc)
	ErrGRPCCompacted         = status.Error(ErrCompacted.code, ErrCompacted.desc)
	ErrGRPCFutureRev         = status.Error(ErrFutureRev.code, ErrFutureRev.desc)
	ErrGRPCClusterIDMismatch = status.Error(ErrClusterIDMismatch.code, ErrClusterIDMismatch.desc)
	ErrGRPCNoLeader          = status.Error(ErrNoLeader.code, ErrNoLeader.desc)
	ErrGRPCNotLeader         = status.Error(ErrNotLeader.code, ErrNotLeader.desc)
	ErrGRPCStopped           = status.Error(ErrStopped.code, ErrStopped.desc)
	ErrGRPCCanceled          = status.Error(errCanceled.code, errCanceled.desc)
	ErrGRPCDeadlineExceeded  = status.Error(errDeadlineExceeded.code, errDeadlineExceeded.desc)
)

// errStringToError 是 Error 的固定识别表：九组 canonical 描述 → EtcdError。
var errStringToError = map[string]EtcdError{
	ErrEmptyKey.desc:          ErrEmptyKey,
	ErrCompacted.desc:         ErrCompacted,
	ErrFutureRev.desc:         ErrFutureRev,
	ErrClusterIDMismatch.desc: ErrClusterIDMismatch,
	ErrNoLeader.desc:          ErrNoLeader,
	ErrNotLeader.desc:         ErrNotLeader,
	ErrStopped.desc:           ErrStopped,
	errCanceled.desc:          errCanceled,
	errDeadlineExceeded.desc:  errDeadlineExceeded,
}

// Error 把描述已固定的错误归一为对应 EtcdError：可解析的标准 gRPC Status 取
// message，非 Status 的普通错误取 Error() 文本，统一按 errStringToError 识别；
// nil 保持 nil，未匹配的错误原样返回（同一实例，不包裹）。
func Error(err error) error {
	if err == nil {
		return nil
	}
	if e, ok := err.(EtcdError); ok {
		return e
	}
	desc := err.Error()
	if s, ok := status.FromError(err); ok {
		desc = s.Message()
	}
	if e, ok := errStringToError[desc]; ok {
		return e
	}
	return err
}

// ErrorDesc 返回错误的描述：可解析的标准 gRPC Status 取 message，否则 err.Error()。
func ErrorDesc(err error) string {
	if err == nil {
		return ""
	}
	if s, ok := status.FromError(err); ok {
		return s.Message()
	}
	return err.Error()
}
