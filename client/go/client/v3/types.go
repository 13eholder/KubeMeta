package clientv3

import (
	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	mvccpb "github.com/13eholder/KubeMeta/client/api/v3/mvccpb"
)

// GetResponse 是 Get 的结果，字段沿用兼容 RangeResponse。
type GetResponse pb.RangeResponse

// TxnResponse 是 Txn.Commit 的结果，字段沿用兼容 TxnResponse。
type TxnResponse pb.TxnResponse

// CompactResponse 是 Compact 的结果，字段沿用兼容 CompactionResponse。
type CompactResponse pb.CompactionResponse

// StatusResponse 是 Status 的结果，字段沿用兼容 StatusResponse。
type StatusResponse pb.StatusResponse

// Member 是集群成员，字段沿用兼容 Member。
type Member pb.Member

// MemberAddResponse 是 MemberAdd/MemberAddAsLearner 的结果。
type MemberAddResponse pb.MemberAddResponse

// MemberRemoveResponse 是 MemberRemove 的结果。
type MemberRemoveResponse pb.MemberRemoveResponse

// MemberListResponse 是 MemberList 的结果。
type MemberListResponse pb.MemberListResponse

// MemberPromoteResponse 是 MemberPromote 的结果。
type MemberPromoteResponse pb.MemberPromoteResponse

// LeaseID 是租约 ID。
type LeaseID int64

// NoLease 表示未绑定租约。
const NoLease LeaseID = 0

// LeaseGrantResponse 是 Grant 的结果：嵌入响应头，ID 是租约 ID。
type LeaseGrantResponse struct {
	*pb.ResponseHeader
	ID    LeaseID
	TTL   int64
	Error string
}

// Event 是 watch 事件，字段沿用兼容 mvccpb.Event。
type Event mvccpb.Event

// 事件类型常量。
const (
	EventTypePut    = mvccpb.PUT
	EventTypeDelete = mvccpb.DELETE
)

// WatchChan 是 watch 响应的只接收 channel。
type WatchChan <-chan WatchResponse

// WatchResponse 是 watch 响应：Header 是值，Events 是事件指针切片。
//
// closeErr 与 cancelReason 由包内转换填写，用于 Err 判定。
type WatchResponse struct {
	Header          pb.ResponseHeader
	Events          []*Event
	CompactRevision int64
	Canceled        bool
	Created         bool

	closeErr     error
	cancelReason string
}
