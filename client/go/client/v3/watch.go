package clientv3

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// IsCreate 判断事件是否表示 key 新建：PUT 事件且 Kv 的 CreateRevision 与
// ModRevision 相等。合法事件必须携带 Kv；本方法只解释这类输入。
func (e *Event) IsCreate() bool {
	return e.Type == EventTypePut && e.Kv.CreateRevision == e.Kv.ModRevision
}

// IsModify 判断事件是否表示在已存在 key 上写入新值：PUT 事件且 CreateRevision 与
// ModRevision 不相等。
func (e *Event) IsModify() bool {
	return e.Type == EventTypePut && e.Kv.CreateRevision != e.Kv.ModRevision
}

// Err 返回 WatchResponse 携带的错误，按固定优先级判定：closeErr 非 nil 时经
// rpctypes.Error 归一；否则 CompactRevision 非 0 返回 ErrCompacted；否则 Canceled
// 时带 cancelReason 转为 FailedPrecondition 错误，无 reason 返回 ErrFutureRev；
// 其余为 nil。
func (wr *WatchResponse) Err() error {
	switch {
	case wr.closeErr != nil:
		return rpctypes.Error(wr.closeErr)
	case wr.CompactRevision != 0:
		return rpctypes.ErrCompacted
	case wr.Canceled:
		if len(wr.cancelReason) != 0 {
			return rpctypes.Error(status.Error(codes.FailedPrecondition, wr.cancelReason))
		}
		return rpctypes.ErrFutureRev
	}
	return nil
}

// IsProgressNotify 判断是否进度通知：没有 Events、未 Canceled、未 Created、无
// CompactRevision 且 Header.Revision 非 0。
func (wr *WatchResponse) IsProgressNotify() bool {
	return len(wr.Events) == 0 && !wr.Canceled && !wr.Created && wr.CompactRevision == 0 && wr.Header.Revision != 0
}
