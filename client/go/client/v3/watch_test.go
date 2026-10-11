package clientv3

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	mvccpb "github.com/13eholder/KubeMeta/client/api/v3/mvccpb"
	"github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// TestWatchResponseErr 覆盖 Err 的固定优先级与转换：closeErr 最高，其次
// compaction，再次 canceled（带 reason 转为 FailedPrecondition，无 reason 为
// FutureRev），都未命中时为 nil。
func TestWatchResponseErr(t *testing.T) {
	// closeErr 优先于 compaction/canceled，并走 rpctypes.Error 归一。
	closeErrResp := WatchResponse{
		closeErr:        rpctypes.ErrGRPCNoLeader,
		CompactRevision: 5,
		Canceled:        true,
		cancelReason:    "compacted",
	}
	if err := closeErrResp.Err(); err != rpctypes.ErrNoLeader {
		t.Errorf("closeErr 优先级/归一: err = %#v, want ErrNoLeader", err)
	}

	// 未知的普通 closeErr 原样返回同一实例，不被包裹。
	boom := errors.New("boom")
	if err := (&WatchResponse{closeErr: boom}).Err(); err != boom {
		t.Errorf("未知 closeErr: err = %v, want 原样返回", err)
	}

	// compaction 优先于 canceled。
	if err := (&WatchResponse{CompactRevision: 7, Canceled: true, cancelReason: "some reason"}).Err(); err != rpctypes.ErrCompacted {
		t.Errorf("compaction 优先级: err = %#v, want ErrCompacted", err)
	}

	// canceled 带 reason：FailedPrecondition 且保留 reason 文本。
	err := (&WatchResponse{Canceled: true, cancelReason: "some reason"}).Err()
	if err == nil || status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("canceled+reason: err = %#v, want FailedPrecondition", err)
	}
	if got := status.Convert(err).Message(); got != "some reason" {
		t.Errorf("canceled+reason 文本 = %q, want %q", got, "some reason")
	}

	// canceled 无 reason：FutureRev。
	if err := (&WatchResponse{Canceled: true}).Err(); err != rpctypes.ErrFutureRev {
		t.Errorf("canceled 无 reason: err = %#v, want ErrFutureRev", err)
	}

	// 其他健康响应：nil。
	if err := (&WatchResponse{Header: pb.ResponseHeader{Revision: 3}}).Err(); err != nil {
		t.Errorf("健康响应 Err() = %v, want nil", err)
	}
}

// TestWatchResponseIsProgressNotify 覆盖进度通知判定与全部排除项：必须无 Events、
// 未 Canceled、未 Created、无 CompactRevision 且 Header.Revision 非 0。
func TestWatchResponseIsProgressNotify(t *testing.T) {
	if !(&WatchResponse{Header: pb.ResponseHeader{Revision: 7}}).IsProgressNotify() {
		t.Error("空 events + Header.Revision 非 0 必须是进度通知")
	}

	cases := []struct {
		name string
		resp WatchResponse
	}{
		{"Header.Revision 为 0", WatchResponse{}},
		{"有 events", WatchResponse{Header: pb.ResponseHeader{Revision: 7}, Events: []*Event{{Type: EventTypePut, Kv: &mvccpb.KeyValue{}}}}},
		{"Canceled", WatchResponse{Header: pb.ResponseHeader{Revision: 7}, Canceled: true}},
		{"Created", WatchResponse{Header: pb.ResponseHeader{Revision: 7}, Created: true}},
		{"CompactRevision 非 0", WatchResponse{Header: pb.ResponseHeader{Revision: 7}, CompactRevision: 4}},
	}
	for _, tc := range cases {
		if tc.resp.IsProgressNotify() {
			t.Errorf("%s: IsProgressNotify() = true, want false", tc.name)
		}
	}
}

// TestEventIsCreate 覆盖新建判定：PUT 且 CreateRevision==ModRevision 才是创建；
// 已有 key 的 PUT 更新与 DELETE 都不是。
func TestEventIsCreate(t *testing.T) {
	cases := []struct {
		name string
		ev   Event
		want bool
	}{
		{"PUT 且 CreateRevision==ModRevision", Event{Type: EventTypePut, Kv: &mvccpb.KeyValue{CreateRevision: 2, ModRevision: 2}}, true},
		{"PUT 且 CreateRevision!=ModRevision", Event{Type: EventTypePut, Kv: &mvccpb.KeyValue{CreateRevision: 2, ModRevision: 3}}, false},
		{"DELETE", Event{Type: EventTypeDelete, Kv: &mvccpb.KeyValue{CreateRevision: 2, ModRevision: 2}}, false},
	}
	for _, tc := range cases {
		if got := tc.ev.IsCreate(); got != tc.want {
			t.Errorf("%s: IsCreate() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestEventIsModify 覆盖修改判定：PUT 且 CreateRevision!=ModRevision 才是修改；
// 新建 PUT 与 DELETE 都不是。
func TestEventIsModify(t *testing.T) {
	cases := []struct {
		name string
		ev   Event
		want bool
	}{
		{"PUT 且 CreateRevision!=ModRevision", Event{Type: EventTypePut, Kv: &mvccpb.KeyValue{CreateRevision: 2, ModRevision: 3}}, true},
		{"PUT 且 CreateRevision==ModRevision", Event{Type: EventTypePut, Kv: &mvccpb.KeyValue{CreateRevision: 2, ModRevision: 2}}, false},
		{"DELETE", Event{Type: EventTypeDelete, Kv: &mvccpb.KeyValue{CreateRevision: 2, ModRevision: 3}}, false},
	}
	for _, tc := range cases {
		if got := tc.ev.IsModify(); got != tc.want {
			t.Errorf("%s: IsModify() = %v, want %v", tc.name, got, tc.want)
		}
	}
}
