package rpctypes

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestErrorRecognizesCanonicalFutureRevStatus(t *testing.T) {
	if got := Error(nil); got != nil {
		t.Fatalf("Error(nil) = %v, want nil", got)
	}

	canonical := status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision is a future revision")
	got := Error(canonical)
	if got != ErrFutureRev {
		t.Fatalf("Error(canonical future rev) = %v (%T), want ErrFutureRev", got, got)
	}
	e, ok := got.(EtcdError)
	if !ok {
		t.Fatalf("Error(canonical future rev) type = %T, want EtcdError", got)
	}
	if e.Code() != codes.OutOfRange {
		t.Fatalf("converted code = %v, want %v", e.Code(), codes.OutOfRange)
	}
	if e.Error() != "etcdserver: mvcc: required revision is a future revision" {
		t.Fatalf("converted desc = %q", e.Error())
	}
}

func TestErrorLeavesUnknownErrorsUnchanged(t *testing.T) {
	unknown := status.Error(codes.Internal, "etcdserver: unknown failure")
	if got := Error(unknown); got != unknown {
		t.Fatalf("Error(unknown status) = %v (%T), want original error", got, got)
	}

	plain := errors.New("plain failure")
	if got := Error(plain); got != plain {
		t.Fatalf("Error(plain) = %v, want original error", got)
	}
}

// R2/TASK-004：非 Status 的普通错误也必须按固定识别表归一，不能只认 Status。
func TestErrorNormalizesPlainCanonicalDescriptions(t *testing.T) {
	tests := []struct {
		name string
		desc string
		want EtcdError
	}{
		{"EmptyKey", "etcdserver: key is not provided", ErrEmptyKey},
		{"Compacted", "etcdserver: mvcc: required revision has been compacted", ErrCompacted},
		{"FutureRev", "etcdserver: mvcc: required revision is a future revision", ErrFutureRev},
		{"ClusterIDMismatch", "etcdserver: cluster ID mismatch", ErrClusterIDMismatch},
		{"NoLeader", "etcdserver: no leader", ErrNoLeader},
		{"NotLeader", "etcdserver: not leader", ErrNotLeader},
		{"Stopped", "etcdserver: server stopped", ErrStopped},
		{"Timeout", "etcdserver: request timed out", ErrTimeout},
		{"Canceled", "etcdserver: request canceled", errCanceled},
		{"DeadlineExceeded", "etcdserver: context deadline exceeded", errDeadlineExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plain := errors.New(tc.desc)
			got := Error(plain)
			if got != tc.want {
				t.Fatalf("Error(errors.New(%q)) = %v (%T), want %v", tc.desc, got, got, tc.want)
			}
			e, ok := got.(EtcdError)
			if !ok {
				t.Fatalf("Error(errors.New(%q)) type = %T, want EtcdError", tc.desc, got)
			}
			if e.Code() != tc.want.Code() {
				t.Fatalf("%s: Code() = %v, want %v", tc.name, e.Code(), tc.want.Code())
			}
			if e.Error() != tc.desc {
				t.Fatalf("%s: Error() = %q, want %q", tc.name, e.Error(), tc.desc)
			}
		})
	}
}

func TestErrorLeavesUnknownPlainErrorsUnchanged(t *testing.T) {
	// 近似但非固定的描述不得被表命中，必须原样返回同一实例。
	nearMiss := errors.New("etcdserver: mvcc: required revision is a future revision!")
	if got := Error(nearMiss); got != nearMiss {
		t.Fatalf("Error(near miss plain) = %v (%T), want original instance", got, got)
	}

	plain := errors.New("etcdserver: unknown failure")
	if got := Error(plain); got != plain {
		t.Fatalf("Error(unknown plain) = %v (%T), want original instance", got, got)
	}
}

func TestErrorDesc(t *testing.T) {
	s := status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision is a future revision")
	if got := ErrorDesc(s); got != "etcdserver: mvcc: required revision is a future revision" {
		t.Fatalf("ErrorDesc(status) = %q", got)
	}

	plain := errors.New("plain failure")
	if got := ErrorDesc(plain); got != "plain failure" {
		t.Fatalf("ErrorDesc(plain) = %q", got)
	}
}
