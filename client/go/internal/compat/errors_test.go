package compat

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

func nativeInvalidArgument(field, reason string) *native.Error {
	return &native.Error{
		Message: fmt.Sprintf("invalid %s: %s", field, reason),
		Kind: &native.Error_InvalidRequest{InvalidRequest: &native.InvalidRequest{
			Cause: &native.InvalidRequest_Argument{Argument: &native.InvalidArgument{Field: field, Reason: reason}},
		}},
	}
}

func nativeClusterMismatch(expected, actual uint64) *native.Error {
	return &native.Error{
		Message: fmt.Sprintf("cluster id mismatch: expected %d, actual %d", expected, actual),
		Kind: &native.Error_InvalidRequest{InvalidRequest: &native.InvalidRequest{
			Cause: &native.InvalidRequest_ClusterIdMismatch{ClusterIdMismatch: &native.ClusterIdMismatch{
				ExpectedClusterId: expected,
				ActualClusterId:   actual,
			}},
		}},
	}
}

func nativeInvalidWithoutCause() *native.Error {
	return &native.Error{
		Message: "invalid request",
		Kind:    &native.Error_InvalidRequest{InvalidRequest: &native.InvalidRequest{}},
	}
}

func nativeRegionNotFound(region uint64) *native.Error {
	return &native.Error{
		Message: fmt.Sprintf("region %d is not registered", region),
		Kind:    &native.Error_RegionNotFound{RegionNotFound: &native.RegionNotFound{RegionId: region}},
	}
}

func nativeUnrepresentableRange(message string) *native.Error {
	return &native.Error{
		Message: message,
		Kind: &native.Error_UnrepresentableRange{
			UnrepresentableRange: &native.UnrepresentableRange{},
		},
	}
}

func nativeRegionMismatch(requested, actual uint64) *native.Error {
	return &native.Error{
		Message: fmt.Sprintf("region mismatch: requested %d, actual %d", requested, actual),
		Kind: &native.Error_RegionMismatch{RegionMismatch: &native.RegionMismatch{
			RequestedRegionId: requested,
			ActualRegionId:    actual,
		}},
	}
}

func nativeEpochMismatch() *native.Error {
	return &native.Error{
		Message: "region epoch mismatch",
		Kind: &native.Error_EpochMismatch{EpochMismatch: &native.EpochMismatch{
			RegionId:       1,
			RequestedEpoch: &native.RegionEpoch{Version: 2, ConfVer: 1},
			CurrentEpoch:   &native.RegionEpoch{Version: 1, ConfVer: 1},
		}},
	}
}

func nativeKeyOutOfRegion() *native.Error {
	return &native.Error{
		Message: "key is out of the region range",
		Kind:    &native.Error_KeyOutOfRegion{KeyOutOfRegion: &native.KeyOutOfRegion{RegionId: 1}},
	}
}

func nativeNotAdmitted(reason string) *native.Error {
	return &native.Error{
		Message: reason,
		Kind:    &native.Error_NotAdmitted{NotAdmitted: &native.NotAdmitted{Reason: reason}},
	}
}

func nativeReadUnavailable(reason string) *native.Error {
	return &native.Error{
		Message: reason,
		Kind:    &native.Error_ReadUnavailable{ReadUnavailable: &native.ReadUnavailable{Reason: reason}},
	}
}

func nativeFutureRevision(requested, current int64) *native.Error {
	return &native.Error{
		Message: fmt.Sprintf("requested revision %d is a future revision (current %d)", requested, current),
		Kind: &native.Error_FutureRevision{FutureRevision: &native.FutureRevision{
			RequestedRevision: requested,
			CurrentRevision:   current,
		}},
	}
}

func nativeOutcomeUnknown(cause native.OutcomeUnknown_Cause, reason string) *native.Error {
	return &native.Error{
		Message: reason,
		Kind:    &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{Cause: cause, Reason: reason}},
	}
}

func nativeAlreadyBootstrapped() *native.Error {
	return &native.Error{
		Message: "store already bootstrapped",
		Kind: &native.Error_AlreadyBootstrapped{AlreadyBootstrapped: &native.AlreadyBootstrapped{
			StoreId:  1,
			RegionId: 1,
			PeerId:   1,
		}},
	}
}

func nativeNotLeader(leaderStore, leaderPeer uint64) *native.Error {
	notLeader := &native.NotLeader{}
	if leaderStore != 0 {
		notLeader.LeaderStoreId = &leaderStore
	}
	if leaderPeer != 0 {
		notLeader.LeaderPeerId = &leaderPeer
	}
	return &native.Error{
		Message: "not the region leader",
		Kind:    &native.Error_NotLeader{NotLeader: notLeader},
	}
}

func TestErrorDecisionClassify(t *testing.T) {
	cases := []struct {
		name               string
		err                *native.Error
		readRetry          RetryAction
		readEffect         EffectState
		writeRetry         RetryAction
		writeEffect        EffectState
		readClassifyError  bool
		writeClassifyError bool
	}{
		{"argument", nativeInvalidArgument("limit", "range limit must not be negative"), RetryNone, EffectReadOnly, RetryNone, EffectNotApplied, false, false},
		{"empty key argument", nativeInvalidArgument("key", "cas key must not be empty"), RetryNone, EffectReadOnly, RetryNone, EffectNotApplied, false, false},
		{"cluster mismatch", nativeClusterMismatch(1, 2), RetryNone, EffectReadOnly, RetryNone, EffectNotApplied, false, false},
		{"invalid request without cause", nativeInvalidWithoutCause(), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, true, true},
		{"region not found", nativeRegionNotFound(9), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
		{"region mismatch", nativeRegionMismatch(1, 2), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
		{"epoch mismatch", nativeEpochMismatch(), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
		{"key out of region", nativeKeyOutOfRegion(), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
		{"not admitted", nativeNotAdmitted("append rejected"), RetryTemporary, EffectReadOnly, RetryTemporary, EffectNotApplied, false, false},
		{"read unavailable", nativeReadUnavailable("barrier wait timed out"), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, false, true},
		{"future revision", nativeFutureRevision(5, 4), RetryNone, EffectReadOnly, RetryNone, EffectNotApplied, false, false},
		{"unrepresentable range", nativeUnrepresentableRange("range diagnostic"), RetryNone, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"not leader with store hint", nativeNotLeader(7, 3), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
		{"not leader without a store hint", nativeNotLeader(0, 5), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
		{"outcome timeout", nativeOutcomeUnknown(native.OutcomeUnknown_TIMEOUT, "deadline elapsed"), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"outcome reply lost", nativeOutcomeUnknown(native.OutcomeUnknown_REPLY_LOST, "reply dropped"), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"outcome forward to leader", nativeOutcomeUnknown(native.OutcomeUnknown_FORWARD_TO_LEADER, "leader changed"), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"outcome unspecified cause", nativeOutcomeUnknown(native.OutcomeUnknown_UNSPECIFIED, ""), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"outcome unknown cause value", nativeOutcomeUnknown(native.OutcomeUnknown_Cause(99), "future cause"), RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"already bootstrapped", nativeAlreadyBootstrapped(), RetryNone, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"unknown variant", &native.Error{Message: "opaque"}, RetryTemporary, EffectReadOnly, RetryNone, EffectUnknown, true, true},
		{
			"message text does not define the category",
			&native.Error{
				Message: rpctypes.ErrClusterIDMismatch.Error(),
				Kind:    &native.Error_RegionNotFound{RegionNotFound: &native.RegionNotFound{RegionId: 9}},
			},
			RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, op := range []Operation{OperationRead, OperationWrite} {
				want := ErrorDecision{Retry: tc.readRetry, Effect: tc.readEffect}
				wantClassifyError := tc.readClassifyError
				if op == OperationWrite {
					want = ErrorDecision{Retry: tc.writeRetry, Effect: tc.writeEffect}
					wantClassifyError = tc.writeClassifyError
				}
				got, err := ClassifyError(op, tc.err)
				if (err != nil) != wantClassifyError {
					t.Fatalf("ClassifyError(%s) error = %v, want classifyError=%v", op, err, wantClassifyError)
				}
				if got != want {
					t.Fatalf("ClassifyError(%s) = %+v, want %+v", op, got, want)
				}
			}
		})
	}

	t.Run("read barrier failure never authorizes a write replay", func(t *testing.T) {
		// 写路径收到 ReadUnavailable 属于不相容响应：不得判未生效或授权重放，
		// 只能保守未知并作为协议失败暴露。
		decision, err := ClassifyError(OperationWrite, nativeReadUnavailable("barrier wait timed out"))
		if err == nil {
			t.Fatal("ClassifyError(Write, ReadUnavailable) error = nil, want classification failure")
		}
		if want := (ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}); decision != want {
			t.Fatalf("decision = %+v, want %+v", decision, want)
		}
	})

	t.Run("nil error cannot be classified", func(t *testing.T) {
		if _, err := ClassifyError(OperationWrite, nil); err == nil {
			t.Fatal("ClassifyError(nil) error = nil, want error")
		}
	})
}

func TestErrorDecisionMap(t *testing.T) {
	t.Run("canonical sentinels are returned directly and compare equal", func(t *testing.T) {
		cases := []struct {
			name string
			err  *native.Error
			want error
		}{
			{"empty key", nativeInvalidArgument("key", "key is not provided"), rpctypes.ErrEmptyKey},
			{"cluster mismatch", nativeClusterMismatch(1, 2), rpctypes.ErrClusterIDMismatch},
			{"future revision", nativeFutureRevision(5, 4), rpctypes.ErrFutureRev},
			{"not leader", nativeNotLeader(7, 3), rpctypes.ErrNotLeader},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mapped := MapError(tc.err)
				if mapped != tc.want {
					t.Fatalf("MapError() = %v (%T), want %v", mapped, mapped, tc.want)
				}
				if normalized := rpctypes.Error(mapped); normalized != tc.want {
					t.Fatalf("rpctypes.Error(MapError()) = %v, want %v", normalized, tc.want)
				}
			})
		}
	})

	t.Run("unmapped kinds use status classes and keep diagnostics", func(t *testing.T) {
		cases := []struct {
			name     string
			err      *native.Error
			code     codes.Code
			contains string
		}{
			{"other argument", nativeInvalidArgument("limit", "range limit must not be negative"), codes.InvalidArgument, "range limit must not be negative"},
			{"unrepresentable range", nativeUnrepresentableRange("range diagnostic"), codes.InvalidArgument, "range diagnostic"},
			{"empty error without variant", &native.Error{}, codes.Unknown, "no diagnostic provided"},
			{"region not found", nativeRegionNotFound(9), codes.Unavailable, "region 9 is not registered"},
			{"region mismatch", nativeRegionMismatch(1, 2), codes.FailedPrecondition, "requested 1, actual 2"},
			{"epoch mismatch", nativeEpochMismatch(), codes.FailedPrecondition, "region epoch mismatch"},
			{"key out of region", nativeKeyOutOfRegion(), codes.FailedPrecondition, "out of the region range"},
			{"not admitted", nativeNotAdmitted("append rejected"), codes.Unavailable, "append rejected"},
			{"read unavailable", nativeReadUnavailable("barrier wait timed out"), codes.Unavailable, "barrier wait timed out"},
			{"outcome timeout", nativeOutcomeUnknown(native.OutcomeUnknown_TIMEOUT, "deadline elapsed"), codes.DeadlineExceeded, "deadline elapsed"},
			{"outcome reply lost", nativeOutcomeUnknown(native.OutcomeUnknown_REPLY_LOST, "reply dropped"), codes.Unknown, "may have taken effect"},
			{"outcome unspecified cause", nativeOutcomeUnknown(native.OutcomeUnknown_UNSPECIFIED, "cause missing"), codes.Unknown, "cause missing"},
			{"outcome forward to leader", nativeOutcomeUnknown(native.OutcomeUnknown_FORWARD_TO_LEADER, "leader changed"), codes.Unknown, "may have taken effect"},
			{"unknown variant", &native.Error{Message: "opaque"}, codes.Unknown, "opaque"},
			{"already bootstrapped", nativeAlreadyBootstrapped(), codes.Unknown, "control-plane"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := MapError(tc.err)
				if err == nil {
					t.Fatal("MapError() = nil, want error")
				}
				if status.Code(err) != tc.code {
					t.Fatalf("MapError() = %v (code %v), want %v", err, status.Code(err), tc.code)
				}
				if !strings.Contains(err.Error(), tc.contains) {
					t.Fatalf("MapError() = %v, want diagnostic containing %q", err, tc.contains)
				}
			})
		}
	})

	t.Run("message text does not select a sentinel", func(t *testing.T) {
		err := MapError(&native.Error{
			Message: rpctypes.ErrClusterIDMismatch.Error(),
			Kind:    &native.Error_RegionNotFound{RegionNotFound: &native.RegionNotFound{RegionId: 9}},
		})
		if err == rpctypes.ErrClusterIDMismatch {
			t.Fatal("MapError() inferred the category from the error text")
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("MapError() = %v (code %v), want Unavailable", err, status.Code(err))
		}
	})

	t.Run("reason text does not select the empty key sentinel", func(t *testing.T) {
		// 空 key 只由结构化定位字段 field=="key" 识别；自由文本不作类别依据。
		mapped := MapError(nativeInvalidArgument("other", "the key argument must not be empty"))
		if mapped == rpctypes.ErrEmptyKey {
			t.Fatal("MapError() inferred the empty-key cause from free text")
		}
		if status.Code(mapped) != codes.InvalidArgument {
			t.Fatalf("MapError() = %v (code %v), want InvalidArgument", mapped, status.Code(mapped))
		}
	})

	t.Run("nil maps to nil", func(t *testing.T) {
		if err := MapError(nil); err != nil {
			t.Fatalf("MapError(nil) = %v, want nil", err)
		}
	})
}
