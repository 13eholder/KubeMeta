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

func nativeRouteMismatch() *native.Error {
	return &native.Error{
		Message: "route mismatch",
		Kind:    &native.Error_RouteMismatch{RouteMismatch: &native.RouteMismatch{}},
	}
}

func nativeNotAdmitted(reason string) *native.Error {
	return &native.Error{
		Message: reason,
		Kind:    &native.Error_NotAdmitted{NotAdmitted: &native.NotAdmitted{}},
	}
}

func nativeReadUnavailable(reason string) *native.Error {
	return &native.Error{
		Message: reason,
		Kind:    &native.Error_ReadUnavailable{ReadUnavailable: &native.ReadUnavailable{}},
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
		Kind:    &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{Cause: cause}},
	}
}

func nativeAlreadyBootstrapped() *native.Error {
	return &native.Error{
		Message: "store already bootstrapped",
		Kind: &native.Error_AlreadyBootstrapped{AlreadyBootstrapped: &native.AlreadyBootstrapped{
			RegionId: 1,
		}},
	}
}

func nativeAddressOccupied() *native.Error {
	return &native.Error{
		Message: "store address already occupied",
		Kind: &native.Error_AddressOccupied{AddressOccupied: &native.AddressOccupied{
			Address:      "127.0.0.1:20160",
			OwnerStoreId: 2,
		}},
	}
}

func nativeStoreNotFound(store uint64) *native.Error {
	return &native.Error{
		Message: fmt.Sprintf("store %d is not registered", store),
		Kind:    &native.Error_StoreNotFound{StoreNotFound: &native.StoreNotFound{StoreId: store}},
	}
}

func nativeIdExhausted() *native.Error {
	return &native.Error{
		Message: "cluster id allocator exhausted",
		Kind:    &native.Error_IdExhausted{IdExhausted: &native.IdExhausted{}},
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
		{"route mismatch", nativeRouteMismatch(), RetryRefreshMetadata, EffectReadOnly, RetryRefreshMetadata, EffectNotApplied, false, false},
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
		{"address occupied", nativeAddressOccupied(), RetryNone, EffectReadOnly, RetryNone, EffectUnknown, false, false},
		{"store not found", nativeStoreNotFound(4), RetryNone, EffectReadOnly, RetryNone, EffectUnknown, true, true},
		{"id exhausted", nativeIdExhausted(), RetryNone, EffectReadOnly, RetryNone, EffectUnknown, true, true},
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
			{"server timeout", nativeOutcomeUnknown(native.OutcomeUnknown_TIMEOUT, "deadline elapsed"), rpctypes.ErrTimeout},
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
			{"key argument", nativeInvalidArgument("key", "unsupported key"), codes.InvalidArgument, "unsupported key"},
			{"unrepresentable range", nativeUnrepresentableRange("range diagnostic"), codes.InvalidArgument, "range diagnostic"},
			{"empty error without variant", &native.Error{}, codes.Unknown, "no diagnostic provided"},
			{"region not found", nativeRegionNotFound(9), codes.Unavailable, "region 9 is not registered"},
			{"route mismatch", nativeRouteMismatch(), codes.FailedPrecondition, "route mismatch"},
			{"not admitted", nativeNotAdmitted("append rejected"), codes.Unavailable, "append rejected"},
			{"read unavailable", nativeReadUnavailable("barrier wait timed out"), codes.Unavailable, "barrier wait timed out"},
			{"outcome reply lost", nativeOutcomeUnknown(native.OutcomeUnknown_REPLY_LOST, "reply dropped"), codes.Unavailable, "may have taken effect"},
			{"outcome unspecified cause", nativeOutcomeUnknown(native.OutcomeUnknown_UNSPECIFIED, "cause missing"), codes.Unavailable, "cause missing"},
			{"outcome unknown cause value", nativeOutcomeUnknown(native.OutcomeUnknown_Cause(99), "future cause"), codes.Unavailable, "future cause"},
			{"outcome forward to leader", nativeOutcomeUnknown(native.OutcomeUnknown_FORWARD_TO_LEADER, "leader changed"), codes.Unavailable, "may have taken effect"},
			{"unknown variant", &native.Error{Message: "opaque"}, codes.Unknown, "opaque"},
			{"already bootstrapped", nativeAlreadyBootstrapped(), codes.Unknown, "control-plane"},
			{"address occupied", nativeAddressOccupied(), codes.Unknown, "control-plane"},
			{"store not found", nativeStoreNotFound(4), codes.Unknown, "control-plane"},
			{"id exhausted", nativeIdExhausted(), codes.Unknown, "control-plane"},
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

func TestLeaderStoreHint(t *testing.T) {
	storeTwo := uint64(2)
	peerFive := uint64(5)
	cases := []struct {
		name      string
		err       *native.Error
		wantStore uint64
		wantOK    bool
	}{
		{"nil error", nil, 0, false},
		{"unrelated error", nativeRegionNotFound(1), 0, false},
		{"not leader with store hint", nativeNotLeader(7, 3), 7, true},
		{"not leader without store hint", nativeNotLeader(0, 3), 0, false},
		{"not leader nil payload", &native.Error{Kind: &native.Error_NotLeader{}}, 0, false},
		{
			"outcome unknown with store hint",
			&native.Error{Kind: &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{
				Cause:         native.OutcomeUnknown_FORWARD_TO_LEADER,
				LeaderStoreId: &storeTwo,
				LeaderPeerId:  &peerFive,
			}}},
			2,
			true,
		},
		{
			"outcome unknown without store hint",
			&native.Error{Kind: &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{
				Cause:        native.OutcomeUnknown_FORWARD_TO_LEADER,
				LeaderPeerId: &peerFive,
			}}},
			0,
			false,
		},
		{"outcome unknown nil payload", &native.Error{Kind: &native.Error_OutcomeUnknown{}}, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotStore, gotOK := LeaderStoreHint(tc.err)
			if gotStore != tc.wantStore || gotOK != tc.wantOK {
				t.Fatalf("LeaderStoreHint() = (%d, %v), want (%d, %v)", gotStore, gotOK, tc.wantStore, tc.wantOK)
			}
		})
	}
}
