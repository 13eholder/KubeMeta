package compat

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemetapb"
	etcdpb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// normalizeTestHeader/Region 是测试显式给出的绑定身份，不是库默认值。
func normalizeTestHeader() *native.RequestHeader {
	return &native.RequestHeader{ClusterId: 1}
}

func normalizeTestRegion() *native.RegionContext {
	return &native.RegionContext{RegionId: 1, Epoch: &native.RegionEpoch{Version: 1, ConfVer: 1}}
}

func TestNormalizeRange(t *testing.T) {
	header := normalizeTestHeader()
	region := normalizeTestRegion()

	t.Run("point read keeps flags", func(t *testing.T) {
		req := &etcdpb.RangeRequest{Key: []byte("/registry/pods/default/a"), Revision: 4, Limit: 1, KeysOnly: true}
		out, err := NormalizeRange(req, header, region)
		if err != nil {
			t.Fatalf("NormalizeRange() error = %v", err)
		}
		if out.Header != header || out.Context != region {
			t.Fatalf("NormalizeRange() did not carry the given header/context")
		}
		point, ok := out.Range.GetKind().(*native.KeyRange_PointKey)
		if !ok {
			t.Fatalf("range kind = %T, want point key", out.Range.GetKind())
		}
		if string(point.PointKey) != "/registry/pods/default/a" {
			t.Fatalf("point key = %q", point.PointKey)
		}
		if out.Revision != 4 || out.Limit != 1 || !out.KeysOnly || out.CountOnly {
			t.Fatalf("point read options = rev %d limit %d keys_only %v count_only %v",
				out.Revision, out.Limit, out.KeysOnly, out.CountOnly)
		}
	})

	t.Run("bounded interval", func(t *testing.T) {
		req := &etcdpb.RangeRequest{
			Key:       []byte("/registry/pods/"),
			RangeEnd:  []byte("/registry/pods0"),
			Limit:     1,
			KeysOnly:  true,
			CountOnly: true,
		}
		out, err := NormalizeRange(req, header, region)
		if err != nil {
			t.Fatalf("NormalizeRange() error = %v", err)
		}
		interval, ok := out.Range.GetKind().(*native.KeyRange_Interval)
		if !ok {
			t.Fatalf("range kind = %T, want interval", out.Range.GetKind())
		}
		if interval.Interval == nil {
			t.Fatal("interval message is missing")
		}
		if string(interval.Interval.StartKey) != "/registry/pods/" {
			t.Fatalf("interval start = %q", interval.Interval.StartKey)
		}
		if interval.Interval.EndKey == nil || string(interval.Interval.EndKey) != "/registry/pods0" {
			t.Fatalf("interval end = %v, want present /registry/pods0", interval.Interval.EndKey)
		}
		if out.Limit != 1 || !out.KeysOnly || !out.CountOnly {
			t.Fatalf("interval options = limit %d keys_only %v count_only %v", out.Limit, out.KeysOnly, out.CountOnly)
		}
	})

	rejects := []struct {
		name string
		req  *etcdpb.RangeRequest
		want error // 非 nil 时要求是 canonical sentinel
	}{
		{"empty key", &etcdpb.RangeRequest{}, rpctypes.ErrEmptyKey},
		{"unbounded sentinel", &etcdpb.RangeRequest{Key: []byte{0xff, 0xff}, RangeEnd: []byte{0}}, nil},
		{"unordered bounds", &etcdpb.RangeRequest{Key: []byte("b"), RangeEnd: []byte("a")}, nil},
		{"equal bounds", &etcdpb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("a")}, nil},
		{"negative limit", &etcdpb.RangeRequest{Key: []byte("a"), Limit: -1}, nil},
		{"negative revision", &etcdpb.RangeRequest{Key: []byte("a"), Revision: -1}, nil},
		{"ascending sort", &etcdpb.RangeRequest{Key: []byte("a"), SortOrder: etcdpb.RangeRequest_ASCEND}, nil},
		{"sort by version", &etcdpb.RangeRequest{Key: []byte("a"), SortTarget: etcdpb.RangeRequest_VERSION}, nil},
		{"serializable", &etcdpb.RangeRequest{Key: []byte("a"), Serializable: true}, nil},
		{"min mod revision filter", &etcdpb.RangeRequest{Key: []byte("a"), MinModRevision: 1}, nil},
		{"max mod revision filter", &etcdpb.RangeRequest{Key: []byte("a"), MaxModRevision: 1}, nil},
		{"min create revision filter", &etcdpb.RangeRequest{Key: []byte("a"), MinCreateRevision: 1}, nil},
		{"max create revision filter", &etcdpb.RangeRequest{Key: []byte("a"), MaxCreateRevision: 1}, nil},
	}
	for _, tc := range rejects {
		t.Run("reject "+tc.name, func(t *testing.T) {
			out, err := NormalizeRange(tc.req, header, region)
			if err == nil {
				t.Fatalf("NormalizeRange() = %v, want error", out)
			}
			if out != nil {
				t.Fatalf("NormalizeRange() returned a request alongside error %v", err)
			}
			if tc.want != nil {
				if err != tc.want {
					t.Fatalf("error = %v, want %v", err, tc.want)
				}
				return
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("error code = %v, want InvalidArgument (err %v)", status.Code(err), err)
			}
		})
	}

	t.Run("reject nil request", func(t *testing.T) {
		if out, err := NormalizeRange(nil, header, region); err == nil || out != nil {
			t.Fatalf("NormalizeRange(nil) = %v, %v; want error", out, err)
		}
	})
	t.Run("reject nil header", func(t *testing.T) {
		if out, err := NormalizeRange(&etcdpb.RangeRequest{Key: []byte("a")}, nil, region); err == nil || out != nil {
			t.Fatalf("NormalizeRange(nil header) = %v, %v; want error", out, err)
		}
	})
	t.Run("reject nil region context", func(t *testing.T) {
		if out, err := NormalizeRange(&etcdpb.RangeRequest{Key: []byte("a")}, header, nil); err == nil || out != nil {
			t.Fatalf("NormalizeRange(nil region) = %v, %v; want error", out, err)
		}
	})
	t.Run("reject region context without epoch", func(t *testing.T) {
		noEpoch := &native.RegionContext{RegionId: 1}
		if out, err := NormalizeRange(&etcdpb.RangeRequest{Key: []byte("a")}, header, noEpoch); err == nil || out != nil {
			t.Fatalf("NormalizeRange(no epoch) = %v, %v; want error", out, err)
		}
	})
}

func TestNormalizeTxn(t *testing.T) {
	header := normalizeTestHeader()
	region := normalizeTestRegion()
	key := []byte("/registry/pods/default/a")
	otherKey := []byte("/registry/pods/default/b")

	modCompare := func(n int64) *etcdpb.Compare {
		return &etcdpb.Compare{
			Result:      etcdpb.Compare_EQUAL,
			Target:      etcdpb.Compare_MOD,
			Key:         key,
			TargetUnion: &etcdpb.Compare_ModRevision{ModRevision: n},
		}
	}
	versionCompare := func(n int64) *etcdpb.Compare {
		return &etcdpb.Compare{
			Result:      etcdpb.Compare_EQUAL,
			Target:      etcdpb.Compare_VERSION,
			Key:         key,
			TargetUnion: &etcdpb.Compare_Version{Version: n},
		}
	}
	putOp := func(k, value []byte) *etcdpb.RequestOp {
		return &etcdpb.RequestOp{Request: &etcdpb.RequestOp_RequestPut{
			RequestPut: &etcdpb.PutRequest{Key: k, Value: value},
		}}
	}
	putWith := func(edit func(*etcdpb.PutRequest)) *etcdpb.RequestOp {
		put := &etcdpb.PutRequest{Key: key, Value: []byte("v")}
		edit(put)
		return &etcdpb.RequestOp{Request: &etcdpb.RequestOp_RequestPut{RequestPut: put}}
	}
	deleteOp := func(k, end []byte) *etcdpb.RequestOp {
		return &etcdpb.RequestOp{Request: &etcdpb.RequestOp_RequestDeleteRange{
			RequestDeleteRange: &etcdpb.DeleteRangeRequest{Key: k, RangeEnd: end},
		}}
	}
	deleteWith := func(edit func(*etcdpb.DeleteRangeRequest)) *etcdpb.RequestOp {
		del := &etcdpb.DeleteRangeRequest{Key: key}
		edit(del)
		return &etcdpb.RequestOp{Request: &etcdpb.RequestOp_RequestDeleteRange{RequestDeleteRange: del}}
	}
	getOp := func(edit func(*etcdpb.RangeRequest)) *etcdpb.RequestOp {
		read := &etcdpb.RangeRequest{Key: key}
		if edit != nil {
			edit(read)
		}
		return &etcdpb.RequestOp{Request: &etcdpb.RequestOp_RequestRange{RequestRange: read}}
	}
	txnRequest := func(cmp *etcdpb.Compare, success, failure *etcdpb.RequestOp) *etcdpb.TxnRequest {
		req := &etcdpb.TxnRequest{}
		if cmp != nil {
			req.Compare = []*etcdpb.Compare{cmp}
		}
		if success != nil {
			req.Success = []*etcdpb.RequestOp{success}
		}
		if failure != nil {
			req.Failure = []*etcdpb.RequestOp{failure}
		}
		return req
	}

	t.Run("mod0 put nothing create", func(t *testing.T) {
		out, err := NormalizeTxn(txnRequest(modCompare(0), putOp(key, []byte("v1")), nil), header, region)
		if err != nil {
			t.Fatalf("NormalizeTxn() error = %v", err)
		}
		if out.Header != header || out.Context != region || string(out.Key) != string(key) {
			t.Fatalf("NormalizeTxn() identity = header %v context %v key %q", out.Header, out.Context, out.Key)
		}
		condition, ok := out.Condition.GetKind().(*native.CasCondition_ModRevision)
		if !ok {
			t.Fatalf("condition kind = %T, want present mod_revision union", out.Condition.GetKind())
		}
		if condition.ModRevision != 0 {
			t.Fatalf("mod_revision = %d, want 0", condition.ModRevision)
		}
		mutation, ok := out.Mutation.GetKind().(*native.CasMutation_PutValue)
		if !ok || string(mutation.PutValue) != "v1" {
			t.Fatalf("mutation = %#v, want put v1", out.Mutation.GetKind())
		}
		if out.Failure != native.CasFailure_CAS_FAILURE_NOTHING {
			t.Fatalf("failure = %v, want NOTHING", out.Failure)
		}
	})

	t.Run("mod1 put read current", func(t *testing.T) {
		out, err := NormalizeTxn(txnRequest(modCompare(1), putOp(key, []byte("v2")), getOp(nil)), header, region)
		if err != nil {
			t.Fatalf("NormalizeTxn() error = %v", err)
		}
		condition, ok := out.Condition.GetKind().(*native.CasCondition_ModRevision)
		if !ok || condition.ModRevision != 1 {
			t.Fatalf("condition = %#v, want mod_revision 1", out.Condition.GetKind())
		}
		if _, ok := out.Mutation.GetKind().(*native.CasMutation_PutValue); !ok {
			t.Fatalf("mutation = %T, want put", out.Mutation.GetKind())
		}
		if out.Failure != native.CasFailure_CAS_FAILURE_READ_CURRENT {
			t.Fatalf("failure = %v, want READ_CURRENT", out.Failure)
		}
	})

	t.Run("mod0 put read current", func(t *testing.T) {
		out, err := NormalizeTxn(txnRequest(modCompare(0), putOp(key, []byte("v")), getOp(nil)), header, region)
		if err != nil {
			t.Fatalf("NormalizeTxn() error = %v", err)
		}
		if out.Failure != native.CasFailure_CAS_FAILURE_READ_CURRENT {
			t.Fatalf("failure = %v, want READ_CURRENT", out.Failure)
		}
	})

	t.Run("mod3 delete read current", func(t *testing.T) {
		out, err := NormalizeTxn(txnRequest(modCompare(3), deleteOp(key, nil), getOp(nil)), header, region)
		if err != nil {
			t.Fatalf("NormalizeTxn() error = %v", err)
		}
		condition, ok := out.Condition.GetKind().(*native.CasCondition_ModRevision)
		if !ok || condition.ModRevision != 3 {
			t.Fatalf("condition = %#v, want mod_revision 3", out.Condition.GetKind())
		}
		if _, ok := out.Mutation.GetKind().(*native.CasMutation_Delete); !ok {
			t.Fatalf("mutation = %T, want delete", out.Mutation.GetKind())
		}
		if out.Failure != native.CasFailure_CAS_FAILURE_READ_CURRENT {
			t.Fatalf("failure = %v, want READ_CURRENT", out.Failure)
		}
	})

	t.Run("version2 put read current", func(t *testing.T) {
		out, err := NormalizeTxn(txnRequest(versionCompare(2), putOp(key, []byte("v3")), getOp(nil)), header, region)
		if err != nil {
			t.Fatalf("NormalizeTxn() error = %v", err)
		}
		condition, ok := out.Condition.GetKind().(*native.CasCondition_Version)
		if !ok || condition.Version != 2 {
			t.Fatalf("condition = %#v, want version 2", out.Condition.GetKind())
		}
		if out.Failure != native.CasFailure_CAS_FAILURE_READ_CURRENT {
			t.Fatalf("failure = %v, want READ_CURRENT", out.Failure)
		}
	})

	t.Run("empty put value is legal", func(t *testing.T) {
		out, err := NormalizeTxn(txnRequest(modCompare(0), putOp(key, nil), nil), header, region)
		if err != nil {
			t.Fatalf("NormalizeTxn() error = %v", err)
		}
		mutation, ok := out.Mutation.GetKind().(*native.CasMutation_PutValue)
		if !ok {
			t.Fatalf("mutation = %T, want present put union", out.Mutation.GetKind())
		}
		if len(mutation.PutValue) != 0 {
			t.Fatalf("put value = %q, want empty", mutation.PutValue)
		}
	})

	rejects := []struct {
		name string
		req  *etcdpb.TxnRequest
		want error
	}{
		{"no compare", txnRequest(nil, putOp(key, []byte("v")), nil), nil},
		{
			"two compares",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{modCompare(0), modCompare(0)},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
			},
			nil,
		},
		{
			"non equality compare",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{{
					Result:      etcdpb.Compare_GREATER,
					Target:      etcdpb.Compare_MOD,
					Key:         key,
					TargetUnion: &etcdpb.Compare_ModRevision{ModRevision: 1},
				}},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
			},
			nil,
		},
		{
			"compare union missing",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{{Result: etcdpb.Compare_EQUAL, Target: etcdpb.Compare_MOD, Key: key}},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
			},
			nil,
		},
		{
			"compare target and union mismatch",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{{
					Result:      etcdpb.Compare_EQUAL,
					Target:      etcdpb.Compare_MOD,
					Key:         key,
					TargetUnion: &etcdpb.Compare_Version{Version: 1},
				}},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
			},
			nil,
		},
		{
			"unsupported create compare",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{{
					Result:      etcdpb.Compare_EQUAL,
					Target:      etcdpb.Compare_CREATE,
					Key:         key,
					TargetUnion: &etcdpb.Compare_CreateRevision{CreateRevision: 1},
				}},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
			},
			nil,
		},
		{
			"compare over a range",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{{
					Result:      etcdpb.Compare_EQUAL,
					Target:      etcdpb.Compare_MOD,
					Key:         key,
					TargetUnion: &etcdpb.Compare_ModRevision{ModRevision: 1},
					RangeEnd:    []byte("/registry/pods/default/b"),
				}},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
			},
			nil,
		},
		{"negative mod expectation", txnRequest(modCompare(-1), putOp(key, []byte("v")), nil), nil},
		{"negative version expectation", txnRequest(versionCompare(-1), putOp(key, []byte("v")), getOp(nil)), nil},
		{
			"empty compare key",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{{
					Result:      etcdpb.Compare_EQUAL,
					Target:      etcdpb.Compare_MOD,
					Key:         nil,
					TargetUnion: &etcdpb.Compare_ModRevision{ModRevision: 0},
				}},
				Success: []*etcdpb.RequestOp{putOp(nil, []byte("v"))},
			},
			rpctypes.ErrEmptyKey,
		},
		{"no success operation", txnRequest(modCompare(0), nil, nil), nil},
		{
			"two success operations",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{modCompare(0)},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v")), putOp(key, []byte("v"))},
			},
			nil,
		},
		{
			"success key differs from compare",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{modCompare(0)},
				Success: []*etcdpb.RequestOp{putOp(otherKey, []byte("v"))},
			},
			nil,
		},
		{"put with lease", txnRequest(modCompare(0), putWith(func(put *etcdpb.PutRequest) { put.Lease = 7 }), nil), nil},
		{"put with prev_kv", txnRequest(modCompare(0), putWith(func(put *etcdpb.PutRequest) { put.PrevKv = true }), nil), nil},
		{"put with ignore_value", txnRequest(modCompare(0), putWith(func(put *etcdpb.PutRequest) { put.IgnoreValue = true }), nil), nil},
		{"put with ignore_lease", txnRequest(modCompare(0), putWith(func(put *etcdpb.PutRequest) { put.IgnoreLease = true }), nil), nil},
		{"range delete", txnRequest(modCompare(3), deleteOp(key, []byte("/registry/pods/default/b")), getOp(nil)), nil},
		{"delete with prev_kv", txnRequest(modCompare(3), deleteWith(func(del *etcdpb.DeleteRangeRequest) { del.PrevKv = true }), getOp(nil)), nil},
		{"delete with mod revision 0", txnRequest(modCompare(0), deleteOp(key, nil), getOp(nil)), nil},
		{"version delete", txnRequest(versionCompare(2), deleteOp(key, nil), getOp(nil)), nil},
		{"mod5 put without failure branch", txnRequest(modCompare(5), putOp(key, []byte("v")), nil), nil},
		{"version put without failure branch", txnRequest(versionCompare(0), putOp(key, []byte("v")), nil), nil},
		{"delete without failure branch", txnRequest(modCompare(3), deleteOp(key, nil), nil), nil},
		{
			"nested txn success",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{modCompare(0)},
				Success: []*etcdpb.RequestOp{{Request: &etcdpb.RequestOp_RequestTxn{RequestTxn: &etcdpb.TxnRequest{}}}},
			},
			nil,
		},
		{"failure put operation", txnRequest(modCompare(1), putOp(key, []byte("v")), putOp(key, nil)), nil},
		{
			"two failure operations",
			&etcdpb.TxnRequest{
				Compare: []*etcdpb.Compare{modCompare(1)},
				Success: []*etcdpb.RequestOp{putOp(key, []byte("v"))},
				Failure: []*etcdpb.RequestOp{getOp(nil), getOp(nil)},
			},
			nil,
		},
		{"failure read with revision", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.Revision = 3 })), nil},
		{"failure read with limit", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.Limit = 1 })), nil},
		{"failure read keys_only", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.KeysOnly = true })), nil},
		{"failure read serializable", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.Serializable = true })), nil},
		{"failure read over a range", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.RangeEnd = []byte("/registry/pods/default/b") })), nil},
		{"failure read different key", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.Key = otherKey })), nil},
		{"failure read with revision filter", txnRequest(modCompare(1), putOp(key, []byte("v")), getOp(func(r *etcdpb.RangeRequest) { r.MinModRevision = 1 })), nil},
	}
	for _, tc := range rejects {
		t.Run("reject "+tc.name, func(t *testing.T) {
			out, err := NormalizeTxn(tc.req, header, region)
			if err == nil {
				t.Fatalf("NormalizeTxn() = %v, want error", out)
			}
			if out != nil {
				t.Fatalf("NormalizeTxn() returned a request alongside error %v", err)
			}
			if tc.want != nil {
				if err != tc.want {
					t.Fatalf("error = %v, want %v", err, tc.want)
				}
				return
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("error code = %v, want InvalidArgument (err %v)", status.Code(err), err)
			}
		})
	}

	t.Run("reject nil request", func(t *testing.T) {
		if out, err := NormalizeTxn(nil, header, region); err == nil || out != nil {
			t.Fatalf("NormalizeTxn(nil) = %v, %v; want error", out, err)
		}
	})
	t.Run("reject nil header", func(t *testing.T) {
		if out, err := NormalizeTxn(txnRequest(modCompare(0), putOp(key, []byte("v")), nil), nil, region); err == nil || out != nil {
			t.Fatalf("NormalizeTxn(nil header) = %v, %v; want error", out, err)
		}
	})
	t.Run("reject nil region context", func(t *testing.T) {
		if out, err := NormalizeTxn(txnRequest(modCompare(0), putOp(key, []byte("v")), nil), header, nil); err == nil || out != nil {
			t.Fatalf("NormalizeTxn(nil region) = %v, %v; want error", out, err)
		}
	})
	t.Run("reject region context without epoch", func(t *testing.T) {
		noEpoch := &native.RegionContext{RegionId: 1}
		if out, err := NormalizeTxn(txnRequest(modCompare(0), putOp(key, []byte("v")), nil), header, noEpoch); err == nil || out != nil {
			t.Fatalf("NormalizeTxn(no epoch) = %v, %v; want error", out, err)
		}
	})
}
