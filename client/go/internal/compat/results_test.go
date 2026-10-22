package compat

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	etcdpb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// assertHeaderFacts 校验外层与嵌套兼容响应头的 cluster/member/revision/term
// 来自同一 execution，事实一致。
func assertHeaderFacts(t *testing.T, outer, nested *etcdpb.ResponseHeader) {
	t.Helper()
	if nested == nil {
		t.Fatal("nested header is missing")
	}
	if nested.ClusterId != outer.ClusterId || nested.MemberId != outer.MemberId ||
		nested.Revision != outer.Revision || nested.RaftTerm != outer.RaftTerm {
		t.Fatalf("nested header = %+v, outer = %+v", nested, outer)
	}
}

func TestDecodeRangeResponse(t *testing.T) {
	header := &native.ResponseHeader{ClusterId: 1}
	execution := &native.ResultMeta{StoreId: 1, RegionId: 1, Revision: 4, RaftTerm: 1}

	t.Run("historical kv keeps the current header revision", func(t *testing.T) {
		resp := &native.RangeResponse{
			Header:    header,
			Execution: execution,
			Result: &native.RangeResult{
				Kvs: []*native.KeyValue{{
					Key:            []byte("/registry/pods/default/a"),
					Value:          []byte("v1"),
					CreateRevision: 1,
					ModRevision:    1,
					Version:        1,
				}},
				Count: 1,
			},
		}
		out, decision, err := DecodeRangeResponse(resp, 1)
		if err != nil {
			t.Fatalf("DecodeRangeResponse() error = %v", err)
		}
		if decision != (ErrorDecision{}) {
			t.Fatalf("decision = %+v, want zero value on success", decision)
		}
		if out.Header.ClusterId != 1 || out.Header.MemberId != 1 || out.Header.Revision != 4 || out.Header.RaftTerm != 1 {
			t.Fatalf("header = %+v, want cluster 1 member 1 revision 4 term 1", out.Header)
		}
		if len(out.Kvs) != 1 {
			t.Fatalf("kvs = %d, want 1", len(out.Kvs))
		}
		kv := out.Kvs[0]
		if string(kv.Key) != "/registry/pods/default/a" || string(kv.Value) != "v1" ||
			kv.CreateRevision != 1 || kv.ModRevision != 1 || kv.Version != 1 || kv.Lease != 0 {
			t.Fatalf("kv = %+v, want a=v1 @1/1/1 lease 0", kv)
		}
		if out.Count != 1 || out.More {
			t.Fatalf("count = %d more = %v, want 1/false", out.Count, out.More)
		}
	})

	t.Run("point miss does not fabricate a kv", func(t *testing.T) {
		resp := &native.RangeResponse{
			Header:    header,
			Execution: execution,
			Result:    &native.RangeResult{},
		}
		out, _, err := DecodeRangeResponse(resp, 1)
		if err != nil {
			t.Fatalf("DecodeRangeResponse() error = %v", err)
		}
		if len(out.Kvs) != 0 || out.Count != 0 || out.More {
			t.Fatalf("miss result = %d kvs, count %d, more %v", len(out.Kvs), out.Count, out.More)
		}
	})

	t.Run("paged count stays the range total", func(t *testing.T) {
		resp := &native.RangeResponse{
			Header:    header,
			Execution: execution,
			Result: &native.RangeResult{
				Kvs:   []*native.KeyValue{{Key: []byte("/registry/pods/default/a"), Value: []byte("v1"), ModRevision: 1, Version: 1}},
				Count: 3,
				More:  true,
			},
		}
		out, _, err := DecodeRangeResponse(resp, 1)
		if err != nil {
			t.Fatalf("DecodeRangeResponse() error = %v", err)
		}
		if len(out.Kvs) != 1 || out.Count != 3 || !out.More {
			t.Fatalf("page = %d kvs, count %d, more %v; want 1/3/true", len(out.Kvs), out.Count, out.More)
		}
	})

	t.Run("count only keeps count without kvs", func(t *testing.T) {
		resp := &native.RangeResponse{
			Header:    header,
			Execution: execution,
			Result:    &native.RangeResult{Count: 3},
		}
		out, _, err := DecodeRangeResponse(resp, 1)
		if err != nil {
			t.Fatalf("DecodeRangeResponse() error = %v", err)
		}
		if len(out.Kvs) != 0 || out.Count != 3 || out.More {
			t.Fatalf("count only = %d kvs, count %d, more %v; want 0/3/false", len(out.Kvs), out.Count, out.More)
		}
	})

	t.Run("error envelope maps decision and public error", func(t *testing.T) {
		resp := &native.RangeResponse{Header: &native.ResponseHeader{ClusterId: 1, Error: nativeRegionNotFound(9)}}
		out, decision, err := DecodeRangeResponse(resp, 1)
		if out != nil {
			t.Fatalf("DecodeRangeResponse() = %v, want nil response", out)
		}
		want := ErrorDecision{Retry: RetryRefreshMetadata, Effect: EffectReadOnly}
		if decision != want {
			t.Fatalf("decision = %+v, want %+v", decision, want)
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("error = %v (code %v), want Unavailable", err, status.Code(err))
		}
	})

	t.Run("unrepresentable range is read only", func(t *testing.T) {
		resp := &native.RangeResponse{Header: &native.ResponseHeader{
			ClusterId: 1,
			Error:     nativeUnrepresentableRange("range diagnostic"),
		}}
		out, decision, err := DecodeRangeResponse(resp, 1)
		if out != nil {
			t.Fatalf("DecodeRangeResponse() = %v, want nil response", out)
		}
		if want := (ErrorDecision{Retry: RetryNone, Effect: EffectReadOnly}); decision != want {
			t.Fatalf("decision = %+v, want %+v", decision, want)
		}
		if err == nil || status.Code(err) != codes.InvalidArgument {
			t.Fatalf("error = %v, want InvalidArgument", err)
		}
	})

	t.Run("identity mismatch is a permanent rejection", func(t *testing.T) {
		want := ErrorDecision{Retry: RetryNone, Effect: EffectReadOnly}

		t.Run("structured cause keeps the sentinel", func(t *testing.T) {
			// 服务端真实跨集群拒绝：头是服务端自身集群，原因结构化保留
			// expected/actual，映射 must 保住 rpctypes.ErrClusterIDMismatch。
			resp := &native.RangeResponse{Header: &native.ResponseHeader{ClusterId: 2, Error: nativeClusterMismatch(1, 2)}}
			out, decision, err := DecodeRangeResponse(resp, 1)
			if out != nil {
				t.Fatalf("DecodeRangeResponse() = %v, want nil response", out)
			}
			if decision != want {
				t.Fatalf("decision = %+v, want %+v", decision, want)
			}
			if err != rpctypes.ErrClusterIDMismatch {
				t.Fatalf("error = %v (%T), want rpctypes.ErrClusterIDMismatch", err, err)
			}
		})

		t.Run("structured cause with a success payload is a protocol failure", func(t *testing.T) {
			resp := &native.RangeResponse{
				Header:    &native.ResponseHeader{ClusterId: 2, Error: nativeClusterMismatch(1, 2)},
				Execution: execution,
				Result:    &native.RangeResult{},
			}
			out, decision, err := DecodeRangeResponse(resp, 1)
			if out != nil {
				t.Fatalf("DecodeRangeResponse() = %v, want nil response", out)
			}
			if decision != want {
				t.Fatalf("decision = %+v, want %+v", decision, want)
			}
			if err == nil || status.Code(err) != codes.Unknown || err == rpctypes.ErrClusterIDMismatch {
				t.Fatalf("error = %v, want protocol failure", err)
			}
		})

		t.Run("without a structured cause is a protocol failure with diagnostics", func(t *testing.T) {
			// 无结构化 ClusterIdMismatch：不借其他变体或自由文本选类别，协议失败。
			cases := []struct {
				name string
				err  *native.Error
			}{
				{"no error", nil},
				{"unrelated variant", nativeRegionNotFound(9)},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					resp := &native.RangeResponse{Header: &native.ResponseHeader{ClusterId: 2, Error: tc.err}}
					out, decision, err := DecodeRangeResponse(resp, 1)
					if out != nil {
						t.Fatalf("DecodeRangeResponse() = %v, want nil response", out)
					}
					if decision != want {
						t.Fatalf("decision = %+v, want %+v", decision, want)
					}
					if err == nil || status.Code(err) != codes.Unknown || err == rpctypes.ErrClusterIDMismatch {
						t.Fatalf("error = %v, want protocol failure", err)
					}
					if !strings.Contains(err.Error(), "does not match bound cluster 1") {
						t.Fatalf("error = %v, want the identity mismatch diagnostic", err)
					}
					if tc.err != nil && !strings.Contains(err.Error(), "region 9 is not registered") {
						t.Fatalf("error = %v, want the retained native diagnostic", err)
					}
				})
			}
		})
	})

	malformed := ErrorDecision{Retry: RetryTemporary, Effect: EffectReadOnly}
	t.Run("protocol failures are rejected without a response", func(t *testing.T) {
		cases := []struct {
			name string
			resp *native.RangeResponse
		}{
			{"nil response", nil},
			{"nil header", &native.RangeResponse{}},
			{"error with success payload", &native.RangeResponse{Header: &native.ResponseHeader{ClusterId: 1, Error: nativeRegionMismatch(1, 2)}, Execution: execution, Result: &native.RangeResult{}}},
			{"missing execution", &native.RangeResponse{Header: header, Result: &native.RangeResult{}}},
			{"missing result", &native.RangeResponse{Header: header, Execution: execution}},
			{"negative count", &native.RangeResponse{Header: header, Execution: execution, Result: &native.RangeResult{Count: -1}}},
			{"count below page size", &native.RangeResponse{Header: header, Execution: execution, Result: &native.RangeResult{Kvs: []*native.KeyValue{{Key: []byte("a")}}, Count: 0}}},
			{"more without extra count", &native.RangeResponse{Header: header, Execution: execution, Result: &native.RangeResult{Kvs: []*native.KeyValue{{Key: []byte("a")}}, Count: 1, More: true}}},
			{"nil key-value entry", &native.RangeResponse{Header: header, Execution: execution, Result: &native.RangeResult{Kvs: []*native.KeyValue{nil}, Count: 1}}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, decision, err := DecodeRangeResponse(tc.resp, 1)
				if out != nil {
					t.Fatalf("DecodeRangeResponse() = %v, want nil response", out)
				}
				if err == nil {
					t.Fatal("DecodeRangeResponse() error = nil, want protocol failure")
				}
				if status.Code(err) != codes.Unknown {
					t.Fatalf("error = %v (code %v), want Unknown", err, status.Code(err))
				}
				if decision != malformed {
					t.Fatalf("decision = %+v, want %+v", decision, malformed)
				}
			})
		}
	})
}

func TestDecodeCasResponse(t *testing.T) {
	header := &native.ResponseHeader{ClusterId: 1}
	execution := &native.ResultMeta{StoreId: 1, RegionId: 1, Revision: 2, RaftTerm: 1}
	casResponse := func(result *native.CasResult) *native.CasResponse {
		return &native.CasResponse{Header: header, Execution: execution, Result: result}
	}

	t.Run("applied put succeeds with empty put response", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{
			Current: &native.KeyValue{Key: []byte("/registry/pods/default/a"), Value: []byte("v2"), CreateRevision: 1, ModRevision: 2, Version: 2},
		}}}
		out, decision, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		if decision != (ErrorDecision{}) {
			t.Fatalf("decision = %+v, want zero value on success", decision)
		}
		if !out.Succeeded {
			t.Fatal("Succeeded = false, want true")
		}
		if len(out.Responses) != 1 {
			t.Fatalf("responses = %d, want 1", len(out.Responses))
		}
		put := out.Responses[0].GetResponsePut()
		if put == nil {
			t.Fatalf("response = %T, want a put response", out.Responses[0].GetResponse())
		}
		if put.PrevKv != nil {
			t.Fatalf("PrevKv = %v, want nil (wrapper KV is not filled)", put.PrevKv)
		}
		assertHeaderFacts(t, out.Header, put.Header)
		if out.Header.MemberId != 1 || out.Header.Revision != 2 || out.Header.RaftTerm != 1 {
			t.Fatalf("header = %+v, want member 1 revision 2 term 1", out.Header)
		}
	})

	t.Run("applied put without current does not fabricate a kv", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{}}}
		out, _, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		if !out.Succeeded || len(out.Responses) != 1 {
			t.Fatalf("Succeeded = %v, responses = %d; want true/1", out.Succeeded, len(out.Responses))
		}
		if prev := out.Responses[0].GetResponsePut().GetPrevKv(); prev != nil {
			t.Fatalf("PrevKv = %v, want nil", prev)
		}
	})

	t.Run("applied delete counts the previous record", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_AppliedDelete{AppliedDelete: &native.AppliedDelete{
			Previous: &native.KeyValue{Key: []byte("/registry/pods/default/a"), Value: []byte("v2"), ModRevision: 2},
		}}}
		out, _, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		if !out.Succeeded || len(out.Responses) != 1 {
			t.Fatalf("Succeeded = %v, responses = %d; want true/1", out.Succeeded, len(out.Responses))
		}
		del := out.Responses[0].GetResponseDeleteRange()
		if del == nil {
			t.Fatalf("response = %T, want a delete response", out.Responses[0].GetResponse())
		}
		if del.Deleted != 1 || len(del.PrevKvs) != 0 {
			t.Fatalf("deleted = %d prev_kvs = %d, want 1/0", del.Deleted, len(del.PrevKvs))
		}
		assertHeaderFacts(t, out.Header, del.Header)
	})

	t.Run("applied delete of a missing record is a no-op", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_AppliedDelete{AppliedDelete: &native.AppliedDelete{}}}
		out, _, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		del := out.Responses[0].GetResponseDeleteRange()
		if del == nil || del.Deleted != 0 {
			t.Fatalf("response = %v, want delete with deleted 0", out.Responses[0].GetResponse())
		}
		if out.Header.Revision != execution.Revision {
			t.Fatalf("header revision = %d, want the applied operation revision %d", out.Header.Revision, execution.Revision)
		}
		assertHeaderFacts(t, out.Header, del.Header)
	})

	t.Run("failed nothing has no responses", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_FailedNothing{FailedNothing: &native.FailedNothing{}}}
		out, _, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		if out.Succeeded || len(out.Responses) != 0 {
			t.Fatalf("Succeeded = %v, responses = %d; want false/0", out.Succeeded, len(out.Responses))
		}
	})

	t.Run("failed read current returns the same-transaction record", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_FailedReadCurrent{FailedReadCurrent: &native.FailedReadCurrent{
			Current: &native.KeyValue{Key: []byte("/registry/pods/default/a"), Value: []byte("v2"), CreateRevision: 1, ModRevision: 2, Version: 2},
		}}}
		out, _, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		if out.Succeeded || len(out.Responses) != 1 {
			t.Fatalf("Succeeded = %v, responses = %d; want false/1", out.Succeeded, len(out.Responses))
		}
		read := out.Responses[0].GetResponseRange()
		if read == nil {
			t.Fatalf("response = %T, want a range response", out.Responses[0].GetResponse())
		}
		if len(read.Kvs) != 1 || string(read.Kvs[0].Value) != "v2" || read.Kvs[0].ModRevision != 2 {
			t.Fatalf("read = %+v, want v2 @mod 2", read.Kvs)
		}
		if read.Count != 1 || read.More {
			t.Fatalf("count = %d more = %v, want 1/false", read.Count, read.More)
		}
		assertHeaderFacts(t, out.Header, read.Header)
	})

	t.Run("failed read current without a record is empty", func(t *testing.T) {
		result := &native.CasResult{Kind: &native.CasResult_FailedReadCurrent{FailedReadCurrent: &native.FailedReadCurrent{}}}
		out, _, err := DecodeCasResponse(casResponse(result), 1)
		if err != nil {
			t.Fatalf("DecodeCasResponse() error = %v", err)
		}
		read := out.Responses[0].GetResponseRange()
		if read == nil {
			t.Fatalf("response = %T, want a range response", out.Responses[0].GetResponse())
		}
		if len(read.Kvs) != 0 || read.Count != 0 || read.More {
			t.Fatalf("read = %d kvs, count %d, more %v; want empty", len(read.Kvs), read.Count, read.More)
		}
	})

	t.Run("error envelope maps decision and public error", func(t *testing.T) {
		resp := &native.CasResponse{Header: &native.ResponseHeader{ClusterId: 1, Error: nativeNotAdmitted("append rejected")}}
		out, decision, err := DecodeCasResponse(resp, 1)
		if out != nil {
			t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
		}
		want := ErrorDecision{Retry: RetryTemporary, Effect: EffectNotApplied}
		if decision != want {
			t.Fatalf("decision = %+v, want %+v", decision, want)
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("error = %v (code %v), want Unavailable", err, status.Code(err))
		}
	})

	t.Run("unrepresentable range is unknown on the write path", func(t *testing.T) {
		resp := &native.CasResponse{Header: &native.ResponseHeader{
			ClusterId: 1,
			Error:     nativeUnrepresentableRange("range diagnostic"),
		}}
		out, decision, err := DecodeCasResponse(resp, 1)
		if out != nil {
			t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
		}
		if want := (ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}); decision != want {
			t.Fatalf("decision = %+v, want %+v", decision, want)
		}
		if err == nil || status.Code(err) != codes.InvalidArgument {
			t.Fatalf("error = %v, want InvalidArgument", err)
		}
	})

	t.Run("contradiction is conservative unknown without replay", func(t *testing.T) {
		// 错误信封同时带成功 payload：按协议失败处理，不得依据一半 RegionMismatch
		// 断言写未生效。
		resp := &native.CasResponse{
			Header:    &native.ResponseHeader{ClusterId: 1, Error: nativeRegionMismatch(1, 2)},
			Execution: execution,
			Result:    &native.CasResult{Kind: &native.CasResult_FailedNothing{FailedNothing: &native.FailedNothing{}}},
		}
		out, decision, err := DecodeCasResponse(resp, 1)
		if out != nil {
			t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
		}
		want := ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}
		if decision != want {
			t.Fatalf("decision = %+v, want %+v (not the half RegionMismatch classification)", decision, want)
		}
		if err == nil || status.Code(err) != codes.Unknown {
			t.Fatalf("error = %v, want protocol Unknown", err)
		}
	})

	t.Run("identity mismatch is a permanent rejection", func(t *testing.T) {
		// 写路径不匹配的响应头不证明未写：Effect=Unknown，永久拒绝且不重放。
		want := ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}

		t.Run("structured cause keeps the sentinel", func(t *testing.T) {
			resp := &native.CasResponse{Header: &native.ResponseHeader{ClusterId: 2, Error: nativeClusterMismatch(1, 2)}}
			out, decision, err := DecodeCasResponse(resp, 1)
			if out != nil {
				t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
			}
			if decision != want {
				t.Fatalf("decision = %+v, want %+v", decision, want)
			}
			if err != rpctypes.ErrClusterIDMismatch {
				t.Fatalf("error = %v (%T), want rpctypes.ErrClusterIDMismatch", err, err)
			}
		})

		t.Run("structured cause with a success payload is a protocol failure", func(t *testing.T) {
			resp := &native.CasResponse{
				Header:    &native.ResponseHeader{ClusterId: 2, Error: nativeClusterMismatch(1, 2)},
				Execution: execution,
				Result:    &native.CasResult{Kind: &native.CasResult_FailedNothing{FailedNothing: &native.FailedNothing{}}},
			}
			out, decision, err := DecodeCasResponse(resp, 1)
			if out != nil {
				t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
			}
			if decision != want {
				t.Fatalf("decision = %+v, want %+v", decision, want)
			}
			if err == nil || status.Code(err) != codes.Unknown || err == rpctypes.ErrClusterIDMismatch {
				t.Fatalf("error = %v, want protocol failure", err)
			}
		})

		t.Run("without a structured cause is a protocol failure with diagnostics", func(t *testing.T) {
			cases := []struct {
				name string
				err  *native.Error
			}{
				{"no error", nil},
				{"unrelated variant", nativeRegionNotFound(9)},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					resp := &native.CasResponse{Header: &native.ResponseHeader{ClusterId: 2, Error: tc.err}}
					out, decision, err := DecodeCasResponse(resp, 1)
					if out != nil {
						t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
					}
					if decision != want {
						t.Fatalf("decision = %+v, want %+v", decision, want)
					}
					if err == nil || status.Code(err) != codes.Unknown || err == rpctypes.ErrClusterIDMismatch {
						t.Fatalf("error = %v, want protocol failure", err)
					}
					if !strings.Contains(err.Error(), "does not match bound cluster 1") {
						t.Fatalf("error = %v, want the identity mismatch diagnostic", err)
					}
					if tc.err != nil && !strings.Contains(err.Error(), "region 9 is not registered") {
						t.Fatalf("error = %v, want the retained native diagnostic", err)
					}
				})
			}
		})
	})

	t.Run("read unavailable on the write path is a protocol failure", func(t *testing.T) {
		// 读屏障失败只说明读没有成功结果：写路径收到它不能判未生效，也不能重放。
		resp := &native.CasResponse{Header: &native.ResponseHeader{ClusterId: 1, Error: nativeReadUnavailable("barrier wait timed out")}}
		out, decision, err := DecodeCasResponse(resp, 1)
		if out != nil {
			t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
		}
		if want := (ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}); decision != want {
			t.Fatalf("decision = %+v, want %+v", decision, want)
		}
		if err == nil || status.Code(err) != codes.Unknown {
			t.Fatalf("error = %v, want protocol failure", err)
		}
	})

	malformed := ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}
	t.Run("protocol failures are conservative unknown", func(t *testing.T) {
		cases := []struct {
			name string
			resp *native.CasResponse
		}{
			{"nil response", nil},
			{"nil header", &native.CasResponse{}},
			{"missing execution", &native.CasResponse{Header: header, Result: &native.CasResult{Kind: &native.CasResult_FailedNothing{FailedNothing: &native.FailedNothing{}}}}},
			{"missing result", &native.CasResponse{Header: header, Execution: execution}},
			{"missing result variant", &native.CasResponse{Header: header, Execution: execution, Result: &native.CasResult{}}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, decision, err := DecodeCasResponse(tc.resp, 1)
				if out != nil {
					t.Fatalf("DecodeCasResponse() = %v, want nil response", out)
				}
				if err == nil {
					t.Fatal("DecodeCasResponse() error = nil, want protocol failure")
				}
				if status.Code(err) != codes.Unknown {
					t.Fatalf("error = %v (code %v), want Unknown", err, status.Code(err))
				}
				if decision != malformed {
					t.Fatalf("decision = %+v, want %+v", decision, malformed)
				}
			})
		}
	})
}
