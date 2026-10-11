package compat

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemetapb"
	etcdpb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	"github.com/13eholder/KubeMeta/client/api/v3/mvccpb"
)

// protocolError 描述信封不相容/非法响应：没有可映射的原生 Error，也不能编造
// sentinel，按有实际依据的 gRPC Unknown 暴露。
func protocolError(format string, args ...any) error {
	return status.Errorf(codes.Unknown, "compat: "+format, args...)
}

// compatHeader 组装兼容响应头：cluster 来自原生响应头，member/revision/term 来自
// 同一次 outcome 的 execution；不添加 region 字段。
func compatHeader(header *native.ResponseHeader, exec *native.ExecutionMeta) *etcdpb.ResponseHeader {
	return &etcdpb.ResponseHeader{
		ClusterId: header.ClusterId,
		MemberId:  exec.StoreId,
		Revision:  exec.Revision,
		RaftTerm:  exec.RaftTerm,
	}
}

// protoKeyValue 把原生 KeyValue 借用转换为兼容 KeyValue：key/value 共享底层
// 字节，lease 恒为 0（本轮无 lease）。调用方保证 kv 非 nil。
func protoKeyValue(kv *native.KeyValue) *mvccpb.KeyValue {
	return &mvccpb.KeyValue{
		Key:            kv.Key,
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
		Value:          kv.Value,
		Lease:          0,
	}
}

// structuredClusterMismatch 判断错误信封是否携带服务端结构化的
// InvalidRequest.cluster_id_mismatch：只有这种身份不匹配可以映射公开 sentinel，
// message/reason 自由文本与其他变体都不参与判定。
func structuredClusterMismatch(err *native.Error) bool {
	if err == nil {
		return false
	}
	request, ok := err.GetKind().(*native.Error_InvalidRequest)
	if !ok || request.InvalidRequest == nil {
		return false
	}
	_, ok = request.InvalidRequest.GetCause().(*native.InvalidRequest_ClusterIdMismatch)
	return ok
}

// nativeDiagnosticSuffix 为协议失败附加可得诊断（只随消息保留，不参与分类决策）；
// 没有诊断时为空串。
func nativeDiagnosticSuffix(err *native.Error) string {
	if err == nil {
		return ""
	}
	return ": " + nativeDiagnostic(err)
}

// rejectIdentityMismatch 处理 header.cluster_id 与绑定集群不符：先读结构化 error，
// 服务端真实跨集群拒绝（自身集群头 + ClusterIdMismatch）保留 MapError →
// ErrClusterIDMismatch sentinel 通路，不被提前返回的协议失败吞掉；无结构化原因
// 的身份不匹配是无类别依据的协议失败，带可得诊断。两种情况都永久拒绝、不重放、
// 不重新绑定；读没有副作用，写不能凭不匹配的响应头断言未生效。
func rejectIdentityMismatch(op Operation, response string, header *native.ResponseHeader, expectedCluster uint64, hasPayload bool) (ErrorDecision, error) {
	decision := ErrorDecision{Retry: RetryNone, Effect: conservativeEffect(op)}
	nativeErr := header.Error
	if !structuredClusterMismatch(nativeErr) {
		return decision, protocolError("%s cluster %d does not match bound cluster %d%s", response, header.ClusterId, expectedCluster, nativeDiagnosticSuffix(nativeErr))
	}
	if hasPayload {
		// 错误与成功 payload 矛盾：协议失败，不依据一半错误信息断言状态。
		return decision, protocolError("cluster mismatch error response also carries execution/result%s", nativeDiagnosticSuffix(nativeErr))
	}
	return decision, MapError(nativeErr)
}

// DecodeRangeResponse 校验并解码原生 Range 响应为兼容 RangeResponse。
//
// 顺序与请求边界一致：header 存在 → cluster_id 与 expectedCluster 精确相符 →
// header.error 与 execution/result 互斥、成功/错误各自形状完整。信封不相容、
// 未知/缺失变体或结果自相矛盾时返回 nil 响应与保守决策，不生成假 KV/头。
// header 集群与绑定集群不符永久拒绝（RetryNone；读没有副作用），不重新绑定。
//
// 成功时返回 nil 错误与零值 ErrorDecision；错误响应返回分类决策与 MapError
// 的公开错误。expectedCluster 是调用者已绑定的集群，本函数不会更新绑定。
func DecodeRangeResponse(resp *native.RangeResponse, expectedCluster uint64) (*etcdpb.RangeResponse, ErrorDecision, error) {
	malformed := conservativeDecision(OperationRead)
	if resp == nil {
		return nil, malformed, protocolError("nil range response")
	}
	header := resp.Header
	if header == nil {
		return nil, malformed, protocolError("range response is missing its header")
	}
	if header.ClusterId != expectedCluster {
		decision, err := rejectIdentityMismatch(OperationRead, "range response", header, expectedCluster, resp.Execution != nil || resp.Result != nil)
		return nil, decision, err
	}
	if nativeErr := header.Error; nativeErr != nil {
		if resp.Execution != nil || resp.Result != nil {
			// 错误与成功 payload 矛盾：协议失败，不依据一半错误信息断言状态。
			return nil, malformed, protocolError("error response also carries execution/result")
		}
		decision, err := ClassifyError(OperationRead, nativeErr)
		if err != nil {
			return nil, decision, protocolError("malformed error response: %v", err)
		}
		return nil, decision, MapError(nativeErr)
	}
	if resp.Execution == nil || resp.Result == nil {
		return nil, malformed, protocolError("success response is missing execution/result")
	}
	result := resp.Result
	if result.Count < 0 || result.Count < int64(len(result.Kvs)) {
		return nil, malformed, protocolError("range result count is inconsistent with returned kvs")
	}
	if result.More && result.Count <= int64(len(result.Kvs)) {
		return nil, malformed, protocolError("range result more flag is inconsistent with count")
	}
	var kvs []*mvccpb.KeyValue
	if n := len(result.Kvs); n > 0 {
		kvs = make([]*mvccpb.KeyValue, 0, n)
		for _, kv := range result.Kvs {
			if kv == nil {
				return nil, malformed, protocolError("range result contains a nil key-value")
			}
			kvs = append(kvs, protoKeyValue(kv))
		}
	}
	return &etcdpb.RangeResponse{
		Header: compatHeader(header, resp.Execution),
		Kvs:    kvs,
		More:   result.More,
		Count:  result.Count,
	}, ErrorDecision{}, nil
}

// DecodeCasResponse 校验并解码原生 CAS 响应为兼容 TxnResponse。
//
// 信封校验与 DecodeRangeResponse 相同；作为写操作，信封不相容、未知/缺失变体
// 或结果矛盾的保守决策是 Retry=None/Effect=Unknown，不重放、不判未生效；
// header 集群与绑定集群不符同样永久拒绝且 Effect=Unknown（不匹配的响应头不证明
// 未写），不重新绑定。
// 结果分支一一编码：AppliedPut/AppliedDelete → Succeeded=true（Put 的 PrevKv
// 保持 nil，Delete 的 deleted 取 previous 存在性 0/1，不把 no-op 编成 1）；
// FailedNothing → Succeeded=false 且 responses 空；FailedReadCurrent → 一个
// ResponseRange（current 缺失时 kvs 空/count 0）。外层与嵌套响应头的
// cluster/member/revision/term 来自同一 execution，事实一致。
func DecodeCasResponse(resp *native.CasResponse, expectedCluster uint64) (*etcdpb.TxnResponse, ErrorDecision, error) {
	malformed := conservativeDecision(OperationWrite)
	if resp == nil {
		return nil, malformed, protocolError("nil cas response")
	}
	header := resp.Header
	if header == nil {
		return nil, malformed, protocolError("cas response is missing its header")
	}
	if header.ClusterId != expectedCluster {
		decision, err := rejectIdentityMismatch(OperationWrite, "cas response", header, expectedCluster, resp.Execution != nil || resp.Result != nil)
		return nil, decision, err
	}
	if nativeErr := header.Error; nativeErr != nil {
		if resp.Execution != nil || resp.Result != nil {
			// 错误与成功 payload 矛盾：协议失败，写结果只能保守标未知，
			// 不能依据一半错误变体（例如 RegionMismatch）断言未生效。
			return nil, malformed, protocolError("error response also carries execution/result")
		}
		decision, err := ClassifyError(OperationWrite, nativeErr)
		if err != nil {
			return nil, decision, protocolError("malformed error response: %v", err)
		}
		return nil, decision, MapError(nativeErr)
	}
	if resp.Execution == nil || resp.Result == nil {
		return nil, malformed, protocolError("success response is missing execution/result")
	}
	outHeader := compatHeader(header, resp.Execution)
	out := &etcdpb.TxnResponse{Header: outHeader}
	switch kind := resp.Result.Kind.(type) {
	case *native.CasResult_AppliedPut:
		out.Succeeded = true
		out.Responses = []*etcdpb.ResponseOp{{Response: &etcdpb.ResponseOp_ResponsePut{
			ResponsePut: &etcdpb.PutResponse{Header: outHeader},
		}}}
	case *native.CasResult_AppliedDelete:
		out.Succeeded = true
		var deleted int64
		if kind.AppliedDelete != nil && kind.AppliedDelete.Previous != nil {
			deleted = 1
		}
		out.Responses = []*etcdpb.ResponseOp{{Response: &etcdpb.ResponseOp_ResponseDeleteRange{
			ResponseDeleteRange: &etcdpb.DeleteRangeResponse{Header: outHeader, Deleted: deleted},
		}}}
	case *native.CasResult_FailedNothing:
		// compare 不成立且没有回读：Succeeded=false，responses 为空。
	case *native.CasResult_FailedReadCurrent:
		// current absent 是正常未命中，不伪造 KV。
		var kvs []*mvccpb.KeyValue
		if kind.FailedReadCurrent != nil && kind.FailedReadCurrent.Current != nil {
			kvs = []*mvccpb.KeyValue{protoKeyValue(kind.FailedReadCurrent.Current)}
		}
		out.Responses = []*etcdpb.ResponseOp{{Response: &etcdpb.ResponseOp_ResponseRange{
			ResponseRange: &etcdpb.RangeResponse{Header: outHeader, Kvs: kvs, Count: int64(len(kvs)), More: false},
		}}}
	default:
		return nil, malformed, protocolError("cas result variant is missing or unknown")
	}
	return out, ErrorDecision{}, nil
}
