// Package compat 是 KubeMeta 原生（kubemetapb）与 etcd 兼容（etcdserverpb）
// 之间的唯一纯适配：请求正规化、结果解码与错误处置/映射。
//
// 本包只消费生成的 DTO、rpctypes 与标准 gRPC，不 import client/v3 或
// kubernetes（避免 facade ↔ compat 循环），也不执行网络调用、路由发现、缓存
// 或重试循环：决策类型只表达将来执行器应当如何处理，本轮没有执行器。
package compat

import (
	"bytes"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemetapb"
	etcdpb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// invalidArgument 是正规化边界的兼容参数错误：类别与原生 InvalidRequest.argument
// 的公开类别一致（gRPC InvalidArgument）；空 key 单独返回 canonical ErrEmptyKey。
func invalidArgument(reason string) error {
	return status.Error(codes.InvalidArgument, "compat: "+reason)
}

// NormalizeRange 把兼容 Range DTO 正规化为原生 RangeRequest。
//
// header/regionCtx 是调用者已绑定的身份（cluster 与目标 Region/epoch），本函数
// 只做形状转换，不发现路由、不造默认身份；缺失 header/context/epoch 直接拒绝。
// 原生消息不能表达 sort/serializable/四 revision filters：这些字段非零时返回
// 兼容参数错误，不静默丢弃后继续执行。单零字节 range_end 是 etcd 的无界
// sentinel（如全 0xff prefix 的 end），原生有限区间不能表达，同样拒绝，不当
// 字面有限上界。key/end 字节直接借用输入，不做 codec 往返。
func NormalizeRange(req *etcdpb.RangeRequest, header *native.RequestHeader, regionCtx *native.RegionContext) (*native.RangeRequest, error) {
	if req == nil {
		return nil, invalidArgument("range request is required")
	}
	if header == nil {
		return nil, invalidArgument("request header is required")
	}
	if regionCtx == nil {
		return nil, invalidArgument("region context is required")
	}
	if regionCtx.Epoch == nil {
		return nil, invalidArgument("region epoch is required")
	}
	if len(req.Key) == 0 {
		return nil, rpctypes.ErrEmptyKey
	}
	if req.Limit < 0 {
		return nil, invalidArgument("range limit must not be negative")
	}
	if req.Revision < 0 {
		return nil, invalidArgument("range revision must not be negative")
	}
	if req.SortOrder != etcdpb.RangeRequest_NONE || req.SortTarget != etcdpb.RangeRequest_KEY {
		return nil, invalidArgument("range sort is not supported")
	}
	if req.Serializable {
		return nil, invalidArgument("serializable range is not supported")
	}
	if req.MinModRevision != 0 || req.MaxModRevision != 0 || req.MinCreateRevision != 0 || req.MaxCreateRevision != 0 {
		return nil, invalidArgument("range revision filters are not supported")
	}

	out := &native.RangeRequest{
		Header:    header,
		Context:   regionCtx,
		Revision:  req.Revision,
		Limit:     req.Limit,
		KeysOnly:  req.KeysOnly,
		CountOnly: req.CountOnly,
	}
	switch {
	case len(req.RangeEnd) == 0:
		// 空 range_end 是点读。
		out.Range = &native.KeyRange{Kind: &native.KeyRange_PointKey{PointKey: req.Key}}
	case len(req.RangeEnd) == 1 && req.RangeEnd[0] == 0:
		// 单零字节表示"从 key 到 keyspace 末尾"的无界读，不是字面结束键。
		return nil, invalidArgument("unbounded range is not supported")
	case bytes.Compare(req.RangeEnd, req.Key) <= 0:
		return nil, invalidArgument("range bounds must be ordered")
	default:
		out.Range = &native.KeyRange{Kind: &native.KeyRange_Interval{
			Interval: &native.KeyInterval{StartKey: req.Key, EndKey: req.RangeEnd},
		}}
	}
	return out, nil
}

// NormalizeTxn 把兼容受限 Txn DTO 正规化为单个原生 CAS 请求。
//
// 只接受 API 契约的唯一 CAS 矩阵：一个 EQUAL 的 MOD/VERSION compare、一个同 key
// 的 Put 或点 Delete 成功动作、空或一个同 key 最新点读的失败分支：
//
//	ModRevision=0 + Put    + 空          （创建）
//	ModRevision=n + Put    + ReadCurrent （n>=0）
//	ModRevision=n + Delete + ReadCurrent （n>0）
//	Version=n     + Put    + ReadCurrent （n>=0）
//
// 其余组合（多 compare/多动作、不同 key、range delete、嵌套 txn、非零 lease、
// prev/ignore flags、历史或带 limit/keys-only 的失败读、负数期望）返回兼容参数
// 错误，不丢弃参数后执行。native head/context 由调用者给定，不发现路由或造默认
// 身份；key/bytes 直接借用输入，不做 codec 往返。
func NormalizeTxn(txn *etcdpb.TxnRequest, header *native.RequestHeader, regionCtx *native.RegionContext) (*native.CasRequest, error) {
	if txn == nil {
		return nil, invalidArgument("txn request is required")
	}
	if header == nil {
		return nil, invalidArgument("request header is required")
	}
	if regionCtx == nil {
		return nil, invalidArgument("region context is required")
	}
	if regionCtx.Epoch == nil {
		return nil, invalidArgument("region epoch is required")
	}
	if len(txn.Compare) != 1 {
		return nil, invalidArgument("exactly one equality compare is supported")
	}
	cmp := txn.Compare[0]
	if cmp == nil {
		return nil, invalidArgument("compare is required")
	}
	if cmp.Result != etcdpb.Compare_EQUAL {
		return nil, invalidArgument("only equality compare is supported")
	}
	if len(cmp.RangeEnd) != 0 {
		return nil, invalidArgument("compare over a range is not supported")
	}
	if len(cmp.Key) == 0 {
		return nil, rpctypes.ErrEmptyKey
	}

	var (
		condition         *native.CasCondition
		putNothingAllowed bool
		deleteAllowed     bool
	)
	switch cmp.Target {
	case etcdpb.Compare_MOD:
		union, _ := cmp.TargetUnion.(*etcdpb.Compare_ModRevision)
		if union == nil {
			return nil, invalidArgument("compare target and value do not match")
		}
		if union.ModRevision < 0 {
			return nil, invalidArgument("compare expectation must not be negative")
		}
		condition = &native.CasCondition{Kind: &native.CasCondition_ModRevision{ModRevision: union.ModRevision}}
		putNothingAllowed = union.ModRevision == 0
		deleteAllowed = union.ModRevision > 0
	case etcdpb.Compare_VERSION:
		union, _ := cmp.TargetUnion.(*etcdpb.Compare_Version)
		if union == nil {
			return nil, invalidArgument("compare target and value do not match")
		}
		if union.Version < 0 {
			return nil, invalidArgument("compare expectation must not be negative")
		}
		condition = &native.CasCondition{Kind: &native.CasCondition_Version{Version: union.Version}}
	default:
		return nil, invalidArgument("unsupported compare target")
	}

	if len(txn.Success) != 1 {
		return nil, invalidArgument("exactly one success operation is required")
	}
	success := txn.Success[0]
	if success == nil {
		return nil, invalidArgument("success operation is required")
	}
	var (
		mutation      *native.CasMutation
		appliedDelete bool
	)
	switch op := success.Request.(type) {
	case *etcdpb.RequestOp_RequestPut:
		put := op.RequestPut
		if put == nil {
			return nil, invalidArgument("put operation is required")
		}
		if !bytes.Equal(put.Key, cmp.Key) {
			return nil, invalidArgument("success operation must use the compare key")
		}
		if put.Lease != 0 {
			return nil, invalidArgument("put lease is not supported")
		}
		if put.PrevKv {
			return nil, invalidArgument("put prev_kv is not supported")
		}
		if put.IgnoreValue || put.IgnoreLease {
			return nil, invalidArgument("put ignore flags are not supported")
		}
		// 空 value 合法：oneof arm 存在即是一次 Put。
		mutation = &native.CasMutation{Kind: &native.CasMutation_PutValue{PutValue: put.Value}}
	case *etcdpb.RequestOp_RequestDeleteRange:
		del := op.RequestDeleteRange
		if del == nil {
			return nil, invalidArgument("delete operation is required")
		}
		if !bytes.Equal(del.Key, cmp.Key) {
			return nil, invalidArgument("success operation must use the compare key")
		}
		if len(del.RangeEnd) != 0 {
			return nil, invalidArgument("range delete is not supported")
		}
		if del.PrevKv {
			return nil, invalidArgument("delete prev_kv is not supported")
		}
		mutation = &native.CasMutation{Kind: &native.CasMutation_Delete{Delete: &native.DeleteMutation{}}}
		appliedDelete = true
	case *etcdpb.RequestOp_RequestTxn:
		return nil, invalidArgument("nested txn is not supported")
	default:
		return nil, invalidArgument("success operation must be a put or a point delete")
	}

	failure := native.CasFailure_CAS_FAILURE_NOTHING
	switch len(txn.Failure) {
	case 0:
	case 1:
		fail := txn.Failure[0]
		if fail == nil {
			return nil, invalidArgument("failure operation is required")
		}
		read, ok := fail.Request.(*etcdpb.RequestOp_RequestRange)
		if !ok || read.RequestRange == nil {
			return nil, invalidArgument("failure branch must be empty or read the compare key")
		}
		if !bytes.Equal(read.RequestRange.Key, cmp.Key) {
			return nil, invalidArgument("failure read must use the compare key")
		}
		if !isCurrentPointRead(read.RequestRange) {
			return nil, invalidArgument("failure read must read the current value without options")
		}
		failure = native.CasFailure_CAS_FAILURE_READ_CURRENT
	default:
		return nil, invalidArgument("at most one failure operation is supported")
	}

	switch {
	case appliedDelete:
		if !deleteAllowed {
			return nil, invalidArgument("delete requires a positive mod revision expectation")
		}
		if failure != native.CasFailure_CAS_FAILURE_READ_CURRENT {
			return nil, invalidArgument("delete requires a failure read of the current value")
		}
	case failure == native.CasFailure_CAS_FAILURE_READ_CURRENT:
		// ModRevision(n>=0)/Version(n>=0) + Put + ReadCurrent 均在矩阵内。
	default:
		// Put 无失败分支只对应 ModRevision=0 创建模板。
		if !putNothingAllowed {
			return nil, invalidArgument("put without a failure branch requires mod revision 0")
		}
	}

	return &native.CasRequest{
		Header:    header,
		Context:   regionCtx,
		Key:       cmp.Key,
		Condition: condition,
		Mutation:  mutation,
		Failure:   failure,
	}, nil
}

// isCurrentPointRead 判断失败分支的读取是否是"同一个 key 的最新点读"：任何
// range_end/revision/limit/sort/serializable/keys/count/filters 都会被拒绝，
// 而不是被丢弃。
func isCurrentPointRead(read *etcdpb.RangeRequest) bool {
	return len(read.RangeEnd) == 0 &&
		read.Revision == 0 &&
		read.Limit == 0 &&
		read.SortOrder == etcdpb.RangeRequest_NONE &&
		read.SortTarget == etcdpb.RangeRequest_KEY &&
		!read.Serializable &&
		!read.KeysOnly &&
		!read.CountOnly &&
		read.MinModRevision == 0 &&
		read.MaxModRevision == 0 &&
		read.MinCreateRevision == 0 &&
		read.MaxCreateRevision == 0
}
