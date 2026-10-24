package compat

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// Operation 区分读与写：只有写操作的结果才能是 NotApplied/Unknown，读操作没有
// 可观察副作用，Effect 恒为 ReadOnly。非 Read 一律按写路径处理。
type Operation string

const (
	OperationRead  Operation = "Read"
	OperationWrite Operation = "Write"
)

// RetryAction 是执行器的处置建议；本包不执行任何重试循环，也不持有预算。
type RetryAction string

const (
	// RetryNone：确定性失败，不重试。
	RetryNone RetryAction = "None"
	// RetryRefreshMetadata：元数据/路由相关，刷新相关缓存后在预算内有限重试。
	RetryRefreshMetadata RetryAction = "RefreshMetadata"
	// RetryTemporary：admission/等待类暂时失败，可在预算内重试。
	RetryTemporary RetryAction = "Temporary"
)

// EffectState 是原生错误对本次操作状态的确定性表达。
type EffectState string

const (
	// EffectReadOnly：读操作或写路径的 admission 前失败，没有可观察副作用。
	EffectReadOnly EffectState = "ReadOnly"
	// EffectNotApplied：可以确定本次写没有生效。
	EffectNotApplied EffectState = "NotApplied"
	// EffectUnknown：写结果未知，不得判未生效、不得重放。
	EffectUnknown EffectState = "Unknown"
)

// ErrorDecision 是 ClassifyError 的判定结果：Retry 是建议的处置，Effect 是确定
// 性状态。它只描述执行器应当如何处理。
type ErrorDecision struct {
	Retry  RetryAction
	Effect EffectState
}

// conservativeEffect 返回无法断言操作状态时的保守状态：读恒为 ReadOnly；写不能
// 判未生效，只能是 Unknown。
func conservativeEffect(op Operation) EffectState {
	if op == OperationRead {
		return EffectReadOnly
	}
	return EffectUnknown
}

// noEffect 返回 admission 前拒绝的确定性状态：写可以确定未生效；读没有副作用。
func noEffect(op Operation) EffectState {
	if op == OperationRead {
		return EffectReadOnly
	}
	return EffectNotApplied
}

// conservativeDecision 是信封不相容/未知变体的兜底：不视为成功、不重放写；
// 读没有副作用，可继续按预算处理。EffectUnknown 只用于写路径。
func conservativeDecision(op Operation) ErrorDecision {
	retry := RetryNone
	if op == OperationRead {
		retry = RetryTemporary
	}
	return ErrorDecision{Retry: retry, Effect: conservativeEffect(op)}
}

// ClassifyError 按确定性/可恢复性对原生错误分类：先按 typed kind 判定
// NoEffect/ReadOnly/Unknown 与处置建议，再决定是否映射公开错误（MapError）。
//
// 判定只依据 oneof 变体与结构化字段，不依据 message/reason 文本，也不从描述
// 推断写是否已生效：
//
//   - InvalidRequest（参数/集群不匹配）：admission 前拒绝，未执行且不重试；
//     变体缺少 cause 属于非法响应，按保守未知处理。
//   - RegionNotFound/RegionMismatch/EpochMismatch/KeyOutOfRegion：admission 前
//     拒绝，确定未生效；刷新相关元数据后有限重试，不能单凭名称断言可恢复。
//   - NotAdmitted：暂时失败，预算内可重试。
//   - ReadUnavailable：读屏障失败只说明读没有成功结果，读路径预算内可重试；
//     写路径收到它是与操作不相容的响应，保守未知且不重放。
//   - FutureRevision：非业务可用版本，不靠重试掩盖。
//   - OutcomeUnknown（任意 cause，含缺失/未知数值）：写结果未知，不重放；
//     读没有副作用，按预算处理。
//   - AlreadyBootstrapped/AddressOccupied：控制面结构化结果，不属于 KV 调用面，
//     不据此对 KV 状态做断言。
//
// 返回的 error 只表示"该错误信封无法分类或与操作不相容"（nil 输入、变体缺失/
// 未知、cause 缺失、写路径收到 ReadUnavailable），此时同时返回保守决策；已归类
// 时 error 为 nil。
func ClassifyError(op Operation, err *native.Error) (ErrorDecision, error) {
	if err == nil {
		return ErrorDecision{}, errors.New("compat: nil native error cannot be classified")
	}
	switch kind := err.GetKind().(type) {
	case *native.Error_InvalidRequest:
		request := kind.InvalidRequest
		if request == nil {
			return conservativeDecision(op), errors.New("compat: invalid request error is missing its cause")
		}
		switch request.GetCause().(type) {
		case *native.InvalidRequest_Argument, *native.InvalidRequest_ClusterIdMismatch:
			// 参数错误未执行；集群不匹配永久拒绝、不重新绑定，都不重试。
			return ErrorDecision{Retry: RetryNone, Effect: noEffect(op)}, nil
		default:
			return conservativeDecision(op), errors.New("compat: invalid request error cause is missing or unknown")
		}
	case *native.Error_RegionNotFound, *native.Error_RegionMismatch, *native.Error_EpochMismatch, *native.Error_KeyOutOfRegion:
		return ErrorDecision{Retry: RetryRefreshMetadata, Effect: noEffect(op)}, nil
	case *native.Error_NotAdmitted:
		return ErrorDecision{Retry: RetryTemporary, Effect: noEffect(op)}, nil
	case *native.Error_ReadUnavailable:
		if op == OperationWrite {
			// 读屏障失败只说明读没有成功结果（API §4 规则6），不是写路径的可行
			// 响应：不能据此认为写未生效，更不能授权重放。
			return conservativeDecision(op), errors.New("compat: read-unavailable error is incompatible with a write operation")
		}
		return ErrorDecision{Retry: RetryTemporary, Effect: EffectReadOnly}, nil
	case *native.Error_FutureRevision:
		return ErrorDecision{Retry: RetryNone, Effect: noEffect(op)}, nil
	case *native.Error_NotLeader:
		return ErrorDecision{Retry: RetryRefreshMetadata, Effect: noEffect(op)}, nil
	case *native.Error_OutcomeUnknown:
		if op == OperationRead {
			return ErrorDecision{Retry: RetryTemporary, Effect: EffectReadOnly}, nil
		}
		return ErrorDecision{Retry: RetryNone, Effect: EffectUnknown}, nil
	case *native.Error_UnrepresentableRange:
		return ErrorDecision{Retry: RetryNone, Effect: conservativeEffect(op)}, nil
	case *native.Error_AlreadyBootstrapped, *native.Error_AddressOccupied:
		return ErrorDecision{Retry: RetryNone, Effect: conservativeEffect(op)}, nil
	default:
		// 变体缺失或本版未知：不视为成功、不重放写。
		return conservativeDecision(op), errors.New("compat: native error variant is missing or unknown")
	}
}

// MapError 把原生错误映射为公开兼容错误：有对应 canonical sentinel 时直接返回
// 该 sentinel（保持 err == rpctypes.Err* 可比较，不做通用包裹），其余使用有实际
// 依据的标准 gRPC status 并保留原生诊断。nil 保持 nil。不新增公开
// NativeError/ErrOutcomeUnknown 包装。
//
// InvalidRequest.argument 中只有空 key 有 canonical sentinel：以服务端提供的
// 结构化定位字段 field=="key" 识别，不扫描 message/reason 自由文本。
func MapError(err *native.Error) error {
	if err == nil {
		return nil
	}
	diagnostic := nativeDiagnostic(err)
	switch kind := err.GetKind().(type) {
	case *native.Error_InvalidRequest:
		request := kind.InvalidRequest
		if request == nil {
			return unmappedError("invalid request error is missing its cause", diagnostic)
		}
		switch cause := request.GetCause().(type) {
		case *native.InvalidRequest_Argument:
			if cause.Argument != nil && cause.Argument.GetField() == "key" {
				return rpctypes.ErrEmptyKey
			}
			return status.Errorf(codes.InvalidArgument, "compat: invalid argument: %s", diagnostic)
		case *native.InvalidRequest_ClusterIdMismatch:
			// 永久拒绝，永不重新绑定集群。
			return rpctypes.ErrClusterIDMismatch
		default:
			return unmappedError("invalid request error cause is missing or unknown", diagnostic)
		}
	case *native.Error_RegionNotFound:
		return status.Errorf(codes.Unavailable, "compat: region not found: %s", diagnostic)
	case *native.Error_RegionMismatch, *native.Error_EpochMismatch, *native.Error_KeyOutOfRegion:
		// 路由/前置条件不匹配：刷新重试耗尽后按 FailedPrecondition 暴露。
		return status.Errorf(codes.FailedPrecondition, "compat: %s", diagnostic)
	case *native.Error_NotAdmitted:
		return status.Errorf(codes.Unavailable, "compat: write was not admitted: %s", diagnostic)
	case *native.Error_ReadUnavailable:
		return status.Errorf(codes.Unavailable, "compat: read unavailable: %s", diagnostic)
	case *native.Error_FutureRevision:
		return rpctypes.ErrFutureRev
	case *native.Error_NotLeader:
		return rpctypes.ErrNotLeader
	case *native.Error_OutcomeUnknown:
		switch kind.OutcomeUnknown.GetCause() {
		case native.OutcomeUnknown_TIMEOUT:
			// 有真实超时依据：DeadlineExceeded，保留原生诊断，不编造 etcd 措辞。
			return status.Errorf(codes.DeadlineExceeded, "compat: outcome unknown due to timeout: %s", diagnostic)
		case native.OutcomeUnknown_REPLY_LOST:
			// 回执丢失：不编造超时，明确说明可能已生效。
			return status.Errorf(codes.Unknown, "compat: outcome unknown after reply loss, the write may have taken effect: %s", diagnostic)
		case native.OutcomeUnknown_FORWARD_TO_LEADER:
			return status.Errorf(codes.Unknown, "compat: outcome unknown after leadership changed, the write may have taken effect: %s", diagnostic)
		default:
			return unmappedError("outcome unknown cause is missing or unknown", diagnostic)
		}
	case *native.Error_UnrepresentableRange:
		return status.Errorf(codes.InvalidArgument, "compat: unrepresentable range: %s", diagnostic)
	case *native.Error_AlreadyBootstrapped, *native.Error_AddressOccupied:
		// 控制面（Store→Scheduler）结构化结果，不属于 KV 调用面；
		// 不向 KV 调用者假映射为业务 sentinel。
		return unmappedError("control-plane error is not applicable to kv callers", diagnostic)
	default:
		return unmappedError("native error variant is missing or unknown", diagnostic)
	}
}

func LeaderStoreHint(err *native.Error) uint64 {
	kind, ok := err.GetKind().(*native.Error_NotLeader)
	if !ok || kind.NotLeader == nil {
		return 0
	}
	return kind.NotLeader.GetLeaderStoreId()
}

// unmappedError 构造兜底的 gRPC Unknown：没有对应 sentinel，也不能编造原因或
// 类别。
func unmappedError(reason, diagnostic string) error {
	return status.Errorf(codes.Unknown, "compat: %s: %s", reason, diagnostic)
}

// nativeDiagnostic 保留服务端可得诊断：优先 message，缺失时退回结构化文本。
func nativeDiagnostic(err *native.Error) string {
	if message := err.GetMessage(); message != "" {
		return message
	}
	if text := err.String(); text != "" {
		return text
	}
	return "no diagnostic provided"
}
