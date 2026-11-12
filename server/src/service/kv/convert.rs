use bytes::Bytes;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;
use kubemeta_proto::kubemeta::{self as native, outcome_unknown};

use crate::command::{
    DeleteCommand, ExecutionError, KeyValue, OutcomeUnknownCause, PutCommand, RangeCommand,
    RangeOption, RangeOutcome, RegionContext, RegionEpoch, TxnCommand, TxnFailure, TxnOption,
    TxnOutcome, TxnResult, TxnSuccess,
};

impl TryFrom<native::RangeRequest> for RangeCommand {
    type Error = ExecutionError;

    fn try_from(request: native::RangeRequest) -> Result<Self, Self::Error> {
        let limit = usize::try_from(request.limit)
            .map_err(|_| invalid_argument("limit", "range limit must not be negative"))?;
        // 只接受有限请求形状：Point 或带 present 上界的 Interval；
        // absent 上界即无界请求，拒绝。
        let (key, end) = match request.range.and_then(|range| range.kind) {
            Some(KeyKind::PointKey(key)) => (key, Bytes::new()),
            Some(KeyKind::Interval(interval)) => {
                let Some(end) = interval.end_key else {
                    return Err(invalid_argument(
                        "range.interval.end_key",
                        "range interval must be bounded",
                    ));
                };
                if end <= interval.start_key {
                    return Err(invalid_argument(
                        "range.interval",
                        "range bounds must be ordered",
                    ));
                }
                (interval.start_key, end)
            }
            None => return Err(invalid_argument("range", "range kind is required")),
        };

        RangeCommand::new(
            key,
            end,
            RangeOption {
                at_revision: request.revision,
                limit,
                count_only: request.count_only,
                keys_only: request.keys_only,
            },
        )
    }
}

impl TryFrom<native::CasRequest> for TxnCommand {
    type Error = ExecutionError;

    fn try_from(request: native::CasRequest) -> Result<Self, Self::Error> {
        let option = match request.condition.and_then(|condition| condition.kind) {
            Some(ConditionKind::ModRevision(revision)) => TxnOption::IfModRevision(revision),
            Some(ConditionKind::Version(version)) => TxnOption::IfVersion(version),
            None => {
                return Err(invalid_argument(
                    "condition",
                    "cas condition kind is required",
                ));
            }
        };

        let success = match request.mutation.and_then(|mutation| mutation.kind) {
            Some(MutationKind::PutValue(value)) => {
                TxnSuccess::Put(PutCommand { value, lease_id: 0 })
            }
            Some(MutationKind::Delete(_)) => TxnSuccess::Delete(DeleteCommand),
            None => {
                return Err(invalid_argument(
                    "mutation",
                    "cas mutation kind is required",
                ));
            }
        };

        let failure = match native::CasFailure::try_from(request.failure) {
            Ok(native::CasFailure::Nothing) => TxnFailure::Nothing,
            Ok(native::CasFailure::ReadCurrent) => TxnFailure::ReadCurrent,
            _ => {
                return Err(invalid_argument(
                    "failure",
                    "cas failure must be nothing or read_current",
                ));
            }
        };

        Ok(Self {
            key: request.key,
            option,
            success,
            failure,
        })
    }
}
/// 根请求边界：header/context/epoch 必须存在，缺失不补默认；
/// cluster_id 与共享 StoreMeta 精确相等。
pub(crate) fn command_meta(
    header: Option<native::RequestHeader>,
    context: Option<native::RegionContext>,
    expected_cluster_id: u64,
) -> Result<RegionContext, ExecutionError> {
    let Some(header) = header else {
        return Err(invalid_argument("header", "request header is required"));
    };
    if header.cluster_id != expected_cluster_id {
        return Err(cluster_id_mismatch(expected_cluster_id, header.cluster_id));
    }
    let Some(context) = context else {
        return Err(invalid_argument("context", "region context is required"));
    };
    let Some(epoch) = context.epoch else {
        return Err(invalid_argument(
            "context.epoch",
            "region epoch is required",
        ));
    };

    Ok(RegionContext {
        region_id: context.region_id,
        epoch: RegionEpoch {
            version: epoch.version,
            conf_ver: epoch.conf_ver,
        },
    })
}

/// 参数类非法请求：文本只作诊断，字段名用于定位。
fn invalid_argument(field: &'static str, reason: &'static str) -> ExecutionError {
    ExecutionError::InvalidArgument { field, reason }
}

/// 集群身份不匹配：expected 是服务端配置，actual 是请求值，永不自动重绑定。
fn cluster_id_mismatch(expected: u64, actual: u64) -> ExecutionError {
    ExecutionError::ClusterIdMismatch {
        expected_cluster_id: expected,
        actual_cluster_id: actual,
    }
}

/// 响应头：cluster 身份来自共享 StoreMeta；error 仅在业务错误响应设置，
/// 成功时 absent。
pub(crate) fn response_header(
    cluster_id: u64,
    error: Option<native::Error>,
) -> native::ResponseHeader {
    native::ResponseHeader { cluster_id, error }
}

/// 单次结果元数据：store/region 身份与本次 outcome 的 revision/raft_term
/// 来自同一来源，不从其他查询拼装。
pub(crate) fn result_meta(
    store_id: u64,
    region_id: u64,
    revision: i64,
    raft_term: u64,
) -> native::ResultMeta {
    native::ResultMeta {
        store_id,
        region_id,
        revision,
        raft_term,
    }
}
/// `ExecutionError` → native 错误编码：业务失败只经响应头，RPC 本身保持 OK。
pub(crate) fn execution_error(error: ExecutionError) -> native::Error {
    let message = error.to_string();
    let kind = match error {
        ExecutionError::InvalidArgument { field, reason } => {
            native::error::Kind::InvalidRequest(native::InvalidRequest {
                cause: Some(native::invalid_request::Cause::Argument(
                    native::InvalidArgument {
                        field: field.to_owned(),
                        reason: reason.to_owned(),
                    },
                )),
            })
        }
        ExecutionError::ClusterIdMismatch {
            expected_cluster_id,
            actual_cluster_id,
        } => native::error::Kind::InvalidRequest(native::InvalidRequest {
            cause: Some(native::invalid_request::Cause::ClusterIdMismatch(
                native::ClusterIdMismatch {
                    expected_cluster_id,
                    actual_cluster_id,
                },
            )),
        }),
        ExecutionError::UnrepresentableRange => {
            native::error::Kind::UnrepresentableRange(native::UnrepresentableRange {})
        }
        ExecutionError::NotAdmitted { .. } => {
            native::error::Kind::NotAdmitted(native::NotAdmitted {})
        }
        ExecutionError::ReadUnavailable { .. } => {
            native::error::Kind::ReadUnavailable(native::ReadUnavailable {})
        }
        ExecutionError::OutcomeUnknown {
            cause,
            leader_peer_id,
            leader_store_id,
        } => {
            let cause = match cause {
                OutcomeUnknownCause::Timeout => outcome_unknown::Cause::Timeout,
                OutcomeUnknownCause::ReplyLost => outcome_unknown::Cause::ReplyLost,
                OutcomeUnknownCause::ForwardToLeader => outcome_unknown::Cause::ForwardToLeader,
            };
            native::error::Kind::OutcomeUnknown(native::OutcomeUnknown {
                cause: cause as i32,
                leader_peer_id,
                leader_store_id,
            })
        }
        ExecutionError::FutureRevision {
            requested_revision,
            current_revision,
        } => native::error::Kind::FutureRevision(native::FutureRevision {
            requested_revision,
            current_revision,
        }),
        ExecutionError::RegionMismatch { .. }
        | ExecutionError::EpochMismatch { .. }
        | ExecutionError::KeyOutOfRegion => {
            native::error::Kind::RouteMismatch(native::RouteMismatch {})
        }
        ExecutionError::RegionNotFound { region_id } => {
            native::error::Kind::RegionNotFound(native::RegionNotFound { region_id })
        }
        ExecutionError::NotLeader {
            leader_peer_id,
            leader_store_id,
        } => native::error::Kind::NotLeader(native::NotLeader {
            leader_peer_id,
            leader_store_id,
        }),
    };

    native::Error {
        message,
        kind: Some(kind),
    }
}

/// 错误 Range 响应：header 携带 typed error，不带 execution/result。
pub(crate) fn range_error(cluster_id: u64, error: native::Error) -> native::RangeResponse {
    native::RangeResponse {
        header: Some(response_header(cluster_id, Some(error))),
        execution: None,
        result: None,
    }
}

/// 错误 CAS 响应：同上。
pub(crate) fn cas_error(cluster_id: u64, error: native::Error) -> native::CasResponse {
    native::CasResponse {
        header: Some(response_header(cluster_id, Some(error))),
        execution: None,
        result: None,
    }
}

pub(crate) fn range_response(
    cluster_id: u64,
    store_id: u64,
    region_id: u64,
    outcome: RangeOutcome,
) -> native::RangeResponse {
    native::RangeResponse {
        header: Some(response_header(cluster_id, None)),
        execution: Some(result_meta(
            store_id,
            region_id,
            outcome.revision,
            outcome.raft_term,
        )),
        result: Some(native::RangeResult {
            kvs: outcome
                .result
                .kvs
                .into_iter()
                .map(native_key_value)
                .collect(),
            count: outcome.result.count,
            more: outcome.result.more,
        }),
    }
}

/// CAS 结果按领域分支一一编码：Applied* 表示 compare 成立，Failed* 表示
/// 不成立；缺失的 current/previous 保持 absent，不伪造 KeyValue。
pub(crate) fn cas_response(
    cluster_id: u64,
    store_id: u64,
    region_id: u64,
    outcome: TxnOutcome,
) -> native::CasResponse {
    let result = match outcome.result {
        TxnResult::AppliedPut(current) => {
            native::cas_result::Kind::AppliedPut(native::AppliedPut {
                current: current.map(native_key_value),
            })
        }
        TxnResult::AppliedDelete(previous) => {
            native::cas_result::Kind::AppliedDelete(native::AppliedDelete {
                previous: previous.map(native_key_value),
            })
        }
        TxnResult::FailedNothing => {
            native::cas_result::Kind::FailedNothing(native::FailedNothing {})
        }
        TxnResult::FailedReadCurrent(current) => {
            native::cas_result::Kind::FailedReadCurrent(native::FailedReadCurrent {
                current: current.map(native_key_value),
            })
        }
    };

    native::CasResponse {
        header: Some(response_header(cluster_id, None)),
        execution: Some(result_meta(
            store_id,
            region_id,
            outcome.revision,
            outcome.raft_term,
        )),
        result: Some(native::CasResult { kind: Some(result) }),
    }
}

/// 领域记录 → native KeyValue；Bytes 直接移动，不做序列化往返。
fn native_key_value(value: KeyValue) -> native::KeyValue {
    native::KeyValue {
        key: value.key,
        value: value.value.unwrap_or_default(),
        create_revision: value.create_revision,
        mod_revision: value.mod_revision,
        version: value.version,
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/service/kv/convert.rs"]
mod tests;

#[cfg(test)]
#[path = "../../../tests/unit/service/kv/error.rs"]
mod error_tests;
