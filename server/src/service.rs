use kubemeta_proto::kubemeta::{self as native, outcome_unknown};
pub(crate) use kv::KvStore;

use crate::command::{CommandMeta, KeyRange, RegionEpoch};
use crate::context::StoreMeta;
use crate::peer::{OutcomeUnknownCause, PeerError};

mod kv;

/// 根请求边界：header/context/epoch 必须存在，缺失不补默认；
/// cluster_id 与共享 StoreMeta 精确相等。
///
/// native Error 是接口固定的错误类型，按值返回以满足统一错误信封。
#[allow(clippy::result_large_err)]
pub(crate) fn command_meta(
    header: Option<native::RequestHeader>,
    context: Option<native::RegionContext>,
    store_meta: &StoreMeta,
) -> Result<CommandMeta, native::Error> {
    let Some(header) = header else {
        return Err(invalid_argument("header", "request header is required"));
    };
    if header.cluster_id != store_meta.cluster_id {
        return Err(cluster_id_mismatch(
            store_meta.cluster_id,
            header.cluster_id,
        ));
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

    Ok(CommandMeta {
        region_id: context.region_id,
        epoch: RegionEpoch {
            version: epoch.version,
            conf_ver: epoch.conf_ver,
        },
    })
}

/// 参数类非法请求：文本只作诊断，字段名用于定位。
pub(crate) fn invalid_argument(field: &str, reason: &str) -> native::Error {
    native::Error {
        message: format!("invalid {field}: {reason}"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest {
                cause: Some(native::invalid_request::Cause::Argument(
                    native::InvalidArgument {
                        field: field.to_owned(),
                        reason: reason.to_owned(),
                    },
                )),
            },
        )),
    }
}

/// 集群身份不匹配：expected 是服务端配置，actual 是请求值，永不自动重绑定。
pub(crate) fn cluster_id_mismatch(expected: u64, actual: u64) -> native::Error {
    native::Error {
        message: format!("cluster id mismatch: expected {expected}, actual {actual}"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest {
                cause: Some(native::invalid_request::Cause::ClusterIdMismatch(
                    native::ClusterIdMismatch {
                        expected_cluster_id: expected,
                        actual_cluster_id: actual,
                    },
                )),
            },
        )),
    }
}

/// 响应头：cluster 身份来自共享 StoreMeta；error 仅在业务错误响应设置，
/// 成功时 absent。
pub(crate) fn response_header(
    store_meta: &StoreMeta,
    error: Option<native::Error>,
) -> native::ResponseHeader {
    native::ResponseHeader {
        cluster_id: store_meta.cluster_id,
        error,
    }
}

/// 单次结果元数据：store/region 身份与本次 outcome 的 revision/raft_term
/// 来自同一来源，不从其他查询拼装。
pub(crate) fn result_meta(
    store_meta: &StoreMeta,
    region_id: u64,
    revision: i64,
    raft_term: u64,
) -> native::ResultMeta {
    native::ResultMeta {
        store_id: store_meta.store_id,
        region_id,
        revision,
        raft_term,
    }
}

/// 等待/admission 类不可用的发生路径：同一 `PeerError::Unavailable` 在读路径
/// 是等待/读屏障失败（ReadUnavailable），在写路径是 admission 前拒绝
/// （确定未生效，NotAdmitted）。
#[derive(Clone, Copy)]
pub(crate) enum UnavailablePath {
    Read,
    Write,
}

/// `PeerError` → native 错误编码：业务失败只经响应头，RPC 本身保持 OK。
/// `requested_range` 为持有的请求形状，`current_range` 取真实描述，
/// 两者缺失都不伪造。
pub(crate) fn peer_error(
    error: PeerError,
    store_meta: &StoreMeta,
    region_id: u64,
    requested_range: Option<native::KeyRange>,
    path: UnavailablePath,
) -> native::Error {
    let message = error.to_string();
    let kind = match error {
        PeerError::Unavailable { diagnostic } => {
            let reason = diagnostic
                .map(|diagnostic| diagnostic.to_string())
                .unwrap_or_else(|| message.clone());
            match path {
                UnavailablePath::Read => {
                    native::error::Kind::ReadUnavailable(native::ReadUnavailable { reason })
                }
                UnavailablePath::Write => {
                    native::error::Kind::NotAdmitted(native::NotAdmitted { reason })
                }
            }
        }
        PeerError::OutcomeUnknown { cause } => {
            let reason = cause.to_string();
            let cause = match cause {
                OutcomeUnknownCause::Timeout => outcome_unknown::Cause::Timeout,
                OutcomeUnknownCause::ReplyLost => outcome_unknown::Cause::ReplyLost,
            };
            native::error::Kind::OutcomeUnknown(native::OutcomeUnknown {
                cause: cause as i32,
                reason,
            })
        }
        PeerError::FutureRevision {
            requested_revision,
            current_revision,
        } => native::error::Kind::FutureRevision(native::FutureRevision {
            requested_revision,
            current_revision,
        }),
        PeerError::RegionMismatch {
            requested_region_id,
            actual_region_id,
        } => native::error::Kind::RegionMismatch(native::RegionMismatch {
            requested_region_id,
            actual_region_id,
        }),
        PeerError::RegionNotFound { region_id } => {
            native::error::Kind::RegionNotFound(native::RegionNotFound { region_id })
        }
        PeerError::EpochMismatch {
            region_id,
            requested_epoch,
            current_epoch,
        } => native::error::Kind::EpochMismatch(native::EpochMismatch {
            region_id,
            requested_epoch: Some(native::RegionEpoch {
                version: requested_epoch.version,
                conf_ver: requested_epoch.conf_ver,
            }),
            current_epoch: Some(native::RegionEpoch {
                version: current_epoch.version,
                conf_ver: current_epoch.conf_ver,
            }),
        }),
        PeerError::KeyOutOfRegion => native::error::Kind::KeyOutOfRegion(native::KeyOutOfRegion {
            region_id,
            requested_range,
            current_range: region_description(store_meta, region_id),
        }),
        PeerError::NotLeader {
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

/// Region 描述的真实有限区间；描述缺失时返回 None，不伪造 actual 范围。
fn region_description(store_meta: &StoreMeta, region_id: u64) -> Option<native::Interval> {
    let region = store_meta.regions().get(&region_id)?;
    let KeyRange::Interval {
        start,
        end: Some(end),
    } = &region.key_range
    else {
        return None;
    };
    Some(native::Interval {
        start_key: start.clone(),
        end_key: end.clone(),
    })
}

#[cfg(test)]
#[path = "../tests/unit/service.rs"]
mod tests;
