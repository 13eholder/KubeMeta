use bytes::Bytes;
use proto::kubemetapb::cas_condition::Kind as ConditionKind;
use proto::kubemetapb::cas_mutation::Kind as MutationKind;
use proto::kubemetapb::key_range::Kind as KeyKind;
use proto::kubemetapb::{self as native};

use crate::command::{
    DeleteCommand, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption,
    TxnSuccess,
};
use crate::service::invalid_argument;

impl TryFrom<native::RangeRequest> for RangeCommand {
    type Error = native::Error;

    fn try_from(request: native::RangeRequest) -> Result<Self, Self::Error> {
        let limit = usize::try_from(request.limit)
            .map_err(|_| invalid_argument("limit", "range limit must not be negative"))?;
        // 只接受有限请求形状：Point 或带 present 上界的 Interval；
        // absent 上界是无界请求，本轮不支持。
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

        // 空 key 用结构化 field "key" 定位（与 CAS 一致），兼容层据此无需匹配
        // 自由文本即可映射 EmptyKey；其余区间边界/形状诊断保持 "range*"。
        if key.is_empty() {
            return Err(invalid_argument("key", "range key must not be empty"));
        }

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
        .map_err(|error| invalid_argument("range", &error.to_string()))
    }
}

impl TryFrom<native::CasRequest> for TxnCommand {
    type Error = native::Error;

    fn try_from(request: native::CasRequest) -> Result<Self, Self::Error> {
        if request.key.is_empty() {
            return Err(invalid_argument("key", "cas key must not be empty"));
        }

        let option = match request.condition.and_then(|condition| condition.kind) {
            Some(ConditionKind::ModRevision(revision)) if revision >= 0 => {
                TxnOption::IfModRevision(revision)
            }
            Some(ConditionKind::Version(version)) if version >= 0 => TxnOption::IfVersion(version),
            _ => {
                return Err(invalid_argument(
                    "condition",
                    "cas condition must be a non-negative mod revision or version",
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

        // 唯一受支持的四行矩阵；其余 union 可表达的组合同样拒绝。
        let supported_shape = match (&option, &success, failure) {
            (TxnOption::IfModRevision(0), TxnSuccess::Put(_), TxnFailure::Nothing) => true,
            (TxnOption::IfModRevision(_), TxnSuccess::Put(_), TxnFailure::ReadCurrent) => true,
            (
                TxnOption::IfModRevision(revision),
                TxnSuccess::Delete(_),
                TxnFailure::ReadCurrent,
            ) => *revision > 0,
            (TxnOption::IfVersion(_), TxnSuccess::Put(_), TxnFailure::ReadCurrent) => true,
            _ => false,
        };
        if !supported_shape {
            return Err(invalid_argument(
                "cas",
                "cas request does not match a supported mutation shape",
            ));
        }

        Ok(Self {
            key: request.key,
            option,
            success,
            failure,
        })
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/service/kv/convert.rs"]
mod tests;
