use bytes::Bytes;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;
use kubemeta_proto::kubemeta::{self as native};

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
        .map_err(|error| invalid_argument("range", &error.to_string()))
    }
}

impl TryFrom<native::CasRequest> for TxnCommand {
    type Error = native::Error;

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

#[cfg(test)]
#[path = "../../../tests/unit/service/kv/convert.rs"]
mod tests;
