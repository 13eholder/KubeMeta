use bytes::Bytes;
use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use proto::etcdserverpb::range_request::{SortOrder, SortTarget};
use proto::etcdserverpb::request_op::Request as RequestUnion;
use proto::etcdserverpb::{
    CompactionRequest, Compare as ProtoCompare, DeleteRangeRequest, RangeRequest, RequestOp,
    TxnRequest,
};
use tonic::Status;

use crate::command::{
    CompactCommand, DeleteCommand, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure,
    TxnOption, TxnSuccess,
};

impl TryFrom<RangeRequest> for RangeCommand {
    type Error = Status;

    fn try_from(request: RangeRequest) -> Result<Self, Self::Error> {
        let limit = usize::try_from(request.limit)
            .map_err(|_| Status::invalid_argument("range limit must not be negative"))?;
        if request.sort_order != SortOrder::None as i32
            || request.sort_target != SortTarget::Key as i32
        {
            return Err(Status::invalid_argument("range sorting is not supported"));
        }
        if request.serializable {
            return Err(Status::invalid_argument(
                "serializable range is not supported",
            ));
        }
        if request.min_mod_revision != 0
            || request.max_mod_revision != 0
            || request.min_create_revision != 0
            || request.max_create_revision != 0
        {
            return Err(Status::invalid_argument(
                "range revision filters are not supported",
            ));
        }

        RangeCommand::new(
            Bytes::from(request.key),
            Bytes::from(request.range_end),
            RangeOption {
                at_revision: request.revision,
                limit,
                count_only: request.count_only,
                keys_only: request.keys_only,
            },
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))
    }
}

impl TryFrom<DeleteRangeRequest> for DeleteCommand {
    type Error = Status;

    fn try_from(request: DeleteRangeRequest) -> Result<Self, Self::Error> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("delete key must not be empty"));
        }
        if !request.range_end.is_empty() || request.prev_kv {
            return Err(Status::invalid_argument("delete only accepts a single key"));
        }

        Ok(Self)
    }
}

impl TryFrom<TxnRequest> for TxnCommand {
    type Error = Status;

    fn try_from(request: TxnRequest) -> Result<Self, Self::Error> {
        if request.compare.len() != 1 {
            return Err(Status::invalid_argument(
                "txn must contain exactly one compare",
            ));
        }
        if request.success.len() != 1 {
            return Err(Status::invalid_argument(
                "txn must contain exactly one success operation",
            ));
        }
        // failure可以为空,对应创建操作
        if request.failure.len() > 1 {
            return Err(Status::invalid_argument(
                "txn must contain at most one failure operation",
            ));
        }

        let (key, option) = convert_compare(request.compare.into_iter().next().unwrap())?;
        let success = convert_success(request.success.into_iter().next().unwrap(), key.as_ref())?;
        let failure = convert_failure(request.failure, key.as_ref())?;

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
            return Err(Status::invalid_argument(
                "txn does not match a Kubernetes write shape",
            ));
        }

        Ok(Self {
            key,
            option,
            success,
            failure,
        })
    }
}

impl TryFrom<CompactionRequest> for CompactCommand {
    type Error = Status;

    fn try_from(request: CompactionRequest) -> Result<Self, Self::Error> {
        if request.revision <= 0 {
            return Err(Status::invalid_argument(
                "compaction revision must be positive",
            ));
        }
        if request.physical {
            return Err(Status::invalid_argument(
                "physical compaction is not supported",
            ));
        }

        Ok(Self {
            revision: request.revision,
        })
    }
}

fn convert_compare(compare: ProtoCompare) -> Result<(Bytes, TxnOption), Status> {
    if compare.result != CompareResult::Equal as i32 {
        return Err(Status::invalid_argument(
            "txn only supports equality compare",
        ));
    }
    if compare.key.is_empty() {
        return Err(Status::invalid_argument(
            "txn compare key must not be empty",
        ));
    }
    if !compare.range_end.is_empty() {
        return Err(Status::invalid_argument(
            "txn range compare is not supported",
        ));
    }

    let command = match (compare.target, compare.target_union) {
        (target, Some(TargetUnion::ModRevision(revision)))
            if target == CompareTarget::Mod as i32 && revision >= 0 =>
        {
            TxnOption::IfModRevision(revision)
        }
        (target, Some(TargetUnion::Version(version)))
            if target == CompareTarget::Version as i32 && version >= 0 =>
        {
            TxnOption::IfVersion(version)
        }
        _ => {
            return Err(Status::invalid_argument(
                "txn compare must contain a matching mod revision or version target",
            ));
        }
    };

    Ok((Bytes::from(compare.key), command))
}

fn convert_success(operation: RequestOp, key: &[u8]) -> Result<TxnSuccess, Status> {
    match operation.request {
        Some(RequestUnion::RequestPut(put)) => {
            if put.key != key {
                return Err(Status::invalid_argument(
                    "txn success key must match compare key",
                ));
            }
            if put.prev_kv || put.ignore_value || put.ignore_lease {
                return Err(Status::invalid_argument(
                    "txn put options are not supported",
                ));
            }
            if put.lease != 0 {
                return Err(Status::invalid_argument("txn put lease is not supported"));
            }

            Ok(TxnSuccess::Put(PutCommand {
                value: Bytes::from(put.value),
                lease_id: put.lease,
            }))
        }
        Some(RequestUnion::RequestDeleteRange(delete)) => {
            let same_key = delete.key == key;
            let delete = DeleteCommand::try_from(delete)?;
            if !same_key {
                return Err(Status::invalid_argument(
                    "txn success key must match compare key",
                ));
            }

            Ok(TxnSuccess::Delete(delete))
        }
        _ => Err(Status::invalid_argument(
            "txn success must be put or delete",
        )),
    }
}

fn convert_failure(failure: Vec<RequestOp>, key: &[u8]) -> Result<TxnFailure, Status> {
    let Some(operation) = failure.into_iter().next() else {
        return Ok(TxnFailure::Nothing);
    };
    let Some(RequestUnion::RequestRange(range)) = operation.request else {
        return Err(Status::invalid_argument(
            "txn failure must be a range request",
        ));
    };
    if range.key.as_slice() != key
        || !range.range_end.is_empty()
        || range.limit != 0
        || range.revision != 0
        || range.sort_order != SortOrder::None as i32
        || range.sort_target != SortTarget::Key as i32
        || range.serializable
        || range.count_only
        || range.keys_only
        || range.min_mod_revision != 0
        || range.max_mod_revision != 0
        || range.min_create_revision != 0
        || range.max_create_revision != 0
    {
        return Err(Status::invalid_argument(
            "txn failure must read the latest value of the compare key",
        ));
    }

    Ok(TxnFailure::ReadCurrent)
}

#[cfg(test)]
#[path = "../../../tests/unit/service/kv/convert.rs"]
mod tests;
