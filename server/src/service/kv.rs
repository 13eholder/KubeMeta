use std::sync::Arc;

use proto::etcdserverpb::kv_server::Kv;
use proto::etcdserverpb::response_op::Response as ResponseUnion;
use proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
    PutResponse, RangeRequest, RangeResponse, ResponseOp, TxnRequest, TxnResponse,
};
use proto::mvccpb::KeyValue as ProtoKeyValue;
use tonic::{Request, Response, Status};

use crate::command::{KeyValue, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome, TxnResult};
use crate::node::{NodeStorage, StoreMeta};
use crate::service::{command_meta, peer_status, response_header};

mod convert;

pub struct KvStore {
    node: Arc<NodeStorage>,
}

impl KvStore {
    pub(crate) fn new(node: Arc<NodeStorage>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl Kv for KvStore {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let mut request = request.into_inner();
        let meta = command_meta(request.header.take());
        let command = RangeCommand::try_from(request)?;
        let region_id = meta.region_id;
        let outcome = self.node.range(meta, command).await.map_err(peer_status)?;
        Ok(Response::new(range_response(
            self.node.store_meta(),
            region_id,
            outcome,
        )))
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        Err(Status::unimplemented("KV Put is not implemented"))
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("KV DeleteRange is not implemented"))
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let mut request = request.into_inner();
        let meta = command_meta(request.header.take());
        let command = TxnCommand::try_from(request)?;
        let region_id = meta.region_id;
        let outcome = self.node.txn(meta, command).await.map_err(peer_status)?;
        Ok(Response::new(txn_response(
            self.node.store_meta(),
            region_id,
            outcome,
        )))
    }

    async fn compact(
        &self,
        _request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        Err(Status::unimplemented("KV Compact is not implemented"))
    }
}

fn proto_key_value(value: KeyValue) -> ProtoKeyValue {
    ProtoKeyValue {
        key: value.key.to_vec(),
        create_revision: value.create_revision,
        mod_revision: value.mod_revision,
        value: value.value.unwrap_or_default().to_vec(),
        version: value.version,
        lease: 0,
    }
}

fn range_response(store_meta: &StoreMeta, region_id: u64, outcome: RangeOutcome) -> RangeResponse {
    RangeResponse {
        header: Some(response_header(
            store_meta,
            region_id,
            outcome.revision,
            outcome.raft_term,
        )),
        kvs: outcome
            .result
            .kvs
            .into_iter()
            .map(proto_key_value)
            .collect(),
        more: outcome.result.more,
        count: outcome.result.count,
    }
}

fn txn_response(store_meta: &StoreMeta, region_id: u64, outcome: TxnOutcome) -> TxnResponse {
    let header = response_header(store_meta, region_id, outcome.revision, outcome.raft_term);
    let (succeeded, responses) = match outcome.result {
        TxnResult::AppliedPut(_) => (
            true,
            vec![ResponseOp {
                response: Some(ResponseUnion::ResponsePut(PutResponse {
                    header: Some(header),
                    prev_kv: None,
                })),
            }],
        ),
        TxnResult::AppliedDelete(_) => (
            true,
            vec![ResponseOp {
                response: Some(ResponseUnion::ResponseDeleteRange(DeleteRangeResponse {
                    header: Some(header),
                    deleted: 1,
                    prev_kvs: Vec::new(),
                })),
            }],
        ),
        TxnResult::FailedNothing => (false, Vec::new()),
        TxnResult::FailedReadCurrent(current) => {
            let count = i64::from(current.is_some());
            (
                false,
                vec![ResponseOp {
                    response: Some(ResponseUnion::ResponseRange(RangeResponse {
                        header: Some(header),
                        kvs: current.into_iter().map(proto_key_value).collect(),
                        more: false,
                        count,
                    })),
                }],
            )
        }
    };
    TxnResponse {
        header: Some(header),
        succeeded,
        responses,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/service/kv.rs"]
mod tests;
