use std::sync::Arc;

use kubemeta_proto::kubemeta::kv_server::Kv;
use kubemeta_proto::kubemeta::{self as native};
use tonic::{Request, Response, Status};

use crate::command::{
    RangeCommand, TxnCommand, UnavailablePath, cas_error, cas_response, command_meta,
    execution_error, range_error, range_response,
};
use crate::node::NodeStorage;

pub struct KvStore {
    node: Arc<NodeStorage>,
}

impl KvStore {
    pub(crate) fn new(node: Arc<NodeStorage>) -> Self {
        Self { node }
    }
}

/// 原生 KV 服务：业务失败编码进响应头并返回 gRPC OK，只有传输/解码失败
/// 由 tonic 以 status 表达。
#[tonic::async_trait]
impl Kv for KvStore {
    async fn range(
        &self,
        request: Request<native::RangeRequest>,
    ) -> Result<Response<native::RangeResponse>, Status> {
        let mut request = request.into_inner();
        let store_meta = self.node.store_meta();
        let cluster_id = store_meta.cluster_id;
        let store_id = store_meta.store_id;
        let header = request.header.take();
        let context = request.context.take();
        // KeyOut 诊断需要请求形状；Bytes 引用计数浅拷贝，不深复制消息。
        let requested_range = request.range.clone();
        let meta = match command_meta(header, context, cluster_id) {
            Ok(meta) => meta,
            Err(error) => return Ok(Response::new(range_error(cluster_id, error))),
        };
        let command = match RangeCommand::try_from(request) {
            Ok(command) => command,
            Err(error) => return Ok(Response::new(range_error(cluster_id, error))),
        };

        let region_id = meta.region_id;
        match self.node.range(meta, command).await {
            Ok(outcome) => Ok(Response::new(range_response(
                cluster_id, store_id, region_id, outcome,
            ))),
            Err(error) => {
                let current_range = store_meta
                    .regions()
                    .get(&region_id)
                    .map(|region| &region.key_range);
                let error = execution_error(
                    error,
                    region_id,
                    requested_range,
                    current_range,
                    UnavailablePath::Read,
                );
                Ok(Response::new(range_error(cluster_id, error)))
            }
        }
    }

    async fn compare_and_mutate(
        &self,
        request: Request<native::CasRequest>,
    ) -> Result<Response<native::CasResponse>, Status> {
        let mut request = request.into_inner();
        let store_meta = self.node.store_meta();
        let cluster_id = store_meta.cluster_id;
        let store_id = store_meta.store_id;
        let header = request.header.take();
        let context = request.context.take();
        // 同上：KeyOut 诊断保留请求 key 的浅拷贝。
        let requested_key = request.key.clone();
        let meta = match command_meta(header, context, cluster_id) {
            Ok(meta) => meta,
            Err(error) => return Ok(Response::new(cas_error(cluster_id, error))),
        };
        let command = match TxnCommand::try_from(request) {
            Ok(command) => command,
            Err(error) => return Ok(Response::new(cas_error(cluster_id, error))),
        };

        let region_id = meta.region_id;
        match self.node.txn(meta, command).await {
            Ok(outcome) => Ok(Response::new(cas_response(
                cluster_id, store_id, region_id, outcome,
            ))),
            Err(error) => {
                let current_range = store_meta
                    .regions()
                    .get(&region_id)
                    .map(|region| &region.key_range);
                let error = execution_error(
                    error,
                    region_id,
                    Some(native::KeyRange {
                        kind: Some(native::key_range::Kind::PointKey(requested_key)),
                    }),
                    current_range,
                    UnavailablePath::Write,
                );
                Ok(Response::new(cas_error(cluster_id, error)))
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/service/kv.rs"]
mod tests;
