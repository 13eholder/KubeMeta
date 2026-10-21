use std::sync::Arc;

use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;
use kubemeta_proto::kubemeta::kv_server::Kv;
use kubemeta_proto::kubemeta::{self as native};
use tonic::{Request, Response, Status};

use crate::command::{KeyValue, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome, TxnResult};
use crate::context::StoreMeta;
use crate::node::NodeStorage;
use crate::service::{UnavailablePath, command_meta, peer_error, response_header, result_meta};

mod convert;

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
        let header = request.header.take();
        let context = request.context.take();
        // KeyOut 诊断需要请求形状；Bytes 引用计数浅拷贝，不深复制消息。
        let requested_range = request.range.clone();
        let meta = match command_meta(header, context, store_meta) {
            Ok(meta) => meta,
            Err(error) => return Ok(Response::new(range_error(store_meta, error))),
        };
        let command = match RangeCommand::try_from(request) {
            Ok(command) => command,
            Err(error) => return Ok(Response::new(range_error(store_meta, error))),
        };

        let region_id = meta.region_id;
        match self.node.range(meta, command).await {
            Ok(outcome) => Ok(Response::new(range_response(
                store_meta, region_id, outcome,
            ))),
            Err(error) => Ok(Response::new(range_error(
                store_meta,
                peer_error(
                    error,
                    store_meta,
                    region_id,
                    requested_range,
                    UnavailablePath::Read,
                ),
            ))),
        }
    }

    async fn compare_and_mutate(
        &self,
        request: Request<native::CasRequest>,
    ) -> Result<Response<native::CasResponse>, Status> {
        let mut request = request.into_inner();
        let store_meta = self.node.store_meta();
        let header = request.header.take();
        let context = request.context.take();
        // 同上：KeyOut 诊断保留请求 key 的浅拷贝。
        let requested_key = request.key.clone();
        let meta = match command_meta(header, context, store_meta) {
            Ok(meta) => meta,
            Err(error) => return Ok(Response::new(cas_error(store_meta, error))),
        };
        let command = match TxnCommand::try_from(request) {
            Ok(command) => command,
            Err(error) => return Ok(Response::new(cas_error(store_meta, error))),
        };

        let region_id = meta.region_id;
        match self.node.txn(meta, command).await {
            Ok(outcome) => Ok(Response::new(cas_response(store_meta, region_id, outcome))),
            Err(error) => Ok(Response::new(cas_error(
                store_meta,
                peer_error(
                    error,
                    store_meta,
                    region_id,
                    Some(native::KeyRange {
                        kind: Some(KeyKind::PointKey(requested_key)),
                    }),
                    UnavailablePath::Write,
                ),
            ))),
        }
    }
}

/// 错误 Range 响应：header 携带 typed error，不带 execution/result。
fn range_error(store_meta: &StoreMeta, error: native::Error) -> native::RangeResponse {
    native::RangeResponse {
        header: Some(response_header(store_meta, Some(error))),
        execution: None,
        result: None,
    }
}

/// 错误 CAS 响应：同上。
fn cas_error(store_meta: &StoreMeta, error: native::Error) -> native::CasResponse {
    native::CasResponse {
        header: Some(response_header(store_meta, Some(error))),
        execution: None,
        result: None,
    }
}

fn range_response(
    store_meta: &StoreMeta,
    region_id: u64,
    outcome: RangeOutcome,
) -> native::RangeResponse {
    native::RangeResponse {
        header: Some(response_header(store_meta, None)),
        execution: Some(result_meta(
            store_meta,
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
fn cas_response(
    store_meta: &StoreMeta,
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
        header: Some(response_header(store_meta, None)),
        execution: Some(result_meta(
            store_meta,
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
#[path = "../../tests/unit/service/kv.rs"]
mod tests;
