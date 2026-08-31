#![allow(dead_code)]
#![allow(unused_variables)]

// use std::sync::Arc;

// use bytes::Bytes;
// use proto::etcdserverpb::compare::TargetUnion;
// use proto::etcdserverpb::request_op::Request as RequestUnion;

use proto::etcdserverpb::kv_server::Kv;
use proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
    PutResponse, RangeRequest, RangeResponse, TxnRequest, TxnResponse,
};
use tonic::{Request, Response, Status};

// use crate::state::{PutOption, RevisionAllocator, State};

pub struct KvStore {
    // state: Arc<State>,
    // rev_alloc: Arc<RevisionAllocator>,
}

#[tonic::async_trait]
impl Kv for KvStore {
    async fn range(
        &self,
        _request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        // K8S读取操作不使用 sort/mod/create_rev/prev_kv/serializable
        // 使用 prefix/limit/rev/count_only/keys_only
        unimplemented!()
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        // 收敛到txn操作
        unimplemented!()
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        // 收敛到txn操作
        unimplemented!()
    }

    async fn txn(&self, _request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        // K8S不使用嵌套事务
        // 比较符: ModRevision/Version 等于特定版本
        // 成功分支: put/delete_range; 确定只使用单点delete
        // 失败分支: get; 返回最新数据

        //         | 模板                | compare                 | then / else           |
        // | ----------------- | ----------------------- | --------------------- |
        // | Create            | ModRevision(key) == 0 | put                   |
        // | Guaranteed Update | ModRevision(key) == n | put / else get    |
        // | Delete            | ModRevision(key) == n | delete / else get |
        // | Version compare   | Version(key) == v     | put / else get    |

        unimplemented!()
        // let request = _request.into_inner();
        // if request.compare.len() != 1 || request.success.len() != 1 || request.failure.len() != 1 {
        //     return Err(Status::invalid_argument(format!(
        //         "txn only support 1 compare, 1 success, 1 failure, but got {} compare, {} success, {} failure",
        //         request.compare.len(),
        //         request.success.len(),
        //         request.failure.len()
        //     )));
        // }

        // let mut put_opt = PutOption::default();

        // match request.compare[0].target_union.as_ref().unwrap() {
        //     TargetUnion::ModRevision(rev) => {
        //         put_opt.with_revision = *rev;
        //     }
        //     TargetUnion::Version(version) => {
        //         put_opt.with_version = *version;
        //     }
        //     _ => {
        //         return Err(Status::invalid_argument(format!(
        //             "txn only support compare target ModRevision or Version, but got {:?}",
        //             request.compare[0].target
        //         )));
        //     }
        // }

        // // 校验失败分支,默认单点回读,不需要传参数
        // let mut failure_read = false;
        // if !request.failure.is_empty() {
        //     match request.failure[0].request.as_ref().unwrap() {
        //         RequestUnion::RequestRange(range) => {
        //             if !range.range_end.is_empty() || range.limit != 1 {
        //                 return Err(Status::invalid_argument(format!(
        //                     "txn failure branch only support single point range request, but got range_end={}, limit={}",
        //                     String::from_utf8_lossy(&range.range_end),
        //                     range.limit
        //                 )));
        //             }
        //             failure_read = true;
        //         }
        //         _ => {
        //             return Err(Status::invalid_argument(format!(
        //                 "txn failure branch only support range request, but got {:?}",
        //                 request.failure[0].request
        //             )));
        //         }
        //     }
        // }

        // let result = match request.success[0].request.unwrap() {
        //     RequestUnion::RequestPut(put) => self.state.put(
        //         put.key,
        //         Some(Bytes::from(put.value)),
        //         self.rev_alloc.allocate(),
        //         put_opt,
        //     ),
        //     RequestUnion::RequestDeleteRange(del) => {
        //         self.state
        //             .put(del.key, None, self.rev_alloc.allocate(), put_opt)
        //     }
        //     _ => {
        //         return Err(Status::invalid_argument(format!(
        //             "txn success branch only support put or delete_range request, but got {:?}",
        //             request.success[0].request
        //         )));
        //     }
        // };

        // Ok(Response::new(TxnResponse {
        //     header: None,
        //     succeeded: true,
        //     responses: vec![],
        // }))
    }

    async fn compact(
        &self,
        _request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        unimplemented!()
    }
}
