use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use proto::etcdserverpb::kv_client::KvClient;
use proto::etcdserverpb::lease_client::LeaseClient;
use proto::etcdserverpb::maintenance_client::MaintenanceClient;
use proto::etcdserverpb::request_op::Request as RequestUnion;
use proto::etcdserverpb::response_op::Response as ResponseUnion;
use proto::etcdserverpb::watch_client::WatchClient;
use proto::etcdserverpb::{
    Compare, LeaseGrantRequest, PutRequest, RangeRequest, RequestOp, StatusRequest, TxnRequest,
    WatchRequest,
};
use server::{Server, ServerConfig};
use tokio::sync::oneshot;
use tonic::Code;
use tonic::codegen::tokio_stream;
use tonic::transport::Endpoint;

const KEY: &[u8] = b"/registry/pods/default/pod-a";

fn compare(mod_revision: i64) -> Compare {
    Compare {
        result: CompareResult::Equal as i32,
        target: CompareTarget::Mod as i32,
        key: KEY.to_vec(),
        target_union: Some(TargetUnion::ModRevision(mod_revision)),
        ..Default::default()
    }
}

fn put(value: &[u8]) -> RequestOp {
    RequestOp {
        request: Some(RequestUnion::RequestPut(PutRequest {
            key: KEY.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        })),
    }
}

fn get() -> RequestOp {
    RequestOp {
        request: Some(RequestUnion::RequestRange(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })),
    }
}

fn txn(compare_revision: i64, value: &[u8], failure: Vec<RequestOp>) -> TxnRequest {
    TxnRequest {
        compare: vec![compare(compare_revision)],
        success: vec![put(value)],
        failure,
    }
}

#[tokio::test]
async fn test_server_txn_range() {
    let server = Server::bind(ServerConfig {
        listen_address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    })
    .await
    .unwrap();
    let address = server.local_addr();
    assert_ne!(address.port(), 0);

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let server_task = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));

    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut kv = KvClient::new(channel.clone());

    let created = kv
        .txn(txn(0, b"v1", Vec::new()))
        .await
        .unwrap()
        .into_inner();
    assert!(created.succeeded);
    let created_revision = created.header.as_ref().unwrap().revision;
    assert!(created_revision > 0);
    let Some(ResponseUnion::ResponsePut(response)) = created.responses[0].response.as_ref() else {
        panic!("create must return a put response");
    };
    assert_eq!(response.header.as_ref().unwrap().revision, created_revision);

    let range = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(range.header.as_ref().unwrap().revision, created_revision);
    assert_eq!(range.kvs.len(), 1);
    assert_eq!(range.kvs[0].value, b"v1");

    let failed = kv
        .txn(txn(created_revision.saturating_add(10), b"v2", vec![get()]))
        .await
        .unwrap()
        .into_inner();
    assert!(!failed.succeeded);
    assert_eq!(failed.header.as_ref().unwrap().revision, created_revision);
    let Some(ResponseUnion::ResponseRange(response)) = failed.responses[0].response.as_ref() else {
        panic!("compare failure must return a range response");
    };
    assert_eq!(response.header.as_ref().unwrap().revision, created_revision);
    assert_eq!(response.kvs[0].value, b"v1");

    let future = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            revision: created_revision.saturating_add(1),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(future.code(), Code::OutOfRange);
    assert_eq!(
        future.message(),
        "etcdserver: mvcc: required revision is a future revision"
    );

    let mut leased = txn(created_revision, b"v2", vec![get()]);
    let Some(RequestUnion::RequestPut(put)) = leased.success[0].request.as_mut() else {
        panic!("leased transaction must contain put");
    };
    put.lease = 7;
    let lease_put_error = kv.txn(leased).await.unwrap_err();
    assert_eq!(lease_put_error.code(), Code::InvalidArgument);

    let updated = kv
        .txn(txn(created_revision, b"v2", vec![get()]))
        .await
        .unwrap()
        .into_inner();
    assert!(updated.succeeded);
    let updated_revision = updated.header.as_ref().unwrap().revision;
    assert!(updated_revision > created_revision);

    let historical = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            revision: created_revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        historical.header.as_ref().unwrap().revision,
        updated_revision
    );
    assert_eq!(historical.count, 1);
    assert!(!historical.more);
    assert_eq!(historical.kvs, range.kvs);

    let current = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.header.as_ref().unwrap().revision, updated_revision);
    assert_eq!(current.kvs.len(), 1);
    assert_eq!(current.kvs[0].value, b"v2");
    assert_eq!(current.kvs[0].create_revision, created_revision);
    assert_eq!(current.kvs[0].mod_revision, updated_revision);
    assert_eq!(current.kvs[0].version, 2);

    let put_error = kv.put(PutRequest::default()).await.unwrap_err();
    assert_eq!(put_error.code(), Code::Unimplemented);

    let mut lease = LeaseClient::new(channel.clone());
    let lease_error = lease
        .lease_grant(LeaseGrantRequest { ttl: 60, id: 0 })
        .await
        .unwrap_err();
    assert_eq!(lease_error.code(), Code::Unimplemented);

    let mut maintenance = MaintenanceClient::new(channel.clone());
    let maintenance_error = maintenance.status(StatusRequest {}).await.unwrap_err();
    assert_eq!(maintenance_error.code(), Code::Unimplemented);

    let mut watch = WatchClient::new(channel);
    let watch_error = watch
        .watch(tokio_stream::iter(Vec::<WatchRequest>::new()))
        .await
        .unwrap_err();
    assert_eq!(watch_error.code(), Code::Unimplemented);

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}
