#![allow(dead_code)]
#![allow(unused_variables)]

use std::pin::Pin;

use bytes::Bytes;
use proto::etcdserverpb::watch_request::RequestUnion;
use proto::etcdserverpb::watch_server::Watch;
use proto::etcdserverpb::{WatchRequest, WatchResponse};
use tonic::codegen::tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::command::{WatchCommand, WatchCreateCommand};

pub struct WatchStore {}

#[tonic::async_trait]
impl Watch for WatchStore {
    type WatchStream = Pin<Box<dyn Stream<Item = Result<WatchResponse, Status>> + Send + 'static>>;

    async fn watch(
        &self,
        _request: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        unimplemented!()
    }
}

impl TryFrom<WatchRequest> for WatchCommand {
    type Error = Status;

    fn try_from(request: WatchRequest) -> Result<Self, Self::Error> {
        match request.request_union {
            Some(RequestUnion::CreateRequest(create)) => {
                if create.key.is_empty() {
                    return Err(Status::invalid_argument("watch key must not be empty"));
                }
                // Wire 0 means "now"; negative revisions have no such meaning, while Kubernetes
                // turns its internal -1 into wire 0 via initialRev + 1. Sources:
                // https://github.com/etcd-io/etcd/blob/v3.6.5/api/etcdserverpb/rpc.proto#L773-L787
                // https://github.com/etcd-io/etcd/commit/afeab20ac5f8e8ff2125d6c8524059572b04b6b2
                // https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go#L345-L388
                if create.start_revision < 0 {
                    return Err(Status::invalid_argument(
                        "watch start revision must not be negative",
                    ));
                }
                if !create.filters.is_empty() {
                    return Err(Status::invalid_argument("watch filters are not supported"));
                }
                if create.watch_id != 0 {
                    return Err(Status::invalid_argument(
                        "client-assigned watch IDs are not supported",
                    ));
                }
                if create.fragment {
                    return Err(Status::invalid_argument(
                        "fragmented watch responses are not supported",
                    ));
                }

                Ok(Self::Create(WatchCreateCommand {
                    key: Bytes::from(create.key),
                    range_end: Bytes::from(create.range_end),
                    start_revision: create.start_revision,
                    progress_notify: create.progress_notify,
                    prev_kv: create.prev_kv,
                }))
            }
            Some(RequestUnion::ProgressRequest(_)) => Ok(Self::Progress),
            Some(RequestUnion::CancelRequest(cancel)) if cancel.watch_id >= 0 => Ok(Self::Cancel {
                watch_id: cancel.watch_id,
            }),
            Some(RequestUnion::CancelRequest(_)) => Err(Status::invalid_argument(
                "watch cancel ID must not be negative",
            )),
            None => Err(Status::invalid_argument(
                "watch request operation is missing",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    mod command {
        mod watch {
            use proto::etcdserverpb::watch_request::RequestUnion;
            use proto::etcdserverpb::{
                WatchCancelRequest, WatchCreateRequest, WatchProgressRequest,
            };

            use super::super::super::*;
            use crate::command::WatchCommand;

            fn assert_invalid_create(mutate: impl FnOnce(&mut WatchCreateRequest)) {
                let mut create = WatchCreateRequest {
                    key: b"k".to_vec(),
                    ..Default::default()
                };
                mutate(&mut create);
                let error = WatchCommand::try_from(WatchRequest {
                    request_union: Some(RequestUnion::CreateRequest(create)),
                })
                .unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
            }

            #[test]
            fn test_watch_create() {
                let create = WatchCommand::try_from(WatchRequest {
                    request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                        key: b"/registry/pods/".to_vec(),
                        range_end: b"/registry/pods0".to_vec(),
                        start_revision: 42,
                        progress_notify: true,
                        prev_kv: true,
                        ..Default::default()
                    })),
                })
                .unwrap();

                let WatchCommand::Create(create) = create else {
                    panic!("expected create command");
                };
                assert_eq!(create.key.as_ref(), b"/registry/pods/");
                assert_eq!(create.range_end.as_ref(), b"/registry/pods0");
                assert_eq!(create.start_revision, 42);
                assert!(create.progress_notify);
                assert!(create.prev_kv);
            }

            #[test]
            fn test_watch_cancel() {
                assert_eq!(
                    WatchCommand::try_from(WatchRequest {
                        request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                            watch_id: 0,
                        })),
                    })
                    .unwrap(),
                    WatchCommand::Cancel { watch_id: 0 }
                );
            }

            #[test]
            fn test_watch_progress() {
                assert_eq!(
                    WatchCommand::try_from(WatchRequest {
                        request_union: Some(RequestUnion::ProgressRequest(WatchProgressRequest {})),
                    })
                    .unwrap(),
                    WatchCommand::Progress
                );
            }

            #[test]
            fn test_watch_unsupported() {
                assert_invalid_create(|create| create.key.clear());
                assert_invalid_create(|create| create.start_revision = -1);
                assert_invalid_create(|create| create.filters = vec![0]);
                assert_invalid_create(|create| create.watch_id = 1);
                assert_invalid_create(|create| create.fragment = true);

                let error = WatchCommand::try_from(WatchRequest {
                    request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                        watch_id: -1,
                    })),
                })
                .unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);

                let error = WatchCommand::try_from(WatchRequest {
                    request_union: None,
                })
                .unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
            }
        }
    }
}
