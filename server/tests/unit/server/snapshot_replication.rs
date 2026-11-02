use std::path::{Path, PathBuf};

use super::*;
use crate::command::{
    DeleteCommand, KeyValue, PutCommand, RaftCommand, RaftOutcome, RangeCommand, RangeOption,
    TxnCommand, TxnFailure, TxnOption, TxnSuccess,
};
use crate::raft::{RaftGroup, wire};

const WAIT: Duration = Duration::from_secs(30);
const CHUNK_BYTES: usize = 2 * 1024 * 1024 + 17;
const INSTALL_TIMEOUT_MS: u64 = 7_321;
const KEY: &[u8] = b"/registry/pods/default/history";

struct Chunk {
    envelope: native::RaftEnvelope,
    meta: SnapshotMeta<u64, Member>,
    offset: u64,
    bytes: usize,
    done: bool,
}

struct ObservedRaft {
    service: RaftService,
    chunks: Arc<Mutex<Vec<Chunk>>>,
}

#[tonic::async_trait]
impl Raft for ObservedRaft {
    async fn vote(
        &self,
        request: Request<native::RaftVoteRequest>,
    ) -> Result<Response<native::RaftVoteResponse>, Status> {
        self.service.vote(request).await
    }

    async fn append_entries(
        &self,
        request: Request<native::RaftAppendEntriesRequest>,
    ) -> Result<Response<native::RaftAppendEntriesResponse>, Status> {
        self.service.append_entries(request).await
    }

    async fn install_snapshot(
        &self,
        request: Request<native::RaftInstallSnapshotRequest>,
    ) -> Result<Response<native::RaftInstallSnapshotResponse>, Status> {
        let rpc = wire::decode_install_snapshot_request(&request.get_ref().payload)
            .map_err(wire_status)?;
        self.chunks.lock().unwrap().push(Chunk {
            envelope: request.get_ref().envelope.unwrap(),
            meta: rpc.meta,
            offset: rpc.offset,
            bytes: rpc.data.len(),
            done: rpc.done,
        });
        self.service.install_snapshot(request).await
    }
}

struct Replica {
    node: Arc<NodeStorage>,
    peer_shutdown: Option<oneshot::Sender<()>>,
    peer_task: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    peer_addr: SocketAddr,
    tso: crate::node::test_support::TsoFixture,
    data_dir: PathBuf,
    snap_dir: PathBuf,
}

impl Replica {
    async fn open(
        id: u64,
        peers: &BTreeMap<u64, Store>,
        socket: TcpSocket,
        chunks: Option<Arc<Mutex<Vec<Chunk>>>>,
    ) -> Self {
        assert_eq!(
            peers[&id].peer_address,
            socket.local_addr().unwrap().to_string()
        );
        let mut config = configs();
        config.cluster.bootstrap = false;
        config.raft.snapshot_logs = 100_000;
        config.raft.snapshot_chunk_bytes = CHUNK_BYTES;
        config.raft.install_snapshot_timeout_ms = INSTALL_TIMEOUT_MS;
        config.raft.region_start_timeout_ms = 200;
        let data_dir = config.storage.data_dir.clone();
        let snap_dir = config.storage.snap_dir.clone();
        let mut store_meta = StoreMeta::new(CLUSTER, id);
        store_meta.add_region(crate::command::Region {
            region_id: 1,
            range: crate::command::Interval {
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
            },
            epoch: crate::command::RegionEpoch::default(),
            peers: peers
                .iter()
                .map(|(&peer_id, store)| crate::command::Peer {
                    peer_id,
                    store_id: store.store_id,
                })
                .collect(),
        });
        let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
        let ctx = Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        });
        let storage = SharedStorage::open(&data_dir).unwrap();
        let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
        for store in peers.values() {
            tso.register(store).await;
        }
        let snapshots = crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone());
        let node = Arc::new(NodeStorage::new(
            ctx,
            storage,
            snapshots,
            tso.heartbeats(),
            tso.scheduler(),
            crate::command::Store {
                store_id: 1,
                client_address: String::from("127.0.0.1:0"),
                peer_address: String::from("127.0.0.1:0"),
            },
            crate::node::SchedulerPorts {
                revisions: revision_rx,
                addresses: address_rx,
            },
        ));
        let peer_addr = socket.local_addr().unwrap();
        let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
        let (peer_shutdown, peer_task) = if let Some(chunks) = chunks {
            let service = RaftServer::new(ObservedRaft {
                service: RaftService::new(node.clone()),
                chunks,
            });
            let (shutdown, signal) = oneshot::channel();
            let task = tokio::spawn(
                TonicServer::builder()
                    .add_service(service)
                    .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                        let _ = signal.await;
                    }),
            );
            (Some(shutdown), task)
        } else {
            PeerServer::serve(listener, node.clone()).into_parts()
        };
        let _ = node.start(tso.stop_receiver()).await;
        Self {
            node,
            peer_shutdown,
            peer_task,
            peer_addr,
            tso,
            data_dir,
            snap_dir,
        }
    }

    fn group(&self) -> RaftGroup {
        self.node.registered_raft_group_for_test(1).unwrap()
    }

    async fn close(self) {
        let Replica {
            node,
            peer_shutdown,
            peer_task,
            peer_addr,
            tso,
            data_dir,
            snap_dir,
        } = self;
        node.begin_stop();
        tso.close().await;
        node.stop().await.unwrap();
        drop(peer_shutdown);
        tokio::time::timeout(WAIT, peer_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        node.finish_stop();
        assert!(TcpStream::connect(peer_addr).await.is_err());
        drop(node);
        for path in [data_dir, snap_dir] {
            std::fs::remove_dir_all(&path).unwrap();
            assert!(!path.exists());
        }
    }

    async fn close_after_core_fatal(self) {
        let Replica {
            node,
            peer_shutdown,
            peer_task,
            peer_addr,
            tso,
            data_dir,
            snap_dir,
        } = self;
        node.begin_stop();
        tso.close().await;
        let stopped = node.stop().await;
        drop(peer_shutdown);
        tokio::time::timeout(WAIT, peer_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        node.finish_stop();
        match stopped {
            Err(crate::node::NodeRuntimeError::GroupFatal { source, .. })
                if matches!(*source, openraft::error::Fatal::StorageError(_)) => {}
            other => panic!("the killed core must stop with its snapshot fatal: {other:?}"),
        }
        assert!(TcpStream::connect(peer_addr).await.is_err());
        drop(node);
        for path in [data_dir, snap_dir] {
            std::fs::remove_dir_all(&path).unwrap();
            assert!(!path.exists());
        }
    }
}

fn sockets() -> (BTreeMap<u64, Store>, Vec<TcpSocket>) {
    let sockets: Vec<_> = (0..2)
        .map(|_| {
            let socket = TcpSocket::new_v4().unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            socket
        })
        .collect();
    let peers = sockets
        .iter()
        .enumerate()
        .map(|(index, socket)| {
            let id = index as u64 + 1;
            (
                id,
                crate::node::test_support::store(id, socket.local_addr().unwrap().to_string()),
            )
        })
        .collect();
    (peers, sockets)
}

async fn bootstrap(replica: &Replica, peers: &BTreeMap<u64, Store>) {
    crate::raft::start_bootstrap(
        &replica.group(),
        1,
        &BTreeMap::from([(
            1,
            Member {
                peer_id: 1,
                store_id: peers[&1].store_id,
            },
        )]),
        Instant::now() + WAIT,
    )
    .await
    .unwrap();
}

async fn write(group: &RaftGroup, revision: i64, key: &[u8], previous: i64, value: Option<Bytes>) {
    let response = group
        .raft_for_test()
        .client_write(RaftCommand::Txn {
            revision,
            command: TxnCommand {
                key: Bytes::copy_from_slice(key),
                option: TxnOption::IfModRevision(previous),
                success: match value {
                    Some(value) => TxnSuccess::Put(PutCommand { value, lease_id: 0 }),
                    None => TxnSuccess::Delete(DeleteCommand),
                },
                failure: TxnFailure::ReadCurrent,
            },
        })
        .await
        .unwrap();
    let RaftOutcome::Txn(outcome) = response.data else {
        panic!("accepted fresh revision must execute the transaction");
    };
    assert!(matches!(
        outcome.result,
        crate::command::TxnResult::AppliedPut(_) | crate::command::TxnResult::AppliedDelete(_)
    ));
}

async fn history(group: &RaftGroup) {
    write(group, 5, KEY, 2, Some(Bytes::from_static(b"updated"))).await;
    write(group, 9, KEY, 5, None).await;
    write(
        group,
        12,
        KEY,
        0,
        Some(Bytes::from_static(b"new-generation")),
    )
    .await;
    write(
        group,
        15,
        b"/registry/services/default/deleted",
        0,
        Some(Bytes::from_static(b"service")),
    )
    .await;
    write(group, 18, b"/registry/services/default/deleted", 15, None).await;
    group
        .raft_for_test()
        .client_write(RaftCommand::Advance { revision: 25 })
        .await
        .unwrap();
}

fn values(group: &RaftGroup, key: &[u8], revision: i64) -> Vec<KeyValue> {
    group
        .view()
        .range(
            &RangeCommand::new(
                Bytes::copy_from_slice(key),
                Bytes::new(),
                RangeOption::default(),
            )
            .unwrap(),
            revision,
            revision,
        )
        .result
        .kvs
}

fn assert_history(group: &RaftGroup) {
    for (revision, value, create_revision, mod_revision, version) in [
        (2, b"first".as_slice(), 2, 2, 1),
        (5, b"updated".as_slice(), 2, 5, 2),
        (12, b"new-generation".as_slice(), 12, 12, 1),
    ] {
        let kvs = values(group, KEY, revision);
        assert_eq!(kvs.len(), 1);
        assert_eq!(kvs[0].value.as_deref(), Some(value));
        assert_eq!(
            (kvs[0].create_revision, kvs[0].mod_revision, kvs[0].version),
            (create_revision, mod_revision, version)
        );
    }
    assert!(values(group, KEY, 9).is_empty());
    assert_eq!(
        values(group, b"/registry/services/default/deleted", 15)[0]
            .value
            .as_deref(),
        Some(b"service".as_slice())
    );
    assert!(values(group, b"/registry/services/default/deleted", 18).is_empty());
}

async fn snapshot(group: &RaftGroup) -> openraft::Snapshot<TypeConfig> {
    let target = group.view().last_applied();
    group.raft_for_test().trigger().snapshot().await.unwrap();
    group
        .raft_for_test()
        .wait(Some(WAIT))
        .metrics(
            |metrics| metrics.snapshot == target,
            "snapshot at the complete applied view",
        )
        .await
        .unwrap();
    let snapshot = group.raft_for_test().get_snapshot().await.unwrap().unwrap();
    assert_eq!(snapshot.meta.last_log_id, target);
    assert_eq!(&snapshot.meta.last_membership, &membership(group));
    snapshot
}

fn membership(group: &RaftGroup) -> StoredMembership<u64, Member> {
    (*group.raft_for_test().metrics().borrow().membership_config).clone()
}

async fn payload(group: &RaftGroup) -> (SnapshotMeta<u64, Member>, Vec<u8>) {
    let mut snapshot = snapshot(group).await;
    let mut bytes = Vec::new();
    snapshot.snapshot.read_to_end(&mut bytes).await.unwrap();
    (snapshot.meta, bytes)
}

fn incoming(root: &Path) -> BTreeSet<PathBuf> {
    std::fs::read_dir(root.join("1"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("incoming-")
        })
        .collect()
}

async fn installed(group: &RaftGroup, meta: &SnapshotMeta<u64, Member>) {
    group
        .raft_for_test()
        .wait(Some(WAIT))
        .metrics(
            |metrics| metrics.snapshot == meta.last_log_id,
            "snapshot installed",
        )
        .await
        .unwrap();
    let view = group.view();
    assert_eq!(view.last_applied(), meta.last_log_id);
    assert_eq!(membership(group), meta.last_membership);
}

async fn send(
    network: &mut Outbound,
    source: &RaftGroup,
    meta: &SnapshotMeta<u64, Member>,
    offset: usize,
    bytes: &[u8],
    done: bool,
) -> Result<InstallSnapshotResponse<u64>, RPCError<u64, Member, RaftError<u64, InstallSnapshotError>>>
{
    let vote = source.raft_for_test().metrics().borrow().vote;
    network
        .install_snapshot(
            InstallSnapshotRequest {
                vote,
                meta: meta.clone(),
                offset: offset as u64,
                data: bytes.to_vec(),
                done,
            },
            RPCOption::new(WAIT),
        )
        .await
}

#[tokio::test]
async fn test_purged_leader_snapshot_learner_catch_up() {
    let (peers, mut sockets) = sockets();
    let learner_socket = sockets.pop().unwrap();
    let leader = Replica::open(1, &peers, sockets.pop().unwrap(), None).await;
    bootstrap(&leader, &peers).await;
    let source = leader.group();
    write(&source, 2, KEY, 0, Some(Bytes::from_static(b"first"))).await;
    history(&source).await;
    for (revision, key, byte) in [
        (30, b"/registry/pods/default/large".as_slice(), 0x61),
        (35, b"/registry/services/default/large".as_slice(), 0x62),
    ] {
        write(
            &source,
            revision,
            key,
            0,
            Some(Bytes::from(vec![byte; 6 * 1024 * 1024])),
        )
        .await;
    }
    let built = snapshot(&source).await;
    let meta = built.meta.clone();
    let snapshot_bytes = std::fs::metadata(built.snapshot.path()).unwrap().len();
    drop(built);
    let purged = meta.last_log_id.unwrap();
    source
        .raft_for_test()
        .trigger()
        .purge_log(purged.index)
        .await
        .unwrap();
    source
        .raft_for_test()
        .wait(Some(WAIT))
        .metrics(
            |metrics| metrics.purged == Some(purged),
            "leader logs purged before learner creation",
        )
        .await
        .unwrap();
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let learner = Replica::open(2, &peers, learner_socket, Some(chunks.clone())).await;
    let target = learner.group();
    assert!(
        target
            .raft_for_test()
            .metrics()
            .borrow()
            .last_log_index
            .is_none()
    );
    assert!(target.view().last_applied().is_none());
    tokio::time::timeout(
        WAIT,
        source.raft_for_test().add_learner(
            2,
            Member {
                peer_id: 2,
                store_id: peers[&2].store_id,
            },
            true,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let expected = source.view();
    target
        .raft_for_test()
        .wait(Some(WAIT))
        .metrics(
            |metrics| metrics.last_applied == expected.last_applied(),
            "learner applied post-snapshot membership",
        )
        .await
        .unwrap();
    assert_eq!(
        target.raft_for_test().metrics().borrow().snapshot,
        Some(purged)
    );
    assert_eq!(target.view().watermark(), 35);
    assert_eq!(target.view().last_applied(), expected.last_applied());
    assert_eq!(membership(&target), membership(&source));
    assert!(membership(&target).nodes().all(|(&id, peer)| *peer
        == Member {
            peer_id: id,
            store_id: peers[&id].store_id
        }));
    assert_history(&target);
    for key in [
        b"/registry/pods/default/large".as_slice(),
        b"/registry/services/default/large".as_slice(),
    ] {
        assert_eq!(values(&target, key, 35), values(&source, key, 35));
    }
    {
        let chunks = chunks.lock().unwrap();
        assert!(chunks.len() >= 3);
        let mut offset = 0;
        for (index, chunk) in chunks.iter().enumerate() {
            assert_eq!(
                chunk.envelope,
                native::RaftEnvelope {
                    cluster_id: CLUSTER,
                    region_id: 1,
                    from_peer_id: 1,
                    to_peer_id: 2,
                }
            );
            assert_eq!(chunk.meta, meta);
            assert_eq!(chunk.offset, offset);
            assert_eq!(chunk.done, index + 1 == chunks.len());
            if !chunk.done {
                assert_eq!(chunk.bytes, CHUNK_BYTES);
            }
            offset += chunk.bytes as u64;
        }
        assert_eq!(offset, snapshot_bytes);
    }
    assert!(incoming(&learner.snap_dir).is_empty());
    write(
        &source,
        40,
        KEY,
        12,
        Some(Bytes::from_static(b"after-snapshot")),
    )
    .await;
    let after = source.view();
    target
        .raft_for_test()
        .wait(Some(WAIT))
        .metrics(
            |metrics| metrics.last_applied == after.last_applied(),
            "append after snapshot",
        )
        .await
        .unwrap();
    assert_eq!(target.view().last_applied(), after.last_applied());
    assert_eq!(membership(&target), membership(&source));
    assert_eq!(target.view().watermark(), 40);
    assert_eq!(values(&target, KEY, 40), values(&source, KEY, 40));
    assert_history(&target);
    drop(source);
    drop(target);
    leader.close().await;
    learner.close().await;
}

#[tokio::test]
async fn test_snapshot_stream_mismatch_reset_and_seek() {
    let (peers, mut sockets) = sockets();
    let learner = Replica::open(2, &peers, sockets.pop().unwrap(), None).await;
    let leader = Replica::open(1, &peers, sockets.pop().unwrap(), None).await;
    bootstrap(&leader, &peers).await;
    let source = leader.group();
    let target = learner.group();
    write(&source, 2, KEY, 0, Some(Bytes::from_static(b"first"))).await;
    let (first, first_bytes) = payload(&source).await;
    history(&source).await;
    let (second, second_bytes) = payload(&source).await;
    assert_ne!(first.snapshot_id, second.snapshot_id);
    let (mut network, _addresses) = outbound(CLUSTER, 1, 2, &peers[&2].peer_address).await;
    let split = first_bytes.len() / 2;
    send(
        &mut network,
        &source,
        &first,
        0,
        &first_bytes[..split],
        false,
    )
    .await
    .unwrap();
    let abandoned = incoming(&learner.snap_dir);
    assert_eq!(abandoned.len(), 1);
    let error = send(
        &mut network,
        &source,
        &second,
        split,
        &second_bytes[split..],
        true,
    )
    .await
    .unwrap_err();
    let RPCError::RemoteError(remote) = error else {
        panic!("mismatch must remain a remote API error");
    };
    assert_eq!(remote.target, 2);
    assert_eq!(
        remote.target_node,
        Some(Member {
            peer_id: 2,
            store_id: peers[&2].store_id
        })
    );
    let RaftError::APIError(InstallSnapshotError::SnapshotMismatch(mismatch)) = remote.source
    else {
        panic!("new snapshot with nonzero initial offset must request a reset");
    };
    assert_eq!(mismatch.expect.id, second.snapshot_id);
    assert_eq!(mismatch.expect.offset, 0);
    assert_eq!(mismatch.got.id, second.snapshot_id);
    assert_eq!(mismatch.got.offset, split as u64);
    assert!(target.view().last_applied().is_none());
    assert_eq!(target.view().watermark(), 0);
    assert!(values(&target, KEY, 25).is_empty());
    let split = second_bytes.len() / 2;
    send(
        &mut network,
        &source,
        &second,
        0,
        &second_bytes[..split],
        false,
    )
    .await
    .unwrap();
    assert!(abandoned.iter().all(|path| !path.exists()));
    assert_eq!(incoming(&learner.snap_dir).len(), 1);
    send(
        &mut network,
        &source,
        &second,
        0,
        &second_bytes[..split],
        false,
    )
    .await
    .unwrap();
    send(
        &mut network,
        &source,
        &second,
        split,
        &second_bytes[split..],
        false,
    )
    .await
    .unwrap();
    assert!(target.view().last_applied().is_none());
    assert_eq!(target.view().watermark(), 0);
    assert!(values(&target, KEY, 25).is_empty());
    assert_eq!(membership(&target), StoredMembership::default());
    assert!(
        target
            .raft_for_test()
            .get_snapshot()
            .await
            .unwrap()
            .is_none()
    );
    send(
        &mut network,
        &source,
        &second,
        second_bytes.len(),
        &[],
        true,
    )
    .await
    .unwrap();
    installed(&target, &second).await;
    assert_eq!(target.view().watermark(), 25);
    assert_history(&target);
    assert!(incoming(&learner.snap_dir).is_empty());
    drop(network);
    drop(source);
    drop(target);
    leader.close().await;
    learner.close().await;
}

#[tokio::test]
async fn test_snapshot_premature_done_preserves_published_state() {
    let (peers, mut sockets) = sockets();
    let learner = Replica::open(2, &peers, sockets.pop().unwrap(), None).await;
    let leader = Replica::open(1, &peers, sockets.pop().unwrap(), None).await;
    bootstrap(&leader, &peers).await;
    let source = leader.group();
    let target = learner.group();
    write(&source, 2, KEY, 0, Some(Bytes::from_static(b"first"))).await;
    let (first, bytes) = payload(&source).await;
    let (mut network, _addresses) = outbound(CLUSTER, 1, 2, &peers[&2].peer_address).await;
    send(&mut network, &source, &first, 0, &bytes, true)
        .await
        .unwrap();
    installed(&target, &first).await;
    let current = target
        .raft_for_test()
        .get_snapshot()
        .await
        .unwrap()
        .unwrap();
    let current_path = current.snapshot.path().to_path_buf();
    let before = target.view();
    let before_membership = membership(&target);
    let before_values = values(&target, KEY, 2);
    write(&source, 5, KEY, 2, Some(Bytes::from(vec![0x7a; 64 * 1024]))).await;
    let (second, bytes) = payload(&source).await;
    let split = bytes.len() / 2;
    send(&mut network, &source, &second, 0, &bytes[..split], false)
        .await
        .unwrap();
    let pending = incoming(&learner.snap_dir);
    assert_eq!(pending.len(), 1);
    let error = send(&mut network, &source, &second, split, &[], true)
        .await
        .unwrap_err();
    let RPCError::RemoteError(remote) = error else {
        panic!("truncated snapshot must fail remotely");
    };
    assert_eq!(remote.target, 2);
    assert!(matches!(
        remote.source,
        RaftError::Fatal(openraft::error::Fatal::StorageError(_))
    ));
    assert_eq!(target.view().watermark(), before.watermark());
    assert_eq!(target.view().last_applied(), before.last_applied());
    assert_eq!(membership(&target), before_membership);
    assert_eq!(values(&target, KEY, 5), before_values);
    assert!(current_path.exists());
    assert!(pending.iter().all(|path| !path.exists()));
    assert!(incoming(&learner.snap_dir).is_empty());
    drop(current);
    assert!(current_path.exists());
    drop(network);
    drop(source);
    drop(target);
    leader.close().await;
    learner.close_after_core_fatal().await;
}

#[tokio::test]
async fn test_snapshot_envelope_rejections_leave_receiver_empty() {
    let (peers, mut sockets) = sockets();
    let learner = Replica::open(2, &peers, sockets.pop().unwrap(), None).await;
    let leader = Replica::open(1, &peers, sockets.pop().unwrap(), None).await;
    bootstrap(&leader, &peers).await;
    let source = leader.group();
    let target = learner.group();
    write(&source, 2, KEY, 0, Some(Bytes::from_static(b"first"))).await;
    let (meta, bytes) = payload(&source).await;
    let payload = wire::encode_install_snapshot_request(&InstallSnapshotRequest::<TypeConfig> {
        vote: source.raft_for_test().metrics().borrow().vote,
        meta,
        offset: 0,
        data: bytes,
        done: true,
    })
    .unwrap();
    let envelope = native::RaftEnvelope {
        cluster_id: CLUSTER,
        region_id: 1,
        from_peer_id: 1,
        to_peer_id: 2,
    };
    let mut client = native::raft_client::RaftClient::new(
        tonic::transport::Endpoint::from_shared(format!("http://{}", peers[&2].peer_address))
            .unwrap()
            .connect_lazy(),
    );
    for (envelope, code) in [
        (None, tonic::Code::InvalidArgument),
        (
            Some(native::RaftEnvelope {
                cluster_id: CLUSTER + 1,
                ..envelope
            }),
            tonic::Code::InvalidArgument,
        ),
        (
            Some(native::RaftEnvelope {
                region_id: 42,
                ..envelope
            }),
            tonic::Code::Unavailable,
        ),
        (
            Some(native::RaftEnvelope {
                to_peer_id: 1,
                ..envelope
            }),
            tonic::Code::InvalidArgument,
        ),
    ] {
        let error = client
            .install_snapshot(native::RaftInstallSnapshotRequest {
                envelope,
                payload: payload.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert!(target.view().last_applied().is_none());
        assert_eq!(target.view().watermark(), 0);
        assert!(incoming(&learner.snap_dir).is_empty());
    }
    let error = client
        .install_snapshot(native::RaftInstallSnapshotRequest {
            envelope: Some(envelope),
            payload: Bytes::from_static(b"invalid snapshot request"),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        target
            .raft_for_test()
            .get_snapshot()
            .await
            .unwrap()
            .is_none()
    );
    assert!(incoming(&learner.snap_dir).is_empty());
    drop(client);
    drop(source);
    drop(target);
    leader.close().await;
    learner.close().await;
}
