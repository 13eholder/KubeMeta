use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::node::test_support::{TsoFixture, configs, tso_fixture, unique_dir};
use crate::scheduler::test_support::scheduler_view;

const CLUSTER: u64 = 73;

pub(crate) async fn wait_for_route_leader(
    address: SocketAddr,
    except_peer: Option<u64>,
) -> (native::Peer, u64) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let view = scheduler_view(address, CLUSTER).await;
            if let Some(leader) = view.routes[0].leader
                && except_peer != Some(leader.peer_id)
            {
                return (leader, view.routes[0].leader_term.unwrap());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a region leader must be reported to the scheduler")
}

pub(crate) struct NodeFixture {
    pub(crate) node: Arc<NodeStorage>,
    peer_server: crate::server::PeerServer,
}

pub(crate) struct NodeCluster {
    pub(crate) nodes: Vec<NodeFixture>,
    tso: TsoFixture,
}

pub(crate) async fn formed_nodes(count: u64) -> NodeCluster {
    let mut sockets = Vec::new();
    for _ in 0..count {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket
            .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .unwrap();
        sockets.push(socket);
    }
    let peers: BTreeMap<u64, crate::command::Store> = sockets
        .iter()
        .enumerate()
        .map(|(index, socket)| {
            let peer_id = index as u64 + 1;
            (
                peer_id,
                crate::node::test_support::store(
                    peer_id * 10,
                    socket.local_addr().unwrap().to_string(),
                ),
            )
        })
        .collect();
    let tso = tso_fixture(CLUSTER).await;
    for store in peers.values() {
        tso.register(store).await;
    }
    let members: BTreeMap<u64, crate::command::Peer> = peers
        .iter()
        .map(|(&peer_id, store)| {
            (
                peer_id,
                crate::command::Peer {
                    peer_id,
                    store_id: store.store_id,
                },
            )
        })
        .collect();
    let mut nodes = Vec::new();
    for (index, socket) in sockets.into_iter().enumerate() {
        let peer_id = index as u64 + 1;
        let config = configs();
        let mut store_meta = StoreMeta::new(CLUSTER, peer_id * 10);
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
        let storage = crate::storage::SharedStorage::open(&unique_dir("node-cluster")).unwrap();
        let snapshots = crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone());
        let node = Arc::new(NodeStorage::new(
            ctx,
            storage,
            snapshots,
            tso.heartbeats(),
            tso.scheduler(),
            crate::command::Store {
                store_id: peer_id * 10,
                client_address: String::from("127.0.0.1:0"),
                peer_address: String::from("127.0.0.1:0"),
            },
            crate::node::SchedulerPorts {
                revisions: revision_rx,
                addresses: address_rx,
            },
        ));
        let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
        let peer_server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
        nodes.push(NodeFixture { node, peer_server });
    }
    let mut joins = tokio::task::JoinSet::new();
    for fixture in &nodes {
        let node = Arc::clone(&fixture.node);
        joins.spawn(async move { node.start().await });
    }
    let bootstrap = Arc::clone(&nodes[0].node);
    let group = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(group) = bootstrap.registered_raft_group_for_test(1) {
                break group;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the bootstrap node must stage its group");
    crate::raft::start_bootstrap(
        &group,
        1,
        &members,
        tokio::time::Instant::now() + Duration::from_secs(10),
    )
    .await
    .unwrap();
    while let Some(joined) = joins.join_next().await {
        joined.unwrap().unwrap();
    }
    NodeCluster { nodes, tso }
}

impl NodeCluster {
    pub(crate) async fn stop(self) {
        let NodeCluster { nodes, tso } = self;
        for fixture in &nodes {
            fixture.node.begin_stop();
        }
        tso.close().await;
        for fixture in nodes {
            let NodeFixture { node, peer_server } = fixture;
            let (shutdown, task) = peer_server.into_parts();
            node.stop().await.unwrap();
            drop(shutdown);
            task.await.unwrap().unwrap();
            node.finish_stop();
        }
    }
}
