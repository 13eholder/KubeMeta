use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

use crate::config::{ClusterConfig, Config};
use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::node::test_support::{TsoFixture, configs, tso_fixture, unique_dir};
use crate::scheduler::test_support::{TempDir, scheduler_view};

const CLUSTER: u64 = 73;

pub(crate) struct Serving {
    shutdown: oneshot::Sender<()>,
    pub(crate) task: tokio::task::JoinHandle<Result<(), crate::RunError>>,
}

impl Serving {
    pub(crate) async fn stop(self) {
        let _ = self.shutdown.send(());
        self.task.await.unwrap().unwrap();
    }
}

pub(crate) struct StoreHandle {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) client_addr: SocketAddr,
}

async fn start_store(config: Config) -> (StoreHandle, Serving) {
    let server = crate::Server::bind(config).unwrap();
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    let handle = StoreHandle {
        store_id: 0,
        region_id: 0,
        peer_id: 0,
        client_addr,
    };
    (handle, Serving { shutdown, task })
}

pub(crate) async fn serve_three_stores(
    scheduler_endpoint: SocketAddr,
    scheduler_address: SocketAddr,
) -> (Vec<StoreHandle>, Vec<TempDir>, Vec<Serving>) {
    let directories: Vec<_> = (0..3).map(|_| TempDir::new("server-n3")).collect();
    let mut starting = Vec::new();
    for (index, directory) in directories.iter().enumerate() {
        let mut config = Config::new_cluster(
            crate::config::NetworkConfig {
                client_address: "127.0.0.1:0".parse().unwrap(),
                peer_address: "127.0.0.1:0".parse().unwrap(),
            },
            scheduler_endpoint.to_string().parse().unwrap(),
            ClusterConfig {
                replicas: 3,
                bootstrap: index == 0,
            },
            directory.path().join("data"),
            directory.path().join("snap"),
        );
        config.raft.region_start_timeout_ms = 10_000;
        starting.push(tokio::spawn(start_store(config)));
    }
    let mut stores = Vec::new();
    let mut servings = Vec::new();
    for task in starting {
        let (handle, serving) = task.await.unwrap();
        stores.push(handle);
        servings.push(serving);
    }
    for store in &stores {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if TcpStream::connect(store.client_addr).await.is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("every formed store must listen for clients");
    }
    let view = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = scheduler_view(scheduler_address, CLUSTER).await;
            let formed = view.routes.len() == 1
                && view.routes[0]
                    .region
                    .as_ref()
                    .is_some_and(|region| region.peers.len() == 3);
            if formed {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cluster route must describe every store before fixtures resolve");
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    let peer_by_store: BTreeMap<u64, u64> = region
        .peers
        .iter()
        .map(|peer| (peer.store_id, peer.peer_id))
        .collect();
    let store_by_address: BTreeMap<String, u64> = view
        .stores
        .iter()
        .map(|store| (store.client_address.clone(), store.store_id))
        .collect();
    for store in &mut stores {
        let store_id = store_by_address
            .get(&store.client_addr.to_string())
            .copied()
            .expect("every formed store must be registered with the scheduler");
        store.store_id = store_id;
        store.region_id = region.region_id;
        store.peer_id = peer_by_store[&store_id];
    }
    (stores, directories, servings)
}

pub(crate) async fn stop_three_stores(servings: Vec<Serving>) {
    for serving in servings {
        serving.stop().await;
    }
}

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
    let mut nodes = Vec::new();
    for (index, socket) in sockets.into_iter().enumerate() {
        let peer_id = index as u64 + 1;
        let mut config = configs();
        config.cluster = ClusterConfig {
            replicas: u32::try_from(count).unwrap(),
            bootstrap: peer_id == 1,
        };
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
        let storage = crate::raft::SharedStorage::open(&unique_dir("node-cluster")).unwrap();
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
    for fixture in nodes.iter().skip(1) {
        let node = Arc::clone(&fixture.node);
        let stop = tso.stop_receiver();
        joins.spawn(async move { node.start(stop).await });
    }
    nodes[0].node.start(tso.stop_receiver()).await.unwrap();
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
