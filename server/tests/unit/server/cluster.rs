use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use tokio::sync::oneshot;

use crate::config::{ClusterConfig, Config};
use crate::node::NodeStorage;
use crate::scheduler::test_support::{TempDir, scheduler_view};

const CLUSTER: u64 = 73;
pub(crate) struct Serving {
    shutdown: oneshot::Sender<()>,
    pub(crate) task: tokio::task::JoinHandle<anyhow::Result<()>>,
    node: Arc<NodeStorage>,
}

pub(crate) struct StoreHandle {
    pub(crate) node: Arc<NodeStorage>,
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) client_addr: SocketAddr,
}

pub(crate) async fn serve_three_stores(
    proxy_address: SocketAddr,
    region_interval: Duration,
) -> (Vec<StoreHandle>, Vec<TempDir>, Vec<Serving>) {
    let directories: Vec<_> = (0..3).map(|_| TempDir::new("server-n3")).collect();
    let mut starting = Vec::new();
    for (index, directory) in directories.iter().enumerate() {
        let mut config = Config::new_cluster(
            crate::config::NetworkConfig {
                client_listen_address: "127.0.0.1:0".parse().unwrap(),
                client_url: "http://127.0.0.1:0".to_owned(),
                peer_listen_address: "127.0.0.1:0".parse().unwrap(),
                peer_url: "http://127.0.0.1:0".to_owned(),
            },
            format!("http://{proxy_address}"),
            ClusterConfig {
                replicas: 3,
                bootstrap: index == 0,
            },
            directory.path().join("data"),
            directory.path().join("snap"),
        );
        config.raft.region_start_timeout_ms = 10_000;
        starting.push(tokio::spawn(crate::start(config)));
    }
    let mut servers = Vec::new();
    for task in starting {
        let mut server = task.await.unwrap().unwrap();
        server.heartbeats = super::HeartbeatConfig::new(Duration::from_millis(20), region_interval);
        servers.push(server);
    }
    let stores: Vec<StoreHandle> = servers
        .iter()
        .map(|server| {
            let region_id = *server.node.store_meta().regions().keys().next().unwrap();
            StoreHandle {
                peer_id: server.node.store_meta().regions()[&region_id].peer_id,
                node: Arc::clone(&server.node),
                region_id,
                client_addr: server.client_addr(),
            }
        })
        .collect();
    let mut servings = Vec::new();
    for server in servers {
        let node = Arc::clone(&server.node);
        let (shutdown, receiver) = oneshot::channel();
        let task = tokio::spawn(server.serve(async move {
            let _ = receiver.await;
        }));
        servings.push(Serving {
            shutdown,
            task,
            node,
        });
    }
    for store in &stores {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if tokio::net::TcpStream::connect(store.client_addr)
                    .await
                    .is_ok()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("every formed store must listen for clients");
    }
    (stores, directories, servings)
}

pub(crate) async fn stop_three_stores(servings: Vec<Serving>) {
    for serving in servings {
        let _ = serving.shutdown.send(());
        serving.task.await.unwrap().unwrap();
        for region_id in serving.node.store_meta().regions().keys() {
            serving
                .node
                .raft_group(*region_id)
                .unwrap()
                .raft()
                .shutdown()
                .await
                .unwrap();
        }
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
