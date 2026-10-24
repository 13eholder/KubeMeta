use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::time::Duration;

use super::*;

const VALID_TOML: &str = r#"
            [network]
            client_address = "127.0.0.1:2379"
            peer_address = "127.0.0.1:2381"
            [scheduler]
            endpoint = "127.0.0.1:2380"
            [node]
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;

fn addr(value: &str) -> SocketAddrV4 {
    value.parse().unwrap()
}

#[test]
fn test_config_invalid_addresses_rejected() {
    for contents in [
        VALID_TOML.replacen("127.0.0.1:2379", "https://127.0.0.1:2379", 1),
        VALID_TOML.replacen("127.0.0.1:2380", "127.0.0.1:2380 x", 1),
    ] {
        assert!(Config::from_toml(&contents).is_err());
    }
}

fn new_config() -> Config {
    Config::new(
        addr("127.0.0.1:2379"),
        addr("127.0.0.1:2381"),
        addr("127.0.0.1:2380"),
        PathBuf::from("/tmp/kube-meta/data"),
        PathBuf::from("/tmp/kube-meta/snapshots"),
    )
}

#[test]
fn test_config_client_endpoint_fields() {
    let contents = r#"
            [network]
            client_address = "10.0.0.1:12379"
            peer_address = "10.0.0.1:12381"
            [scheduler]
            endpoint = "10.0.0.1:12380"
            [node]
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
    let config = Config::from_toml(contents).unwrap();
    assert_eq!(config.network.client_address, addr("10.0.0.1:12379"));
    assert_eq!(config.network.peer_address, addr("10.0.0.1:12381"));
    assert_eq!(config.scheduler.endpoint, addr("10.0.0.1:12380"));
}

#[test]
fn test_config_listen_address_rejected() {
    let contents = r#"
            [network]
            listen_address = "127.0.0.1:2379"
            client_address = "127.0.0.1:2379"
            peer_address = "127.0.0.1:2381"
            [scheduler]
            endpoint = "127.0.0.1:2380"
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
    assert!(Config::from_toml(contents).is_err());
}

#[test]
fn test_config_unknown_fields() {
    Config::from_toml(VALID_TOML).unwrap();
    assert!(Config::from_toml(&format!("{VALID_TOML}\n[extra]\nvalue = 1\n")).is_err());

    for table in ["network", "scheduler", "node", "storage"] {
        let unknown = VALID_TOML.replacen(
            &format!("[{table}]"),
            &format!("[{table}]\nunknown = true"),
            1,
        );
        assert!(Config::from_toml(&unknown).is_err());
    }

    for table in ["cluster", "raft"] {
        let unknown = format!("{VALID_TOML}\n[{table}]\nunknown = true\n");
        assert!(Config::from_toml(&unknown).is_err());
    }
}

#[test]
fn test_config_removed_identity_fields_rejected() {
    for field in ["cluster_id", "member_id"] {
        let legacy = VALID_TOML.replacen("[node]", &format!("[node]\n{field} = 1"), 1);
        assert!(Config::from_toml(&legacy).is_err());
    }
}

#[test]
fn test_scheduler_heartbeat_intervals_default() {
    let config = Config::from_toml(VALID_TOML).unwrap();
    assert_eq!(config.scheduler.store_heartbeat_interval_ms, 10_000);
    assert_eq!(config.scheduler.region_heartbeat_interval_ms, 60_000);
}

#[test]
fn test_node_absent_fields_default() {
    let config = Config::from_toml(VALID_TOML).unwrap();
    assert_eq!(config.node.command_timeout_ms, 3000);
    assert_eq!(config.node.admission_permits.get(), 128);
}

#[test]
fn test_config_new_fields() {
    let config = new_config();
    assert_eq!(config.network.client_address, addr("127.0.0.1:2379"));
    assert_eq!(config.network.peer_address, addr("127.0.0.1:2381"));
    assert_eq!(config.scheduler.endpoint, addr("127.0.0.1:2380"));
    assert_eq!(config.scheduler.store_heartbeat_interval_ms, 10_000);
    assert_eq!(config.scheduler.region_heartbeat_interval_ms, 60_000);
    assert_eq!(config.node.command_timeout_ms, 3000);
    assert_eq!(config.node.admission_permits.get(), 128);
    assert_eq!(
        config.storage.data_dir,
        PathBuf::from("/tmp/kube-meta/data")
    );
    assert_eq!(
        config.storage.snap_dir,
        PathBuf::from("/tmp/kube-meta/snapshots")
    );
}

#[test]
fn test_config_heartbeat_intervals_override() {
    let config = new_config()
        .with_heartbeat_intervals(Duration::from_millis(1500), Duration::from_secs(5))
        .unwrap();
    assert_eq!(config.scheduler.store_heartbeat_interval_ms, 1500);
    assert_eq!(config.scheduler.region_heartbeat_interval_ms, 5000);
}

#[test]
fn test_config_zero_heartbeat_interval_rejected() {
    let error = new_config()
        .with_heartbeat_intervals(Duration::ZERO, Duration::from_secs(5))
        .unwrap_err();
    assert!(matches!(
        error,
        ConfigLoadError::Invalid {
            field: "scheduler.store_heartbeat_interval_ms",
            ..
        }
    ));
}

#[test]
fn test_cluster_partial_override() {
    let replicas_only =
        Config::from_toml(&format!("{VALID_TOML}\n[cluster]\nreplicas = 3\n")).unwrap();
    assert_eq!(replicas_only.cluster.replicas, 3);
    assert!(replicas_only.cluster.bootstrap);

    let bootstrap_only =
        Config::from_toml(&format!("{VALID_TOML}\n[cluster]\nbootstrap = false\n")).unwrap();
    assert_eq!(bootstrap_only.cluster.replicas, 1);
    assert!(!bootstrap_only.cluster.bootstrap);
}

#[test]
fn test_raft_partial_override() {
    let config =
        Config::from_toml(&format!("{VALID_TOML}\n[raft]\nsnapshot_logs = 500\n")).unwrap();
    let expected = RaftConfig {
        snapshot_logs: 500,
        ..Default::default()
    };
    assert_eq!(config.raft.snapshot_logs, 500);
    assert_eq!(config.raft, expected);
}

#[test]
fn test_config_replicas_zero_rejected() {
    let contents = format!("{VALID_TOML}\n[cluster]\nreplicas = 0\n");
    assert!(Config::from_toml(&contents).is_err());
}
