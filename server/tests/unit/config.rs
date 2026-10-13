use super::*;

#[test]
fn test_config_client_endpoint_fields() {
    let contents = r#"
            [network]
            client_listen_address = "127.0.0.1:2379"
            client_url = "http://10.0.0.1:12379"
            [node]
            cluster_id = 1
            member_id = 1
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
    let config = Config::from_toml(contents).unwrap();
    assert_eq!(
        config.network.client_listen_address,
        "127.0.0.1:2379".parse().unwrap()
    );
    // 监听地址与通告 URL 相互独立，均原样保存。
    assert_eq!(config.network.client_url, "http://10.0.0.1:12379");
}

#[test]
fn test_config_listen_address_rejected() {
    let contents = r#"
            [network]
            listen_address = "127.0.0.1:2379"
            client_url = "http://127.0.0.1:2379"
            [node]
            cluster_id = 1
            member_id = 1
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
    assert!(Config::from_toml(contents).is_err());
}

#[test]
fn test_config_unknown_fields() {
    let valid = r#"
            [network]
            client_listen_address = "127.0.0.1:2379"
            client_url = "http://127.0.0.1:2379"
            [node]
            cluster_id = 1
            member_id = 1
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
    Config::from_toml(valid).unwrap();

    let unknown_table = format!("{valid}\n[extra]\nvalue = 1\n");
    assert!(Config::from_toml(&unknown_table).is_err());

    for table in ["network", "node", "storage"] {
        let unknown = valid.replacen(
            &format!("[{table}]"),
            &format!("[{table}]\nunknown = true"),
            1,
        );
        assert!(Config::from_toml(&unknown).is_err());
    }
}

#[test]
fn test_node_absent_fields_default() {
    let contents = r#"
            [network]
            client_listen_address = "127.0.0.1:2379"
            client_url = "http://127.0.0.1:2379"
            [node]
            cluster_id = 1
            member_id = 1
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
    let config = Config::from_toml(contents).unwrap();
    assert_eq!(config.node.command_timeout_ms, 3000);
    assert_eq!(config.node.admission_permits, 128);
}
