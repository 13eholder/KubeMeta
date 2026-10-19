use super::*;

const VALID: &str = r#"
cluster_id = 1
listen_address = "127.0.0.1:2380"
advertise_address = "127.0.0.1:2380"
data_dir = "/tmp/kube-meta/scheduler"
"#;

#[test]
fn test_config_defaults() {
    let config = Config::from_toml(VALID).unwrap();
    assert_eq!(config.cluster_id().get(), 1);
    assert_eq!(config.data_dir(), Path::new("/tmp/kube-meta/scheduler"));
    assert_eq!(config.id_window(), NonZeroU64::new(1_000).unwrap());
    assert_eq!(config.listen_address(), "127.0.0.1:2380".parse().unwrap());
    assert_eq!(config.advertise_address().to_string(), "127.0.0.1:2380");
}

#[test]
fn test_config_id_window_override() {
    let contents = format!("{VALID}\nid_window = 4096\n");
    let config = Config::from_toml(&contents).unwrap();
    assert_eq!(config.id_window().get(), 4_096);
}

#[test]
fn test_config_unknown_fields() {
    let contents = format!("{VALID}\nmember_id = 1\n");
    let error = Config::from_toml(&contents).unwrap_err();
    assert!(matches!(error, ConfigLoadError::Toml(_)));
}

#[test]
fn test_config_missing_fields() {
    for key in [
        "cluster_id",
        "listen_address",
        "advertise_address",
        "data_dir",
    ] {
        let contents: String = VALID
            .lines()
            .filter(|line| !line.starts_with(key))
            .collect::<Vec<_>>()
            .join("\n");
        let error = Config::from_toml(&contents).unwrap_err();
        assert!(matches!(error, ConfigLoadError::Toml(_)), "{key}");
    }
}

#[test]
fn test_config_zero_cluster_id() {
    let contents = VALID.replace("cluster_id = 1", "cluster_id = 0");
    let error = Config::from_toml(&contents).unwrap_err();
    assert!(matches!(
        error,
        ConfigLoadError::Invalid(ConfigError::InvalidClusterId)
    ));
}

#[test]
fn test_config_zero_id_window() {
    let contents = format!("{VALID}\nid_window = 0\n");
    let error = Config::from_toml(&contents).unwrap_err();
    assert!(matches!(
        error,
        ConfigLoadError::Invalid(ConfigError::InvalidIdWindow)
    ));
}

#[test]
fn test_config_invalid_advertise_address() {
    let contents = VALID.replace(
        "advertise_address = \"127.0.0.1:2380\"",
        "advertise_address = \"127.0.0.1\"",
    );
    let error = Config::from_toml(&contents).unwrap_err();
    assert!(matches!(
        error,
        ConfigLoadError::Invalid(ConfigError::InvalidAdvertiseAddress(_))
    ));
}

#[test]
fn test_canonical_address_accepted() {
    let cases = [
        ("127.0.0.1:2379", "127.0.0.1:2379"),
        ("192.168.0.1:8080", "192.168.0.1:8080"),
        ("0.0.0.0:0", "0.0.0.0:0"),
        ("127.0.0.1:02379", "127.0.0.1:2379"),
    ];
    for (input, expected) in cases {
        let canonical = CanonicalAddress::parse(input).unwrap();
        assert_eq!(canonical.to_string(), expected, "{input}");
    }
}

#[test]
fn test_canonical_address_equivalence() {
    let first = CanonicalAddress::parse("127.0.0.1:02379").unwrap();
    let second = CanonicalAddress::parse("127.0.0.1:2379").unwrap();
    let other = CanonicalAddress::parse("127.0.0.1:2380").unwrap();
    assert_eq!(first, second);
    assert_ne!(first, other);
}

#[test]
fn test_canonical_address_hostname_rejected() {
    for input in ["example.com:80", "localhost:2379"] {
        let result = CanonicalAddress::parse(input);
        assert!(matches!(result, Err(AddressError::Parse(_))), "{input}");
    }
}

#[test]
fn test_canonical_address_ipv6_rejected() {
    for input in ["[::1]:2379", "[fe80::1%25eth0]:80"] {
        let result = CanonicalAddress::parse(input);
        assert!(matches!(result, Err(AddressError::Parse(_))), "{input}");
    }
}

#[test]
fn test_canonical_address_missing_port_rejected() {
    for input in ["127.0.0.1", "127.0.0.1:", "0.0.0.0"] {
        let result = CanonicalAddress::parse(input);
        assert!(matches!(result, Err(AddressError::Parse(_))), "{input}");
    }
}

#[test]
fn test_canonical_address_scheme_rejected() {
    for input in [
        "http://127.0.0.1:2379",
        "https://127.0.0.1:2379",
        "ftp://127.0.0.1:21",
    ] {
        let result = CanonicalAddress::parse(input);
        assert!(matches!(result, Err(AddressError::Parse(_))), "{input}");
    }
}

#[test]
fn test_canonical_address_path_rejected() {
    for input in [
        "127.0.0.1:2379/",
        "127.0.0.1:2379/path",
        "127.0.0.1:2379?x=1",
    ] {
        let result = CanonicalAddress::parse(input);
        assert!(matches!(result, Err(AddressError::Parse(_))), "{input}");
    }
}

#[test]
fn test_canonical_address_parse_failure() {
    for input in ["", "not an address", "127.0.0.1:port", "127.0.0.1:65536"] {
        let result = CanonicalAddress::parse(input);
        assert!(matches!(result, Err(AddressError::Parse(_))), "{input}");
    }
}
