use super::*;

const VALID: &str = r#"
cluster_id = 1
listen_address = "127.0.0.1:2380"
advertise_url = "http://127.0.0.1:2380"
data_dir = "/tmp/kube-meta/scheduler"
"#;

#[test]
fn test_config_defaults() {
    let config = Config::from_toml(VALID).unwrap();
    assert_eq!(config.cluster_id().get(), 1);
    assert_eq!(config.data_dir(), Path::new("/tmp/kube-meta/scheduler"));
    assert_eq!(config.id_window(), NonZeroU64::new(1_000).unwrap());
    assert_eq!(config.listen_address(), "127.0.0.1:2380".parse().unwrap());
    assert_eq!(config.advertise_url().as_str(), "http://127.0.0.1:2380");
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
    for key in ["cluster_id", "listen_address", "advertise_url", "data_dir"] {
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
fn test_config_invalid_advertise_url() {
    let contents = VALID.replace("http://127.0.0.1:2380", "http://127.0.0.1");
    let error = Config::from_toml(&contents).unwrap_err();
    assert!(matches!(
        error,
        ConfigLoadError::Invalid(ConfigError::InvalidAdvertiseUrl(_))
    ));
}

#[test]
fn test_canonical_url_accepted() {
    let cases = [
        ("http://127.0.0.1:2379", "http://127.0.0.1:2379"),
        ("http://127.0.0.1:2379/", "http://127.0.0.1:2379"),
        ("https://example.com:443", "https://example.com:443"),
        ("http://example.com:80/", "http://example.com:80"),
        ("http://EXAMPLE.com:8080", "http://example.com:8080"),
        ("https://faß.ExAmPlE:443", "https://xn--fa-hia.example:443"),
        (
            "http://bücher.example:80",
            "http://xn--bcher-kva.example:80",
        ),
        ("http://0x7f.1:8080/", "http://127.0.0.1:8080"),
        ("http://[::1]:1234", "http://[::1]:1234"),
        ("http://[0:0:0:0:0:0:0:1]:80", "http://[::1]:80"),
    ];
    for (input, expected) in cases {
        let canonical = CanonicalUrl::parse(input).unwrap();
        assert_eq!(canonical.as_str(), expected, "{input}");
    }
}

#[test]
fn test_canonical_url_equivalence() {
    let first = CanonicalUrl::parse("http://EXAMPLE.com:80/").unwrap();
    let second = CanonicalUrl::parse("http://example.com:80").unwrap();
    let other = CanonicalUrl::parse("http://example.com:81").unwrap();
    assert_eq!(first, second);
    assert_ne!(first, other);
}

#[test]
fn test_canonical_url_scheme_rejected() {
    let result = CanonicalUrl::parse("ftp://example.com:21");
    assert!(matches!(result, Err(UrlError::UnsupportedScheme)));
}

#[test]
fn test_canonical_url_missing_port_rejected() {
    let cases = [
        "http://example.com",
        "https://example.com/",
        "http://[::1]",
        "http://example.com:",
    ];
    for input in cases {
        let result = CanonicalUrl::parse(input);
        assert!(
            matches!(result, Err(UrlError::MissingExplicitPort)),
            "{input}"
        );
    }
}

#[test]
fn test_canonical_url_user_info_rejected() {
    let cases = [
        "http://user@example.com:80",
        "http://user:pass@example.com:80",
    ];
    for input in cases {
        let result = CanonicalUrl::parse(input);
        assert!(
            matches!(result, Err(UrlError::UserInfoNotAllowed)),
            "{input}"
        );
    }
}

#[test]
fn test_canonical_url_path_rejected() {
    let cases = [
        "http://example.com:80/prefix",
        "http://example.com:80/registry/",
    ];
    for input in cases {
        let result = CanonicalUrl::parse(input);
        assert!(matches!(result, Err(UrlError::PathNotAllowed)), "{input}");
    }
}

#[test]
fn test_canonical_url_query_rejected() {
    let result = CanonicalUrl::parse("http://example.com:80/?a=1");
    assert!(matches!(result, Err(UrlError::QueryNotAllowed)));
}

#[test]
fn test_canonical_url_fragment_rejected() {
    let result = CanonicalUrl::parse("http://example.com:80/#frag");
    assert!(matches!(result, Err(UrlError::FragmentNotAllowed)));
}

#[test]
fn test_canonical_url_parse_failure() {
    let cases = ["", "not a url", "http://", "http://example.com:port"];
    for input in cases {
        let result = CanonicalUrl::parse(input);
        assert!(matches!(result, Err(UrlError::Parse(_))), "{input}");
    }
}

#[test]
fn test_canonical_url_ipv6_zone_id_rejected() {
    let cases = ["http://[fe80::1%25eth0]:80", "http://[fe80::1%eth0]:80"];
    for input in cases {
        let result = CanonicalUrl::parse(input);
        assert!(result.is_err(), "{input}");
    }
}
