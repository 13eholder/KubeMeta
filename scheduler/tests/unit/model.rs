use std::any::TypeId;
use std::collections::BTreeMap;

use super::*;

#[test]
fn test_meta_id_bounds() {
    assert!(MetaId::try_from(0).is_err());
    assert!(MetaId::try_from(u64::MAX).is_err());
    assert_eq!(MetaId::try_from(1).unwrap().get(), 1);
    assert_eq!(MetaId::try_from(u64::MAX - 1).unwrap().get(), u64::MAX - 1);
}

#[test]
fn test_cluster_id_bounds() {
    assert!(ClusterId::try_from(0).is_err());
    assert_eq!(ClusterId::try_from(1).unwrap().get(), 1);
    assert_eq!(ClusterId::try_from(u64::MAX).unwrap().get(), u64::MAX);
}

#[test]
fn test_id_types_distinct() {
    let kinds = [
        TypeId::of::<MetaId>(),
        TypeId::of::<StoreId>(),
        TypeId::of::<RegionId>(),
        TypeId::of::<PeerId>(),
        TypeId::of::<ClusterId>(),
    ];
    for (index, kind) in kinds.iter().enumerate() {
        assert!(!kinds[index + 1..].contains(kind));
    }
}

#[test]
fn test_meta_id_order() {
    let low = MetaId::try_from(2).unwrap();
    let high = MetaId::try_from(10).unwrap();
    assert!(low < high);
    assert_eq!(high.max(low), high);
}

#[test]
fn test_store_id_order() {
    let mut stores = BTreeMap::new();
    for id in [3, 1, 2] {
        stores.insert(store_id(id), id);
    }
    let ordered: Vec<u64> = stores.keys().map(|id| id.get()).collect();
    assert_eq!(ordered, vec![1, 2, 3]);
}

#[test]
fn test_region_record_equality() {
    let record = region(1, 1);
    assert_eq!(record, region(1, 1));
    assert_ne!(record, region(4, 1));
    assert_ne!(record, region(1, 2));
}

#[test]
fn test_bootstrap_record_equality() {
    let record = bootstrap(2, region(1, 1));
    assert_eq!(record, bootstrap(2, region(1, 1)));
    assert_ne!(record, bootstrap(3, region(1, 1)));
}

#[test]
fn test_scheduler_member_record_equality() {
    let record = member(SCHEDULER_MEMBER_ID, "http://127.0.0.1:2380");
    assert_eq!(record, member(1, "http://127.0.0.1:2380"));
    assert_ne!(record, member(2, "http://127.0.0.1:2380"));
    assert_ne!(record, member(1, "http://127.0.0.1:2381"));
}

fn store_id(id: u64) -> StoreId {
    StoreId::from(MetaId::try_from(id).unwrap())
}

fn region(id: u64, conf_ver: u64) -> RegionRecord {
    RegionRecord {
        id: RegionId::from(MetaId::try_from(id).unwrap()),
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        epoch: RegionEpoch {
            version: 1,
            conf_ver,
        },
        peers: vec![PeerRecord {
            id: PeerId::from(MetaId::try_from(3).unwrap()),
            store_id: store_id(2),
        }],
    }
}

fn bootstrap(store: u64, region: RegionRecord) -> BootstrapRecord {
    BootstrapRecord {
        store_id: store_id(store),
        region,
    }
}

fn member(id: u64, url: &str) -> SchedulerMemberRecord {
    SchedulerMemberRecord {
        id,
        url: CanonicalUrl::parse(url).unwrap(),
    }
}
