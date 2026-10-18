use bytes::Bytes;

use super::*;
use crate::command::{KeyValue, RangeCommand};
use crate::mvcc::backend::{EtcdBackend, PrefixBackend, TripleMapBackend};

fn put<B: Backend>(
    state: &mut State<B>,
    key: &[u8],
    value: &[u8],
    revision: i64,
    option: TxnOption,
) -> PutResult {
    state.put(
        Bytes::copy_from_slice(key),
        Some(Bytes::copy_from_slice(value)),
        revision,
        option,
    )
}

fn delete<B: Backend>(
    state: &mut State<B>,
    key: &[u8],
    revision: i64,
    option: TxnOption,
) -> PutResult {
    state.put(Bytes::copy_from_slice(key), None, revision, option)
}

fn range<B: Backend>(
    source: &State<B>,
    key: &[u8],
    range_end: &[u8],
    cur_revision: i64,
    option: RangeOption,
) -> RangeResult {
    let command = RangeCommand::new(
        Bytes::copy_from_slice(key),
        Bytes::copy_from_slice(range_end),
        option,
    )
    .unwrap();
    let at_revision = if option.at_revision == 0 {
        cur_revision
    } else {
        option.at_revision
    };
    source.range(command.range(), at_revision, option)
}

fn range_one<B: Backend>(
    state: &State<B>,
    key: &[u8],
    cur_revision: i64,
    option: RangeOption,
) -> Option<KeyValue> {
    range(state, key, b"", cur_revision, option)
        .kvs
        .into_iter()
        .next()
}

fn assert_kv(
    value: Option<KeyValue>,
    key: &[u8],
    expected_value: &[u8],
    create_revision: i64,
    mod_revision: i64,
    version: i64,
) {
    assert_eq!(
        value,
        Some(KeyValue {
            key: Bytes::copy_from_slice(key),
            value: Some(Bytes::copy_from_slice(expected_value)),
            create_revision,
            mod_revision,
            version,
        })
    );
}

pub(crate) fn assert_state_contract<B: Backend>() {
    let mut state = State::<B>::new();
    let key = b"/registry/pods/default/pod-a";

    let missing = b"/registry/example.com/widgets/default/missing";
    assert_eq!(
        put(&mut state, missing, b"value", 1, TxnOption::IfVersion(1)),
        PutResult::CompareFailed(None)
    );
    assert_eq!(
        delete(&mut state, missing, 2, TxnOption::IfModRevision(0)),
        PutResult::Noop
    );
    assert_eq!(range_one(&state, missing, 2, RangeOption::default()), None);
    assert!(matches!(
        put(&mut state, key, b"v1", 1, TxnOption::IfModRevision(0)),
        PutResult::Put(_)
    ));
    assert_kv(
        range_one(&state, key, 1, RangeOption::default()),
        key,
        b"v1",
        1,
        1,
        1,
    );

    assert!(matches!(
        put(&mut state, key, b"rejected", 2, TxnOption::IfModRevision(9)),
        PutResult::CompareFailed(Some(_))
    ));
    assert_kv(
        range_one(&state, key, 2, RangeOption::default()),
        key,
        b"v1",
        1,
        1,
        1,
    );
    assert!(matches!(
        put(&mut state, key, b"v2", 3, TxnOption::IfVersion(1)),
        PutResult::Put(_)
    ));
    assert_kv(
        range_one(&state, key, 3, RangeOption::default()),
        key,
        b"v2",
        1,
        3,
        2,
    );
    assert_kv(
        range_one(
            &state,
            key,
            3,
            RangeOption {
                at_revision: 2,
                ..RangeOption::default()
            },
        ),
        key,
        b"v1",
        1,
        1,
        1,
    );
    let PutResult::Delete { prev } = delete(&mut state, key, 4, TxnOption::IfModRevision(3)) else {
        panic!("applied delete must carry the removed record");
    };
    assert_eq!(prev.value.as_deref(), Some(b"v2".as_slice()));
    assert_eq!(prev.mod_revision, 3);
    assert_eq!(range_one(&state, key, 4, RangeOption::default()), None);
    assert_eq!(range_one(&state, key, 7, RangeOption::default()), None);
    assert_kv(
        range_one(
            &state,
            key,
            4,
            RangeOption {
                at_revision: 3,
                ..RangeOption::default()
            },
        ),
        key,
        b"v2",
        1,
        3,
        2,
    );
    assert!(matches!(
        put(&mut state, key, b"rebuilt", 8, TxnOption::IfVersion(0)),
        PutResult::Put(_)
    ));
    assert_kv(
        range_one(&state, key, 8, RangeOption::default()),
        key,
        b"rebuilt",
        8,
        8,
        1,
    );

    // 重建后仍须保留旧世代历史，以及删除到重建之间的不可见空档。
    for (revision, expected) in [
        (3, Some((b"v2".as_slice(), 1, 3, 2))),
        (4, None),
        (7, None),
        (8, Some((b"rebuilt".as_slice(), 8, 8, 1))),
    ] {
        let option = RangeOption {
            at_revision: revision,
            ..RangeOption::default()
        };
        let point = range_one(&state, key, 8, option);
        match expected {
            Some((value, created, modified, version)) => {
                assert_kv(point.clone(), key, value, created, modified, version);
            }
            None => assert_eq!(point, None),
        }
        let listed = range(&state, b"/registry/pods/", b"/registry/pods0", 8, option);
        assert_eq!(listed.count, i64::from(point.is_some()));
        assert!(!listed.more);
        assert_eq!(listed.kvs, point.into_iter().collect::<Vec<_>>());
        let counted = range(
            &state,
            b"/registry/pods/",
            b"/registry/pods0",
            8,
            RangeOption {
                count_only: true,
                ..option
            },
        );
        assert_eq!(counted.count, listed.count);
        assert!(counted.kvs.is_empty());
    }
}

fn assert_special_key_contract<B: Backend>() {
    let mut state = State::<B>::new();
    let key = b"compact_rev_key";
    let missing = b"missing_special_key";
    assert!(matches!(
        put(&mut state, key, b"v1", 1, TxnOption::IfModRevision(0)),
        PutResult::Put(_)
    ));
    assert!(matches!(
        put(&mut state, key, b"v2", 3, TxnOption::IfModRevision(1)),
        PutResult::Put(_)
    ));
    assert!(matches!(
        delete(&mut state, key, 4, TxnOption::IfModRevision(3)),
        PutResult::Delete { .. }
    ));

    // 无 /registry 前缀的特殊 key 与普通 key 走同一 range 点读路径。
    for (revision, expected) in [
        (0, None),
        (1, Some((b"v1".as_slice(), 1, 1, 1))),
        (2, Some((b"v1".as_slice(), 1, 1, 1))),
        (3, Some((b"v2".as_slice(), 1, 3, 2))),
        (4, None),
    ] {
        let option = RangeOption {
            at_revision: revision,
            ..RangeOption::default()
        };
        let point = range_one(&state, key, 4, option);
        match expected {
            Some((value, created, modified, version)) => {
                assert_kv(point, key, value, created, modified, version);
            }
            None => assert_eq!(point, None),
        }
    }
    assert_eq!(range_one(&state, missing, 0, RangeOption::default()), None);
}

fn populated_state<B: Backend>() -> State<B> {
    let mut state = State::<B>::new();
    for (revision, key, value) in [
        (1, b"/registry/pods/default/a".as_slice(), b"a".as_slice()),
        (2, b"/registry/pods/default/b".as_slice(), b"b".as_slice()),
        (3, b"/registry/pods/default/c".as_slice(), b"c".as_slice()),
        (
            4,
            b"/registry/secrets/default/s".as_slice(),
            b"s".as_slice(),
        ),
    ] {
        assert!(matches!(
            put(
                &mut state,
                key,
                value,
                revision,
                TxnOption::IfModRevision(0)
            ),
            PutResult::Put(_)
        ));
    }
    state
}

pub(crate) fn assert_range_contract<B: Backend>() {
    let state = populated_state::<B>();
    let start = b"/registry/pods/";
    let end = b"/registry/pods0";
    let current = 4;

    let all = range(&state, start, end, current, RangeOption::default());
    assert_eq!(all.count, 3);
    assert_eq!(all.kvs.len(), 3);
    assert!(!all.more);
    assert_eq!(all.kvs[0].key.as_ref(), b"/registry/pods/default/a");
    assert_eq!(all.kvs[2].key.as_ref(), b"/registry/pods/default/c");

    let resource_without_slash = range(
        &state,
        b"/registry/pods",
        b"/registry/podt",
        current,
        RangeOption::default(),
    );
    assert_eq!(resource_without_slash, all);

    let limited = range(
        &state,
        start,
        end,
        current,
        RangeOption {
            limit: 2,
            ..RangeOption::default()
        },
    );
    assert_eq!(limited.count, 3);
    assert_eq!(limited.kvs.len(), 2);
    assert!(limited.more);

    let continued = range(
        &state,
        b"/registry/pods/default/b\0",
        end,
        current,
        RangeOption::default(),
    );
    assert_eq!(continued.count, 1);
    assert_eq!(continued.kvs[0].key.as_ref(), b"/registry/pods/default/c");

    let historical = range(
        &state,
        start,
        end,
        current,
        RangeOption {
            at_revision: 2,
            ..RangeOption::default()
        },
    );
    assert_eq!(historical.count, 2);
    assert_eq!(historical.kvs.len(), 2);

    let namespace = range(
        &state,
        b"/registry/pods/default/",
        b"/registry/pods/default0",
        current,
        RangeOption::default(),
    );
    assert_eq!(namespace.count, 3);
    let namespace_count = range(
        &state,
        b"/registry/pods/default/",
        b"/registry/pods/default0",
        current,
        RangeOption {
            count_only: true,
            ..RangeOption::default()
        },
    );
    assert_eq!(namespace_count.count, 3);

    let count_only = range(
        &state,
        start,
        end,
        current,
        RangeOption {
            count_only: true,
            keys_only: true,
            ..RangeOption::default()
        },
    );
    assert_eq!(count_only.count, 3);
    assert!(count_only.kvs.is_empty());
    assert!(!count_only.more);

    let limited_count = range(
        &state,
        start,
        end,
        current,
        RangeOption {
            limit: 2,
            count_only: true,
            ..RangeOption::default()
        },
    );
    assert_eq!(limited_count.count, 3);
    assert!(limited_count.kvs.is_empty());
    assert!(!limited_count.more);

    let keys_only = range(
        &state,
        start,
        end,
        current,
        RangeOption {
            keys_only: true,
            ..RangeOption::default()
        },
    );
    assert!(
        keys_only
            .kvs
            .iter()
            .all(|kv| kv.value.as_deref() == Some(b"".as_slice()))
    );
    let requested = range(&state, start, end, 2, RangeOption::default());
    assert_eq!(requested.count, 2);
    assert_eq!(requested.kvs.len(), 2);
    assert_eq!(requested.kvs[0].key.as_ref(), b"/registry/pods/default/a");
    assert_eq!(requested.kvs[1].key.as_ref(), b"/registry/pods/default/b");

    let requested_count = range(
        &state,
        start,
        end,
        2,
        RangeOption {
            count_only: true,
            ..RangeOption::default()
        },
    );
    assert_eq!(requested_count.count, 2);
    assert!(requested_count.kvs.is_empty());

    let mut grouped = State::<B>::new();
    let grouped_key = b"/registry/example.com/widgets/default/widget-a";
    assert!(matches!(
        put(
            &mut grouped,
            grouped_key,
            b"widget",
            1,
            TxnOption::IfModRevision(0)
        ),
        PutResult::Put(_)
    ));
    assert_kv(
        range_one(&grouped, grouped_key, 1, RangeOption::default()),
        grouped_key,
        b"widget",
        1,
        1,
        1,
    );
    let grouped_with_slash = range(
        &grouped,
        b"/registry/example.com/widgets/",
        b"/registry/example.com/widgets0",
        1,
        RangeOption::default(),
    );
    assert_eq!(grouped_with_slash.count, 1);
    assert_eq!(grouped_with_slash.kvs[0].key.as_ref(), grouped_key);
    let grouped_without_slash = range(
        &grouped,
        b"/registry/example.com/widgets",
        b"/registry/example.com/widgett",
        1,
        RangeOption::default(),
    );
    assert_eq!(grouped_without_slash, grouped_with_slash);
}

fn assert_limited_range_filters_tombstones<B: Backend>() {
    let mut state = State::<B>::new();
    for (revision, key) in [
        (1, b"/registry/pods/default/a".as_slice()),
        (2, b"/registry/pods/default/b".as_slice()),
        (3, b"/registry/pods/default/c".as_slice()),
        (4, b"/registry/pods/default/d".as_slice()),
        (5, b"/registry/pods/default/e".as_slice()),
    ] {
        assert!(matches!(
            put(&mut state, key, key, revision, TxnOption::IfModRevision(0)),
            PutResult::Put(_)
        ));
    }
    assert!(matches!(
        delete(
            &mut state,
            b"/registry/pods/default/b",
            6,
            TxnOption::IfModRevision(2)
        ),
        PutResult::Delete { .. }
    ));
    assert!(matches!(
        delete(
            &mut state,
            b"/registry/pods/default/d",
            7,
            TxnOption::IfModRevision(4)
        ),
        PutResult::Delete { .. }
    ));

    let latest = range(
        &state,
        b"/registry/pods/",
        b"/registry/pods0",
        7,
        RangeOption {
            limit: 2,
            ..RangeOption::default()
        },
    );
    assert_eq!(latest.count, 3);
    assert_eq!(latest.kvs.len(), 2);
    assert_eq!(latest.kvs[0].key.as_ref(), b"/registry/pods/default/a");
    assert_eq!(latest.kvs[1].key.as_ref(), b"/registry/pods/default/c");
    assert!(latest.more);

    let historical = range(
        &state,
        b"/registry/pods/",
        b"/registry/pods0",
        7,
        RangeOption {
            at_revision: 5,
            limit: 2,
            ..RangeOption::default()
        },
    );
    assert_eq!(historical.count, 5);
    assert_eq!(historical.kvs.len(), 2);
    assert_eq!(historical.kvs[0].key.as_ref(), b"/registry/pods/default/a");
    assert_eq!(historical.kvs[1].key.as_ref(), b"/registry/pods/default/b");
    assert!(historical.more);

    let point = range(
        &state,
        b"/registry/pods/default/a",
        b"",
        7,
        RangeOption {
            limit: 1,
            ..RangeOption::default()
        },
    );
    assert_eq!(point.count, 1);
    assert_eq!(point.kvs.len(), 1);
    assert!(!point.more);

    let deleted_point = range(
        &state,
        b"/registry/pods/default/b",
        b"",
        7,
        RangeOption {
            limit: 1,
            ..RangeOption::default()
        },
    );
    assert_eq!(deleted_point.count, 0);
    assert!(deleted_point.kvs.is_empty());
    assert!(!deleted_point.more);

    let count_only = range(
        &state,
        b"/registry/pods/",
        b"/registry/pods0",
        7,
        RangeOption {
            limit: 2,
            count_only: true,
            at_revision: 5,
            ..RangeOption::default()
        },
    );
    assert_eq!(count_only.count, 5);
    assert!(count_only.kvs.is_empty());
    assert!(!count_only.more);
}

#[test]
fn test_backends_range_limit_tombstone() {
    assert_limited_range_filters_tombstones::<EtcdBackend>();
    assert_limited_range_filters_tombstones::<PrefixBackend>();
    assert_limited_range_filters_tombstones::<TripleMapBackend>();
}

#[test]
fn test_etcd_backend_contract() {
    assert_state_contract::<EtcdBackend>();
    assert_special_key_contract::<EtcdBackend>();
    assert_range_contract::<EtcdBackend>();
}

#[test]
fn test_prefix_backend_contract() {
    assert_state_contract::<PrefixBackend>();
    assert_special_key_contract::<PrefixBackend>();
    assert_range_contract::<PrefixBackend>();
}

#[test]
fn test_triple_map_backend_contract() {
    assert_state_contract::<TripleMapBackend>();
    assert_special_key_contract::<TripleMapBackend>();
    assert_range_contract::<TripleMapBackend>();
}

fn record(
    key: &[u8],
    value: Option<&[u8]>,
    create_revision: i64,
    mod_revision: i64,
    version: i64,
) -> KeyValue {
    KeyValue {
        key: Bytes::copy_from_slice(key),
        value: value.map(Bytes::copy_from_slice),
        create_revision,
        mod_revision,
        version,
    }
}

fn snapshot_fixture<B: Backend>() -> (State<B>, Vec<KeyValue>) {
    let mut state = State::<B>::new();
    let pod_a = b"/registry/pods/default/a".as_slice();
    let pod_b = b"/registry/pods/default/b".as_slice();
    let secret = b"/registry/secrets/default/s".as_slice();
    type SnapshotWrite<'a> = (i64, &'a [u8], Option<&'a [u8]>, TxnOption);
    let writes: &[SnapshotWrite<'_>] = &[
        (
            1,
            pod_a,
            Some(b"a1".as_slice()),
            TxnOption::IfModRevision(0),
        ),
        (
            2,
            secret,
            Some(b"s1".as_slice()),
            TxnOption::IfModRevision(0),
        ),
        (
            3,
            pod_a,
            Some(b"a2".as_slice()),
            TxnOption::IfModRevision(1),
        ),
        (
            4,
            pod_b,
            Some(b"b1".as_slice()),
            TxnOption::IfModRevision(0),
        ),
        (5, pod_b, None, TxnOption::IfModRevision(4)),
        (
            6,
            secret,
            Some(b"s2".as_slice()),
            TxnOption::IfModRevision(2),
        ),
        (
            7,
            pod_a,
            Some(b"a3".as_slice()),
            TxnOption::IfModRevision(3),
        ),
        (
            8,
            pod_b,
            Some(b"b2".as_slice()),
            TxnOption::IfModRevision(0),
        ),
        (9, secret, None, TxnOption::IfModRevision(6)),
        (
            10,
            pod_b,
            Some(b"b3".as_slice()),
            TxnOption::IfModRevision(8),
        ),
        (
            11,
            secret,
            Some(b"s3".as_slice()),
            TxnOption::IfModRevision(0),
        ),
        (12, pod_a, None, TxnOption::IfModRevision(7)),
    ];
    for (revision, key, value, option) in writes {
        let result = state.put(
            Bytes::copy_from_slice(key),
            value.map(Bytes::copy_from_slice),
            *revision,
            *option,
        );
        assert!(
            matches!(result, PutResult::Put(_) | PutResult::Delete { .. }),
            "fixture write at revision {revision} must apply"
        );
    }

    let expected = vec![
        record(pod_a, Some(b"a1".as_slice()), 1, 1, 1),
        record(secret, Some(b"s1".as_slice()), 2, 2, 1),
        record(pod_a, Some(b"a2".as_slice()), 1, 3, 2),
        record(pod_b, Some(b"b1".as_slice()), 4, 4, 1),
        record(pod_b, None, 4, 5, 2),
        record(secret, Some(b"s2".as_slice()), 2, 6, 2),
        record(pod_a, Some(b"a3".as_slice()), 1, 7, 3),
        record(pod_b, Some(b"b2".as_slice()), 8, 8, 1),
        record(secret, None, 2, 9, 3),
        record(pod_b, Some(b"b3".as_slice()), 8, 10, 2),
        record(secret, Some(b"s3".as_slice()), 11, 11, 1),
        record(pod_a, None, 1, 12, 4),
    ];
    (state, expected)
}

fn assert_snapshot_behavior<B: Backend>(state: &State<B>) {
    let pod_a = b"/registry/pods/default/a".as_slice();
    let pod_b = b"/registry/pods/default/b".as_slice();
    let secret = b"/registry/secrets/default/s".as_slice();
    let current = 12;

    for (revision, key, expected) in [
        (1i64, pod_a, Some((b"a1".as_slice(), 1, 1, 1))),
        (2, pod_a, Some((b"a1".as_slice(), 1, 1, 1))),
        (3, pod_a, Some((b"a2".as_slice(), 1, 3, 2))),
        (6, pod_a, Some((b"a2".as_slice(), 1, 3, 2))),
        (7, pod_a, Some((b"a3".as_slice(), 1, 7, 3))),
        (11, pod_a, Some((b"a3".as_slice(), 1, 7, 3))),
        (4, pod_b, Some((b"b1".as_slice(), 4, 4, 1))),
        (5, pod_b, None),
        (7, pod_b, None),
        (8, pod_b, Some((b"b2".as_slice(), 8, 8, 1))),
        (9, pod_b, Some((b"b2".as_slice(), 8, 8, 1))),
        (2, secret, Some((b"s1".as_slice(), 2, 2, 1))),
        (6, secret, Some((b"s2".as_slice(), 2, 6, 2))),
        (9, secret, None),
        (10, secret, None),
    ] {
        let option = RangeOption {
            at_revision: revision,
            ..RangeOption::default()
        };
        let point = range_one(state, key, current, option);
        match expected {
            Some((value, created, modified, version)) => {
                assert_kv(point, key, value, created, modified, version);
            }
            None => assert_eq!(point, None),
        }
    }

    assert_eq!(
        range_one(state, pod_a, current, RangeOption::default()),
        None
    );
    assert_kv(
        range_one(state, pod_b, current, RangeOption::default()),
        pod_b,
        b"b3",
        8,
        10,
        2,
    );
    assert_kv(
        range_one(state, secret, current, RangeOption::default()),
        secret,
        b"s3",
        11,
        11,
        1,
    );

    let pods = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption::default(),
    );
    assert_eq!(pods.count, 1);
    assert_eq!(
        pods.kvs,
        vec![record(pod_b, Some(b"b3".as_slice()), 8, 10, 2)]
    );

    let pods_at_four = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption {
            at_revision: 4,
            ..RangeOption::default()
        },
    );
    assert_eq!(pods_at_four.count, 2);
    assert_eq!(
        pods_at_four.kvs,
        vec![
            record(pod_a, Some(b"a2".as_slice()), 1, 3, 2),
            record(pod_b, Some(b"b1".as_slice()), 4, 4, 1),
        ]
    );

    let pods_at_seven = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption {
            at_revision: 7,
            ..RangeOption::default()
        },
    );
    assert_eq!(pods_at_seven.count, 1);
    assert_eq!(
        pods_at_seven.kvs,
        vec![record(pod_a, Some(b"a3".as_slice()), 1, 7, 3)]
    );

    let pods_at_eight = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption {
            at_revision: 8,
            ..RangeOption::default()
        },
    );
    assert_eq!(pods_at_eight.count, 2);
    assert_eq!(
        pods_at_eight.kvs,
        vec![
            record(pod_a, Some(b"a3".as_slice()), 1, 7, 3),
            record(pod_b, Some(b"b2".as_slice()), 8, 8, 1),
        ]
    );

    let secrets = range(
        state,
        b"/registry/secrets/",
        b"/registry/secrets0",
        current,
        RangeOption::default(),
    );
    assert_eq!(secrets.count, 1);
    assert_eq!(
        secrets.kvs,
        vec![record(secret, Some(b"s3".as_slice()), 11, 11, 1)]
    );

    let secrets_at_six = range(
        state,
        b"/registry/secrets/",
        b"/registry/secrets0",
        current,
        RangeOption {
            at_revision: 6,
            ..RangeOption::default()
        },
    );
    assert_eq!(secrets_at_six.count, 1);
    assert_eq!(
        secrets_at_six.kvs,
        vec![record(secret, Some(b"s2".as_slice()), 2, 6, 2)]
    );

    let secrets_at_nine = range(
        state,
        b"/registry/secrets/",
        b"/registry/secrets0",
        current,
        RangeOption {
            at_revision: 9,
            ..RangeOption::default()
        },
    );
    assert_eq!(secrets_at_nine.count, 0);
    assert!(secrets_at_nine.kvs.is_empty());

    let limited = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption {
            limit: 1,
            at_revision: 4,
            ..RangeOption::default()
        },
    );
    assert_eq!(limited.count, 2);
    assert_eq!(
        limited.kvs,
        vec![record(pod_a, Some(b"a2".as_slice()), 1, 3, 2)]
    );
    assert!(limited.more);

    let counted = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption {
            count_only: true,
            at_revision: 8,
            ..RangeOption::default()
        },
    );
    assert_eq!(counted.count, 2);
    assert!(counted.kvs.is_empty());
    assert!(!counted.more);

    let keys_only = range(
        state,
        b"/registry/pods/",
        b"/registry/pods0",
        current,
        RangeOption {
            keys_only: true,
            ..RangeOption::default()
        },
    );
    assert_eq!(
        keys_only.kvs,
        vec![record(pod_b, Some(b"".as_slice()), 8, 10, 2)]
    );
}

pub(crate) fn assert_snapshot_contract<B: Backend>() {
    let (state, expected) = snapshot_fixture::<B>();
    assert_snapshot_behavior(&state);

    let records = state.records();
    assert_eq!(
        records.iter().map(|kv| kv.mod_revision).collect::<Vec<_>>(),
        (1..=12).collect::<Vec<_>>()
    );
    assert_eq!(records, expected);

    let restored = State::<B>::restore(records);
    assert_snapshot_behavior(&restored);
    assert_eq!(restored.records(), expected);
}

#[test]
fn test_backends_snapshot_contract() {
    assert_snapshot_contract::<EtcdBackend>();
    assert_snapshot_contract::<PrefixBackend>();
    assert_snapshot_contract::<TripleMapBackend>();
}
