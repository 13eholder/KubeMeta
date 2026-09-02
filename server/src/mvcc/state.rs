use bytes::Bytes;

use super::backend::{Backend, PrefixBackend, is_resource_prefix};

/// K8S中的事务操作不会重叠,一次只修改一个Key,因此唯一对应一个Rev,不需要考虑(Main,Sub)布局,使用i64表示revision足够
///
/// State是内存状态机,数据模型和etcd一致,对应etcd中的key_index和bbolt
///
/// 不负责持久化和Revision分配,只维护Revision和Key两个维度的数据
/// write_revision必须由串行apply层分配且在全局keyspace内唯一
/// FutureRev由上层校验
#[derive(Debug, Clone, Default)]
pub(crate) struct State<B: Backend = PrefixBackend> {
    backend: B,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutOption {
    IfModRevision(i64),
    IfVersion(i64),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RangeOption {
    pub(crate) at_revision: i64,
    pub(crate) limit: i64,
    pub(crate) count_only: bool,
    pub(crate) keys_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyValue {
    pub(crate) key: Bytes,
    pub(crate) value: Option<Bytes>,
    pub(crate) create_revision: i64,
    pub(crate) mod_revision: i64,
    pub(crate) version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PutResult {
    Applied(Option<KeyValue>),
    CompareFailed(Option<KeyValue>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RangeResult {
    pub(crate) kvs: Vec<KeyValue>,
    pub(crate) count: i64,
    pub(crate) more: bool,
}

impl<B: Backend> State<B> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult {
        // TODO(ZMY): 进行SetOption检查
        self.backend.put(key, value, write_revision, option)
    }

    pub(crate) fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        self.backend.range(key, range_end, cur_revision, option)
    }

    /// prefix必须是split_key产生的非空资源前缀,并以'/'结尾
    pub(crate) fn split_resource(&mut self, prefix: &[u8]) -> Option<Self> {
        assert!(
            is_resource_prefix(prefix),
            "resource prefix must be canonical"
        );
        self.backend
            .split_resource(prefix)
            .map(|backend| Self { backend })
    }
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod state {
            use bytes::Bytes;

            use super::super::super::*;
            use crate::mvcc::backend::{EtcdBackend, PrefixBackend, TripleMapBackend};

            fn put<B: Backend>(
                state: &mut State<B>,
                key: &[u8],
                value: &[u8],
                revision: i64,
                option: PutOption,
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
                option: PutOption,
            ) -> PutResult {
                state.put(Bytes::copy_from_slice(key), None, revision, option)
            }

            fn range_one<B: Backend>(
                state: &State<B>,
                key: &[u8],
                cur_revision: i64,
                option: RangeOption,
            ) -> Option<KeyValue> {
                state
                    .range(key, b"", cur_revision, option)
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

                assert_eq!(range_one(&state, key, 1, RangeOption::default()), None);
                assert!(matches!(
                    put(&mut state, key, b"v1", 1, PutOption::IfModRevision(0)),
                    PutResult::Applied(Some(_))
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
                    put(&mut state, key, b"rejected", 2, PutOption::IfModRevision(9)),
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
                    put(&mut state, key, b"v2", 3, PutOption::IfVersion(1)),
                    PutResult::Applied(Some(_))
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

                assert_eq!(
                    delete(&mut state, key, 4, PutOption::IfModRevision(3)),
                    PutResult::Applied(None)
                );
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
                    put(&mut state, key, b"rebuilt", 8, PutOption::IfVersion(0)),
                    PutResult::Applied(Some(_))
                ));
                assert_kv(
                    range_one(&state, key, 8, RangeOption::default()),
                    key,
                    b"rebuilt",
                    8,
                    8,
                    1,
                );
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
                            PutOption::IfModRevision(0)
                        ),
                        PutResult::Applied(Some(_))
                    ));
                }
                state
            }

            pub(crate) fn assert_range_contract<B: Backend>() {
                let state = populated_state::<B>();
                let start = b"/registry/pods/";
                let end = b"/registry/pods0";
                let current = 4;

                let all = state.range(start, end, current, RangeOption::default());
                assert_eq!(all.count, 3);
                assert_eq!(all.kvs.len(), 3);
                assert!(!all.more);
                assert_eq!(all.kvs[0].key.as_ref(), b"/registry/pods/default/a");
                assert_eq!(all.kvs[2].key.as_ref(), b"/registry/pods/default/c");

                let resource_without_slash = state.range(
                    b"/registry/pods",
                    b"/registry/podt",
                    current,
                    RangeOption::default(),
                );
                assert_eq!(resource_without_slash, all);

                let limited = state.range(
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

                let continued = state.range(
                    b"/registry/pods/default/b\0",
                    end,
                    current,
                    RangeOption::default(),
                );
                assert_eq!(continued.count, 1);
                assert_eq!(continued.kvs[0].key.as_ref(), b"/registry/pods/default/c");

                let historical = state.range(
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

                let namespace = state.range(
                    b"/registry/pods/default/",
                    b"/registry/pods/default0",
                    current,
                    RangeOption::default(),
                );
                assert_eq!(namespace.count, 3);
                let namespace_count = state.range(
                    b"/registry/pods/default/",
                    b"/registry/pods/default0",
                    current,
                    RangeOption {
                        count_only: true,
                        ..RangeOption::default()
                    },
                );
                assert_eq!(namespace_count.count, 3);

                let count_only = state.range(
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

                let limited_count = state.range(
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

                let keys_only = state.range(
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
                        put(&mut state, key, key, revision, PutOption::IfModRevision(0)),
                        PutResult::Applied(Some(_))
                    ));
                }
                assert_eq!(
                    delete(
                        &mut state,
                        b"/registry/pods/default/b",
                        6,
                        PutOption::IfModRevision(2)
                    ),
                    PutResult::Applied(None)
                );
                assert_eq!(
                    delete(
                        &mut state,
                        b"/registry/pods/default/d",
                        7,
                        PutOption::IfModRevision(4)
                    ),
                    PutResult::Applied(None)
                );

                let latest = state.range(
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

                let historical = state.range(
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

                let point = state.range(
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

                let deleted_point = state.range(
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

                let count_only = state.range(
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

            pub(crate) fn assert_split_contract<B: Backend>() {
                let mut source = populated_state::<B>();
                let split = source
                    .split_resource(b"/registry/pods/")
                    .expect("pods resource must exist");
                let current = 4;

                assert_eq!(
                    source
                        .range(
                            b"/registry/pods/",
                            b"/registry/pods0",
                            current,
                            RangeOption::default()
                        )
                        .count,
                    0
                );
                assert_eq!(
                    source
                        .range(
                            b"/registry/secrets/",
                            b"/registry/secrets0",
                            current,
                            RangeOption::default()
                        )
                        .count,
                    1
                );
                assert_eq!(
                    split
                        .range(
                            b"/registry/pods/",
                            b"/registry/pods0",
                            current,
                            RangeOption::default()
                        )
                        .count,
                    3
                );
                assert_eq!(
                    split
                        .range(
                            b"/registry/pods/",
                            b"/registry/pods0",
                            current,
                            RangeOption {
                                at_revision: 2,
                                ..RangeOption::default()
                            }
                        )
                        .count,
                    2
                );
                assert_eq!(
                    range_one(
                        &source,
                        b"/registry/pods/default/a",
                        current,
                        RangeOption::default()
                    ),
                    None
                );
                assert_eq!(
                    split
                        .range(
                            b"/registry/secrets/",
                            b"/registry/secrets0",
                            current,
                            RangeOption::default()
                        )
                        .count,
                    0
                );
            }

            #[test]
            fn test_resource_split_rejected() {
                for prefix in [
                    b"".as_slice(),
                    b"/registry/".as_slice(),
                    b"/registry/pods".as_slice(),
                    b"/registry/pods/default/".as_slice(),
                    b"/registry/example.com/".as_slice(),
                    b"/registryX/".as_slice(),
                ] {
                    let result = std::panic::catch_unwind(|| {
                        let mut state = populated_state::<PrefixBackend>();
                        let _ = state.split_resource(prefix);
                    });
                    assert!(result.is_err(), "invalid resource prefix must be rejected");
                }
            }

            #[test]
            fn test_resource_split_supported() {
                for prefix in [
                    b"/registry/pods/".as_slice(),
                    b"/registry/example.com/widgets/".as_slice(),
                ] {
                    let mut state = State::<PrefixBackend>::new();
                    assert!(state.split_resource(prefix).is_none());
                }
            }

            fn assert_cross_resource_range_rejected<B: Backend>() {
                let result = std::panic::catch_unwind(|| {
                    populated_state::<B>().range(
                        b"/registry/pods/",
                        b"/registry/secrets0",
                        4,
                        RangeOption::default(),
                    )
                });
                assert!(result.is_err(), "cross-resource range must be rejected");
            }

            #[test]
            fn test_cross_resource_range_rejected() {
                assert_cross_resource_range_rejected::<EtcdBackend>();
                assert_cross_resource_range_rejected::<PrefixBackend>();
                assert_cross_resource_range_rejected::<TripleMapBackend>();
            }

            #[test]
            fn test_backends_limited_range_filters_tombstones() {
                assert_limited_range_filters_tombstones::<EtcdBackend>();
                assert_limited_range_filters_tombstones::<PrefixBackend>();
                assert_limited_range_filters_tombstones::<TripleMapBackend>();
            }

            #[test]
            fn test_etcd_backend_contract() {
                assert_state_contract::<EtcdBackend>();
                assert_range_contract::<EtcdBackend>();
                assert_split_contract::<EtcdBackend>();
            }

            #[test]
            fn test_prefix_backend_contract() {
                assert_state_contract::<PrefixBackend>();
                assert_range_contract::<PrefixBackend>();
                assert_split_contract::<PrefixBackend>();
            }

            #[test]
            fn test_triple_map_backend_contract() {
                assert_state_contract::<TripleMapBackend>();
                assert_range_contract::<TripleMapBackend>();
                assert_split_contract::<TripleMapBackend>();
            }

            #[test]
            fn test_backends_range_equivalence() {
                let etcd = populated_state::<EtcdBackend>();
                let prefix = populated_state::<PrefixBackend>();
                let triple = populated_state::<TripleMapBackend>();
                let queries = [
                    (
                        b"/registry/pods/".as_slice(),
                        b"/registry/pods0".as_slice(),
                        4,
                        RangeOption::default(),
                    ),
                    (
                        b"/registry/pods/".as_slice(),
                        b"/registry/pods0".as_slice(),
                        4,
                        RangeOption {
                            at_revision: 2,
                            ..RangeOption::default()
                        },
                    ),
                    (
                        b"/registry/pods/default/b\0".as_slice(),
                        b"/registry/pods0".as_slice(),
                        4,
                        RangeOption::default(),
                    ),
                    (
                        b"/registry/secrets/default/s".as_slice(),
                        b"".as_slice(),
                        4,
                        RangeOption::default(),
                    ),
                    (
                        b"/registry/pods/".as_slice(),
                        b"/registry/pods0".as_slice(),
                        4,
                        RangeOption {
                            limit: 2,
                            ..RangeOption::default()
                        },
                    ),
                    (
                        b"/registry/pods/".as_slice(),
                        b"/registry/pods0".as_slice(),
                        4,
                        RangeOption {
                            limit: 2,
                            count_only: true,
                            ..RangeOption::default()
                        },
                    ),
                    (
                        b"/registry/pods/".as_slice(),
                        b"/registry/pods0".as_slice(),
                        4,
                        RangeOption {
                            keys_only: true,
                            ..RangeOption::default()
                        },
                    ),
                ];

                for (key, range_end, cur_revision, option) in queries {
                    let expected = etcd.range(key, range_end, cur_revision, option);
                    assert_eq!(prefix.range(key, range_end, cur_revision, option), expected);
                    assert_eq!(triple.range(key, range_end, cur_revision, option), expected);
                }
            }

            fn split_trace<B: Backend>() -> (RangeResult, RangeResult, RangeResult) {
                let mut source = populated_state::<B>();
                let split = source
                    .split_resource(b"/registry/pods/")
                    .expect("pods resource must exist");
                (
                    source.range(
                        b"/registry/pods/",
                        b"/registry/pods0",
                        4,
                        RangeOption::default(),
                    ),
                    source.range(
                        b"/registry/secrets/",
                        b"/registry/secrets0",
                        4,
                        RangeOption::default(),
                    ),
                    split.range(
                        b"/registry/pods/",
                        b"/registry/pods0",
                        4,
                        RangeOption {
                            at_revision: 2,
                            ..RangeOption::default()
                        },
                    ),
                )
            }

            #[test]
            fn test_backends_split_equivalence() {
                let expected = split_trace::<EtcdBackend>();
                assert_eq!(split_trace::<PrefixBackend>(), expected);
                assert_eq!(split_trace::<TripleMapBackend>(), expected);
            }

            fn tombstone_split_trace<B: Backend>()
            -> (Option<KeyValue>, Option<KeyValue>, Option<KeyValue>) {
                let mut source = State::<B>::new();
                let key = b"/registry/pods/default/deleted";
                assert!(matches!(
                    put(&mut source, key, b"v1", 1, PutOption::IfModRevision(0)),
                    PutResult::Applied(Some(_))
                ));
                assert_eq!(
                    delete(&mut source, key, 2, PutOption::IfModRevision(1)),
                    PutResult::Applied(None)
                );

                let split = source
                    .split_resource(b"/registry/pods/")
                    .expect("deleted pods resource must retain history");
                (
                    range_one(&source, key, 2, RangeOption::default()),
                    range_one(
                        &split,
                        key,
                        2,
                        RangeOption {
                            at_revision: 1,
                            ..RangeOption::default()
                        },
                    ),
                    range_one(&split, key, 2, RangeOption::default()),
                )
            }

            #[test]
            fn test_backends_tombstone_split_equivalence() {
                let expected = tombstone_split_trace::<EtcdBackend>();
                assert_eq!(expected.0, None);
                assert_kv(
                    expected.1.clone(),
                    b"/registry/pods/default/deleted",
                    b"v1",
                    1,
                    1,
                    1,
                );
                assert_eq!(expected.2, None);
                assert_eq!(tombstone_split_trace::<PrefixBackend>(), expected);
                assert_eq!(tombstone_split_trace::<TripleMapBackend>(), expected);
            }

            fn noop_trace<B: Backend>() -> (PutResult, bool, PutResult, bool) {
                let mut state = State::<B>::new();
                let key = b"/registry/example.com/widgets/default/missing";
                let prefix = b"/registry/example.com/widgets/";

                let compare_failed = put(&mut state, key, b"value", 1, PutOption::IfVersion(1));
                let split_after_compare = state.split_resource(prefix).is_some();
                let empty_delete = delete(&mut state, key, 2, PutOption::IfModRevision(0));
                let split_after_delete = state.split_resource(prefix).is_some();

                (
                    compare_failed,
                    split_after_compare,
                    empty_delete,
                    split_after_delete,
                )
            }

            #[test]
            fn test_backends_noop_equivalence() {
                let expected = noop_trace::<EtcdBackend>();
                assert_eq!(noop_trace::<PrefixBackend>(), expected);
                assert_eq!(noop_trace::<TripleMapBackend>(), expected);
            }

            fn mutation_trace<B: Backend>() -> (
                Vec<PutResult>,
                Vec<Option<KeyValue>>,
                RangeResult,
                RangeResult,
            ) {
                let mut state = State::<B>::new();
                let key = b"/registry/pods/default/traced";
                let results = vec![
                    put(&mut state, key, b"v1", 10, PutOption::IfModRevision(0)),
                    put(&mut state, key, b"rejected", 11, PutOption::IfVersion(9)),
                    put(&mut state, key, b"v2", 12, PutOption::IfVersion(1)),
                    delete(&mut state, key, 13, PutOption::IfModRevision(12)),
                    put(&mut state, key, b"rebuilt", 14, PutOption::IfModRevision(0)),
                ];
                let reads = (9..=14)
                    .map(|revision| {
                        range_one(
                            &state,
                            key,
                            14,
                            RangeOption {
                                at_revision: revision,
                                ..RangeOption::default()
                            },
                        )
                    })
                    .collect();
                let latest = state.range(
                    b"/registry/pods/",
                    b"/registry/pods0",
                    14,
                    RangeOption::default(),
                );
                let tombstone = state.range(
                    b"/registry/pods/",
                    b"/registry/pods0",
                    14,
                    RangeOption {
                        at_revision: 13,
                        ..RangeOption::default()
                    },
                );
                (results, reads, latest, tombstone)
            }

            #[test]
            fn test_backends_mutation_equivalence() {
                let expected = mutation_trace::<EtcdBackend>();
                assert_eq!(mutation_trace::<PrefixBackend>(), expected);
                assert_eq!(mutation_trace::<TripleMapBackend>(), expected);
            }

            fn assert_range_revision_delegated<B: Backend>() {
                let mut state = State::<B>::new();
                let key = b"/registry/pods/default/revisioned";
                let sibling = b"/registry/pods/default/sibling";
                let future = b"/registry/pods/default/future";
                assert!(matches!(
                    put(&mut state, key, b"v1", 1, PutOption::IfModRevision(0)),
                    PutResult::Applied(Some(_))
                ));
                assert!(matches!(
                    put(
                        &mut state,
                        sibling,
                        b"sibling",
                        2,
                        PutOption::IfModRevision(0)
                    ),
                    PutResult::Applied(Some(_))
                ));
                assert!(matches!(
                    put(
                        &mut state,
                        future,
                        b"future",
                        3,
                        PutOption::IfModRevision(0)
                    ),
                    PutResult::Applied(Some(_))
                ));
                assert!(matches!(
                    put(&mut state, key, b"v2", 4, PutOption::IfModRevision(1)),
                    PutResult::Applied(Some(_))
                ));

                let historical = range_one(
                    &state,
                    key,
                    4,
                    RangeOption {
                        at_revision: 1,
                        ..RangeOption::default()
                    },
                );
                assert_kv(historical, key, b"v1", 1, 1, 1);

                let delegated = range_one(&state, key, 2, RangeOption::default());
                assert_kv(delegated, key, b"v1", 1, 1, 1);

                let delegated_range = state.range(
                    b"/registry/pods/",
                    b"/registry/pods0",
                    2,
                    RangeOption::default(),
                );
                assert_eq!(delegated_range.count, 2);
                assert_eq!(
                    delegated_range.kvs[0].value.as_deref(),
                    Some(b"v1".as_slice())
                );

                let delegated_count = state.range(
                    b"/registry/pods/",
                    b"/registry/pods0",
                    2,
                    RangeOption {
                        count_only: true,
                        ..RangeOption::default()
                    },
                );
                assert_eq!(delegated_count.count, 2);

                let latest_count = state.range(
                    b"/registry/pods/",
                    b"/registry/pods0",
                    4,
                    RangeOption {
                        count_only: true,
                        ..RangeOption::default()
                    },
                );
                assert_eq!(latest_count.count, 3);

                let current = range_one(&state, key, 4, RangeOption::default());
                assert_kv(current, key, b"v2", 1, 4, 2);
            }

            #[test]
            fn test_range_revision_delegated() {
                assert_range_revision_delegated::<EtcdBackend>();
                assert_range_revision_delegated::<PrefixBackend>();
                assert_range_revision_delegated::<TripleMapBackend>();
            }
        }
    }
}
