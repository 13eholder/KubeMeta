use crate::command::{KeyValue, RangeError, RangeResult};
use bytes::Bytes;

use super::backend::{Backend, PrefixBackend};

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
    pub(crate) limit: usize,
    pub(crate) count_only: bool,
    pub(crate) keys_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PutResult {
    Applied(Option<KeyValue>),
    CompareFailed(Option<KeyValue>),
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
        self.backend.put(key, value, write_revision, option)
    }

    pub(crate) fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> Result<RangeResult, RangeError> {
        self.backend.range(key, range_end, cur_revision, option)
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
                    .unwrap()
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
                    put(&mut state, missing, b"value", 1, PutOption::IfVersion(1)),
                    PutResult::CompareFailed(None)
                );
                assert_eq!(
                    delete(&mut state, missing, 2, PutOption::IfModRevision(0)),
                    PutResult::Applied(None)
                );
                assert_eq!(range_one(&state, missing, 2, RangeOption::default()), None);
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

                let all = state
                    .range(start, end, current, RangeOption::default())
                    .unwrap();
                assert_eq!(all.count, 3);
                assert_eq!(all.kvs.len(), 3);
                assert!(!all.more);
                assert_eq!(all.kvs[0].key.as_ref(), b"/registry/pods/default/a");
                assert_eq!(all.kvs[2].key.as_ref(), b"/registry/pods/default/c");

                let resource_without_slash = state
                    .range(
                        b"/registry/pods",
                        b"/registry/podt",
                        current,
                        RangeOption::default(),
                    )
                    .unwrap();
                assert_eq!(resource_without_slash, all);

                let limited = state
                    .range(
                        start,
                        end,
                        current,
                        RangeOption {
                            limit: 2,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(limited.count, 3);
                assert_eq!(limited.kvs.len(), 2);
                assert!(limited.more);

                let continued = state
                    .range(
                        b"/registry/pods/default/b\0",
                        end,
                        current,
                        RangeOption::default(),
                    )
                    .unwrap();
                assert_eq!(continued.count, 1);
                assert_eq!(continued.kvs[0].key.as_ref(), b"/registry/pods/default/c");

                let historical = state
                    .range(
                        start,
                        end,
                        current,
                        RangeOption {
                            at_revision: 2,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(historical.count, 2);
                assert_eq!(historical.kvs.len(), 2);

                let namespace = state
                    .range(
                        b"/registry/pods/default/",
                        b"/registry/pods/default0",
                        current,
                        RangeOption::default(),
                    )
                    .unwrap();
                assert_eq!(namespace.count, 3);
                let namespace_count = state
                    .range(
                        b"/registry/pods/default/",
                        b"/registry/pods/default0",
                        current,
                        RangeOption {
                            count_only: true,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(namespace_count.count, 3);

                let count_only = state
                    .range(
                        start,
                        end,
                        current,
                        RangeOption {
                            count_only: true,
                            keys_only: true,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(count_only.count, 3);
                assert!(count_only.kvs.is_empty());
                assert!(!count_only.more);

                let limited_count = state
                    .range(
                        start,
                        end,
                        current,
                        RangeOption {
                            limit: 2,
                            count_only: true,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(limited_count.count, 3);
                assert!(limited_count.kvs.is_empty());
                assert!(!limited_count.more);

                let keys_only = state
                    .range(
                        start,
                        end,
                        current,
                        RangeOption {
                            keys_only: true,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert!(
                    keys_only
                        .kvs
                        .iter()
                        .all(|kv| kv.value.as_deref() == Some(b"".as_slice()))
                );
                let requested = state.range(start, end, 2, RangeOption::default()).unwrap();
                assert_eq!(requested.count, 2);
                assert_eq!(requested.kvs.len(), 2);
                assert_eq!(requested.kvs[0].key.as_ref(), b"/registry/pods/default/a");
                assert_eq!(requested.kvs[1].key.as_ref(), b"/registry/pods/default/b");

                let requested_count = state
                    .range(
                        start,
                        end,
                        2,
                        RangeOption {
                            count_only: true,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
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
                        PutOption::IfModRevision(0)
                    ),
                    PutResult::Applied(Some(_))
                ));
                assert_kv(
                    range_one(&grouped, grouped_key, 1, RangeOption::default()),
                    grouped_key,
                    b"widget",
                    1,
                    1,
                    1,
                );
                let grouped_with_slash = grouped
                    .range(
                        b"/registry/example.com/widgets/",
                        b"/registry/example.com/widgets0",
                        1,
                        RangeOption::default(),
                    )
                    .unwrap();
                assert_eq!(grouped_with_slash.count, 1);
                assert_eq!(grouped_with_slash.kvs[0].key.as_ref(), grouped_key);
                let grouped_without_slash = grouped
                    .range(
                        b"/registry/example.com/widgets",
                        b"/registry/example.com/widgett",
                        1,
                        RangeOption::default(),
                    )
                    .unwrap();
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

                let latest = state
                    .range(
                        b"/registry/pods/",
                        b"/registry/pods0",
                        7,
                        RangeOption {
                            limit: 2,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(latest.count, 3);
                assert_eq!(latest.kvs.len(), 2);
                assert_eq!(latest.kvs[0].key.as_ref(), b"/registry/pods/default/a");
                assert_eq!(latest.kvs[1].key.as_ref(), b"/registry/pods/default/c");
                assert!(latest.more);

                let historical = state
                    .range(
                        b"/registry/pods/",
                        b"/registry/pods0",
                        7,
                        RangeOption {
                            at_revision: 5,
                            limit: 2,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(historical.count, 5);
                assert_eq!(historical.kvs.len(), 2);
                assert_eq!(historical.kvs[0].key.as_ref(), b"/registry/pods/default/a");
                assert_eq!(historical.kvs[1].key.as_ref(), b"/registry/pods/default/b");
                assert!(historical.more);

                let point = state
                    .range(
                        b"/registry/pods/default/a",
                        b"",
                        7,
                        RangeOption {
                            limit: 1,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(point.count, 1);
                assert_eq!(point.kvs.len(), 1);
                assert!(!point.more);

                let deleted_point = state
                    .range(
                        b"/registry/pods/default/b",
                        b"",
                        7,
                        RangeOption {
                            limit: 1,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
                assert_eq!(deleted_point.count, 0);
                assert!(deleted_point.kvs.is_empty());
                assert!(!deleted_point.more);

                let count_only = state
                    .range(
                        b"/registry/pods/",
                        b"/registry/pods0",
                        7,
                        RangeOption {
                            limit: 2,
                            count_only: true,
                            at_revision: 5,
                            ..RangeOption::default()
                        },
                    )
                    .unwrap();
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
                assert_range_contract::<EtcdBackend>();
            }

            #[test]
            fn test_prefix_backend_contract() {
                assert_state_contract::<PrefixBackend>();
                assert_range_contract::<PrefixBackend>();
            }

            #[test]
            fn test_triple_map_backend_contract() {
                assert_state_contract::<TripleMapBackend>();
                assert_range_contract::<TripleMapBackend>();
            }
        }
    }
}
