use crate::command::{KeyValue, RangeOption, RangeResult, ValidatedRange};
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

    pub(crate) fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        self.backend.get(key, at_revision)
    }

    pub(crate) fn range(
        &self,
        range: &ValidatedRange,
        at_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        self.backend.range(range, at_revision, option)
    }
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod state {
            use bytes::Bytes;

            use super::super::super::*;
            use crate::command::RangeCommand;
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

            fn assert_get_contract<B: Backend>() {
                let mut state = State::<B>::new();
                let key = b"compact_rev_key";
                let missing = b"missing_special_key";
                assert!(matches!(
                    put(&mut state, key, b"v1", 1, PutOption::IfModRevision(0)),
                    PutResult::Applied(Some(_))
                ));
                assert!(matches!(
                    put(&mut state, key, b"v2", 3, PutOption::IfModRevision(1)),
                    PutResult::Applied(Some(_))
                ));
                assert_eq!(
                    delete(&mut state, key, 4, PutOption::IfModRevision(3)),
                    PutResult::Applied(None)
                );

                for revision in [0, 1, 2, 3, 4] {
                    let option = RangeOption {
                        at_revision: revision,
                        ..RangeOption::default()
                    };
                    assert_eq!(
                        state.get(key, revision),
                        range_one(&state, key, 4, option),
                        "revision {revision}"
                    );
                }
                assert_eq!(state.get(missing, 0), None);
                assert_eq!(state.get(missing, 2), None);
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

            fn root_literal_prefix_range<B: Backend>() -> RangeResult {
                let mut state = State::<B>::new();
                assert!(matches!(
                    put(
                        &mut state,
                        b"/registry/pods",
                        b"v",
                        1,
                        PutOption::IfModRevision(0)
                    ),
                    PutResult::Applied(Some(_))
                ));
                range(
                    &state,
                    b"/registry/pods",
                    b"/registry/podt",
                    1,
                    RangeOption::default(),
                )
            }

            /// 已知三后端不一致：写入无斜线 resource root 字面量 key 后做前缀范围读取，
            /// 写入经 split_key 归入 /registry/ 资源，读取经 normalize_resource_root
            /// 路由到 /registry/pods/ 资源；EtcdBackend 按完整区间返回该 key，
            /// Prefix/TripleMap 按资源路由返回空。修复方向（Txn 边界拒绝该类写入，
            /// 或锁定三后端统一行为）待审批，此前保持 ignore。
            #[test]
            #[ignore = "known backend inconsistency; fix pending approval"]
            fn test_backends_root_literal_key_prefix_range() {
                let etcd = root_literal_prefix_range::<EtcdBackend>();
                let prefix = root_literal_prefix_range::<PrefixBackend>();
                let triple_map = root_literal_prefix_range::<TripleMapBackend>();
                assert_eq!(etcd, prefix);
                assert_eq!(prefix, triple_map);
            }

            #[test]
            fn test_etcd_backend_contract() {
                assert_state_contract::<EtcdBackend>();
                assert_get_contract::<EtcdBackend>();
                assert_range_contract::<EtcdBackend>();
            }

            #[test]
            fn test_prefix_backend_contract() {
                assert_state_contract::<PrefixBackend>();
                assert_get_contract::<PrefixBackend>();
                assert_range_contract::<PrefixBackend>();
            }

            #[test]
            fn test_triple_map_backend_contract() {
                assert_state_contract::<TripleMapBackend>();
                assert_get_contract::<TripleMapBackend>();
                assert_range_contract::<TripleMapBackend>();
            }
        }
    }
}
