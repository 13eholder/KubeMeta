//! Raft apply 单写与快照并发读的发布边界。
//!
//! `MvccStateMachine` 是唯一 writer：独占可变 `State`，按顺序应用单点写事务，
//! 完成 compare 判定、success/failure 分支选择、revision 分配和状态修改后，
//! 通过 ArcSwap 原子发布完整不可变快照。`MvccReader` 只持有发布点，
//! `MvccSnapshot` 是单次读请求持有的已应用点快照。三者都不包含锁，读路径不互斥。
//!
//! applied index 与 proposal/read waiter 的关联随 Raft 接入再设计。

use std::sync::Arc;

use arc_swap::ArcSwap;

use super::backend::{Backend, PrefixBackend, condition_matches};
use super::state::{KeyValue, PutOption, PutResult, RangeOption, RangeResult, State};
use crate::command::{Compare, TxnCommand, TxnFailure, TxnSuccess};

/// 一次完整发布的已应用状态。
///
/// state 和 revision 必须在同一个 Arc 中原子发布，
/// 读者不会观察到新 revision 配旧状态这类跨版本组合。
#[derive(Debug, Clone)]
struct AppliedState<B: Backend> {
    state: State<B>,
    revision: i64,
}

/// 单点写事务的 apply 结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnResult {
    /// compare 成立，success 分支已应用：Put 携带写入后的新记录，Delete 为 None。
    Applied(Option<KeyValue>),
    /// compare 不成立：failure 为 ReadCurrent 时携带当前值，Nothing 时为 None。
    CompareFailed(Option<KeyValue>),
}

/// 唯一 Raft apply writer，独占可变 `State`，不提供绕过 apply 的修改入口。
pub(crate) struct MvccStateMachine<B: Backend = PrefixBackend> {
    current: AppliedState<B>,
    published: Arc<ArcSwap<AppliedState<B>>>,
}

impl<B: Backend> MvccStateMachine<B> {
    /// 创建空状态机与对应的 reader；revision 从 0 开始。
    pub(crate) fn new() -> (Self, MvccReader<B>) {
        let current = AppliedState {
            state: State::new(),
            revision: 0,
        };
        let published = Arc::new(ArcSwap::from_pointee(current.clone()));
        let reader = MvccReader {
            published: Arc::clone(&published),
        };
        (Self { current, published }, reader)
    }

    /// 应用一条 Kubernetes 单点写事务。
    ///
    /// 成功的 Put 或实际删除推进一次 revision；compare 失败和对不存在 key 的
    /// 删除不产生 keyspace change，不推进 revision。仅在 keyspace 变化时
    /// 发布新快照，快照内容不变时不重新发布。
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand) -> TxnResult {
        let revision_before = self.current.revision;
        let result = self.apply_txn_inner(txn);
        if self.current.revision != revision_before {
            self.published.store(Arc::new(self.current.clone()));
        }
        result
    }

    fn apply_txn_inner(&mut self, txn: TxnCommand) -> TxnResult {
        let TxnCommand {
            key,
            compare,
            success,
            failure,
        } = txn;
        let option = match compare {
            Compare::ModRevision(expected) => PutOption::IfModRevision(expected),
            Compare::Version(expected) => PutOption::IfVersion(expected),
        };

        // compare 判定与 failure 回读共用同一次当前值读取
        let current = self
            .current
            .state
            .range(&key, b"", self.current.revision, RangeOption::default())
            .kvs
            .into_iter()
            .next();
        if !condition_matches(current.as_ref(), option) {
            return match failure {
                TxnFailure::Nothing => TxnResult::CompareFailed(None),
                TxnFailure::ReadCurrent => TxnResult::CompareFailed(current),
            };
        }

        // compare 已在上面判定成立，State::put 内部的重复检查必然通过
        let write_revision = self.current.revision + 1;
        match success {
            TxnSuccess::Put(put) => {
                // TODO: lease_id 随 Lease 支持落地，当前不写入 MVCC 记录
                let PutResult::Applied(record) =
                    self.current
                        .state
                        .put(key, Some(put.value), write_revision, option)
                else {
                    unreachable!("compare already evaluated on the same state");
                };
                self.current.revision = write_revision;
                TxnResult::Applied(record)
            }
            TxnSuccess::Delete(delete) => {
                debug_assert_eq!(delete.key, key, "delete key must match compare key");
                if current.is_none() {
                    // 对不存在 key 的删除不产生 keyspace change
                    return TxnResult::Applied(None);
                }
                let result = self.current.state.put(key, None, write_revision, option);
                debug_assert!(matches!(result, PutResult::Applied(None)));
                self.current.revision = write_revision;
                TxnResult::Applied(None)
            }
        }
    }
}

/// 并发 reader，只持有 ArcSwap 发布点，加载最近一次完整发布的不可变快照。
#[derive(Clone)]
pub(crate) struct MvccReader<B: Backend = PrefixBackend> {
    published: Arc<ArcSwap<AppliedState<B>>>,
}

impl<B: Backend> MvccReader<B> {
    /// 加载当前已发布快照。新快照发布后，已开始读取的旧快照继续有效，
    /// 在最后一个读者释放后回收。
    pub(crate) fn load(&self) -> MvccSnapshot<B> {
        MvccSnapshot {
            applied: self.published.load_full(),
        }
    }
}

/// 单次读请求持有的不可变快照：revision 与状态来自同一次发布。
///
/// 快照的 `revision` 即本次读取的 `cur_revision`。调用方必须在读取前拒绝
/// 负 revision 和大于 `revision()` 的 FutureRev。
pub(crate) struct MvccSnapshot<B: Backend = PrefixBackend> {
    applied: Arc<AppliedState<B>>,
}

impl<B: Backend> MvccSnapshot<B> {
    pub(crate) fn revision(&self) -> i64 {
        self.applied.revision
    }

    pub(crate) fn range(&self, key: &[u8], range_end: &[u8], option: RangeOption) -> RangeResult {
        assert!(
            (0..=self.applied.revision).contains(&option.at_revision),
            "read revision must be resolved against the snapshot watermark"
        );
        self.applied
            .state
            .range(key, range_end, self.applied.revision, option)
    }
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod state_machine {
            use bytes::Bytes;

            use super::super::super::*;
            use crate::command::{Compare, DeleteCommand, PutCommand, TxnCommand};
            use crate::mvcc::backend::PrefixBackend;
            use crate::mvcc::state::{KeyValue, RangeOption};

            fn create_txn(key: &'static [u8], value: &'static [u8]) -> TxnCommand {
                TxnCommand {
                    key: Bytes::from_static(key),
                    compare: Compare::ModRevision(0),
                    success: TxnSuccess::Put(PutCommand {
                        value: Bytes::from_static(value),
                        lease_id: 0,
                    }),
                    failure: TxnFailure::Nothing,
                }
            }

            fn update_txn(
                key: &'static [u8],
                value: &'static [u8],
                mod_revision: i64,
            ) -> TxnCommand {
                TxnCommand {
                    key: Bytes::from_static(key),
                    compare: Compare::ModRevision(mod_revision),
                    success: TxnSuccess::Put(PutCommand {
                        value: Bytes::from_static(value),
                        lease_id: 0,
                    }),
                    failure: TxnFailure::ReadCurrent,
                }
            }

            fn delete_txn(key: &'static [u8], mod_revision: i64) -> TxnCommand {
                TxnCommand {
                    key: Bytes::from_static(key),
                    compare: Compare::ModRevision(mod_revision),
                    success: TxnSuccess::Delete(DeleteCommand {
                        key: Bytes::from_static(key),
                    }),
                    failure: TxnFailure::ReadCurrent,
                }
            }

            fn point(
                snapshot: &MvccSnapshot,
                key: &'static [u8],
                at_revision: i64,
            ) -> Option<KeyValue> {
                snapshot
                    .range(
                        key,
                        b"",
                        RangeOption {
                            at_revision,
                            ..RangeOption::default()
                        },
                    )
                    .kvs
                    .into_iter()
                    .next()
            }

            #[test]
            fn test_state_machine_create() {
                let (mut machine, reader) = MvccStateMachine::<PrefixBackend>::new();
                let key = b"/registry/pods/default/pod-a";

                let result = machine.apply_txn(create_txn(key, b"v1"));

                assert!(matches!(result, TxnResult::Applied(Some(_))));
                let snapshot = reader.load();
                assert_eq!(snapshot.revision(), 1);
                assert_eq!(
                    point(&snapshot, key, 0),
                    Some(KeyValue {
                        key: Bytes::from_static(key),
                        value: Some(Bytes::from_static(b"v1")),
                        create_revision: 1,
                        mod_revision: 1,
                        version: 1,
                    })
                );
            }

            #[test]
            fn test_state_machine_compare_failed() {
                let (mut machine, reader) = MvccStateMachine::<PrefixBackend>::new();
                let key = b"/registry/pods/default/pod-a";
                assert!(matches!(
                    machine.apply_txn(create_txn(key, b"v1")),
                    TxnResult::Applied(Some(_))
                ));

                let failed = machine.apply_txn(update_txn(key, b"v2", 9));

                let TxnResult::CompareFailed(Some(current)) = failed else {
                    panic!("stale compare must fail with the current value");
                };
                assert_eq!(current.value.as_deref(), Some(b"v1".as_slice()));
                assert_eq!(current.mod_revision, 1);
                // compare 失败不推进 revision,也不发布新快照
                let snapshot = reader.load();
                assert_eq!(snapshot.revision(), 1);
            }

            #[test]
            fn test_state_machine_delete() {
                let (mut machine, reader) = MvccStateMachine::<PrefixBackend>::new();
                let key = b"/registry/pods/default/pod-a";
                assert!(matches!(
                    machine.apply_txn(create_txn(key, b"v1")),
                    TxnResult::Applied(Some(_))
                ));

                let result = machine.apply_txn(delete_txn(key, 1));

                assert_eq!(result, TxnResult::Applied(None));
                let snapshot = reader.load();
                assert_eq!(snapshot.revision(), 2);
                assert_eq!(point(&snapshot, key, 0), None);
                assert_eq!(
                    point(&snapshot, key, 1).unwrap().value.as_deref(),
                    Some(b"v1".as_slice())
                );
            }

            #[test]
            fn test_state_machine_revision() {
                let (mut machine, reader) = MvccStateMachine::<PrefixBackend>::new();
                let key = b"/registry/pods/default/pod-a";
                assert!(matches!(
                    machine.apply_txn(create_txn(key, b"v1")),
                    TxnResult::Applied(Some(_))
                ));
                // compare 失败不消耗 revision
                assert!(matches!(
                    machine.apply_txn(update_txn(key, b"rejected", 9)),
                    TxnResult::CompareFailed(Some(_))
                ));

                assert!(matches!(
                    machine.apply_txn(update_txn(key, b"v2", 1)),
                    TxnResult::Applied(Some(_))
                ));

                let snapshot = reader.load();
                assert_eq!(snapshot.revision(), 2);
                assert_eq!(
                    point(&snapshot, key, 0),
                    Some(KeyValue {
                        key: Bytes::from_static(key),
                        value: Some(Bytes::from_static(b"v2")),
                        create_revision: 1,
                        mod_revision: 2,
                        version: 2,
                    })
                );
            }

            #[test]
            fn test_state_machine_snapshot() {
                let (mut machine, reader) = MvccStateMachine::<PrefixBackend>::new();
                let key = b"/registry/pods/default/pod-a";
                assert!(matches!(
                    machine.apply_txn(create_txn(key, b"v1")),
                    TxnResult::Applied(Some(_))
                ));
                let stale = reader.load();

                assert!(matches!(
                    machine.apply_txn(update_txn(key, b"v2", 1)),
                    TxnResult::Applied(Some(_))
                ));

                // 旧快照继续读取发布时的状态,新快照看到新值
                assert_eq!(
                    point(&stale, key, 0).unwrap().value.as_deref(),
                    Some(b"v1".as_slice())
                );
                let latest = reader.load();
                assert_eq!(
                    point(&latest, key, 0).unwrap().value.as_deref(),
                    Some(b"v2".as_slice())
                );
            }
        }
    }
}
