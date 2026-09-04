# Stage 003 任务清单

## Phase 1：领域契约 + facade + KV

- [ ] `command/result.rs`：KeyValue、TxnResult、ApplyResult、AppliedEvent
- [ ] RaftCommand + RaftFacade trait + FakeRaftFacade
- [ ] RevisionError/LeaseError 与 etcd gRPC 映射
- [ ] KV Range/Txn 接通；子集外 Put/DeleteRange 返回 UNIMPLEMENTED
- [ ] 测试：写后读、compare 失败、FutureRev code+消息

## Phase 2：物理压缩

- [ ] AppliedState 增加 compacted_revision
- [ ] Backend::compact 三后端实现 + 差分测试
- [ ] apply_compact 与水位推进；Compact RPC 接通
- [ ] 测试：latest 不变、水位可读、水位以下 Compacted、FutureRev、base/tombstone/recreate

## Phase 3：Watch 事件流

- [ ] apply 产生 AppliedEvent（完整墓碑 + prev_kv）
- [ ] Backend::scan_events 三后端实现 + 差分测试
- [ ] facade 有界 broadcast + stream 本地 watcher map + 有界响应 mpsc
- [ ] Watch Create/Cancel/Progress；live/历史/future/compacted 路径
- [ ] 测试：prev_kv、多 watcher、慢消费者 lag-replay、请求级取消不终止共享流

## Phase 4：Lease 到期

- [ ] KeyValue 增加 lease_id；三后端历史契约更新
- [ ] LeaseState（lease→有序 keys、key→lease）与 LeaseGrant apply
- [ ] Put lease 关联/重关联/解绑；未知 lease 拒绝
- [ ] facade deadline driver + 内部 LeaseRevoke proposal
- [ ] 到期撤销按 key 序逐 revision 删除并产生 Watch 事件
- [ ] 测试：ID 分配、关联、到期、revision 与事件顺序

## 验证与文档

- [ ] 全量 test/fmt/clippy
- [ ] 真实 tonic 进程 smoke test
- [ ] ADR、实然文档、差异表、验证记录
