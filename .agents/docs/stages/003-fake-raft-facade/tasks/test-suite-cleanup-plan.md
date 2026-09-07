# Stage 003 实现计划：Server 测试契约边界清理

**日期**：2026-09-07
**状态**：已批准
**规格**：[Server 测试契约边界清理](../spec/test-suite-contract-boundaries.md)
**ADR**：[ADR-009](../docs/adr/ADR-009-test-suite-contract-boundaries.md)

## 目标

保留Request→Command协议边界、三Backend显式业务契约及Peer/Server并发行为；删除资源拆分死链、私有布局、一行转发、固定候选等价和重复UNIMPLEMENTED测试。revision允许跳号，Delete空key继续由DeleteCommand转换拒绝，全部预留Command及转换保留。

## 依赖顺序

```text
补高层/generic contract
        ↓
整理Command与KV行为测试
        ↓
调整Peer生命周期测试
        ↓
删除split死代码和白盒测试
        ↓
删除重复测试
        ↓
全量验证并保持工作区未提交
```

必须先补API group、missing-key noop、requested snapshot、upsert、Version及shutdown后拒绝，再删除现有覆盖。

## 阶段一：稳定替代契约

1. 扩展 `assert_state_contract`：missing-key compare/delete均不创建数据；
2. 扩展 `assert_range_contract`：API group资源和调用方cur_revision决定的快照；
3. 新增KvStore upsert和Version compare行为测试；
4. `test_peer_concurrent_writes` 只断言正且唯一，不断言连续；
5. drain测试增加shutdown后新Txn/Range均Unavailable。

检查点：聚焦State、KV、Peer测试通过。

## 阶段二：整理Command测试

1. 保留全部Command类型和TryFrom；
2. Range成功测试删除KvCommand一行包装断言；
3. 合并Txn五种成功转换形态，保留五组拒绝测试；
4. Delete转换继续直接验证空key、range_end、prev_kv；
5. 保留Compact、LeaseGrant、Watch转换测试；可合并Watch控制命令；
6. 删除Maintenance唯一无字段映射测试。

检查点：Command转换测试通过，Delete空key消息保持不变，预留Command引用完整。

## 阶段三：删除死能力与白盒测试

1. 删除State/Backend/DualTree/KeyIndex/RevisionValueStore资源拆分链；
2. 删除split contract、split等价、非法prefix panic及DualTree拆分测试；
3. 删除RevisionValueStore、TripleMap、KeyIndex、split_key、NormalizedRange白盒测试；
4. 保留三个Backend及其显式generic contract。

检查点：MVCC聚焦测试通过；源码不存在split_resource/split_prefix/collect_revisions/take死链。

## 阶段四：删除重复测试

1. 删除固定Range/mutation候选Backend等价测试；
2. 删除Router直接转发测试；
3. 删除Peer write/read、基础shutdown、FutureRev、invalid range重复测试；
4. 删除 `test_state_machine_revision`，不迁移连续性断言；
5. 删除KV、Lease、Maintenance直接UNIMPLEMENTED单元测试；
6. 保留真实TCP四Service UNIMPLEMENTED验证。

检查点：全部server测试通过；无revision连续断言。

## 阶段五：验证

执行：

```bash
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
cargo run -p server --bin server -- --listen-address 127.0.0.1:0
```

真实进程必须绑定端口并在Ctrl-C后以0退出。根据用户最终指令，本轮不创建Git提交，代码与文档继续保留在工作区。

## 风险与缓解

| 风险 | 缓解 |
|---|---|
| 删除KeyIndex测试后API group切分失覆盖 | 先在三Backend generic contract增加API group真实读写 |
| 删除noop/snapshot独立测试后契约丢失 | 先并入通用State/Range contract |
| revision唯一性被误删 | Peer并发测试保留正值和集合唯一性，不检查连续性 |
| Delete空key分支失覆盖 | 保留DeleteCommand转换测试并断言精确消息 |
| 删除预留Command | 仅整理测试，禁止删除类型、字段和TryFrom |
| 意外提交工作区变更 | 不执行 `git commit`，全部变更留给用户继续审阅 |

## 并行化

不使用sub-agent。State contract、Command测试、Peer测试和split删除会共享多个Rust文件，顺序执行更安全。
