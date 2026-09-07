# 规格：Server 测试契约边界清理

**日期**：2026-09-07
**状态**：已批准
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**架构决策**：[ADR-009：按契约边界精简 Server 测试并保留预留 Command](../docs/adr/ADR-009-test-suite-contract-boundaries.md)

## 已确认假设

1. 本规格只清理 `server` crate的测试与被测试独占的资源拆分死代码，不扩展Watch、Lease、Compact或Maintenance业务实现。
2. revision允许跳号；测试不得要求成功写revision连续或形成无空洞序列。
3. compare失败和空删除仍返回操作点当前revision，但不约束下一次成功写取得紧邻revision。
4. Delete空key只在 `DeleteRangeRequest → DeleteCommand` 转换边界检查并拒绝。
5. 现有KV、Compact、Lease、Maintenance和Watch Command及转换全部保留；保留不表示对应RPC已实现。
6. EtcdBackend、PrefixBackend和TripleMapBackend全部保留，并分别通过带显式业务期望的generic contract。
7. 运行时调用链保持 `Server → Router → Peer → MvccStateMachine`；本轮不改变公共Server API。
8. 本轮不创建Git提交；代码、测试、Cargo和文档变更全部保持在工作区，供用户继续审阅。

## 目标

把Server测试整理为四个稳定边界：

```text
Request → Command  → 原始proto字段、合法Command形状、拒绝规则
KvStore            → 执行结果、response、gRPC错误映射
State/Backend       → MVCC历史、范围、墓碑与候选Backend业务契约
Peer/Server         → 并发、生命周期、真实TCP
```

完成后，每个剩余测试必须至少保护一种独立契约：当前可观察行为、Request→Command边界、MVCC不变量、并发正确性或真实错误；不得只固定私有容器布局、一行转发、资源拆分占位能力或另一个候选Backend的输出。

## 技术栈

不新增依赖或feature。沿用：

| 能力 | 现有选择 |
|---|---|
| 语言 | Rust 2024 edition |
| 异步运行时 | Tokio 1 |
| gRPC | tonic 0.14 |
| Protobuf | `proto` crate生成的etcd v3.6.5类型 |
| 状态发布 | arc-swap 1 |
| 持久内存结构 | imbl 7 |
| 测试 | Rust `#[test]`、Tokio `#[tokio::test]`、真实tonic client |

## 命令

```bash
# 聚焦测试
cargo test -p server mvcc::state
cargo test -p server service::kv
cargo test -p server peer
cargo test -p server server

# 全量与真实TCP
cargo test -p server
cargo test -p server --test server

# 格式和静态检查
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace

# 真实进程冒烟
cargo run -p server --bin server -- --listen-address 127.0.0.1:0
```

## 项目结构

```text
server/src/command*.rs                 → 预留Command和领域结果，全部保留
server/src/service/*.rs                → Request→Command转换及Service行为测试
server/src/mvcc/state.rs               → 三Backend共用显式业务契约
server/src/mvcc/backend*.rs            → Backend实现；删除资源拆分死链和白盒测试
server/src/mvcc/key_index.rs           → KeyIndex实现；删除私有结构测试和split支持
server/src/mvcc/revision_value.rs      → RevisionValueStore实现；删除容器直测和split支持
server/src/mvcc/state_machine.rs       → apply/快照测试；删除revision连续性组合测试
server/src/peer.rs                     → 并发和关闭生命周期测试
server/src/router.rs                   → 一行转发；删除直接转发测试
server/src/server.rs                   → serve取消生命周期测试
server/tests/server.rs                 → 真实TCP端到端与Service注册测试
```

文档位于：

```text
.agents/docs/stages/003-fake-raft-facade/
  docs/adr/ADR-009-test-suite-contract-boundaries.md
  spec/test-suite-contract-boundaries.md
  verify/
```

## 代码风格

### 测试命名与组织

遵循项目Rust测试规范：

```rust
#[cfg(test)]
mod tests {
    mod command {
        mod kv {
            #[test]
            fn test_delete_unsupported() {
                // Request→Command边界
            }
        }
    }

    mod store {
        #[tokio::test]
        async fn test_kv_txn_upsert() {
            // handler可观察行为
        }
    }
}
```

- 测试函数使用 `test_<场景>_<行为>`；
- 按领域放入 `tests` 下的子模块，不把测试直接放在tests根模块；
- 同类非法输入使用带case name的表驱动断言；
- 不按每个字段拆成一个测试函数；
- 不读取私有Map、tree或generation布局验证外部行为。

### revision断言

允许：

```rust
assert!(revision > 0);
assert!(revisions.insert(revision)); // 成功写revision唯一
assert_eq!(response.header.unwrap().revision, nested.header.unwrap().revision);
```

禁止：

```rust
assert_eq!(revisions, (1..=16).collect::<Vec<_>>());
assert_eq!(next_success.revision, failed.revision + 1);
```

除非某个具体测试数据需要定位历史点，否则不得把连续性当作测试目的。

### Command转换边界

```rust
impl TryFrom<DeleteRangeRequest> for DeleteCommand {
    type Error = Status;

    fn try_from(request: DeleteRangeRequest) -> Result<Self, Self::Error> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("delete key must not be empty"));
        }
        // 其余合法形状校验
    }
}
```

原始proto字段只在该边界校验；State、Peer和Backend不得重复检查Delete空key。

## 测试策略

### Request → Command

保留并整理：

- Range合法字段和非法原始字段；
- Txn create/upsert/update/version/delete支持形态；
- Txn structure/compare/success/failure/shape拒绝规则；
- Delete单key成功、空key/range/prev_kv拒绝；
- Compact、LeaseGrant、Watch预留Command字段与校验；
- Watch Cancel/Progress可以合并为一个控制命令测试。

删除：

- `test_maintenance_status`；
- Range测试中只验证 `KvCommand::Range` 一行包装的断言；
- 其他没有分支、校验或字段语义的一行包装断言。

### KvStore

保留现有Txn/Range、Range options、compare-failed revision及Range错误测试。新增：

- upsert：不存在时创建，存在时failure Range回读；
- Version compare：匹配时更新，stale时failure Range回读。

外层和嵌套response header必须来自同一outcome revision；不得断言下一次写revision连续。

### State/Backend

三个Backend分别运行同一generic contract。契约增加：

- missing-key IfVersion失败不创建数据；
- missing-key delete不创建数据；
- `at_revision=0` 使用调用方传入的cur_revision，kvs与count一致；
- API group资源点读、带尾斜线LIST及可选无尾斜线LIST。

现有generation序列已经覆盖，不增加重复测试。

保留limit过滤墓碑契约。删除固定输入Backend等价测试；候选Backend不能互相充当唯一oracle。

### Peer/Server

保留：

- 并发写成功、revision为正且唯一、写入key最终可见；
- shutdown完成已接受请求；
- shutdown后新Txn/Range拒绝；
- shutdown future取消安全；
- owner异常fail-closed；
- Server serve future取消关闭Peer；
- 真实TCP KV、错误、Service注册和UNIMPLEMENTED。

删除Router一行转发测试和Peer基础重复测试。

### 删除的白盒与死能力

删除RevisionValueStore、TripleMap、KeyIndex、NormalizedRange和DualTree私有布局测试。删除无生产调用者的资源拆分代码及测试，但保留Backend本身和预留Command。

## 边界

### 始终做到

- 删除白盒测试前先确认generic contract或更外层行为覆盖其独立业务语义；
- Delete空key在Command转换层拒绝并直接测试错误code和message；
- 保留全部预留Command及转换；
- 保持Service→Router→Peer→MVCC依赖方向；
- 保持Peer唯一writer和关闭顺序；
- 完成后运行全量测试、fmt、clippy、workspace check和真实进程冒烟；
- 完成后保持全部变更未提交。

### 先询问

- 删除或改变任何预留Command字段或转换；
- 删除EtcdBackend、PrefixBackend或TripleMapBackend；
- 改变公共Server API；
- 新增依赖、feature或测试框架；
- 扩展Watch、Lease、Compact、Maintenance业务行为。

### 永远不做

- 不测试revision连续或无空洞；
- 不把Delete空key校验下沉到State、Peer或Backend；
- 不用另一候选Backend作为唯一正确性oracle；
- 不保留只由测试调用的资源拆分生产API；
- 不以Fake、Region、Raft或空manager扩大ADR-008范围；
- 不在本轮执行 `git commit`。

## 实施范围

### 增加或改写

- `server/src/mvcc/state.rs`：扩展generic contract；
- `server/src/service/kv.rs`：整理Command测试并新增upsert/Version行为；
- `server/src/service/watch.rs`：可合并控制命令测试；
- `server/src/peer.rs`：并发唯一性和drain后拒绝；
- `server/tests/server.rs`：仅在需要时修正测试名称，不扩大行为。

### 删除

- 资源拆分API及其辅助方法；
- MVCC私有布局测试；
- 固定Backend等价测试；
- Router直接转发测试；
- Peer基础重复测试；
- `test_state_machine_revision`；
- KV、Lease、Maintenance直接UNIMPLEMENTED单元测试；
- Maintenance无字段Command映射测试。

### 保留不变

- 预留Command定义及TryFrom实现；
- Delete空key校验位置；
- Server、Router、Peer、MvccStateMachine运行时结构；
- 三Backend实现及当前公共Server API。

## 成功标准

1. 全部预留Command及转换仍存在，编译与转换测试通过；
2. Delete空key由 `DeleteCommand::try_from` 返回InvalidArgument及既定消息；
3. 不存在断言revision严格连续或紧邻的测试；
4. 并发写测试仍验证revision为正且唯一，并验证写入最终可见；
5. 三Backend generic contract覆盖missing-key noop、requested snapshot和API group资源；
6. KV upsert与Version compare由handler行为测试覆盖；
7. `split_resource`、`split_prefix`及仅服务于拆分的take/collect辅助方法不存在；
8. 删除的白盒、Router、重复Peer和重复UNIMPLEMENTED测试不再存在；
9. 三Backend固定输入等价测试不存在，显式generic contract继续通过；
10. `cargo test -p server`、真实TCP测试、fmt、clippy和workspace check全部通过；
11. 真实server在端口0启动并在Ctrl-C后以0退出；
12. 工作区包含完整代码与文档变更，但没有新增Git提交。

## 待解决问题

无。测试边界、revision语义、Delete校验位置、预留Command策略和不提交要求均已由ADR-009及用户最终指令确定。
