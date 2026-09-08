# ADR-009：按契约边界精简 Server 测试并保留预留 Command

## 状态

已接受并实现。ADR-011 取代本 ADR 中“Range语义形状由MVCC normalizer校验”的部分；其余测试边界、revision跳号、Delete校验与预留Command决策继续有效。

> **决策更新（2026-09-08）**：经用户裁定收敛两处冗余：
>
> 1. 删除 `KvCommand` 枚举及 `RangeRequest`/`TxnRequest`/`CompactionRequest` 到它的三个一行包装 `TryFrom`。它不承担统一入口职责、零生产消费者，各 Request 直接转换为目标 Command。
> 2. 删除 `DeleteCommand::key` 字段，`DeleteCommand` 收敛为单元结构体；单点删除的 key 统一由外层 `TxnCommand::key` 携带，key 匹配在 `TxnRequest → TxnCommand` 转换边界校验。
>
> 据此，下文“保留 `KvCommand`”（保留列表）、“不删除 `DeleteCommand::key`”、以及“删除 KvCommand 包装断言 / 不为 KvCommand 一行包装增加测试”等测试取舍条目作废。`DeleteCommand` 类型本身、`DeleteRangeRequest → DeleteCommand` 校验边界，以及“Delete 空 key 只在该边界拒绝”不变量继续有效——单元结构体下该边界仍校验空 key、`range_end`、`prev_kv` 并返回既定错误消息，`test_delete_supported`/`test_delete_unsupported` 保留。

## 日期

2026-09-07

## 上下文

`server/src` 与 `server/tests` 当前共有70项测试。现有测试混合了五类目标：

1. Request到Command的协议转换与原始字段校验；
2. KV handler的可观察响应与gRPC错误；
3. MVCC State/Backend的历史、范围和墓碑语义；
4. Peer/Server的并发与生命周期；
5. 私有容器布局、一行转发、固定候选实现等价及重复UNIMPLEMENTED断言。

第五类测试增加重构成本，却没有保护独立业务契约。另一方面，不能为了追求测试数量下降而删除仍由当前设计保留的Command边界、Delete空key校验、API group资源行为或高风险并发测试。

两轮审查后确认以下约束：

- revision可以跳号，不要求连续，不把“无空洞”作为测试项；
- compare失败和空删除仍返回操作点的当前revision，但不约束下一次成功写必须取得紧邻revision；
- Delete空key属于 `DeleteRangeRequest → DeleteCommand` 转换边界，必须在该边界检查并拒绝；
- 已存在的KV、Compact、Lease、Maintenance和Watch Command作为预留协议边界保留；保留Command不表示对应RPC已经实现；
- 原始proto字段只在Request→Command边界校验一次；下游信任领域Command；
- Range跨资源、逆序边界等语义继续由唯一fallible MVCC normalizer负责；
- Router仍是一行转发，运行时结构仍为 `Server → Router → Peer → MvccStateMachine`。

## 决定

### 测试按拥有契约的边界分层

采用以下分层：

```text
Request → Command转换测试
    验证原始proto参数、支持形态和拒绝边界

KvStore行为测试
    验证执行结果、response结构和错误映射

State/Backend契约测试
    验证MVCC历史、范围、墓碑和候选Backend语义

Peer/Server测试
    验证并发、生命周期、关闭和真实TCP
```

同一层内删除重复断言。不同层只测试该层拥有的契约，不以“所有行为必须从最外层测试”为理由删除Command转换边界测试。

### revision允许跳号

不建立revision连续性契约，不要求成功写的revision形成无空洞序列。

保留的revision断言只服务于以下行为：

- TxnOutcome与TxnResult来自同一apply点；
- RangeOutcome与RangeResult来自同一快照；
- compare失败和空删除返回操作点的当前revision；
- 并发成功写返回互不重复的正revision；
- historical Range按请求水位返回正确数据。

删除 `test_state_machine_revision`，不把“compare失败后的下一次成功写必须取得revision 2”迁入其他测试。

`test_peer_concurrent_writes` 不再断言结果严格等于 `1..=16`，改为验证：

- 16项Txn全部成功；
- revision为正且互不重复；
- 写入的key最终均可读取。

### Delete空key由Command转换拒绝

保留 `DeleteCommand` 及：

```rust
impl TryFrom<DeleteRangeRequest> for DeleteCommand
```

该转换必须在构造领域Command前拒绝：

- 空key：`InvalidArgument("delete key must not be empty")`；
- 非空range_end或prev_kv：`InvalidArgument("delete only accepts a single key")`。

保留 `test_delete_supported` 和 `test_delete_unsupported`，并让后者断言对应错误消息。无需在KvStore、Peer或Backend层重复空key用例。

### 保留预留Command及转换

保留：

- `KvCommand`
- `RangeCommand`
- `TxnCommand`
- `CompactCommand`
- `PutCommand`
- `DeleteCommand`
- `LeaseCommand`
- `LeaseGrantCommand`
- `MaintenanceCommand`
- `WatchCommand`
- `WatchCreateCommand`

同时保留已有Request→Command转换，不删除Command模块，不收敛 `TxnSuccess` 结构，不删除 `PutCommand::lease_id` 或 `DeleteCommand::key`。

这些Command只定义协议输入进入领域层后的合法形状，不创建manager、worker、存储或运行时状态，也不宣称Compact、Lease、Maintenance或Watch已经实现。对应handler在业务实现落地前继续返回UNIMPLEMENTED。

Command转换测试取舍：

- 保留Range合法/非法转换测试；删除其中无分支的KvCommand包装相等断言即可；
- 将Txn create/upsert/update/version/delete成功转换整理为带case name的支持形态测试；
- 保留Txn structure/compare/success/failure/shape五组拒绝测试；
- 保留Delete合法/非法转换测试；
- 保留Compact、LeaseGrant和Watch的字段及拒绝规则测试；
- 可把Watch Cancel/Progress合并为一个控制命令测试；
- 删除只验证唯一无字段映射的 `test_maintenance_status`；
- 不为KvCommand一行包装增加单独测试。

Watch转换代码保留，因此 `start_revision` wire-0语义的etcd与Kubernetes来源继续留在源码；本轮无需先迁移到其他文档。

### 补充两个KV可观察行为

新增handler级upsert行为测试：

- key不存在时 `ModRevision == 0` 创建成功；
- key已存在时同一请求compare失败；
- failure Range返回当前值；
- 外层与嵌套Range response header使用同一revision。

新增handler级Version compare行为测试：

- Version匹配时更新成功；
- stale Version时compare失败并返回当前值；
- 外层与嵌套response header使用同一revision。

两项测试都不得断言后续revision连续。

### 用高层契约替代MVCC私有布局测试

在删除 `test_key_split` 前，向三Backend共用契约加入API group资源行为：

```text
Put /registry/example.com/widgets/default/widget-a
Point Range可以读回
[/registry/example.com/widgets/, /registry/example.com/widgets0)只返回该资源
```

可同时覆盖不带尾斜线的资源LIST：

```text
[/registry/example.com/widgets, /registry/example.com/widgett)
```

`assert_state_contract` 已经覆盖Put/Delete/Recreate的generation边界，不新增重复generation测试。

删除以下白盒测试：

- RevisionValueStore lifecycle/tombstone；
- TripleMap私有三层Map墓碑；
- KeyIndex lifecycle/historical/range-limit；
- `split_key` 内部prefix/suffix；
- NormalizedRange内部full/resource/local表示；
- DualTree拆分后的RevisionValueStore布局。

### 把noop和requested snapshot并入通用契约

把missing-key noop并入 `assert_state_contract<B>`：

- 不存在key上的IfVersion失败返回 `CompareFailed(None)`；
- 不存在key上的删除返回 `Applied(None)`；
- 后续Range仍为空。

然后删除 `noop_trace` 和 `test_backends_noop_equivalence`，不再通过 `split_resource().is_some()` 观察私有资源Map。

把requested snapshot并入 `assert_range_contract<B>`：

- State已包含更高revision数据时，`at_revision=0` 使用调用方传入的 `cur_revision`；
- kvs和count_only只观察该水位及以前的数据。

然后删除 `assert_range_revision_delegated` 和 `test_range_revision_delegated`。“delegated”是实现方式，不是测试名称或外部契约。

### 删除固定输入的候选Backend等价测试

删除：

- `test_backends_range_equivalence`
- `test_backends_mutation_equivalence`

两项测试只执行固定输入，并未探索generic contract之外的组合；同时把EtcdBackend当作唯一oracle，不能发现候选实现共有的错误。

保留三个Backend分别运行的显式generic contract，以及limit过滤墓碑的Backend契约。EtcdBackend、PrefixBackend和TripleMapBackend本身均不在本轮删除范围。

同步把 `FACADE-STORAGE-SEMANTICS-DESIGN.md` 中：

```text
三个实现必须通过同一泛型契约和差分序列。
```

改为：

```text
三个实现必须通过带显式业务期望的同一泛型契约；不得以另一候选实现作为唯一正确性oracle。
```

未来如需差分测试，应使用生成式操作序列和独立reference model，而不是恢复固定重复序列。

### 删除资源拆分死链

ADR-008当前范围不存在Region或资源迁移，`split_resource` 没有生产调用者。删除：

- `State::split_resource`
- `Backend::split_resource`及三个实现
- `DualTree::split_prefix`
- `KeyIndex::split_prefix`
- `KeyHistory::collect_revisions`
- `RevisionValueStore::take`
- 删除后只被测试使用的 `KeyIndex::new`
- 删除后只被测试使用的 `RevisionValueStore::new`

删除对应split contract、等价测试、非法prefix panic测试和DualTree墓碑拆分测试。

保留 `DualTree::is_empty`、`KeyIndex::is_empty`、`RevisionValueStore::is_empty`；它们仍用于避免missing-key noop创建空资源。

### 删除转发与重复生命周期测试

删除Router的Txn/Range和shutdown测试；Router没有路由选择、错误转换或自身状态。

删除Peer基础重复测试：

- write/read；
- 基础shutdown；
- FutureRev；
- invalid range。

保留：

- concurrent writes，按revision唯一性而非连续性断言；
- shutdown drains accepted txn；
- shutdown cancellation；
- owner failure fail-closed。

在drain测试中补充shutdown完成后新Txn和新Range均返回Unavailable，再删除基础shutdown测试。

FutureRev和非法Range继续由KvStore行为测试观察。跨资源错误在共享normalizer中产生，因此三Backend重复调用同一default trait方法的 `test_cross_resource_range_rejected` 可删除。

### 只在真实TCP保留UNIMPLEMENTED行为测试

删除直接调用handler的重复单元测试：

- `test_kv_unimplemented`
- `test_lease_unimplemented`
- `test_maintenance_unimplemented`

保留真实TCP测试对KV Put、LeaseGrant、Maintenance Status和Watch stream的UNIMPLEMENTED断言。Command转换测试与UNIMPLEMENTED测试不冲突：前者定义预留领域输入，后者验证当前RPC尚未实现。

## 执行顺序

1. 扩展State/Backend generic contract：missing-key noop、requested snapshot、API group资源；
2. 新增KV upsert和Version行为测试；
3. 整理但保留Command转换测试；
4. 修改Peer并发测试，移除revision连续断言；
5. 把shutdown后拒绝并入drain测试；
6. 删除资源拆分死链；
7. 删除MVCC白盒测试；
8. 删除固定Backend等价测试并同步设计文档；
9. 删除Router和重复Peer测试；
10. 删除 `test_state_machine_revision`，不迁移连续性断言；
11. 删除重复UNIMPLEMENTED单元测试；
12. 更新审查报告、Stage验证记录和最终测试数量。

每一步都遵循“先确认等价或更高层契约，再删除原测试”；但不为已经覆盖的generation、无要求的revision连续性或保留Command的一行包装新增测试。

## 考虑的替代方案

### 删除未被handler调用的预留Command

优点：当前生产调用图更小。

拒绝原因：用户明确要求保留已定义的Request→Command协议边界；这些类型包含具体字段和校验，不是Fake manager或no-op运行时对象。删除会丢失已收敛的Compact、Lease和Watch输入约束。

### 把全部Command转换测试迁到KvStore handler

优点：从更外层观察gRPC Status。

拒绝原因：原始proto字段的唯一所有者就是Request→Command转换；把约40个形态用例改为async handler测试会增加fixture和生命周期噪声，并模糊校验边界。KvStore只需测试执行、响应和跨层错误映射。

### 要求revision严格连续

优点：当前单StateMachine实现确实按一递增，测试简单。

拒绝原因：Stage 003不建立全局revision协议，未来分配器可能合法跳号。真正需要的是同点结果、单调水位和成功写revision唯一，不是无空洞序列。

### 保留全部白盒测试

优点：局部故障定位更直接。

拒绝原因：大量测试只固定OrdMap布局、prefix/suffix切分或一行转发；行为不变的内部重构会产生假回归。高层generic contract已经能保护真实MVCC语义。

### 保留固定Backend等价测试

优点：直观看到候选实现输出相同。

拒绝原因：输入与generic contract重复，EtcdBackend不是独立正确性oracle，三个实现共有错误时仍会通过。

## 后果

- 测试数量下降，但Command边界测试不会因RPC暂未实现而删除；
- Delete空key继续由单一转换边界拒绝，下游不重复校验；
- revision测试不再阻止未来合法跳号；
- API group资源、历史快照、墓碑过滤和missing-key noop由显式Backend契约保护；
- Router、私有容器和资源拆分实现可以在不改变行为时自由重构或删除；
- 真实TCP测试成为Service注册、UNIMPLEMENTED和端到端KV行为的最终外部证据；
- Stage 003仍不封版：Watch事件流、Lease到期和物理Compact尚未实现。

## 验证

完成清理后必须执行：

```bash
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
```

并运行真实binary：

```bash
cargo run -p server --bin server -- --listen-address 127.0.0.1:0
```

确认实际绑定端口、接受连接，并在Ctrl-C后以0退出。

最终验证记录必须写明剩余测试清单、最终测试数量、删除的死代码以及与本ADR的任何偏差。

## 不变量

```text
revision允许跳号，不以连续性作为测试契约
Delete空key只在DeleteRangeRequest→DeleteCommand边界拒绝
预留Command及其转换保留；保留不等于对应RPC已实现
Service只依赖Router，不直接访问Peer/MVCC/Backend
Peer仍是MvccStateMachine唯一writer
State/Backend测试断言业务结果，不读取私有容器布局
UNIMPLEMENTED由真实TCP调用验证
资源拆分不属于ADR-008当前实现范围
```

## 关联

- [Stage 003](../../STAGE.md)
- [ADR-008：当前阶段采用 Server、Router、Peer 最小门面](./ADR-008-minimal-server-router-peer-facade.md)
- [Server 测试价值审查](../../verify/test-suite-value-audit.md)
- [测试价值审查报告的评审](../../verify/test-suite-value-audit-review.md)
- [Server、Router、Peer 最小门面验证记录](../../verify/minimal-facade.md)
- [ADR-010：使用 TxnResponseKind 保存事务响应类型](./ADR-010-txn-response-kind.md)
- [ADR-011：在 RangeRequest 到 RangeCommand 边界完成范围正则化](./ADR-011-validate-range-at-command-boundary.md)
