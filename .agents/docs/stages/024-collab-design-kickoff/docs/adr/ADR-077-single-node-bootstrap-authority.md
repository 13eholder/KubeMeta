# ADR-077：单节点首次成形与 Scheduler 权威拓扑

## 状态

已接受；2026-11-12 初始决策已实现，2026-11-14 用户修订已实现。

## 日期

2026-11-12

## 上下文

此前的部署配置用 `cluster.replicas` 声明 Region 副本数，用 `cluster.bootstrap` 声明本 Store 是否有权首次成形。启动时 Server 等待恰好 `replicas` 个 Store 注册，再做 Store 集合、固定范围与 epoch 校验；不一致时具名拒绝。该机制服务多 Store 首建，但当前阶段只部署单 Store，两个配置项没有实际消费者，同时把拓扑判定分散在 Server 与 Scheduler 两侧。

2026-11-12 用户裁决：当前只考虑单节点；Scheduler 的数据是权威来源；`bootstrap` 是默认操作，本地没有活跃 Region 持久化元数据时应查询 Scheduler 的 bootstrap 状况，已存在则采纳；不做 Server 侧拓扑检查。用户同时明确 Region 最终应有 Tombstone/Active/Unknown 状态并作为元数据持久化，但本轮暂缓，先完成单节点版本。测试规范禁止在生产逻辑中加入 `#[cfg(test)]` 分支或注入钩子，因此不能用测试开关保留多节点首建。（启动次序与采纳规则于 2026-11-14 按用户修订。）

2026-11-14 用户修订：先依据 Scheduler 是否已 Bootstrap 确定角色，再处理本地持久 Store 身份；只有权威记录包含本 Store peer 时才采纳未完成引导。本地已有 Region 而 Scheduler 未成形时停止启动。身份与 Scheduler 状态检查通过后，使用幂等 `PutStore` 登记本次地址，不做启动前 `GetStore` 比较；首次 Region 构造与 Bootstrap RPC 独立。

## 决定

### 配置收敛

删除 `Config` 的 `[cluster]` 段、`cluster.replicas`、`cluster.bootstrap` 及对应默认值、零值反序列化与示例配置；配置只保留 network、scheduler、node、raft、storage。`devstart` 删除 `-replicas`，固定启动一个 Store，不再渲染 `[cluster]`。

### 启动发现与采纳

启动按以下顺序执行：

1. 先调用 Scheduler `IsBootstrapped`，确定本次启动角色并确认 Scheduler 可用。
2. 读取或创建本地持久 Store 身份；Scheduler 未成形而本地已有 Region 元数据时停止启动。
3. 身份与 Scheduler 状态检查通过后，调用幂等 `PutStore` 登记本次 client/peer 地址，不先调用 `GetStore` 比较。
4. Scheduler 已成形时，读取权威 Region 记录；已有 Region 按本地持久数据恢复，缺少 Region 时只采纳包含本 Store peer 的记录。已成形集群中的新 Store 不匹配该 peer 时保持零 Region。
5. Scheduler 未成形时，独立构造覆盖 `[/registry/, /registry0)`、epoch `(1,1)` 的单 peer Region，并提交 Bootstrap。
6. Bootstrap 竞争返回 `AlreadyBootstrapped` 时，按错误携带的 region id 读取权威记录；仅在记录包含本 Store peer 时采纳，不比较 Store 集合、范围或 epoch。

采纳结果与持久身份一起经 `persist_regions` 落盘，再启动 Raft。Scheduler 记录用于恢复未完成引导；本轮不增加 prepare 标记、清理协议或 RPC 格式。

### 校验边界

Server 侧删除 Store 集合、`replicas` 数量、固定范围与 epoch 的重复检查。Scheduler 在 `Bootstrap` 提交时仍校验 peer/store 唯一、创建者已登记、固定范围与 epoch，并拒绝重复提交；该处是协议边界校验，不是 Server 拓扑判定。`StoreMeta::add_region` 的本地装配断言保留：采纳记录必须恰好包含本 Store 的一个 peer，否则视为不变量破坏。

### Raft 首次成形

`Peer::start` 仅在本地 Raft 未初始化且 Region 只描述一个 peer 时调用 `start_bootstrap`；其他情况等待既有 leader 并应用成员配置。单 Store 的正常重启与“Region 元数据已持久化、Raft 尚未初始化”的崩溃窗口都由这一条规则覆盖；已初始化组始终走恢复等待。多 peer Region 不再由 Peer 自行初始化。

### 伴随的存储与编解码归属整理

`SharedStorage`、meta 与 Raft 日志键布局、本地元数据装载从 `raft/log_store.rs` 迁至顶层 `storage` 模块；bincode 编解码迁至 `codec` 模块。`RaftLogStore` 接受共享 DB 句柄并复用同一键布局，Server 启动装配直接取得 `NodeStorage`。该整理沿用既有模块边界原则，不改变持久化格式、键布局或启动语义。

## 考虑的替代方案

### 保留 `replicas` 与 `bootstrap`

拒绝。单 Store 部署下没有真实消费者，配置项与实际拓扑脱节，且把“谁可以首建”留在部署方而非 Scheduler 记录。

### Server 采纳后重复校验 Store 集合、范围与 epoch

拒绝。Scheduler 记录是唯一权威；提交时已经校验过的固定拓扑在采纳侧重复检查只增加失败面。允许未来 Scheduler 改变拓扑时由 Scheduler 自身承担校验责任。

### 用 `#[cfg(test)]` 字段或隐藏配置保留多节点测试开关

拒绝。测试规范禁止在生产逻辑中加入 `cfg` 分支或注入钩子；多节点测试改为在测试装配中显式调用 `start_bootstrap`。

### 所有未初始化组都执行 `initialize`

拒绝。多 peer Region 的成员可能在 Scheduler 记录之后、Raft 初始化之前存在；每个 peer 都初始化会产生同一 Region 的竞争初始成员配置。

### 本轮引入 Region 的 Tombstone/Active/Unknown 状态

暂缓。用户明确先完成单节点版本；当前以“是否存在 Region 元数据”表达活跃性，状态字段留待后续独立决策。引入状态时必须同时定义持久化格式、采纳规则与未知状态下的启动行为。

## 后果

- 生产只支持单 Store、单 Region 首次成形。多 Store 首建不可用；恢复多副本时需要 join/首建协议或新的权威成员来源，不能仅恢复 `replicas`。
- 采纳依赖本地持久身份与 Scheduler 记录中的 store_id 一致；不一致时由 `StoreMeta` 装配断言终止进程，而不是生成第二个 Region。
- Scheduler 数据目录是唯一权威。清空或回滚 Scheduler 数据目录会让空数据 Store 创建新 Region，而仍持有旧 Region 的 Server 继续服务，形成两个互不感知的 keyspace；该操作属于破坏性运维，部署契约必须禁止。
- 单 Store 的崩溃窗口（Region 元数据已提交、Raft 未初始化）可由单 peer 首次成形恢复，无需额外持久标记。
- 测试：删除三 Store 真实 Server 首建、额外 Store 拒绝、等待超时与记录不匹配用例；新增 Scheduler 记录采纳用例；多节点 NodeStorage 测试在装配阶段显式执行首次成形。

## 证据

- `cargo test -p server`：211 lib + 12 集成测试通过。
- `cargo test --workspace`：通过（scheduler 146、server 211 + 12、其余 18 + 2）。
- `cargo clippy --workspace --all-targets -- -D warnings`：通过。
- `cargo fmt --all -- --check`：通过。
- `cd client/go && go build ./...`：通过。
- 活文档已同步：`architecture/invariants.md`、`request-flow.md`、`module-boundaries.md`、`overview.md`。
- 2026-11-14 修订回归：`cargo test -p server` 226 passed / 0 failed；`cargo build -p server -p scheduler` 与 `cargo clippy -p server --all-targets -- -D warnings` 通过。
- 2026-11-14 真实进程/RPC 验收：原 Store 首次引导并完成 CAS 写入；新 Store 保持零 Region；同址重启保留身份；原 Store 改址后身份、数据与 revision 保持，Scheduler 更新运行地址；两 Store 进程重启后原数据及空 Store 行为恢复，临时数据和进程已清理。
