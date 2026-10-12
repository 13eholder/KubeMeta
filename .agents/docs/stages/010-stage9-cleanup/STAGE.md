# Stage 010：Stage 009 代码与文档清理优化

**类型**：refactor
**日期**: 2026-10-12 — 2026-10-12
**状态**: done
**决策者**：项目用户

**立项批准**：2026-10-12 用户明确要求创建阶段清理 Stage 009；按用户 etcd/原生命名及手改 proto 的全量生成/代码同步要求执行，范围与验收见 ADR-042～044 及任务列表。

## MISSION（本轮目标）

- 目标：对 Stage 009 交付的原生接口代码（四份原生 schema、Rust 原生服务路径、client/go 兼容产物）及相关文档做清理、优化与调整，消除遗留冗余与文档失真；业务语义保持，协议命名按用户明确要求调整。
- 用户：KubeMeta 开发者。
- 成功标准：etcd 派生及原生 schema 更名完成，消息结构与业务语义保持；固定生成、重复生成及受影响 Go/Rust 测试通过。后续范围由用户需求逐项确定。
- 约束：系统不变量最高优先级；Stage 009 已裁决的业务与错误语义不变，协议/API 命名按 ADR-042～044 和用户清理后的 proto 修改；沿用顶层模块出口与依赖白名单；文档中文；不做注入/冒烟测试、不加生产测试埋点。
- 不做：新业务能力、协议/接口语义变更、Scheduler/TSO/持久化等 Stage 009 明确延后项的提前实现。

**已知候选输入**（创建骨架时的初步观察，非冻结范围；规划时核实并定界）：

- `.agents/docs/design/` 三篇、`.agents/docs/domain/etcd-go-client.md`、`domain/tinykv-protocol.md`、`.agents/docs/gap-analysis-sunobuoy.md` 共 6 个文件未纳入版本控制，其中部分被 Stage 009 封版文档引用（提交历史中链接断裂）。
- `stages/INDEX.md` 缺 Stage 006 行（历史导航缺口，Stage 009 交接已记录未修）。
- [技术债台账](../tech-debt-tracker.md) open 项（历史 Stage 链接腐烂等）。

## 应然文档（我们计划怎么做）

本次应然边界由 ADR-042～044 的决定与验收边界定义；后续用户逐项确定的文档工程增量由 ADR-045～047 定义。

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [更名边界](./docs/adr/ADR-042-etcd-schema-namespace.md) | documentation-and-adrs | 目录、package 变更与消息/Go 调用面不变边界 |
| [原生更名边界](./docs/adr/ADR-043-native-kubemeta-namespace.md) | documentation-and-adrs | 原生目录/package、Go import、Rust module 与 gRPC 名称统一更名 |
| [清理同步边界](./docs/adr/ADR-044-proto-cleanup-regeneration.md) | documentation-and-adrs | 以用户当前 proto 重新生成并同步代码，保留用户手改 |
| [文档治理边界](./docs/adr/ADR-045-living-docs-governance-and-comments.md) | documentation-and-adrs | 活文档防腐五规则、过时前提修正与注释约定修订 |
| [并发委派边界](./docs/adr/ADR-046-concurrency-and-delegation-model.md) | documentation-and-adrs | 互不依赖任务并行、批量审批、文件集互斥唯一硬约束 |
| [工程师文档边界](./docs/adr/ADR-047-engineer-docs-and-sources-merge.md) | documentation-and-adrs | docs/ 说明文档建立与两份 SOURCES.md 撤销合并 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|-----|------|----------|---------------|
| [ADR-042](./docs/adr/ADR-042-etcd-schema-namespace.md) | 已接受 | etcd 派生 schema 目录/package 更名 | TASK-001、TASK-002 |
| [ADR-043](./docs/adr/ADR-043-native-kubemeta-namespace.md) | 已接受 | 原生协议与生成出口统一命名为 kubemeta | TASK-003、TASK-004 |
| [ADR-044](./docs/adr/ADR-044-proto-cleanup-regeneration.md) | 已接受 | 以用户清理后的 proto 为唯一生成输入 | TASK-005、TASK-006 |
| [ADR-045](./docs/adr/ADR-045-living-docs-governance-and-comments.md) | 已接受 | 上下文活文档治理与注释约定修订 | TASK-007 |
| [ADR-046](./docs/adr/ADR-046-concurrency-and-delegation-model.md) | 已接受 | 并发与委派模型调整 | TASK-007 |
| [ADR-047](./docs/adr/ADR-047-engineer-docs-and-sources-merge.md) | 已接受 | 工程师文档目录与来源记录合并 | TASK-008 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 当前更名需求的执行安排 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～008 及验收条件 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

## 实然文档（我们实际做成了什么样）

- 六份派生 schema 与来源记录移至 [`proto/protos/etcd/`](../../../../proto/protos/etcd/)；package 为 `kubemeta.etcd.mvccpb` / `kubemeta.etcd.etcdserverpb`。
- etcd 更名时生成入口及六份 Go 派生消息代码同步更新，当时原生六份生成物未变化。该次来源和验证记录当时记录于 `client/go/SOURCES.md` §8（该文件随后按 ADR-047 删除，溯源并入 `docs/proto.md`）。
- 原生四份 schema 移至 `proto/protos/kubemeta/`，package 为 `kubemeta`；Rust 出口 `proto::kubemeta`、Go 包 `api/kubemeta`；全部消费者迁移，KV/Scheduler stub 服务名同步，旧出口移除。原生更名验证当时记录于 `client/go/SOURCES.md` §9（同上并入 `docs/proto.md`）。
- 用户 proto 清理后的类型、显式身份字段及枚举命名已从唯一源同步到 Go/Rust 产物和消费者；响应字段 `execution` 保持，元数据类型为 `ResultMeta`。首次生成发现包级枚举值重名，按 ADR-044 将 CasFailure 零值改为 `CAS_FAILURE_UNSPECIFIED=0`，并修正 Scheduler 注释旧状态名；其余用户手改保留。
- 文档工程增量按 ADR-045～047 执行：AGENTS.md 与十篇活文档重写（原生错误信封对齐、五条防腐规则、黑洞句与 stages 引用清除、唯一正本收敛）；并发与委派模型改为文件集互斥下的默认并行与批量审批；注释放开自包含因果并重写 `server/src/peer.rs` 两处关键注释；新建 `docs/client.md`、`docs/proto.md` 与两张浅色 SVG，两份 `SOURCES.md` 删除、许可溯源并入 `docs/proto.md`。
- 按用户追加需求新增 `docs/api.md`：API 子集与参数要求（公共请求头、Range/CAS 参数、key range 判定、K8s key 形状与正规化模式），事实取自 api-subset 正本、kv.proto 注释与转换实现。

## 应然 vs 实然差异

按用户要求变更 Stage 009 的目录及 descriptor 命名：etcd 更名保持 Go import 路径；原生更名同步修改 Go import、Rust module 与 gRPC 服务名。字段和业务语义保持。命名决定由 ADR-042、ADR-043 替代，Stage 009 历史素材与契约保留原文。
用户清理后的 schema 替代早期对应类型/字段/枚举名称。唯一额外 schema 名称修正是生成器实际拒绝的 CasFailure/StoreState 零值重名；数值与业务语义不变，证据与边界见 ADR-044。
文档工程增量（ADR-045～047 对应的活文档重写、并发模型调整、注释修订、docs/ 目录建立）按用户对话逐项裁定并授权即时执行，决策记录于实施当日补写成 ADR；偏离原因：用户以对话裁定驱动，未先落 ADR 文本。后续同类治理变更先写 ADR 再实施。

## 验证结果

| 检查项 | 状态 | 本次证据（2026-10-12） |
|--------|------|----------------------|
| etcd 更名固定生成与重复生成 | 通过 | 当次 `client/go` 下两次 `./generate.sh` 成功；12 份生成物逐文件 SHA-256 一致 |
| etcd 更名消息内容与 native 不变 | 通过 | 当次六份 FileDescriptorProto 保留 gogo options 比较，除路径/package/限定名更名外完全相同；当时 native 6 份 SHA-256 不变 |
| 原生更名源内容与重复生成 | 通过 | 四份 schema 除指定命名映射外逐字相同；两次生成的 12 份 Go 产物 SHA-256 相同，etcd 六份未变化 |
| 用户清理输入与全量生成 | 通过 | Go 12 份产物两次最终生成 SHA-256 相同；Rust 从当前源重新生成；9/11 份 proto SHA-256 保持，KV/Scheduler 两处单行变化有精确文本比较证明 |
| Go 客户端现有行为 | 通过 | 本次清理同步后 `client/go` 下 `go test ./...` 通过，覆盖更新后的正规化、结果和错误适配 |
| Rust 与真实 gRPC 路径 | 通过 | 本次清理同步后 `cargo test --workspace`：server 单元 46、服务集成 9 通过，真实 RPC 覆盖 CAS、历史读、分页、错误与并发读写 |
| Rust/Go 格式 | 通过，既有配置警告 | 本次 `cargo fmt --all -- --check` 与六份手写 Go 适配/测试的 gofmt 检查通过；stable 对仓库 nightly-only 配置的警告保留 |
| 文档链接/索引 | 本次范围通过；历史缺口保留 | 本次 9 篇相关文档的 25 个相对目标均存在；010 目录/状态与索引一致，006 既有索引缺口保留；早期讨论清单链接缺口的证据保留于 TASK-004 |
| 活文档治理与注释修订 | 通过 | 黑洞句/stages 引用/旧 tonic 映射/失配示例名残留扫描为零；comments.md ✅ 示例与 peer.rs 逐字一致；testing.md 六个 ✅ 测试名存在；`cargo check -p server` 通过（ADR-045） |
| 提交门禁复跑 | 通过 | 2026-10-12 提交前：`cargo test --workspace`（46+9）、`cargo fmt --check`（既有 stable 警告保留）、clippy 0 告警、`go build/test/gofmt` 全过、`./generate.sh` 重跑生成物无 diff、AGENTS/docs/活文档/Stage 链接检查零 BROKEN |
| 并发委派模型一致性 | 通过 | AGENTS.md 与 delegation.md 表述一致；旧串行模型关键词全库活文档扫描零残留（ADR-046） |
| 工程师文档与来源合并 | 通过 | 两 SVG XML 良构且视觉检查通过；docs 内部与跨目录相对链接全部解析；全库（封版 Stage 记录除外）SOURCES 活引用为零；`bash -n generate.sh` 通过（ADR-047） |

## 学习摘要
- 下次这样做：schema 更名或清理类变更先跑全量生成再迁移消费者，让生成器差异（如枚举零值重名）在迁移前暴露。
- 下次别这样做：治理类变更不以对话裁定代替 ADR，决策先落 ADR 再动文档与代码。

## 关联

- 上一轮 Stage：[Stage 009](../009-native-interface-co-design/STAGE.md)（本轮清理对象的交付基线）。
- 系统不变量：[invariants.md](../../architecture/invariants.md)。
- 候选输入：[技术债台账](../tech-debt-tracker.md)。
- 下一轮计划：无（尚未规划）。
