# Stage 011：Scheduler 集群元数据管理与项目布局优化

**类型**：feat
**日期**：2026-10-13 — 2026-10-15
**状态**：done
**决策者**：项目用户

**立项批准**：TASK-006～010 已完成。Scheduler 业务实现与共享存储纠偏已拆为 TASK-011～019，`SchedulerContractReviewer` 多轮对抗审查最终 AGREE。2026-10-15 按六批三审编排完成全部实施：TASK-011～019 均 COMPLETED（B1～B6 逐批验收），R1／R2／R3 合并审查均 AGREE，封版 done。

## MISSION（本轮目标）

- 目标：实现单节点 Scheduler 的完整元数据管理路径；把 protobuf 源与 Rust 生成分离到 `protos/`／`crates/kubemeta-proto`，提取共享同步 RocksDB 机制，并以 bootstrap 模块冻结 client 端点启动边界与 peer 端点发布硬前提。
- 用户：KubeMeta 的存储节点、原生客户端及项目开发者。
- 成功标准：ADR-050／Scheduler Spec 的 AC-01～AC-11 完整映射到 TASK-011～018，TASK-019 关闭共享 Db 真实前置；每个切片具备精确文件／字段／函数、ownership、依赖、停止条件和验证证据；合同通过 reviewer 对抗审查后，仅前置满足者转 READY。
- 约束：[系统不变量](../../architecture/invariants.md)最高优先级；standalone Region 1 与 Scheduler 分配 Region ID 是互斥装配形态；业务代码不得新增注释；Scheduler 采用用户裁定的 TcpSocket bind/listen 两阶段，不与 Server client endpoint 单阶段混用。
- 不做：不实现 TSO、Split／补副本、RemoveStore、Store 身份文件、Scheduler Go 网络接入、Server 启动接入或真实 Peer Raft transport；本轮只建立 Scheduler 实施合同，不开始生产编码。

## 当前基线与交接

- [`scheduler/src/lib.rs`](../../../../scheduler/src/lib.rs) 当前仅输出程序名称；[`scheduler/src/main.rs`](../../../../scheduler/src/main.rs) 调用该入口。
- [`scheduler.proto`](../../../../protos/kubemeta/scheduler.proto) 已声明 13 个 RPC；[当前 Spec](./spec/scheduler-metadata.md)冻结其中 12 个元数据 RPC，Tso 保留 schema。
- [设计交接](./docs/handoff.md)保留讨论历程；其中未决项已由 ADR-050 和当前 Spec 收敛。
- [ADR-049](./docs/adr/ADR-049-scheduler-metadata-authority-and-layout.md) 已被 [ADR-050](./docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md) 取代。
- `SchedulerDesignReviewer2` 对设计草案和最终落盘文档完成多轮审查，最终 AGREE。
- [ADR-051](./docs/adr/ADR-051-shared-crates-and-server-bootstrap.md) 与[共享 crates／bootstrap Spec](./spec/shared-crates-and-server-bootstrap.md)已由用户于 2026-10-15 接受；设计阶段未调用 reviewer，后续 reviewer 仅审查实施 Task Contract。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [当前 Spec](./spec/scheduler-metadata.md) | spec-driven-development / api-and-interface-design | 已接受的精确结构、函数、协议和行为合同 |
| [共享 crates／bootstrap Spec](./spec/shared-crates-and-server-bootstrap.md) | spec-driven-development / code-simplification / deprecation-and-migration | 已接受的目录迁移、RocksDB 边界和 bootstrap 启动合同 |
| [设计交接](./docs/handoff.md) | 本轮交接 | 历史讨论、已解决决策和当前恢复入口 |
| [现行系统不变量](../../architecture/invariants.md) | 仓库权威文档 | 区分 standalone Region 1 与 Scheduler 元数据装配 |
| [运行时依赖事实](./docs/scheduler-runtime-dependencies.md) | source-driven-development | RocksDB、url、tonic 的版本化依据（本 Stage 实施输入；修订 1 自 domain/ 迁入） |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|-----|------|----------|---------------|
| [ADR-049](./docs/adr/ADR-049-scheduler-metadata-authority-and-layout.md) | 已被 ADR-050 取代 | 前一版配置身份、单次 Peer 发号和拒绝地址变更 | TASK-001／002 历史 |
| [ADR-050](./docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md) | 已接受 | 统一身份序列、Metadata/Allocator、URL 更新、持久化和停服合同 | TASK-004 |
| [ADR-051](./docs/adr/ADR-051-shared-crates-and-server-bootstrap.md) | 已接受 | `protos/`／共享 crates、CF fail-fast、bootstrap 单错误、client listener 预绑定与 peer 端点延后 | TASK-005／003／006～008 |

ADR-050／Scheduler Spec 与 ADR-051／共享 crates／bootstrap Spec 均已接受。生产实现只按经审查的 Task Contract 分批推进。

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | TASK-011～019 的依赖顺序、并行边界与 Spec AC 映射 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | Scheduler 八个业务切片与一个共享 Db 纠偏前置 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|
| TASK-006 | [TASK-006](./task-contract/TASK-006.md) | COMPLETED | V1～V5 通过：Rust workspace 55 tests、真实 CAS smoke、Go 两次生成稳定与 `go test ./...`；生成器清除两段既有注释漂移，无 wire/API 变化 |
| TASK-007 | [TASK-007](./task-contract/TASK-007.md) | COMPLETED | V1～V5 通过：共享 Db 5 tests、LogStore 3 tests、workspace 60 tests、真实 CAS 与生产 Server 启动 smoke；default descriptor 机制按锁定源码修正 |
| TASK-008 | [TASK-008](./task-contract/TASK-008.md) | COMPLETED | V1～V6 通过：配置 4 tests、bind/client_addr、server lib 48、workspace 62、真实 CAS 与生产二进制启动；旧 API 与假 Peer 能力检查为零 |
| TASK-011 | [TASK-011](./task-contract/TASK-011.md) | COMPLETED | B1 验收：workspace 构建、90 tests、Go 生成两连稳定、旧引用清零、fmt 通过；deviation none |
| TASK-012 | [TASK-012](./task-contract/TASK-012.md) | COMPLETED | B1 验收：config/model/error 31 tests、fmt 通过；暂置 `#![allow(dead_code)]` 待 TASK-013～017 接入后移除；deviation none |
| TASK-013 | [TASK-013](./task-contract/TASK-013.md) | COMPLETED | B2 验收：27 新测试、workspace 117/0、clippy `-D warnings` 通过；deviation ①错误分类按 Spec 层级（见差异表，R1 复核）②暂置 allow(dead_code) ③两项布局一致性检查 |
| TASK-014 | [TASK-014](./task-contract/TASK-014.md) | COMPLETED | B3 验收：17 新测试（恢复/PutStore/Bootstrap/取消/poison 含并发与重开）、workspace 134/0、clippy/fmt 通过；deviation none |
| TASK-015 | [TASK-015](./task-contract/TASK-015.md) | COMPLETED | B4 验收：8 tests（恢复/每批持久/扩窗饱和/32 并发无重叠/取消安全/issued proof）、workspace 152/0；deviation none（JoinError 裁量见 Required Evidence，R2 复核） |
| TASK-016 | [TASK-016](./task-contract/TASK-016.md) | COMPLETED | B4 验收：9 场景 tests（心跳/epoch 规则/并发 term/查询扫描/重开清空）、workspace 152/0；deviation none（scan fixture 注入裁量见 Required Evidence，R2 复核） |
| TASK-017 | [TASK-017](./task-contract/TASK-017.md) | COMPLETED | B5 验收：31 tests（decode/encode/unary 信封/流同序与背压/四类终止/poisoned UNAVAILABLE/Tso UNIMPLEMENTED）、workspace 183/0；deviation none（三项裁量见 Required Evidence，R2 复核） |
| TASK-018 | [TASK-018](./task-contract/TASK-018.md) | COMPLETED | B6 验收：单元 8 + 真实 gRPC 集成 17 tests（两阶段生命周期/Fatal 优先级/12 RPC/背压/重启恢复/并发唯一胜者）、workspace 208/0、Go 回归与再生成零漂移；C5 活文档由主模型更新；deviation none |
| TASK-019 | [TASK-019](./task-contract/TASK-019.md) | COMPLETED | B1 验收：descriptor 打开源码审查、db 2/2、LogStore 回归无调用方修改；`DBCompressionType::None` 符号事实已回写文档；deviation none |

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Proto 定义与生成](../../../../docs/proto.md) | documentation-and-adrs | 根 `protos/` 唯一源、Rust/Go 生成入口与实际映射 |
| [架构总览](../../architecture/overview.md)／[请求流程](../../architecture/request-flow.md) | documentation-and-adrs | 实际 bootstrap 分层、bind-before-persistence 与单 client serve 路径 |
| [模块边界](../../architecture/module-boundaries.md)／[错误处理](../../conventions/error-handling.md) | documentation-and-adrs | 共享 RocksDB ownership、唯一 `BootstrapError` 与依赖白名单 |

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|----------|----------|----------|------|----------------------|----------|
| 规范变更 | [ADR-049](./docs/adr/ADR-049-scheduler-metadata-authority-and-layout.md) 的配置身份、单次 Peer 发号、地址不可变和 Region 1 合同 | [ADR-050](./docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md) 改为 Scheduler 持久化 cluster_id、统一批量 ID、Store 身份申请、原子换址及 Scheduler 硬状态重启 | 用户逐项裁定并要求精确到字段／函数 | ADR-050、[当前 Spec](./spec/scheduler-metadata.md)、[系统不变量](../../architecture/invariants.md) | TASK-003 按新合同冻结实现任务 |
| 规范变更 | `proto/` 混合 schema/Rust 生成、Server 私有 RocksDB 封装、单 endpoint Bind/Listen 两阶段 | 根 `protos/`、两个共享 crates、CF 缺失 fail-fast、单 `BootstrapError`、client listener 预绑定及 peer 端点延后 | 用户要求简化构造并分离 client/peer 语义，审阅后逐项批准 | [ADR-051](./docs/adr/ADR-051-shared-crates-and-server-bootstrap.md)、[对应 Spec](./spec/shared-crates-and-server-bootstrap.md)、2026-10-15 用户批准 | TASK-006～008 按 M1 → M2 → M3 实施 |
| 计划偏离 | TASK-006/C4 预期无 schema 变更时已提交 Go 生成物字节不变 | 冻结生成器删除 `scheduler_grpc.pb.go` 中两段已不在 schema 的历史注释；第二次生成稳定 | 基线生成物早于当前 schema 注释状态，路径迁移首次运行暴露漂移 | [TASK-006 Required Evidence](./task-contract/TASK-006.md#required-evidence)；共享 crates Spec AC-02 只要求连续生成稳定与不手改 | 无；最终生成物与当前 schema 一致 |
| 计划偏离 | 共享 crates Spec §6.4 原规定空 CF 列表调用 `DB::open` | TASK-007 当时改为显式 LZ4 default descriptor，以满足 default handle 合同 | `rust-rocksdb` 0.25.0 的 raw open 不登记 default handle | TASK-007 Required Evidence、[版本化源码证据](./docs/scheduler-runtime-dependencies.md#rocksdb-内建-default-cf-边界) | 已被后续 TASK-009 的具名 CF 规范取代；仅保留历史证据 |
| 规范变更 | TASK-007 完成时 default 与具名 CF 使用 LZ4，Scheduler 计划使用 default CF | 用户批准业务使用具名 CF且全部 CF 无压缩；TASK-009 历史测试通过，但后续源码审查确认 `DB::open_cf` 未为各 descriptor 显式设置 None，当前实现未满足裁定 | 用户明确要求全部 CF 无压缩；reviewer 对 rust-rocksdb 0.25 打开路径的源码核对推翻原实现结论 | ADR-051 D2/D3、当前 Spec、系统不变量与模块边界 | TASK-019 接管生产纠偏，完成前阻塞 TASK-013 |
| 规范变更 | 独立注释规范允许按详细风格新增代码注释 | 删除独立规范；`AGENTS.md` 硬规则改为代码不得新增注释，迁移代码必须原样保留已有注释 | 用户要求收敛上下文工程规则，避免新增注释 | 2026-10-15 用户明确指示；`AGENTS.md` 硬规则 | TASK-010 已完成 |
| 计划偏离 | TASK-013/C2 字面将"尾随字节、非 canonical 字节"均归 `CorruptState` | 实现按 Spec §6/§8：定长字节非 canonical→`CorruptState`；bincode 尾随字节→`MetaStoreError::TrailingBytes`、解码失败→`MetaStoreError::Decode`（保留来源，经 `StartupError::Storage` 拒绝启动） | Contract C2 措辞与 Spec 错误层级不一致；来源优先级 Spec > Task Contract，且两者可观察行为一致（均拒绝启动） | [TASK-013 Required Evidence](./task-contract/TASK-013.md#required-evidence)、Spec §6/§8 | R1 reviewer 对抗复核 |
| 计划偏离 | Spec §18 clippy 门禁此前未全量执行，B1/TASK-007/008 遗留 3 处 lint 失败 | 主模型 B2 验收期间修复：`scheduler/src/config.rs` 去除 needless_question_mark、`kubemeta-rocksdb` 私有 `CfEntry` 别名消除 type_complexity、`server/src/bootstrap/node.rs::prepare_directory` 定点 `#[allow(clippy::result_large_err)]` | B2 首次执行 `cargo clippy --workspace --all-targets -- -D warnings` 暴露存量问题；`BootstrapError` 体积是 ADR-051 唯一启动错误裁定的既有代价 | 各提交与 B2 验证结果；[ADR-051](./docs/adr/ADR-051-shared-crates-and-server-bootstrap.md) | 无 |

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 骨架创建历史校验 | 通过 | 创建时检查：4 篇 Markdown、15 个相对链接目标均存在，Stage 011 与 INDEX 状态／日期一致。此为骨架创建证据，不代替本次最终设计校验。 |
| 前一版设计审查 | 已完成（历史证据） | `SchedulerDesignReviewer` AGREE 仅对应 ADR-049／前版 Spec；候选稿的协议与 Raft 风险审查见[交接](./docs/handoff.md) |
| 本次交接链接与 Stage 镜像 | 通过（历史证据） | 交接时 5 篇 Markdown 的 41 个相对链接目标均存在，Stage 011 与 INDEX 均为 draft；该次结果只证明当时交接导航，当前设计证据见后续行 |
| 新版设计与 reviewer 共识 | 通过 | `SchedulerDesignReviewer2` 对设计草案和落盘文档多轮审查后最终 AGREE；URL 默认端口、Allocator 取消安全、类型完整性、消费者清单、活文档防腐及 overview 不变量冲突均已关闭 |
| ADR-050／Spec 文档校验 | 通过 | 当前 Stage 文档、系统不变量、架构总览、依赖事实与 INDEX 共 11 篇 Markdown 的 77 个相对链接目标均存在；Stage／INDEX 均为 draft；现行 schema 为 13 个 RPC、其中 12 个元数据 RPC，拟用字段号无冲突；Spec 所列 35 个结构、11 个枚举和 45 个函数声明均可定位，代码围栏闭合 |
| ADR-051／共享 crates 与 bootstrap 设计批准 | 通过 | 2026-10-15 用户明确批准 ADR-051 与配套 Spec 的全部审阅点；设计阶段按要求未调用 reviewer，Task Contract 审查另行记录 |
| ADR-051 实施 Task Contract 审查 | 通过（实现前） | `BootstrapContractReviewer` 首轮发现 TASK-006 遗漏 SVG ownership；补入 C5/V5 并澄清 Config 所有权后最终 AGREE，三份合同内容获准按依赖顺序执行 |
| TASK-006 M1 实施验收 | 通过 | `cargo build -p kubemeta-proto`、`cargo test --workspace`（55 passed）、真实 CAS smoke（1 passed）、Go 两次生成 12 文件校验和一致、`go test ./...`、LSP/路径/文档检查均通过；详见 Contract Required Evidence |
| TASK-007 M2 实施验收 | 通过 | `kubemeta-rocksdb` 5/5、LogStore 3/3、workspace 60 tests、CAS 1/1、生产二进制实际启动、fmt 与 LSP diagnostics 均通过；仅共享 crate 直连 `rust-rocksdb` |
| TASK-008 M3 实施验收 | 通过 | 配置 4/4、bind conflict 1/1、client_addr 1/1、server lib 48、workspace 62 tests、CAS 1/1、生产二进制实际启动、fmt/LSP/负能力检查均通过；详见 Contract Required Evidence |
| Scheduler 完整能力与集成验收 | 通过 | B6：17 个真实 gRPC 集成测试覆盖 Spec AC-01～AC-11 映射（两阶段生命周期、12 RPC、背压、重启恢复、并发唯一胜者），workspace 208/0；见 B6 行与 [TASK-018 Required Evidence](./task-contract/TASK-018.md#required-evidence) |
| 布局迁移无回归 | 通过 | TASK-006～008 最终 workspace 62 tests、Go tests、两次生成稳定、真实 CAS 与两次生产二进制启动、fmt/LSP/负能力检查均通过 |
| TASK-006～008 对抗审查 | 通过（TASK-009 前基线） | `Stage11ImplementationReviewer` 对当时代码、测试、文档、依赖源码与 Contract 证据最终 AGREE；用户随后批准的 TASK-009 由新验证结果覆盖相关 CF 结论 |
| TASK-009 具名 CF clean cutover | 历史命令通过／实现结论撤销 | 当时共享 Db 2/2、LogStore 3/3、CAS 1/1、workspace 59 tests 通过；后续源码审查确认 `DB::open_cf` 使用默认 descriptor，不能证明全部 CF 无压缩 |
| TASK-010 注释规则收敛 | 通过 | 独立注释规范已删除，`AGENTS.md` 硬规则已写入，旧文件路径引用扫描为零 |
| TASK-019 共享 Db descriptor 纠偏 | 通过 | B1 批次验收：`DB::open_cf_descriptors` 显式 None descriptor、db 2/2（含重开读回）、LogStore 回归无调用方修改；详见 [TASK-019 Required Evidence](./task-contract/TASK-019.md#required-evidence) |
| Scheduler TASK-011～019 Task Contract 审查 | 通过 | `SchedulerContractReviewer` 三轮对抗审查后最终 AGREE，无剩余 blocker/non-blocker；TASK-011／012／019 READY，其余只因真实依赖未完成保持 DRAFT；未运行生产代码校验 |
| B1 批次实施验收（TASK-011／012／019） | 通过 | `cargo build --workspace`、`cargo test --workspace` 90/0、`cargo fmt --all -- --check`、Go 两次生成 sha256 全等、`go test ./...`、旧类型/字段 grep 清零、无新增注释；详见各 Contract Required Evidence |
| B2 批次实施验收（TASK-013） | 通过 | 27 个 MetaStore 真实 RocksDB 测试、`cargo test --workspace` 117/0、`cargo clippy --workspace --all-targets -- -D warnings` EXIT=0、fmt 通过；范围恰为 Allowed 文件集；详见 [TASK-013 Required Evidence](./task-contract/TASK-013.md#required-evidence) |
| R1 合并对抗审查（B1+B2） | 通过（AGREE） | `R1BatchReviewer` 独立复核 deviation ① 裁定（成立）、proto 字段号逐项、MetaStore 布局/不变量/blocking/错误链、FatalState 并发语义、CanonicalUrl 合同、负能力、测试质量与范围合规；复验 scheduler 58/0 与 clippy。2 non-blocker（V4 措辞已修正；CorruptState 断言强度可接受）与 2 suggestion（TempDir 幂等清理、前导零端口用例）封版时登记 tech-debt |
| B3 批次实施验收（TASK-014） | 通过 | Metadata 恢复/PutStore/Bootstrap/取消/poison 17 tests（含 8 任务并发 URL 唯一胜者、4 任务并发 Bootstrap 唯一胜者、外层取消后 inner 提交完成、重开磁盘一致）、`cargo test --workspace` 134/0、clippy/fmt 通过；详见 [TASK-014 Required Evidence](./task-contract/TASK-014.md#required-evidence) |
| B4 批次实施验收（TASK-015／016） | 通过 | Allocator+软状态 17 项新测试（含 32 任务并发区间不重叠、外层取消后 detached 提交完成、epoch/term 单调、scan limit/more 边界）、`cargo test --workspace` 152/0、clippy/fmt 通过（主模型修正 1 处 unused 绑定）；详见各 Contract Required Evidence |
| B5 批次实施验收（TASK-017） | 通过 | tonic Service 31 tests（11 unary 成功/业务失败/poison、RegionHeartbeat 容量 1 背压与四类终止、Tso UNIMPLEMENTED）、`cargo test --workspace` 183/0、clippy/fmt 通过；详见 [TASK-017 Required Evidence](./task-contract/TASK-017.md#required-evidence) |
| R2 合并对抗审查（B3+B4+B5） | 通过（AGREE） | `R2BatchReviewer` 独立复核锁序/发布原子性（TASK-016 对 metadata.rs 为纯增量）、resume_unwind 论断（唯一 panic 点在持久化前，无盘/内存不一致窗口）、scan fixture 无生产污染、流包装层边界与 epoch/term 规则；复验 workspace 测试与 clippy。5 non-blocker/suggestion（N1 allow 收窄、N2 typed poison 替换消除残余不对称、N3 无需动作、N4 边界清晰、N5 常量内插）封版时按 tech-debt 登记；N1/N2/N5 涉 TASK-018 Allowed 外文件，不扩权处理 |
| B6 批次实施验收（TASK-018，C1–C4 代码+C5 文档） | 通过 | `cargo test --workspace` 208/0（scheduler lib 132、集成 17）、clippy/fmt、`go test` 与 generate.sh 再生成零 diff、范围恰为 Allowed；活文档 overview/module-boundaries/request-flow/error-handling 与 api-subset 现状行已更新；详见 [TASK-018 Required Evidence](./task-contract/TASK-018.md#required-evidence) |
| R3 终审（B6 + Stage 全局） | 通过（AGREE，可封版） | `R3FinalReviewer` 复核两阶段语义/导出面/AC 映射无伪覆盖/C5 活文档与实然一致/契约表与差异表全局核对/封版门禁；独立复验 208/0、clippy、fmt、`go test`。2 项 Important 文档修正（Stage 镜像陈旧叙述四处、白名单欠列四格）已随封版提交完成；3 项 suggestion 登记 tech-debt |
| 封版链接与索引检查 | 通过 | 2026-10-15 本次执行：Stage 011 全部 Markdown、INDEX、tech-debt、四份活文档与 api-subset 的相对链接逐条解析，零断链；INDEX 与本 Stage 状态/日期一致（done） |

## 学习摘要

- 下次这样做：合并审查按架构接缝切段（地基/业务核/运行时各一次），批次内 sub agent 只写文件、构建/测试由主模型落盘后串行执行——六批零返工，三次审查均一次 AGREE。
- 下次别这样做：验收命令集在第一批就按 Spec §18 全量固定（clippy 门禁迟至 B2 才首跑，暴露 3 处存量 lint）；契约措辞与 Spec 层级不一致（TASK-013 C2 的错误分类）应在 READY 门禁消解，不留到实现后按来源优先级裁定。

## 关联

- 上一轮 Stage：[010：代码与文档清理优化](../010-stage9-cleanup/STAGE.md)。
- 相关活动 Stage：[007：错误处理与系统不变量](../007-error-and-invariants/STAGE.md)；设计时核对边界，历史任务归属保持。
- 下一轮计划：无（本轮交付完成；Server 按 Scheduler 元数据装配 Region、客户端路由接入、TSO 等按既有裁定顺序另行立项）。

## 修订 1（2026-10-15）

- 原封版基线：jj change `nqplsylm`（docs: 封版 Stage 011 并登记技术债）。
- 原因与范围：用户检阅裁定——`scheduler-runtime-dependencies.md` 是本 Stage 的实施输入而非可复用领域知识，自 `domain/` 迁入本 Stage `docs/`；`design/` 四篇讨论稿由用户持续修订，撤出已描述提交、恢复为工作区未提交状态（ADR-049 与设计交接对 design 的链接由工作区文件解析）。无代码、契约与 ADR 内容变更。
- ADR：无新增；ADR-050 内引用路径随迁移修正。
- 新增任务：无。
- 验证与封版结果：STAGE／两份 Spec／ADR-050 引用路径同步更新，链接与索引检查复跑零断链；同日重新封版 done。
