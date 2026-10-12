# ADR-044：以用户清理后的 proto 为唯一生成输入

## 状态

已接受。2026-10-12 用户已清理 proto，并要求全量重新生成、同步代码。

## 上下文

当前 schema 已将 `ExecutionMeta` 改为 `ResultMeta`，`Peer.id`、`Store.id`、`Region.id` 分别改为 `peer_id`、`store_id`、`region_id`，`StoreState` 枚举值改为 `UNSPECIFIED`、`UP`。手改 proto 是本次有效基线，旧生成代码不能反向覆盖 schema。

## 决定与验收边界

- 保留用户清理后的 proto；唯一必要修正是包级枚举值冲突：`StoreState.UNSPECIFIED` 与 `CasFailure.UNSPECIFIED` 不能同名，将 CasFailure 的零值改为 `CAS_FAILURE_UNSPECIFIED=0`，保留 StoreState 的短名。固定入口全量生成四份原生源、六份 etcd 派生源的 Go 产物，以及原生 Rust 类型与 stub。
- 将 Rust 服务及 Go 纯适配代码、现有测试的类型引用同步为 `ResultMeta`；元数据装配函数同步命名为 `result_meta`。不保留旧类型/函数别名。
- 响应字段仍是 schema 中的 `execution`；不自行改为 `meta`。元数据四字段继续来自同次 outcome，错误响应继续不携带 execution/result。
- 身份字段与 StoreState 数值编号沿用用户输入；不提前实现 Scheduler 或新增消费者。更新清理后已失真的注释/活文档名称，不扩展业务功能。
- 验收：除上述枚举值名称修正及 Scheduler 状态注释的旧名同步外，用户 proto 的 SHA-256 保持；KV/Scheduler 源按两处单行修正比较，其余内容逐字相同。全量生成、重复生成一致；Go 全模块测试、Rust workspace 测试与格式检查通过。

## 替代方案

手改生成代码或保留旧名 alias 会留下与唯一源不一致的第二套契约，不采用。

## 后果

生成 API 与 protobuf 反射/JSON 命名随 schema 改变；消息字段编号与枚举数值保持。Stage 009 历史素材与早期 Stage 010 验证保留原时点，本记录替代其中涉及本次类型/身份字段/枚举命名的决定。

## 实现与验证

2026-10-12 完成：固定入口全量生成 Go 12 份产物，Cargo 从当前源重新生成 Rust；两次最终 Go 生成物 SHA-256 相同。用户 11 份 proto 中 9 份 SHA-256 保持，KV/Scheduler 源仅有枚举重名修正及旧注释同步两处单行变化。ResultMeta、CasFailure 与 OutcomeUnknown 的消费者/现有测试已同步，旧类型/常量引用清除。`go test ./...`、`cargo test --workspace`（server 单元 46、服务集成 9）、Rust fmt 与六份手写 Go 文件的 gofmt 检查通过；stable fmt 的既有配置警告保留。本次 9 篇相关文档的 25 个相对链接目标均存在；Stage 010 目录/索引一致，006 既有索引缺口保留。结果见 [Stage 010](../../STAGE.md)。
