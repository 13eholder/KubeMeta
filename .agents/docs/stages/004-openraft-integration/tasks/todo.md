# 任务清单：ADR-013～015 当前接口与装配

- [x] 主代理核对代码并冻结规格、接口及所有权。
- [x] protocol：追加协议头，wire 编解码覆盖通过。
- [x] node-storage：完成 Server/Service → NodeStorage → Router → Peer 集成；保留 KV、取消及错误语义；定向元数据拒绝且无副作用。
- [x] static-config：固定 config.toml 启动，移除 clap，真实子进程覆盖错误配置和旧 CLI 拒绝。
- [x] Main：对照契约统一审阅，完成构建、测试、clippy 和实际进程 smoke。
- [x] Main：记录验证证据，更新 ADR 当前范围状态和 Contract/Stage 单向索引。

## 用户后续修订

- [x] Main 亲自阅读并冻结首字段修订和执行契约。
- [x] 请求首字段改为 header=1，原业务字段顺延，删除 proto 测试。
- [x] 既有真实 RPC 测试覆盖固定 field-1 外部输入。
- [x] Main 独立审阅、编译全部代码并运行测试，更新证据。

## 用户验收修订：响应头身份字段顺序

- [x] Main 修订规格并冻结执行契约。
- [x] response-header-order：ResponseHeader 的 region_id 移到 member_id 下一行，编号保持 5。
- [x] Main 核对 diff 并统一构建、测试、clippy、fmt，更新 ADR 与验收证据。

## 用户验收修订：proto 定稿适配与结构调整

- [x] Main 修订规格并冻结三个执行契约。
- [x] routing-nonzero：适配非可选身份字段，非零拒绝语义与测试。
- [x] node-module-rename：node_storage.rs → node.rs，类型名不变。
- [x] config-path-behavior：配置迁至 server/config/config.toml，测试聚焦可观测行为。
- [x] Main 统一构建测试与真实进程 smoke，更新 ADR 与验收证据。

## 设计矫正：Peer 生命周期由 Router 承载

- [x] Main 核对用户修改的结构体注释与当前代码差距。
- [x] 更新 spec、ADR-014 与 Stage 差异表。

## Peer actor 化与 Router 邮箱管道

- [x] Main 冻结 actor 迁移规格与两份执行契约。
- [x] command-meta：CommandMeta/PeerCommand/PeerOutcome 与转换函数。
- [x] actor-pipeline：Peer actor 化、Router 邮箱与生命周期、NodeStorage 收敛。
- [x] Main 统一验收与真实进程 smoke，更新文档；不提交，等用户人工验收。

## Service 错误边界统一
- [x] Main 修正规格并冻结 service-error-boundary 契约。
- [x] service-error-boundary：Node 返回 ServerError，kv.rs 只处理 ServerError。
- [x] Main 统一验收并更新文档；不提交，等用户人工验收。

## 关闭协议移除与启动 panic

- [x] shutdown-removal：移除全部关闭功能代码，启动错误改 panic。
- [x] Main 统一验收与 smoke，同步 ADR/文档；不提交，等用户人工验收。

## Service 共享辅助函数上移

- [x] service-shared-helpers：server_status/response_header/command_meta 上移 service.rs。
- [x] Main 统一验收并更新文档；不提交，等用户人工验收。

## config 测试删除与缺陷修复

- [x] 按用户指示删除 server/tests/config.rs。
- [x] Main 修复 command_meta 丢失的拒绝检查与常量（验收竞态缺陷），复验 39 项测试全绿。

## OpenRaft 编译骨架

- [x] Main 核对上游真实 trait，新增 ADR-017 与详细 spec，冻结执行契约。
- [x] skeleton-types-network：类型配置、模块入口、rocksdb/net 空骨架与依赖 feature。
- [x] skeleton-storage：日志、快照和状态机 trait 空骨架。
- [x] Main 统一审阅、编译回归与严格 Clippy，记录证据；不提交，待用户审阅。
