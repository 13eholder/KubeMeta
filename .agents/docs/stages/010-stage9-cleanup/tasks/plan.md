# Stage 010 实现计划

## 当前范围

本轮按用户提出的具体需求逐项执行，不提前扩展清理范围。

## 适用决策

[ADR-042](../docs/adr/ADR-042-etcd-schema-namespace.md) 定义本次目录/package 更名及不变边界。
[ADR-043](../docs/adr/ADR-043-native-kubemeta-namespace.md) 定义原生目录、package、Go 包和 Rust 模块的统一更名。
[ADR-044](../docs/adr/ADR-044-proto-cleanup-regeneration.md) 将用户清理后的 proto 固定为有效输入，定义生成与调用方同步边界。
[ADR-045](../docs/adr/ADR-045-living-docs-governance-and-comments.md) 定义活文档防腐规则、过时前提修正与注释约定修订。
[ADR-046](../docs/adr/ADR-046-concurrency-and-delegation-model.md) 定义并发与委派新模型。
[ADR-047](../docs/adr/ADR-047-engineer-docs-and-sources-merge.md) 定义 docs/ 工程师文档与两份 SOURCES.md 的合并处置。

## 执行顺序

1. TASK-001：更名六份 etcd 派生 schema 并同步生成入口。
2. TASK-002：重新生成 Go 产物、验证现有客户端行为与生成可重复性，同步来源与 Stage 回链。
3. TASK-003：原生 schema、Rust 出口、Go 生成包统一命名为 kubemeta，迁移消费者。
4. TASK-004：验证新 gRPC 服务路径、重复生成和现有行为，同步活文档。
5. TASK-005：全量重新生成，迁移 ResultMeta 与结果元数据装配函数，保持用户 proto 不变。
6. TASK-006：验证重复生成、现有行为及格式，同步清理后的当前来源和活文档。
7. TASK-007：重写 AGENTS.md 与活文档、沉淀防腐规则、调整并发模型、修订注释约定并重写 peer.rs 注释。
8. TASK-008：建立 docs/ 工程师文档与示意图，删除两份 SOURCES.md 并合并来源许可记录。

## 风险

etcd 更名改变 protobuf 反射注册名和 descriptor 路径；其 Go import 路径、类型/字段、序列化字段编号不变。不保留旧命名别名。
原生更名还改变 Go import 路径、Rust module 与 gRPC 完整服务名；消费者同步迁移，保持 bytes::Bytes 与消息字段不变。

任务及验收条件见 [todo.md](todo.md)。
