# ADR-073：kv 转换归属 gRPC 服务边界

## 状态

已接受

## 日期

2026-11-02

## 上下文

ADR-072 确立了“协议转换归属拥有该协议的端点模块”：scheduler 客户端拥有 `scheduler.proto` 的全部域类型与转换。同一原则此前未应用到数据面：`command/codec/kv.rs` 持有 `kv.proto` 的请求/响应转换、请求根元数据校验、业务错误信封编码与结果元数据组装，而它的唯一消费者是 `service/kv.rs`（gRPC `Kv` handler）。`command` 因此继续直接依赖 `kubemeta_proto`，尽管其自身只拥有数据面领域模型。

## 决定

- 把 `command/codec/kv.rs` 的全部内容迁移到 `server/src/service/kv/convert.rs`（`service::kv` 的子模块，与 handler 同模块根）。
- `service/kv.rs` 通过 `mod convert;` 使用转换；`command` 删除 `codec` 模块与全部 kv 转换导出，不再依赖 `kubemeta_proto`。
- 转换测试迁移为 `tests/unit/service/kv/convert.rs`；`execution_error` 编码测试迁移为 `tests/unit/service/kv/error.rs`。
- 错误信封、`From`/`TryFrom` 形状、字段编码与校验逻辑保持原样（本决策只改变归属，不改变行为）。

## 考虑的替代方案

### 保留在 `command`

优点是 diff 最小。拒绝原因：唯一消费者是 service 边界；`command` 被迫依赖 wire 协议，违反“转换归协议端点”的既定原则（ADR-072），且改 kv.proto 需要跨模块改动。

### 并入 `service/kv.rs` 单文件

优点是无新文件。拒绝原因：handler 生命周期逻辑与 wire 映射混在一个文件（当前 handler 约 110 行，转换约 400 行），与 scheduler 的 `convert.rs` 布局不一致。

### 新建顶层 `wire` 模块

优点是可容纳未来的协议。拒绝原因：按“模块拥有自己的 wire”原则，转换应随端点；集中式 wire 模块会成为第二个 `command/codec`。

## 后果

- `service` 模块依赖白名单增加 `kubemeta-proto`（仅 kv wire）；`command` 的 proto 依赖归零。
- `command/error.rs` 只保留领域错误类型；其编码测试跟随 `execution_error` 迁入 service 侧。
- `server/src/command/codec.rs` 与目录删除；`command` 模块根不再导出任何 kv 转换。
- 模块边界与请求流活文档同步：command 无 proto 依赖，service/kv 拥有 kv 编解码与错误信封。
