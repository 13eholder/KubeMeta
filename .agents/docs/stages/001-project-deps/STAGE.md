# Stage: project-deps

**类型**: feat
**日期**: 2026-08-23 — 2026-08-23
**状态**: done
**决策者**: @13eholder

---

## MISSION（本轮目标）

- **目标**: 为 KubeMeta 导入项目必备依赖，首步完成共享 `proto/` crate：vendor etcd v3.6.5 官方 proto，构建期用 proto 构建工具生成 Rust 代码，供 `scheduler`/`server` 共同依赖。
- **用户**: KubeMeta 开发者
- **成功标准**: `proto` crate 编译通过并导出 `etcdserverpb`、`authpb`、`mvccpb`、`versionpb` 模块；workspace 整体构建通过。
- **约束**: 使用 etcd v3.6.5 官方 proto；使用 `protoc-bin-vendored` 保证可复现构建；生成代码不进 git。
- **不做**: 不实现 raft 逻辑，不实现 server/scheduler 业务代码。

---

## 应然文档（我们计划怎么做）

本阶段不涉及独立 spec/design 文档。

---

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [tasks/plan.md](./tasks/plan.md) | planning-and-task | 技术方案 |
| [tasks/todo.md](./tasks/todo.md) | planning-and-task | 原子任务列表 |

---

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [docs/adr/001-shared-proto-crate.md](./docs/adr/001-shared-proto-crate.md) | documentation-and-adrs | 记录采用共享 `proto` crate 并在构建期生成代码的架构决策 |

实际产出如下：

- workspace 成员为 `proto`（lib）、`server`（lib+bin）、`scheduler`（lib+bin）。
- `proto` crate vendor etcd v3.6.5 官方 proto（`mvccpb`、`authpb`、`versionpb`、`etcdserverpb`）及注解依赖（`gogoproto`、`googleapis`、`grpc-gateway openapiv2`）；`protos/VERSION` 锁定来源。
- `protoc-bin-vendored` 提供 `protoc`，`tonic-prost-build` 在构建期生成代码到 `OUT_DIR`；因 `version.proto` 无 message，`build.rs` 写入 `versionpb` 空模块兜底。`lib.rs` 导出四个模块。
- workspace 共用依赖为 `prost 0.14`、`tonic 0.14`、`tokio 1 (macros, rt-multi-thread)`、`async-stream 0.3`、`thiserror 2`、`anyhow 1`、`imbl 6`、`proto (path)`；`proto` 构建依赖为 `protoc-bin-vendored 3`、`tonic-build 0.14`、`tonic-prost-build 0.14`、`anyhow`。
- `server` 通过 `proto.workspace = true` 引用 `proto`；`scheduler` 暂未接入 `proto`。`profile.dev` 使用 `opt-level=3`、`debug=true`。

### ADR（必填）

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| [ADR-001](./docs/adr/001-shared-proto-crate.md) | 采用独立共享 `proto` crate，vendor 官方 proto 并在构建期生成到 `OUT_DIR` | 每个 crate 自行生成（重复编译、版本漂移、跨 crate 类型不一致）；提交生成代码（diff 噪音、review 困难） |

---

## 应然 vs 实然差异

| 差异 | 应然（计划） | 实然（结果） | 原因 | 是否回溯更新应然文档 |
|------|------------|------------|------|-------------------|
| 构建工具改用 `tonic-prost-build` | 计划使用 `tonic-build` | 实际使用 `tonic-prost-build` | tonic 0.14 拆分 prost 集成 | 是 |
| `versionpb` 空模块兜底 | 计划未提及 `versionpb` 空模块 | `version.proto` 无 message，`build.rs` 写入空文件兜底 | prost 对无 message 的 proto 不生成代码 | 是 |
| scheduler 的 proto 依赖 | 计划为 scheduler/server 都接入 proto 依赖 | 实际仅 server 接入，scheduler 暂无需求 | 当前 scheduler 没有使用 etcd 类型的需求 | 否（留作后续 backlog） |
| workspace 共用依赖池与 lib+bin 重构 | 计划未包含 workspace 共用依赖池（`prost`/`tonic`/`tokio`/`async-stream`/`thiserror`/`anyhow`/`imbl`）与 lib+bin 重构 | 实际新增共用依赖池，并完成 workspace 成员的 lib+bin 结构 | 统一依赖版本并满足库与二进制目标的组织需要 | 是 |

---

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| `cargo build --workspace` 通过 | ✅ | workspace 构建通过；`OUT_DIR/etcdserverpb.rs` 共 5839 行，包含 `RangeRequest`、`WatchRequest`、`kv_client` |
| server/scheduler 二进制可运行 | ✅ | `server` 与 `scheduler` 二进制运行输出正常 |
| 生成代码未进入 git | ✅ | 生成代码位于 `OUT_DIR`，未进入 git 跟踪范围 |

---

## 学习摘要

- **下次这样做**：生成代码的模块导出是整体契约，proto crate 的四个 `pub mod` 不可单独删除。
- **下次别这样做**：构建期生成的引用关系（`super::authpb` 式跨包引用）在排障时应先看生成文件再改导出布局。

---

## 关联

- **上一轮 Stage**: 无
- **下一轮计划**: 无
