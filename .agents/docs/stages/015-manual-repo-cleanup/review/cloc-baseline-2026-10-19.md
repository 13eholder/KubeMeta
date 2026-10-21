# KubeMeta 基线代码统计（client / server / scheduler / crates）

- 统计对象：改动前基线提交 `4dc4459e20ae8fc20ee3fb4cbccec35fadf46a4e`（`slsnlluzqlxk`，`docs: 封版多节点 Raft 与逻辑快照文档`，2026-10-19）
- 工具：cloc v1.90，统计物化树（`git archive` 基线提交）
- 切片规则：
  - 生产 = `server/src`、`scheduler/src`、`crates/*/src`（含 `build.rs`）、`client/go` 非 `*_test.go`
  - 测试 = `server/tests`、`scheduler/tests`、`crates/kubemeta-rocksdb/tests`、`client/go` 的 `*_test.go`
  - 排除：各模块 `config/`（TOML/YAML）、根目录 `protos/`（proto 源不在四模块内）、`Cargo.toml`/`go.mod` 等清单文件
- 语言构成：server/scheduler/crates 为 Rust，client 为 Go

## 总量

| 类别 | 文件 | 代码行 | 注释行 | 空行 |
|---|---:|---:|---:|---:|
| 生产 | 86 | 29,928 | 1,033 | 2,671 |
| 测试 | 47 | 21,957 | 159 | 1,971 |
| **合计** | **133** | **51,885** | **1,192** | **4,642** |

测试:生产代码比 ≈ **0.73 : 1**。

## 模块分布（生产代码 / 测试代码 / 注释）

| 模块 | 生产代码 | 测试代码 | 注释（生产+测试） | 代码合计 | 代码占比 |
|---|---:|---:|---:|---:|---:|
| client（Go） | 19,435 | 3,298 | 785 | 22,733 | 43.8% |
| server（Rust） | 7,201 | 10,945 | 388 | 18,146 | 35.0% |
| scheduler（Rust） | 3,201 | 7,650 | 0 | 10,851 | 20.9% |
| crates（Rust） | 91 | 64 | 19 | 155 | 0.3% |
| **合计** | **29,928** | **21,957** | **1,192** | **51,885** | 100% |

## 切片明细

| 模块 | 切片 | 文件 | 空行 | 注释 | 代码 |
|---|---|---:|---:|---:|---:|
| server | 生产 `src/` | 39 | 685 | 298 | 7,201 |
| server | 测试 `tests/` | 24 | 824 | 90 | 10,945 |
| scheduler | 生产 `src/` | 11 | 285 | 0 | 3,201 |
| scheduler | 测试 `tests/` | 10 | 868 | 0 | 7,650 |
| crates/kubemeta-proto | 生产 `src/`+`build.rs` | 2 | 7 | 9 | 29 |
| crates/kubemeta-rocksdb | 生产 `src/` | 1 | 12 | 3 | 62 |
| crates/kubemeta-rocksdb | 测试 `tests/` | 1 | 14 | 7 | 64 |
| client | 生产（非 `_test.go`） | 33 | 1,682 | 723 | 19,435 |
| client | 测试（`_test.go`） | 12 | 265 | 62 | 3,298 |

## 观察

- **client 是最大模块**（43.8%），且注释密度最高（723 行生产注释，Go 惯例的 doc 注释）；其 19,435 行生产代码承担 etcd v3 兼容层与 kubemeta 原生 API。
- **server 测试代码是生产代码的 1.52 倍**（10,945 : 7,201）；scheduler 更极端，**2.39 倍**（7,650 : 3,201）——两模块测试重于生产，与 Stage 012/014 的真实进程联调验收口径一致。
- **scheduler 生产与测试注释均为 0**：当前"代码不新增注释"规范下的产物；server `src/` 仍有 298 行注释，属规范生效前的遗留（本轮清理正在削减）。
- crates 合计仅 155 行代码，但承载两条边界契约：proto 再导出与 rocksdb 强制 sync 写路径（ADR-051）。
