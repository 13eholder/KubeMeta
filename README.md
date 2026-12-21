# KubeMeta

[![Status: Archived](https://img.shields.io/badge/status-archived-red.svg)](#归档说明)
[![Rust](https://img.shields.io/badge/rust-edition%202024-orange.svg)](Cargo.toml)
[![Go](https://img.shields.io/badge/go-client%2Fv3%20compat-00ADD8.svg)](client/go/go.mod)
[![OpenRaft](https://img.shields.io/badge/openraft-0.9.25-blue.svg)](Cargo.toml)
[![License](https://img.shields.io/badge/license-Apache--2.0-green.svg)](Cargo.toml)

> [!WARNING]
> **归档说明**：本项目是一次**失败的尝试**，实际已于 **2026 年 12 月 10 日**停止开发工作，现已**归档**（Archived），不再维护。
>
> 如果你对这一方向的后续探索与实现感兴趣，请前往继任项目：**[https://github.com/13eholder/KubeFoundation](https://github.com/13eholder/KubeFoundation)**。

---

## 项目目标

**KubeMeta** 是一个面向 **Kubernetes v1.35.5** 场景设计的 **Multiple-Raft 分布式元数据存储原型**，使用 **Rust** 实现控制面与数据面存储引擎，并提供自研 **Go 兼容客户端**，协议与行为语义对标 **etcd v3.6.5** 中 Kubernetes 实际使用的 API 子集。

核心设计目标包括：

1. **精准面向 Kubernetes API 子集**：只实现 kube-apiserver 真正依赖的读写与并发原语（单资源区间读、单 key 乐观并发 CAS 事务），摒弃通用 etcd 协议中的历史包袱与冗余字段。
2. **Multiple-Raft 存储骨架**：数据面基于 `OpenRaft 0.9.25`（`storage-v2`）+ 共享 RocksDB（按 `region_id` 前缀隔离日志与元数据）+ 逻辑快照 + 内存 MVCC（COW `PrefixBackend`），保留 `Router`、`Region` 元数据与按组隔离的并发/水位边界。
3. **控制面与数据面解耦**：独立的 `scheduler` 服务负责集群身份、全局唯一 ID 分配、全局单调 TSO（业务 `revision` 发号）、静态多副本协同首建与软状态路由维护。
4. **原生协议 + Go 兼容桥接**：集群内部使用类型化、强结果确定性的原生 `kubemeta` gRPC 协议；对外通过 `client/go` 提供 etcd `client/v3` 形态的源码级兼容门面，屏蔽 Region 路由与重试细节。

---

## 为什么归档

KubeMeta 在 2026 年 8 月 23 日立项至 2026 年 12 月 10 日期间经历了 25 个开发与重构阶段，最终收敛为一个可编译、可运行的单 Region 静态 3 节点原型，但整体上仍是一次失败的架构尝试：

- 仅完成了静态单 Region 3 节点的 KV 读写闭环，尚未触及 Kubernetes 真实落地所必需的 **Watch、Lease、Compact** 服务端能力以及 **动态 Region 分裂/合并与成员调度**；
- 在反复重构中沉淀了大量关于 OpenRaft 存储适配、控制面/数据面边界、全局 TSO 读屏障与 Kubernetes etcd 调用契约的经验教训，后续思路已整合迁移至新项目 **[KubeFoundation](https://github.com/13eholder/KubeFoundation)**。

本仓库保留全部代码、端到端测试与工程文档作为历史归档与参考。

---

## 已有进度

截至 2026 年 12 月 10 日停止开发时，各模块完成度如下：

### 已完成

| 模块 | 已实现能力 | 说明 |
|---|---|---|
| **Server 数据面** (`server/`) | `OpenRaft 0.9.25` 静态 3 节点共识、RocksDB 持久化日志/元数据、逻辑快照构建与跨节点 `InstallSnapshot` 追赶、内存 MVCC 确定性状态机 | 支持单 Region（`[/registry/, /registry0)`）冷启动、切主、Follower 重启追齐与全集群重启恢复 |
| **线性读写与全局 TSO** | 全局 TSO 发号与 `peek`、Region 水位 `Advance` 线性读屏障、单 key 乐观并发 CAS（Create / Guaranteed Update / Delete / Version Compare）、`RevisionReject` 有限换号重试 | 严格区分确定未生效（`NotLeader` / `NotAdmitted`）与结果未知（`OutcomeUnknown`，严禁自动重放） |
| **Scheduler 控制面** (`scheduler/`) | RocksDB 硬元数据持久化（`cluster_id`、Allocator、TSO 上界、已声明 Store、Bootstrap 拓扑）、静态 N 节点协同首建（`bootstrap_peers`，默认 3）、内存软状态路由与心跳刷新 | 支持 Scheduler 独立重启后，由 Server 心跳自愈重登运行地址并恢复 Leader 路由 |
| **协议与共享底层** (`protos/`, `crates/`) | 原生 `kubemeta` 协议（`Kv` / `Scheduler` / `Raft`）、etcd v3.6.5 派生消息闭包、Rust/Go 双语言代码生成、`kubemeta-rocksdb` 具名 CF 封装 | `protos/` 为唯一 schema 源，见 [docs/proto.md](docs/proto.md) |
| **Go 兼容客户端** (`client/go/`) | `client/v3` 门面（`KV.Get` / `KV.Txn` 真实执行）、`internal/compat` 参数正规化与错误映射、`kubernetes` 场景封装、本地 3 节点启动器 `devstart` | 自动经 Scheduler 发现集群与路由，按 `NotLeader` hint 重路由 |
| **自动化测试** | Rust 334 项测试（含 5 项 3 节点集群生命周期与故障恢复集成测试）+ Go 5 个测试包 + Clippy 零告警 | 覆盖冷启动、Leader 故障转移、Follower 落后追齐、全集群重启与 Scheduler 重启 |

### 未完成 / 明确未实现

- **Watch / Lease / Compact / Maintenance 服务端实现**：仅在 Go 兼容侧保留源码级消息与接口声明，调用即显式 `panic`。
- **在线 Region 分裂 / 合并（Split / Merge）与动态成员变更**：当前为静态固定成员与单一全范围 Region。
- **真实 kube-apiserver 端到端接入与大规模性能压测**：未接入完整 Kubernetes 控制面集群。
- **Cluster / Auth 服务与 TLS 鉴权**：不在本原型范围内。

---

## 系统架构

### Server 数据面分层

```text
service        tonic gRPC 入口（service/kv 业务编解码与错误信封；service/raft 内部复制入口）
  │
context        不可变静态上下文（NodeContext、StoreMeta、scheduler::Client、AddressBook）
  │
node           OpenedNode -> RunningNode 生命周期、共享存储、私有 Router 与单后台心跳自愈循环
  │
peer           Region 执行单元（范围门禁、Semaphore 准入、TSO 取号、Raft 提案与读屏障）
  │
raft           OpenRaft 0.9.25 适配（RaftGroup、AddressBook 网络、LogStore、逻辑快照、AppliedView）
  │
mvcc           确定性内存状态机（MvccStateMachine 唯一写者 + 不可变 MvccView 快照读）
  │
command        零协议依赖的纯领域模型（RangeCommand、TxnCommand、ExecutionError）
```

### Go 兼容客户端三层桥接

![客户端三层桥接](docs/assets/client-bridge.svg)

### 仓库结构

```text
KubeMeta/
├── server/                 # Rust 数据面存储节点（OpenRaft + RocksDB + MVCC + gRPC）
├── scheduler/              # Rust 控制面元数据与 TSO 服务
├── crates/
│   ├── kubemeta-proto/     # 原生协议 Rust 绑定（build.rs 自动生成）
│   └── kubemeta-rocksdb/   # 共享 RocksDB 具名 Column Family 封装
├── protos/                 # 全部协议 schema 唯一源（kubemeta原生 + etcd派生消息）
├── client/go/              # 自研 Go etcd v3 兼容客户端与 devstart 本地 3 节点启动器
├── docs/                   # API、客户端桥接与 Proto 生成说明文档
└── .agents/docs/           # 架构活文档、系统不变量、领域知识与 Stage 001-025 归档记录
```

---

## 快速开始

### 环境要求

- Rust 工具链（支持 `edition = "2024"`）与 Cargo
- Go 1.24+（用于运行 `client/go` 与 `devstart`）
- Linux 环境（运行全量并发测试建议 `ulimit -n >= 4096` 或限制测试线程）

### 1. 编译并拉起本地 3 节点集群

`devstart` 会自动查找 `target/debug/{scheduler,server}`，并在临时目录拉起 **1 个 Scheduler + 3 个 Server** 的本地集群，完成协同首建与读写就绪探活：

```bash
# 编译 Rust 控制面与数据面二进制
cargo build --workspace

# 启动本地 3 节点集群（默认起始端口 2379）
cd client/go
go run ./cmd/devstart --base-port 2379
```

默认端口分配：
- Scheduler：`127.0.0.1:2380`
- Server 0/1/2 Client 端点：`127.0.0.1:2379`、`127.0.0.1:2382`、`127.0.0.1:2384`
- Server 0/1/2 Peer 复制端点：`127.0.0.1:2381`、`127.0.0.1:2383`、`127.0.0.1:2385`

按 `Ctrl+C` 优雅停止所有子进程并自动清理临时数据目录。

### 2. 运行测试与静态检查

```bash
# Rust 静态检查
cargo clippy --workspace --all-targets -- -D warnings

# Rust 全量单元与 3 节点集成测试
cargo test --workspace -- --test-threads=4

# Go 兼容客户端测试
cd client/go && go test ./...
```

---

## 相关文档

- **对外设计与契约**
  - [API 子集与参数要求](docs/api.md)
  - [Go 客户端桥接设计](docs/client.md)
  - [Proto 定义与双语言代码生成](docs/proto.md)
- **内部架构归档**
  - [架构总览](.agents/docs/architecture/overview.md)
  - [系统不变量与错误边界](.agents/docs/architecture/invariants.md)
  - [请求生命周期](.agents/docs/architecture/request-flow.md)
  - [Stage 001–025 历史归档索引](.agents/docs/stages/INDEX.md)

---

## License

本项目采用 [Apache License 2.0](Cargo.toml) 开源许可；`client/go` 中派生的 etcd 消息定义遵循 [client/go/LICENSE.etcd](client/go/LICENSE.etcd)。
