# Stage 025：静态三节点收敛与归档封版

**类型**：refactor
**日期**：2026-11-16 — 2026-12-10
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：将 `server`、`scheduler`、原生协议与自研 Go 兼容客户端收敛为可完整跑通的**单 Region 静态 3 节点 + Multiple-Raft 骨架**原型，消除过度拆分的数据面执行层与控制面后台任务，补齐静态 3 节点协同首建、心跳自愈与端到端故障恢复验收。
- 约束：系统不变量最高优先级；不引入在线 Region 分裂/合并、动态成员变更以及 Watch/Lease/Compact 服务端 RPC；文档与活契约随实现同步。
- 归档说明：本轮完成后，项目实际于 **2026-12-10** 停止实质开发工作；2026-12-21 完成工作区合并、全量 Stage 封版与归档整理。

## 实然产出（我们实际做成了什么样）

- **领域知识沉淀**：将 Kubernetes v1.35.5 实际使用的 etcd v3.6.5 调用面与客户端兼容契约沉淀至 [etcd-go-client.md](../../domain/etcd-go-client.md)，并在 `AGENTS.md` 知识库地图中建立入口。
- **Scheduler 静态多副本协同首建**：新增 `bootstrap_peers`（默认 3，单节点测试可配 1）协同首建机制；删除 `scheduler/src/topology.rs`，凑齐参与者后原子分配权威 `Region`（`[/registry/, /registry0)`、epoch `(1, 1)`、`peers` 按 `store_id` 升序）并返回 `BOOTSTRAP_PENDING` / `BOOTSTRAP_READY` / `AlreadyBootstrapped`。
- **原生 KV 协议与死协议收敛**：精简原生 KV 响应负载（`RangeResult` 去冗余 `more`、`CasResult` 写成功不回传冗余 `KeyValue`），删除未使用的 `protos/etcd/cluster.proto` 与 `client/go/api/v3/etcdserverpb/cluster.pb.go`。
- **Server 生命周期与执行层瘦身**：
  - 删除 `server/src/peer/execution.rs`、`server/src/bootstrap.rs`、`server/src/server/io.rs`、`server/src/command/revision.rs`、`server/src/raft/snapshot/builder.rs` 及 `server/src/scheduler/{discovery,heartbeat,tso}.rs`。
  - `server/src/peer.rs` 收敛读写主路径（`Semaphore` 准入、TSO 取号、`RevisionReject` 换号重试、`Advance` 线性读屏障）；`server/src/node.rs` 收敛 `OpenedNode -> RunningNode` 生命周期、私有 `Router` 与单后台心跳自愈循环；`server/src/service/raft.rs` 归位内部 Raft 复制服务端点。
  - 控制面心跳在遇到单次断流或 Scheduler 重启返回 `StoreNotFound` 时自动重连、重登运行地址并补报 Leader Region 心跳；连续失败超限时返回结构化错误停机。
- **Go 兼容客户端与本地 3 节点集群工具**：Go 客户端收敛至 Kubernetes 实际使用的四服务子集（`KV/Lease/Watcher/Maintenance` 声明，其中 `KV.Get`/`Txn` 为真实实现），新增 K8s 场景与 `devstart` 单测；`client/go/cmd/devstart` 升级为一键拉起 `1 Scheduler + 3 Server` 本地集群。
- **端到端三节点集成测试**：在 `server/tests/server.rs` 中新增三节点协同首建、CAS/Range 与 `NotLeader` 重路由、Leader 切主、Follower 重启追齐、全集群重启与 Scheduler 重启恢复集成测试；三节点快照追赶验证整合至 `server/tests/unit/raft/net.rs`。
- **活文档对齐**：同步更新 `architecture/{overview,module-boundaries,request-flow,invariants,api-subset}.md`、`domain/openraft.md` 与 `docs/{api,client,proto}.md` 及 SVG 架构图。

## 应然 vs 实然差异

| 差异 | 原因 | 影响 |
|------|------|------|
| 未新建阶段内 ADR/Spec 子目录，设计结论直接同步至活文档与提交历史 | 本轮在独立 `refactor` 工作区集中重构，合并回主线后统一封版归档 | 活文档已完整反映最终契约；无需回溯补写过程文档 |
| `scheduler/src/service.rs` 与 `metadata.rs` 未做激进样板压缩，Rust 源码最终收束至 10,538 行 | 优先保证三节点协同首建、错误边界与测试稳定性 | 功能、Clippy 与测试全部达标，无遗留缺陷 |

## 验证结果

- `cargo clippy --workspace --all-targets -- -D warnings`：零告警通过。
- `cargo test --workspace -- --test-threads=4`：**334 passed / 0 failed**（`kubemeta-rocksdb` 2、`scheduler` 单测 145 + 集成 18、`server` 单测 152 + 集成 17）。
- `cd client/go && go test ./...`：**5/5 测试包通过**。
- 链接与索引检查：核对 `AGENTS.md`、`stages/INDEX.md` 及核心架构/领域/约定文档 89 个本地链接，0 断链（不覆盖锚点与语义一致性）。

## 关联

- 上一轮 Stage：[Stage 024](../024-collab-design-kickoff/STAGE.md)。
- 后续状态：项目已归档，无后续 Stage。
