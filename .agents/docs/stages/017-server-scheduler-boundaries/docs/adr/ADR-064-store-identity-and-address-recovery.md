# ADR-064：持久 Store 身份与原地址恢复

## 状态

已接受（2026-10-22，用户授权采用设计；新的 StageDesignGateReview 对 R1 明确 AGREE，实施前）。

## 日期

2026-10-22

## 输入版本

本文修订号 R1；依据为用户授权落地的[问题报告 D-07](../../../../design/server-scheduler-boundary-review-plan.md) 和 [Spec S6/I8](../../spec/server-scheduler-boundaries.md)。

## 上下文

现有 assemble 每次分配新 Store ID，然后 PutStore；同目录正常重启会因地址属于旧 Store 而失败，尚未进入 Raft 恢复。报告记录了本会话此前真实二进制证据。本阶段不重复运行已确认失败。

TinyKV 的注册前 checkStore 可借鉴顺序，但本地文件同步与本项目 membership 必须独立设计。PeerNode.peer_address 在持久 Raft membership 中，Scheduler 虽允许同 ID 改址，单独更新它不能修改其他副本的拨号地址。

## 决定

### D1：本地身份文件与状态

bootstrap/identity.rs 拥有 `data_dir/store-identity.bin`。固定 magic、版本 1、bincode 标准编码；解码须消费全部字节，未知版本/损坏具名失败。具体 magic、结构和 API 见 Spec I8，它是唯一格式定义。

Allocated 记录 cluster/store 及首次 bind 的实际 client/peer 地址；Bound 增加已核验的 Region/local-peer、范围、epoch、完整 peer→store/peer-address 映射。两状态均保存实际地址，避免 PutStore 后 Bound 前的恢复重新选端口。它不是 MVCC/Raft 日志副本。

### D2：只读预检、原地址 bind、集群核对

Server::bind 通过 bootstrap 根只读身份，配置 port 0 复用持久化实际端口，显式 IP/非零端口冲突或端口占用具名失败；不改址、不 fallback。预检不写目录、不开 DB、不调用 Scheduler。记录随 Server 交给 assemble，保留唯一来源；读错经 BindError 内部身份来源保真传播。

run 经 GetMembers 后两状态统一核验 cluster。首次无记录按配置 bind，分配 Store ID 后先持久 Allocated，再 PutStore；核验拓扑后持久 Bound，之后才能创建 Raft。

已有业务状态却缺身份记录时失败，不把旧库当新库。识别检查仅服务该恢复安全门禁，不扩展成泛化部署校验。已有 Bound 的地址/成员与远端缺失或冲突必须失败，不创建替代身份。

### D3：持久化发布点与重试

临时文件完整写入→sync 文件→rename→sync 目录，若新建父目录则同步新目录项。成功返回才发布内存记录并继续远端动作。文件与 Scheduler 无分布式事务，取消不伪称回滚；在途同步/阻塞写须由生命周期 owner 等待完成。

Bound：GetAllStores/GetRegionById 完整核验存在且匹配，再同 ID 同地址 PutStore（幂等保险，无修改）。Allocated：同 ID 同地址 PutStore，再 GetRegion(`/registry/`)；存在则核验采纳，缺失时 bootstrap 节点沿完整 Store 集合与候选 ID 的原流程 Bootstrap，AlreadyBootstrapped→GetRegionById；join 则有界轮询。候选 ID 空洞合法，每次 RPC 重试复用相同完整 request，不覆盖已存在拓扑。

### D4：保持恢复能力边界

首次 port 0 的重启复用原实际地址；不支持本阶段内成员地址迁移、旧格式迁移、旧库自动补身份、节点重入或滚动升级。Scheduler 保留的记录与本地原身份冲突时保留目录并失败。只证明本轮实际执行的正常保存/重开/停止恢复，不声称掉电或任意 kill 点保证已验证。

公开 Server::bind/run 签名和六个 crate 根出口不变；BindError 新增不透明内部来源，保留实际路径/source。身份格式是本阶段新增格式，不改 Raft 日志或快照格式。Spec 明确首次写格式与 beta 清切行为。

## 替代方案

- 重启重新 AllocId：无法解释原 Raft 身份，拒绝。
- 仅 Scheduler 改址：完整 membership 失配，拒绝。
- 每次重新随机端口：同样破坏持久成员地址，拒绝。
- 新增共享机制 crate 或分布式身份事务：超出所需，拒绝。

## 后果

重启依赖原实际端口可绑定与原 Scheduler 元数据可核验；无法满足时明确失败。新增小型身份文件与版本合同，实施必须覆盖格式、I/O 来源、公开入口恢复和地址冲突。ADR-052/054 的每次 fresh-start 注册流程在本阶段恢复分支被替代，首次 fresh-start 拓扑规则保留；不回改旧 Stage。
