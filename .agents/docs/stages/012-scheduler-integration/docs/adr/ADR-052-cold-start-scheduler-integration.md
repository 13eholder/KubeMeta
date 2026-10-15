# ADR-052：整套冷启动的 Scheduler 接入与校验职责

## 状态

已接受（2026-10-16）。全部待决项经用户确认，本 ADR 与 Spec 作为实施契约的上游依据；代码任务分派待用户明确指令。初版 Task Contract 已由用户移除，按 Spec 重建并经 reviewer 复核一致后方可分派。

## 决定

### D1：真实控制面与冷启动

保留真实 Scheduler RPC、业务逻辑与 RocksDB，不增加 mem_kv 替身。统一开发入口为每次部署创建隔离的 Scheduler/Server 专用工作目录和配置，退出后停止并等待子进程，再删除本次入口拥有的目录。每次部署获得新的非零 cluster_id；旧客户端不能透明绑定新集群。不删除用户指定的任意已有目录。任一组件需要清空重启时整套部署重新启动。

生产接入不写身份文件、pending 或 replica catalog；本进程内保留 AllocId 返回值与完整 Bootstrap 请求以处理丢响应。Store 在旧 Scheduler Bootstrap 已存在时视为违反不变量，立刻 panic!；不猜测恢复身份、不覆写已获胜记录。

### D2：peer_url 是暂未使用的登记字段

允许 Server 上报一个合法且与 client_url 不同的 peer_url，不建立 Peer listener、不构造空 handler、不发 Raft 网络 RPC。范围限本轮单 Store/单 voter。替代 ADR-051 对该运行形态“真实 Peer handler 就绪后才能发布 URL”的要求。启用 Peer transport、补副本或多 Store 前必须重新冻结通信能力合同。

### D3：真实身份与启动

cluster_id 来自 GetMembers；store_id、region_id、peer_id 由统一 Allocator 分配。以 peer_id 创建 OpenRaft 并初始化唯一 voter，Store ID 只表示承载节点。Region 固定范围 `[/registry/, /registry0)`，epoch `(1,1)`。生产启动只保留 Scheduler 装配，不保留自动退回固定 Region 1 的路径；固定元数据显式装配仅保留在 crate 内单元测试，外部集成测试随 standalone 删除迁移到真实 Scheduler 与动态 ID，不保留生产 shim。Peer 保存 peer_id 并与 RegionMeta、Raft metrics 三方核对一致后才登记，错配 fail-fast。

启动分两阶段：先 bind client socket（不 listen，让端口冲突先于任何 Scheduler 副作用暴露），再发现/注册/Bootstrap、建立不可变 StoreMeta、create/start/add Peer、成功上报首次 RegionHeartbeat 并收到 ACK 后才 listen 并对外执行 KV。控制面启动有统一有界总预算与单次 RPC deadline，Bootstrap 丢响应重试复用同一完整请求；冷启动入口以真实 GetMembers 建立 Scheduler readiness barrier 后再启动 Server。心跳从真实 Peer/Raft 状态读取；Store 心跳间隔 10 秒、Region 心跳间隔 60 秒，参考 TiKV 默认值，配置暴露、测试用小值覆盖；两条流均消费响应。运行期断流以固定 1 秒退避重连，连续失败 5 次即 panic!。心跳任务由 Server 监督，panic 经 JoinSet 观测后传播，不形成数据面继续服务的静默退化。

### D4：Client 配置与运行

Config.Endpoints 为 Scheduler 引导地址；Endpoints() 返回其副本。New 在有界发现中校验响应并绑定非零 cluster_id，失败不返回半构造 Client。普通调用按 key 获取 Region、leader、Store.client_url；缺失 leader 为临时不可派发。完整范围必须由同一 Region 覆盖。连接复用，关闭幂等、取消等待且释放全部连接；远端写不因本地取消而回滚。响应 cluster 与绑定值不一致时返回显式错误类型，后续调用持续失败，不自动重绑定；调用方须新建 Client。

只实现 Get、受限 Txn、Close、Ctx、Endpoints；其他尚未实现的公开能力继续显式 panic/unavailable。业务错误沿用 compat 分类；读可有限重试；写只重试确定未生效拒绝，已发出后 transport 失败和 OutcomeUnknown 均不重放。所有尝试共享原 context/deadline。

### D5：校验与执行责任

Client 独占空 key、负 revision/limit/compare、资源范围支持形状、CAS 四模板及不支持选项的参数校验；compat 拆为不依赖身份的参数正规化与路由发现后的身份绑定两阶段，本地参数检查始终先于数据 RPC。Rust Service 仅做必要 wire 结构解码、数值表示转换与领域正规化，不重复参数业务矩阵；不能正规化为单资源视图的区间仍以类型化领域错误拒绝。缺失必需 union/字段仍以协议错误拒绝，不能 panic 或替成默认命令。

Server 保留 cluster、Region、epoch、当前 Region 全范围门禁，以及 CAS compare、admission、读屏障、FutureRevision 和系统不变量。它们依赖接收方实时状态，客户端检查不能替代。

## 后果

原型每次整套启动丢弃旧业务数据和元数据，ID 只在新的集群会话内唯一。部署入口管理自身目录与子进程；独立二进制/library 不擅自删除调用者目录。数据面仍是可信自研 Client 的原生调用面，业务参数正确性由 Client 建立，wire 解码和执行安全由 Server 建立。

实际后果（2026-10-17 封版补充）：D1～D5 已全部落地——devstart 整套冷启动、两阶段启动（bind 不 listen、首次 RegionHeartbeat ACK 后 listen）、Scheduler 分配三类 ID 贯穿 Raft NodeId/心跳 leader/执行响应、compat 两阶段与客户端独占校验矩阵；Spec AC-01～AC-13 有本次端到端证据（Stage 012 验证结果表）。落地中新增的边界事实：Store 心跳容量数据暂无配置来源（上报 0/0），Region 心跳 DTO 需携带 proto 必需的静态区间字段，均登记技术债与差异表。
