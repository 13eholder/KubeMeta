# client/ 与 server/ 全量架构审计报告

**审计日期**：2026-10-20  
**审计对象**：`client/`、`server/` 的现行代码实现  
**审计维度**：模块划分、职责划分、依赖方向、架构设计、功能组织与跨层闭环  
**报告状态**：审计完成；重构建议作为后续设计输入  
**代码变更**：本次审计及报告保存均未修改实现

## 目录

1. [审计结论](#1-审计结论)
2. [审计范围与证据口径](#2-审计范围与证据口径)
3. [现行模块地图与职责归属](#3-现行模块地图与职责归属)
4. [详细审计发现](#4-详细审计发现)
5. [应保留的合理边界](#5-应保留的合理边界)
6. [职责收敛方向与处理顺序](#6-职责收敛方向与处理顺序)
7. [本次实际验证](#7-本次实际验证)
8. [全量覆盖清单](#8-全量覆盖清单)
9. [文档链接与索引检查](#9-文档链接与索引检查)

## 1. 审计结论

### 1.1 总体判断

**服务端主干分层成立，适合局部收敛职责；客户端的运行时隔离和能力表达需要优先整理。现有证据支持定点重构，而不是整体推倒重写。**

当前实现已经形成请求转换、节点路由、Peer 执行、Raft 应用、MVCC 数据操作和响应转换的完整主链路。大部分层次有明确的输入、输出和实际消费者，未发现需要重新建立一套平行执行框架的依据。

主要问题集中在以下四类边界：

1. **功能契约未贯通。** Kubernetes 包装层公开表达的某些操作被下层兼容正规化拒绝，而原生服务端实际上能够执行同类操作。
2. **资源生命周期未闭合。** Node 创建并持有 Raft 组，但没有统一结束所属资源的入口；调用方需要了解内部注册表和底层 Raft API。
3. **部分知识与算法存在多个维护位置。** 原生运行时策略归入兼容层，Backend 同时承担布局与 MVCC 算法，私有 wire 和快照格式知识由多处解释。
4. **声明面大于执行面。** 公开客户端类型与内部命令模型保留了一些没有当前执行语义的接口、字段和类型。

### 1.2 发现数量与优先级口径

|优先级|数量|判定口径|
|---|---:|---|
|P1|1|当前公开操作组合无法贯通，且已有真实运行复现|
|P2|6|资源归属、模块职责或跨层依赖需要多处协调，影响重构边界|
|P3|3|局部接口、格式封装或空语义声明可以进一步收敛|
|合计|10|按根因去重后的发现|

优先级表示重构处理顺序。P1 对应本次已经复现的功能闭环问题；P2、P3 主要评价职责清晰度和维护边界。

### 1.3 核心决策建议

- 先统一 CAS 支持集合，再让 Kubernetes 包装层的公开参数组合与该集合完整对接。
- 将 Node 收敛为所属 Raft 组及相关执行资源的生命周期所有者。
- 分离原生客户端运行时与 etcd 兼容外观，避免原生拓扑调用依赖兼容错误策略。
- 让可用类型只表达实际可执行能力，清理无效果的命令字段与孤立类型。
- 保留现有 service、PeerExecution、Raft 状态机、MVCC 的主分工，局部集中算法和格式知识。

上述建议是架构审计产出，后续实现应根据选定方案明确接口和完成判据。

## 2. 审计范围与证据口径

### 2.1 范围与规模

|范围|文件数|审计时行数|说明|
|---|---:|---:|---|
|`client/` 手写 Go 实现|20|3293|含 SDK、Kubernetes 包装、compat、错误类型与 devstart|
|`client/` Go 测试|12|3625|审查组织方式、依赖层次及对应行为边界|
|`client/` 生成 Go 文件|12|—|检查生成来源、公开边界及生成链路|
|`server/src/` Rust 源文件|41|8277|包含源文件内的条件编译测试支撑代码|

文件数与行数用于说明覆盖范围，不作为设计质量分数。

另检查了以下相关内容：

- `client/go/go.mod`、生成脚本及实际 Go 包导入关系。
- `server/Cargo.toml`、工作区 manifest、Cargo 实际依赖图。
- `server/config/config.toml`、二进制入口和启动装配。
- `server/tests/` 中与各模块对应的测试、fixture 和集成场景结构。
- 为核实边界所需的 `protos/`、`crates/kubemeta-proto/`、Scheduler 公共类型与导出接口。

### 2.2 审查方法

1. 盘点全部手写实现、模块出口、二进制入口和依赖关系。
2. 分片审查客户端、节点装配与控制面、KV 执行与 MVCC、Raft 与快照。
3. 逐条追踪 Range、Txn/CAS、节点启动、内部 Raft 通信和停止路径。
4. 将交叉发现按根因合并，保留有精确代码证据的结论。
5. 启动隔离的真实三副本集群，以真实 RPC 核实关键跨层发现。
6. 清理临时集群和探查脚本，保存本次证据与验证边界。

服务端分片使用 reviewer 独立审查，主模型负责客户端审查、跨层核实、去重和最终报告。

### 2.3 评价依据

本报告以当前源码、实际依赖和本次运行结果为依据。设计优劣从职责归属、依赖方向、接口表达、知识集中程度和功能闭环判断，历史裁定与历史系统不变量未被用作评价理由。

以下现象本身没有被列为缺陷：

- Beta 阶段 API 子集较小。
- 固定单 Region 拓扑。
- 部分文件较长。
- composition root 的装配步骤较多。
- Raft 适配层知道业务命令和业务快照。
- 不同层针对不同知识进行输入、路由和范围检查。

### 2.4 事实、风险与验证的区分

- **代码事实**：当前文件、类型、字段、调用关系、导出面和依赖关系。
- **运行观察**：本次真实进程或真实 RPC 产生的输出。
- **维护风险**：由现有结构推导的潜在后果，涉及未来行为时以 `[INFERENCE]` 标识。
- **调整建议**：为改善职责边界提出的方案，不作为现行行为描述。

代码位置对应本次审计读取时的工作区。后续实现变更可能移动行号，核查时应同时使用文件路径和符号定位。

## 3. 现行模块地图与职责归属

### 3.1 关键调用与依赖关系

```mermaid
flowchart TB
    K["Kubernetes 包装"] --> C["clientv3：兼容 API + 原生运行时"]
    C --> A["compat：请求、结果、错误适配"]
    C --> S["Scheduler：发现与路由查询"]
    C --> G["KvStore：原生 gRPC 边界"]
    G --> N["NodeStorage / Router"]
    N --> P["Peer / PeerExecution"]
    P --> T["Scheduler TSO"]
    P --> R["RaftGroup / 状态机与发布视图"]
    R --> M["MVCC"]
    M --> B["Backend / 索引"]
```

图中同时包含关键调用和依赖方向。Range 通过发布视图读取，写入及必要的水位推进通过 Raft 应用。

### 3.2 客户端职责地图

|模块|当前职责|边界判断|
|---|---|---|
|`client/go/api/kubemeta`|原生消息与 gRPC stub|生成源清楚；暴露的是低层原生协议接口|
|`client/go/api/v3/*`|兼容消息及公开错误词汇|与原生协议分开生成，兼容类型归属明确|
|`client/go/internal/compat`|请求正规化、绑定身份、结果解码、错误分类与映射|纯转换边界成立；原生错误处置策略的归属需要整理|
|`client/go/client/v3`|兼容表达、发现、连接、路由、生命周期和调用循环|运行时与兼容外观集中在同一核心类型|
|`client/go/client/v3/kubernetes`|Get、List、Count、OptimisticPut、OptimisticDelete|复用既有 KV 路径；CAS 选项与下层矩阵未完全对接|
|`client/go/cmd/devstart`|生成临时部署配置、启动真实进程、验证集群就绪并收尾|独立命令职责成立，未进入 SDK 库的调用路径|
|`client/go/generate.sh`|从原生与兼容 proto 生成 Go 绑定|协议源与生成物路径清楚|

### 3.3 服务端职责地图

|模块|当前职责|边界判断|
|---|---|---|
|`bin/server.rs`、`config.rs`|配置入口、启动与信号交接|入口薄；配置与运行身份分开|
|`bootstrap`|绑定地址、发现控制面、注册身份、取得拓扑、装配节点|主要复杂度来自真实装配顺序|
|`node`、`node/router`|节点资源、元数据、Region 注册与精确派发|创建与路由职责明确；关闭职责需要补齐|
|`service`|原生请求边界、协议转换、响应及错误编码|领域执行与 protobuf 隔离良好|
|`command`|领域请求、结果和复制命令|主要可执行词汇清楚，仍有无效果字段和孤立定义|
|`peer`、`peer/execution`|Region 门禁、admission、期限、TSO、读写协调及复制编排|请求运行时与确定性应用的分工成立|
|`raft`|OpenRaft 集成、日志、状态机、发布视图和网络适配|有业务感知的适配层，整体定位合理|
|`raft/snapshot`|快照格式、文件句柄、发布和 builder|拆分有效，头部读取知识仍有局部泄漏|
|`mvcc`|条件写、历史读、视图与业务快照|与网络和 Raft 文件资源分开|
|`mvcc/backend`|索引布局、记录访问及部分 MVCC 算法|布局替换与语义实现混合，存在重复算法|
|`scheduler`|控制面客户端、DTO、协议验证、心跳流和 TSO 客户端|适配职责明确，值类型依赖与公共错误出口需要收敛|
|`server`|监听就绪、心跳协调、服务监督与停止|作为运行期协调器合理；节点资源停止未统一|

### 3.4 Range 与 Txn 的功能归属

|阶段|Range|Txn/CAS|当前归属|
|---|---|---|---|
|请求信封|提取 header/context，检查身份和必要字段|同类信封检查|service|
|协议转换|构造 RangeCommand，检查 wire 范围形状|转换 condition、mutation、failure|service/convert|
|领域正规化|形成 full/resource/local 等价视图|表示单 key 条件写与失败分支|command|
|节点路由|按 Region ID 与 epoch 解析 Peer|同左|Router|
|Region 范围|检查完整请求范围|检查写 key|Peer|
|请求运行时|admission、TSO 目标、必要 Advance、扫描协调|admission、revision 分配、提议及回执协调|PeerExecution|
|复制应用|消费必要的 Advance|消费 Txn，形成同次应用结果|Raft 状态机|
|数据操作|历史视图与范围结果|条件判断、记录变更及失败回读|MVCC/Backend|
|响应转换|编码 RangeResult 与 execution|编码四类 CAS 领域结果|service|

该链路中未发现生产侧定义命令后没有消费分派的断点。主要问题位于支持集合、生命周期和部分内部职责划分，而非主调用链缺失。

## 4. 详细审计发现

### F01

**P1：Kubernetes 包装层与下层 CAS 支持集合不一致，已经产生不可执行的公开操作。**

#### 问题与代码证据

`OptimisticPut` 与 `OptimisticDelete` 将 `GetOnFailure` 表达为是否需要失败时回读数据的选项，但只有该字段为 true 时才构造失败分支：

- [OptimisticPut：client.go:85–100](../../../client/go/client/v3/kubernetes/client.go#L85-L100)
- [OptimisticDelete：client.go:106–121](../../../client/go/client/v3/kubernetes/client.go#L106-L121)

兼容正规化层施加了更窄的组合矩阵：

- 删除要求正 ModRevision，并且必须包含 `ReadCurrent` 失败分支。
- Put 不包含失败分支时，只接受 `ModRevision=0` 的创建模板。

见 [NormalizeTxnRequest：normalize.go:271–285](../../../client/go/internal/compat/normalize.go#L271-L285)。

服务端转换则分别接受 condition、mutation、failure，没有施加相同的组合限制：

- [TxnCommand 转换：convert.rs:55–100](../../../server/src/service/kv/convert.rs#L55-L100)
- [TxnCommand 表达：command/kv.rs:14–39](../../../server/src/command/kv.rs#L14-L39)
- [失败分支应用：mvcc/state_machine.rs:28–48](../../../server/src/mvcc/state_machine.rs#L28-L48)

同时，[kv.proto:52–56](../../../protos/kubemeta/kv.proto#L52-L56) 的矩阵说明也比服务端实际接受集合窄。

#### 本次运行观察

在真实三副本集群中，使用先前成功写入返回的 ModRevision 调用：

|操作|包装层 `GetOnFailure=false`|包装层 `GetOnFailure=true`|直接原生 CAS，失败分支 `Nothing`|
|---|---|---|---|
|按已有 ModRevision 更新|`InvalidArgument`|成功|成功|
|按已有 ModRevision 删除|`InvalidArgument`|成功|成功|

客户端本地拒绝的错误分别为：

```text
compat: put without a failure branch requires mod revision 0
compat: delete requires a failure read of the current value
```

原生 CAS 在无失败回读的情况下完成创建、更新和删除，返回的结果分支依次是 AppliedPut、AppliedPut、AppliedDelete。

#### 职责为何不清晰

Kubernetes 包装、compat 正规化、proto 说明和服务端执行各自表达了一部分能力集合，却没有形成完整一致的调用契约。`GetOnFailure` 实际决定操作能否执行，而不只是决定失败结果投影。

这是当前已复现的跨层功能问题，不是要求服务端新增更新或删除能力。

#### 调整建议

1. 确定唯一的 CAS 调用契约及支持集合。
2. 将 Kubernetes 包装层公开的合法组合完整转换到该契约。
3. 让 `GetOnFailure` 仅控制失败结果的数据需求。
4. 同步整理 proto 说明、正规化和端到端调用预期。

完成判据应覆盖创建、已有对象更新、删除，以及失败回读开关的组合，而不是只验证底层 CAS 或创建路径。

### F02

**P2：Node 是 Raft 组的创建者和持有者，却不是完整的生命周期所有者。**

#### 问题与代码证据

- `NodeStorage` 持有共享 DB、全部 Raft 组和快照管理器，并负责创建组：
  [node.rs:49–104](../../../server/src/node.rs#L49-L104)。
- `RaftGroup` 暴露底层 `raft()` 与读取视图，组级结束动作仍需调用底层 API：
  [raft.rs:43–58](../../../server/src/raft.rs#L43-L58)。
- `Server::serve` 正常停止处理心跳和 Peer server，没有统一停组步骤：
  [server.rs:131–145](../../../server/src/server.rs#L131-L145)、
  [server.rs:186–204](../../../server/src/server.rs#L186-L204)。
- Region 启动失败后，bootstrap 显式关闭并等待 Peer server：
  [bootstrap/node.rs:43–49](../../../server/src/bootstrap/node.rs#L43-L49)。
- fixture 在 `serve` 返回后另行枚举 Region、取得 raw Raft handle 并逐组 shutdown：
  [cluster.rs:98–113](../../../server/tests/unit/server/cluster.rs#L98-L113)。

#### 职责为何不清晰

资源创建、持有、停止和等待完成分别落在 Node、bootstrap、Server 与调用方。节点级接口没有完整表达“所属组已经结束”，调用方必须知道内部组注册表及 OpenRaft 关闭方法。

PeerExecution 还会启动独立协调任务，见：

- [写协调启动：execution.rs:211–229](../../../server/src/peer/execution.rs#L211-L229)
- [读协调与批次启动：execution.rs:584–618](../../../server/src/peer/execution.rs#L584-L618)

因此，统一结束语义还需要明确这些任务与 Raft 停组的交接关系。

#### 影响与证据边界

目前已经存在多处收尾实现。新增 Region 或调整退出路径，需要调用方同步维护底层停组逻辑。

`[INFERENCE]` 如果继续扩展执行资源而没有统一所有者，启动失败与正常退出流程之间更容易出现遗漏。具体任务泄漏、数据丢失或磁盘损坏未由本次审计证明。

#### 调整建议

由 Node 提供统一异步结束入口，正常退出与启动失败复用同一收尾流程。入口应表达所属资源的结束范围与完成条件，同时明确已接纳执行任务如何收束。

保留 inbound Raft 与业务 ready 的两阶段注册，不以合并注册表替代生命周期治理。

### F03

**P2：原生运行时与 etcd 兼容职责仍绑定在同一个客户端核心中。**

#### 问题与代码证据

`clientv3.Client` 同时包含兼容接口、生命周期、连接、集群绑定、Region/Store 缓存和原生 Scheduler client：

- [client.go:26–49](../../../client/go/client/v3/client.go#L26-L49)

原生拓扑调用中的错误处置依赖兼容层与 etcd 风格错误：

- [GetRegion 错误处理：runtime.go:430–442](../../../client/go/client/v3/runtime.go#L430-L442)
- [GetStore 错误处理：runtime.go:485–497](../../../client/go/client/v3/runtime.go#L485-L497)
- [原生错误决策：compat/errors.go:13–50](../../../client/go/internal/compat/errors.go#L13-L50)

compat 的请求正规化、结果解码、公开错误映射与原生重试/效果分类共同处于同一适配包。

#### 职责为何不清晰

compat 是纯转换包，没有反向导入 clientv3，也没有执行网络循环；这个边界应保留。但原生元数据调用的分类和身份错误处置仍依赖兼容语义，原生运行时尚未成为可独立理解的职责单元。

`[INFERENCE]` 后续修改原生调用策略时，维护者仍需判断哪些规则属于原生执行，哪些属于 etcd 调用面，跨职责修改面会继续扩大。

#### 调整建议

将发现、路由、连接、生命周期和原生错误处置收进内部原生运行时；兼容适配保留 DTO 转换及公开错误映射。现有调用面复用同一运行时即可。

调整目标是移动职责归属，而不是新增公开 SDK、通用调用框架或另一套重试循环。

### F04

**P2：公开类型宣告的能力明显大于当前可执行能力。**

#### 问题与代码证据

- `Client` 匿名嵌入 Cluster、KV、Lease、Watcher、Maintenance：
  [client.go:26–31](../../../client/go/client/v3/client.go#L26-L31)。
- `New` 成功构造时，其中四项被赋为明确不可用实现：
  [client.go:63–78](../../../client/go/client/v3/client.go#L63-L78)。
- 不可用实现的调用直接 panic：
  [interfaces.go:80–132](../../../client/go/client/v3/interfaces.go#L80-L132)。
- KV 的 Compact 同样是不可用入口：
  [kv.go:93–95](../../../client/go/client/v3/kv.go#L93-L95)。
- Kubernetes 包装匿名嵌入整个客户端，继续提升这些方法：
  [kubernetes/client.go:16–19](../../../client/go/client/v3/kubernetes/client.go#L16-L19)。

#### 职责为何不清晰

这里评价的是“可用客户端类型”与“兼容声明集合”没有分开。构造成功、静态接口满足和实际可执行能力不能对应起来。

问题并非要求当前实现 Watch、Lease 或全部成员管理 API，而是这些声明进入了正常运行时核心的能力面。

#### 调整建议

让可用核心类型表达实际执行能力。Kubernetes 包装采用明确组合，暴露其真实需要的五个方法。需要保留的兼容声明集中在明确的适配出口，避免作为正常核心的匿名嵌入能力。

完成判据是调用者能从类型和构造入口判断可用能力，且兼容层的声明范围不会自动扩大应用层能力面。

### F05

**P2：Backend 同时抽象数据布局和 MVCC 算法，产生重复的语义实现。**

#### 问题与代码证据

- Backend 接收 `TxnOption`、`RangeOption`，并返回业务结果分类：
  [backend.rs:33–47](../../../server/src/mvcc/backend.rs#L33-L47)。
- `DualTree::put` 实现 compare、缺失删除、创建、更新、版本增长和墓碑：
  [backend.rs:105–150](../../../server/src/mvcc/backend.rs#L105-L150)。
- `TripleMapBackend::put` 另实现相同状态变换：
  [triple_map.rs:163–203](../../../server/src/mvcc/backend/triple_map.rs#L163-L203)。
- 三个后端分别组织 count-only 和范围访问：
  [prefix.rs:12–26](../../../server/src/mvcc/backend/prefix.rs#L12-L26)、
  [etcd.rs:15–25](../../../server/src/mvcc/backend/etcd.rs#L15-L25)、
  [triple_map.rs:120–160](../../../server/src/mvcc/backend/triple_map.rs#L120-L160)。
- 当前 MVCC 行为测试显式实例化 PrefixBackend：
  [state_machine.rs:63–79](../../../server/tests/unit/mvcc/state_machine.rs#L63-L79)。

#### 职责为何不清晰

后端名称表达布局选择，但替换后端同时替换了一部分事务语义实现。条件匹配和最终范围投影已有共享函数，记录构造与变更分支仍有两套实现归属。

#### 影响与证据边界

修改记录元数据、删除结果或缺失 key 的处理时，需要同步维护多处算法。现有默认后端测试不能被直接当作其他实现已经保持一致的证据。

`[INFERENCE]` 后端之间可能在后续修改中发生语义漂移；本次没有证明当前已经产生不同业务结果。

#### 调整建议

若当前只使用 PrefixBackend，优先将没有调用者的候选实现移出生产模块，减少多态与重复算法的维护负担。

若保留布局比较，则集中共同的条件判定与记录构造，使后端主要承担查找、索引和记录写入，并用相同 MVCC 行为契约约束保留实现。应保持访问与写入路径直接，避免为了分层引入重复查找和新的执行框架。

### F06

**P2：数据面服务直接依赖控制面服务实现 crate，地址值类型的归属过重。**

#### 问题与代码证据

- server 直接依赖整个 scheduler crate：
  [server/Cargo.toml:26](../../../server/Cargo.toml#L26)。
- bootstrap 与控制面客户端引入 `scheduler::CanonicalAddress`：
  [bootstrap.rs:11](../../../server/src/bootstrap.rs#L11)、
  [scheduler.rs:7](../../../server/src/scheduler.rs#L7)。
- CanonicalAddress 实际是 SocketAddrV4 的薄包装：
  [scheduler/config.rs:96–120](../../../scheduler/src/config.rs#L96-L120)。

Cargo 实际依赖图确认 server 对 scheduler 存在正常依赖。

#### 职责为何不清晰

数据面需要地址值和控制面协议，却形成了对控制面服务实现包的源码依赖。一个基础值类型决定了两个服务实现之间的构建关系。

该结论针对模块依赖方向，未据此断言产生了明显二进制体积或性能开销。

#### 调整建议

当前能力可直接使用标准库 SocketAddrV4，在适配边界完成地址解析与字符串转换，解除这条服务实现依赖。仅为一个薄地址包装新增公共基础设施 crate，收益有限。

### F07

**P2：内部 Raft wire 契约由发送端和接收端分别解释。**

#### 问题与代码证据

- 发送端自行实现 bincode 编解码：
  [raft/net.rs:199–213](../../../server/src/raft/net.rs#L199-L213)。
- 接收端重复实现同一格式：
  [server/raft.rs:77–87](../../../server/src/server/raft.rs#L77-L87)。
- 响应结果的类型投影也分别约定，例如 AppendEntries 使用 `Result<…, Fatal<u64>>`：
  [raft/net.rs:235–244](../../../server/src/raft/net.rs#L235-L244)、
  [server/raft.rs:121–127](../../../server/src/server/raft.rs#L121-L127)。
- InstallSnapshot 使用另一种具体错误结果形状，两端分别书写：
  [raft/net.rs:302–310](../../../server/src/raft/net.rs#L302-L310)、
  [server/raft.rs:145–150](../../../server/src/server/raft.rs#L145-L150)。
- proto 只描述 envelope 和不透明 payload：
  [raft.proto:18–45](../../../protos/kubemeta/raft.proto#L18-L45)。

#### 职责为何不清晰

私有 wire 契约实际还包括编码配置、请求类型和响应错误投影。这些信息不在 proto 的结构检查范围内，而是由发送端和接收端分别维护。

`[INFERENCE]` 调整编码配置或错误投影时，两端实现可能发生不同步；现有 roundtrip 与 inbound 场景可以验证具体行为，但无法替代共同的协议实现位置。

#### 调整建议

在 Raft 内部集中共享 wire codec，以及三种 RPC 的请求、响应类型约定。网络适配和 tonic 服务入口各自保留传输与错误映射职责。

保持现行 wire 格式即可，改进目标是集中解释权，不是替换 bincode 或重新设计全部 OpenRaft 消息。

### F08

**P3：实际复制命令仍携带无执行语义字段，并编入孤立命令类型。**

#### 问题与代码证据

- `PutCommand` 包含可序列化的 lease_id：
  [command/kv.rs:41–45](../../../server/src/command/kv.rs#L41-L45)。
- 原生转换始终填零：
  [convert.rs:70–73](../../../server/src/service/kv/convert.rs#L70-L73)。
- MVCC apply 只消费 value，没有应用 lease_id：
  [mvcc/state_machine.rs:35–38](../../../server/src/mvcc/state_machine.rs#L35-L38)。
- command 整体允许 dead code，并编入 lease、maintenance、watch：
  [command.rs:1–7](../../../server/src/command.rs#L1-L7)。
- 孤立词汇包括 LeaseCommand、WatchCommand、MaintenanceCommand 和 CompactCommand：
  [lease.rs](../../../server/src/command/lease.rs)、
  [watch.rs](../../../server/src/command/watch.rs)、
  [maintenance.rs](../../../server/src/command/maintenance.rs)、
  [command/kv.rs:51–54](../../../server/src/command/kv.rs#L51-L54)。

审计中的引用追踪确认 LeaseCommand 没有声明以外的消费引用；其余孤立定义由对应分片的调用追踪核实。

#### 职责为何不清晰

命令模型混合了会进入复制并产生效果的内容，以及只有名称、字段而没有执行语义的内容。阅读命令定义不能直接判断当前可执行模型。

#### 调整建议

移除无效果字段和孤立命令词汇，缩小 dead-code 豁免。将来实现相关功能时，同时建立请求、执行、应用与结果路径。

该建议是清理空语义，不是要求补齐 Watch、Lease 或 Maintenance 功能。

#### 格式影响

日志直接编码包含 RaftCommand 的 Entry，见：

- [TypeConfig：raft.rs:30–39](../../../server/src/raft.rs#L30-L39)
- [日志编码：log_store.rs:158–168](../../../server/src/raft/log_store.rs#L158-L168)

因此，删除序列化字段时应同步明确现有文件的处置方式，不能将其视为纯内存重命名或纯源码整理。

### F09

**P3：快照格式模块没有完全封装格式知识。**

#### 问题与代码证据

- format 模块定义 meta、records、checksum 的编码布局：
  [format.rs:98–110](../../../server/src/raft/snapshot/format.rs#L98-L110)。
- 完整读取也在 format 中：
  [format.rs:113–152](../../../server/src/raft/snapshot/format.rs#L113-L152)。
- 但 `SnapshotStore::recover` 直接调用 bincode，从文件起点读取 SnapshotDataMeta：
  [store.rs:91–105](../../../server/src/raft/snapshot/store.rs#L91-L105)。

#### 职责为何不清晰

目录扫描逻辑还必须知道文件开头的结构和编码配置。格式头部变化需要同时修改 format 和文件管理层，现有拆分尚未完全隔离布局知识。

#### 调整建议

由 format 提供只读头部的入口，store 使用结果完成目录 Region、文件名与元数据匹配。继续保留扫描只读头部的目的，避免为模块整理增加完整 records 读取。

### F10

**P3：控制面适配在正常数据路径上隔离协议，在公开错误路径上又暴露协议。**

#### 问题与代码证据

- 正常输入输出已有本地 DTO：
  [scheduler.rs:23–99](../../../server/src/scheduler.rs#L23-L99)。
- 公共 Error 的 Business 分支直接携带 `Box<native::Error>`：
  [scheduler.rs:124–135](../../../server/src/scheduler.rs#L124-L135)。
- 错误作为 SchedulerError 导出，并进入 BootstrapError：
  [lib.rs:15](../../../server/src/lib.rs#L15)、
  [bootstrap.rs:476–481](../../../server/src/bootstrap.rs#L476-L481)。
- 当前 bootstrap 实际依赖本地辅助方法识别 AlreadyBootstrapped、RegionNotFound 和必要 region ID：
  [scheduler.rs:154–180](../../../server/src/scheduler.rs#L154-L180)。

#### 职责为何不清晰

调用方既能消费本地错误语义，也能直接匹配生成协议 oneof。协议错误编码因此进入公共库类型面，正常 DTO 路径的隔离没有延续到错误出口。

该问题属于公共依赖面的局部维护负担；保留底层 source 本身不是缺陷。

#### 调整建议

将当前实际消费的控制面业务失败转换成本地错误种类并携带必要字段。原始协议错误如需诊断，可私有保存，通过受控诊断出口保留信息。无需为全部协议消息复制一套领域模型。

## 5. 应保留的合理边界

### 5.1 协议转换集中在 service

原生请求到领域命令的转换位于 service/convert，响应编码位于 service/kv。PeerExecution 与 MVCC 消费领域命令，不直接消费 protobuf 请求。

这一边界使信封、oneof 和 native 错误编码的调整集中在协议适配处。为了减少转换代码而将 proto 向下传递，会削弱目前已经成立的隔离。

### 5.2 校验按知识分层

- service 知道 wire 形状、header/context 和集群身份。
- Router 知道 Region 注册表和描述 epoch。
- Peer 知道本组身份与请求范围。

见 [service.rs:15–45](../../../server/src/service.rs#L15-L45)、
[router.rs:78–99](../../../server/src/node/router.rs#L78-L99)、
[peer.rs:225–250](../../../server/src/peer.rs#L225-L250)。

这些检查处理不同边界知识，不能仅因一次请求经过多层检查就判断为重复校验。

### 5.3 PeerExecution 与 MVCC 是不同职责

PeerExecution 持有 admission、TSO 和读写协调器；MVCC 负责确定性数据状态变化。前者处理请求与复制运行时，后者处理数据语义。

Range、Txn 及 Advance 的消费端均已追踪到明确分派。现有证据支持保留这一分工，而不是增加另一个平行的业务执行器。

### 5.4 节点共享 DB 与组级命名空间分离清楚

SharedStorage 只持有共享 DB，RaftLogStore 绑定 region_id，日志 key 与 meta key 编码集中在 log_store：

- [SharedStorage 与 RaftLogStore：log_store.rs:34–44](../../../server/src/raft/log_store.rs#L34-L44)
- [命名空间构造：log_store.rs:46–69](../../../server/src/raft/log_store.rs#L46-L69)

这一结构直接表达了物理共享与逻辑隔离。业务层无需接触 CF、batch 或日志 key 编码。

### 5.5 Raft apply 编排与 MVCC 业务快照分开

Raft 状态机处理日志类别、水位、term 和应用点，再委托 MVCC 应用事务：

- [state_machine.rs:164–203](../../../server/src/raft/state_machine.rs#L164-L203)
- [mvcc/state_machine.rs:28–48](../../../server/src/mvcc/state_machine.rs#L28-L48)

MVCC 快照仅包含业务 records，没有持有 membership、网络或文件句柄：

- [MvccSnapshot：mvcc/state_machine.rs:15–17](../../../server/src/mvcc/state_machine.rs#L15-L17)

Raft 适配层知道业务命令和快照是当前实际集成职责，不需要为了通用化再抽象一层。

### 5.6 发布视图提供同源读取边界

AppliedView 将 MVCC 视图、watermark 和 last_applied 组合起来，publish 一次发布完整组合：

- [AppliedView：state_machine.rs:23–37](../../../server/src/raft/state_machine.rs#L23-L37)
- [publish：state_machine.rs:103–109](../../../server/src/raft/state_machine.rs#L103-L109)

RaftGroup 配对持有 Raft 与 ViewReader。重构时应保持同源视图，而不是将这些状态拆成独立可变字段。

### 5.7 快照文件、格式、发布与 builder 的主拆分有效

format、file、store、builder 各有明确职责，MVCC 不知道快照路径或临时文件所有权。F09 只需局部收口头部读取，不应扩大为重新建立快照框架。

### 5.8 inbound Raft 与业务 ready 的双阶段注册合理

- create_peer 在创建组后登记 inbound Raft 实例。
- Peer 启动完成后，add_peer 才向业务 Router 登记。

见 [node.rs:76–114](../../../server/src/node.rs#L76-L114)、
[bootstrap/region.rs:23–44](../../../server/src/bootstrap/region.rs#L23-L44)。

成组阶段需要内部消息可达，业务派发则需要更晚的可服务阶段。双表体现真实阶段差异，不应作为重复状态直接删除。

### 5.9 composition root 与运行期心跳定位成立

bootstrap 完成绑定、发现、分配、注册、取得拓扑与资源装配，没有执行 KV 事务。Server 的心跳循环协调 leader-only 上报、流重建和监听门禁，没有另建选举或 membership 事实源。

将这些函数拆到更多文件可以改善导航，但不会自动改变职责边界。当前更值得处理的是统一节点结束语义。

### 5.10 启动预算、TSO 期限与心跳时间已经分开

TsoClient 从启动客户端取得 channel、集群身份和 RPC 策略，不继承其一次性启动预算；allocate/peek 接受调用方期限：

- [tso.rs:55–108](../../../server/src/scheduler/tso.rs#L55-L108)

因此，不能仅从 Scheduler Client 持有启动预算推断长期 TSO 会随其过期失效。

## 6. 职责收敛方向与处理顺序

### 6.1 建议的唯一归属

|事实、能力或资源|建议归属|边界目标|
|---|---|---|
|CAS 可执行集合|明确的原生调用契约|包装、兼容转换、协议说明与服务端使用同一支持集合|
|发现、路由、连接和客户端生命周期|内部原生运行时|与 etcd 外观及公开错误映射分开|
|兼容 DTO 与公开错误映射|compat 适配|保持纯转换，复用现有运行时|
|Kubernetes 应用操作|Kubernetes 包装|公开选项与下层调用能力完整对接|
|节点所属组与执行资源的结束|Node 生命周期入口|正常退出与失败收尾共用一条完成路径|
|记录变更和 CAS 共同算法|单一 MVCC 语义实现位置|后端布局替换不会切换另一套语义算法|
|内部 Raft payload 约定|Raft 内部 wire 实现位置|发送端、接收端共享格式和结果类型约定|
|快照头部与完整 payload 格式|snapshot/format|目录管理消费解码结果，不解释布局|
|控制面业务错误语义|Scheduler adapter 本地错误|公开调用者消费必要语义与字段|

### 6.2 处理批次与完成判据

|批次|关联发现|主要目标|完成判据|
|---|---|---|---|
|第一批：修复跨层闭环|F01、F02|统一可执行集合与节点结束语义|公开 CAS 参数组合能贯通；调用方通过顶层入口结束节点，无需枚举 raw Raft handle|
|第二批：整理核心依赖与能力面|F03、F04、F06|分离运行时和兼容外观，解除服务实现依赖|原生运行策略有独立归属；应用类型表达实际能力；server 不因地址值依赖 scheduler 实现 crate|
|第三批：集中算法与格式知识|F05、F07、F09|减少多处维护的语义和格式|后端共同算法、私有 wire 约定与快照头部各有唯一实现位置|
|第四批：清理模型与公开出口|F08、F10|移除空语义，收敛公开类型依赖|复制命令字段有真实执行消费者；公开控制面错误以本地语义表达|

批次表达建议顺序。实现时可根据真实依赖调整并行切片，避免仅为目录整齐引入额外框架。

### 6.3 重构验收应关注的行为

- 包装层公开的每类操作，都有明确的请求转换、执行和结果消费端。
- 选项影响与接口含义一致，例如失败回读选项只决定失败数据需求。
- 创建资源的所有者能够表达并完成其结束过程。
- 同一业务算法和私有协议格式由一个实现位置维护。
- 类型声明表达当前能力，空语义字段和孤立类型得到清理。
- 现有同源发布视图、协议适配隔离和双阶段注册保持清楚。

## 7. 本次实际验证

### 7.1 验证环境与隔离方式

本次使用真实 Scheduler 与 server 二进制，在 devstart 创建的独立临时目录中启动三副本。配置、DB 与快照文件均位于该临时工作区，使用独立本地端口区间。

首次选择的 32379 起始端口被其他进程占用，启动工具报告 Address already in use 并清理临时目录。随后选择空闲端口区间完成验证，未处理或终止原占用进程。

### 7.2 已执行命令

在仓库根目录执行：

```bash
cargo metadata --offline --no-deps --format-version 1
cargo tree --offline -p server --edges normal --depth 1
cargo build --offline -p scheduler -p server
```

在 `client/go/` 执行：

```bash
go list ./...
go list -f '{{.ImportPath}}: {{join .Imports " "}}' ./client/... ./internal/... ./cmd/...
go list -f '{{.ImportPath}} {{len .GoFiles}}' ./...
go run ./cmd/devstart -replicas 3 -base-port 36217
```

构建完成，输出包含 dead-code 警告。实际包结构包含 8 个 Go 包，原生绑定与兼容绑定在不同包中。

### 7.3 三副本主路径观察

启动工具输出了以下关键证据：

```text
replicas=3
region_id=4 leader_peer_id=5 leader_store_id=1
range_cas_revision=2
```

对应路径为 Scheduler 发现、Region 路由、真实 CAS 写入和 Range 回读。三个 client listener 均达到就绪条件。

### 7.4 Kubernetes 包装探查

一次性 Go 探查程序通过公开 Kubernetes 包装调用真实集群，输出：

```text
create_without_failure_read: succeeded=true revision=3 code=OK error=<nil>
update_without_failure_read: succeeded=false code=InvalidArgument error=rpc error: code = InvalidArgument desc = compat: put without a failure branch requires mod revision 0
update_with_failure_read: succeeded=true revision=4 code=OK error=<nil>
delete_without_failure_read: succeeded=false code=InvalidArgument error=rpc error: code = InvalidArgument desc = compat: delete requires a failure read of the current value
delete_with_failure_read: succeeded=true revision=5 code=OK error=<nil>
```

该结果证明 F01 的拒绝与 GetOnFailure 组合相关，而不是集群缺少更新、删除能力。

### 7.5 原生 CAS 探查

另一份一次性程序从 Scheduler 查询 Region 与 leader Store，再直接调用原生 CompareAndMutate，全部使用 `Failure=Nothing`：

```text
native_create_without_failure_read: business_error=<nil> result=*kubemeta.CasResult_AppliedPut revision=6
native_update_without_failure_read: business_error=<nil> result=*kubemeta.CasResult_AppliedPut revision=7
native_delete_without_failure_read: business_error=<nil> result=*kubemeta.CasResult_AppliedDelete revision=8
```

探查使用真实进程和真实 RPC，未使用 stub 或 mock。

### 7.6 结束与清理证据

停止隔离集群后，启动工具输出：

```text
received interrupt; stopping children
removed work directory /tmp/kubemeta-devstart-481324011
```

随后检查相关 client、Scheduler 和 peer 端口，监听结果为空；临时目录路径检查返回不存在。两份一次性 Go 探查程序均已删除。

### 7.7 验证边界

本次执行覆盖实际依赖、主启动路径、CAS 与 Range 基本闭环，以及 F01 的跨层差异。其余架构发现依据源码、调用关系和测试组织审查。

测试套件、故障注入、压力测试、性能比较、崩溃恢复和持久化保证属于其他验证维度，本次未执行。测试文件中的场景描述代表源码覆盖意图，不代表本次运行通过。

## 8. 全量覆盖清单

### 8.1 客户端手写实现：20 个 Go 文件

`client/go/client/v3/`：

- `client.go`
- `compact_op.go`
- `compare.go`
- `config.go`
- `config_check.go`
- `ctx.go`
- `interfaces.go`
- `kv.go`
- `op.go`
- `runtime.go`
- `txn.go`
- `types.go`
- `watch.go`

`client/go/client/v3/kubernetes/`：

- `client.go`
- `interface.go`

`client/go/internal/compat/`：

- `errors.go`
- `normalize.go`
- `results.go`

其他：

- `client/go/api/v3/v3rpc/rpctypes/error.go`
- `client/go/cmd/devstart/main.go`

另检查 `generate.sh`、`go.mod` 与生成包边界。

### 8.2 客户端测试：12 个 Go 文件

`client/go/client/v3/`：

- `client_test.go`
- `ctx_test.go`
- `kv_test.go`
- `not_leader_live_test.go`
- `op_test.go`
- `runtime_test.go`
- `txn_test.go`
- `watch_test.go`

`client/go/internal/compat/`：

- `errors_test.go`
- `normalize_test.go`
- `results_test.go`

其他：

- `client/go/api/v3/v3rpc/rpctypes/error_test.go`

审查重点包括生命周期、正规化、错误决策、结果解码、重试边界、路由缓存及 live 场景的依赖方式。Kubernetes 包装目录没有对应独立测试文件；F01 通过本次真实调用核实。

### 8.3 服务端实现：41 个 Rust 文件

`server/src/` 根模块：

- `lib.rs`
- `bootstrap.rs`
- `command.rs`
- `config.rs`
- `mvcc.rs`
- `node.rs`
- `peer.rs`
- `raft.rs`
- `scheduler.rs`
- `server.rs`
- `service.rs`

入口与装配：

- `bin/server.rs`
- `bootstrap/node.rs`
- `bootstrap/region.rs`

命令与结果：

- `command/kv.rs`
- `command/lease.rs`
- `command/maintenance.rs`
- `command/result.rs`
- `command/watch.rs`

MVCC 与后端：

- `mvcc/backend.rs`
- `mvcc/key_index.rs`
- `mvcc/revision_value.rs`
- `mvcc/state_machine.rs`
- `mvcc/backend/etcd.rs`
- `mvcc/backend/prefix.rs`
- `mvcc/backend/triple_map.rs`

节点与执行：

- `node/global_ctx.rs`
- `node/router.rs`
- `peer/execution.rs`

Raft 与快照：

- `raft/log_store.rs`
- `raft/net.rs`
- `raft/snapshot.rs`
- `raft/state_machine.rs`
- `raft/snapshot/builder.rs`
- `raft/snapshot/file.rs`
- `raft/snapshot/format.rs`
- `raft/snapshot/store.rs`

控制面、内部服务与转换：

- `scheduler/tso.rs`
- `server/raft.rs`
- `service/kv.rs`
- `service/kv/convert.rs`

另检查 `server/Cargo.toml` 与 `server/config/config.toml`。

### 8.4 服务端测试组织

各分片检查了与实现对应的测试与支撑代码：

- 配置、bootstrap、node、router、global context。
- Scheduler 客户端、TSO 使用边界及真实 Scheduler fixture。
- service 信封、转换、KV 与错误编码。
- Peer 门禁、读写协调及对应调用路径。
- MVCC 状态变换、历史读取、COW 视图和快照恢复。
- Raft 状态机、日志/网络边界及快照相关场景。
- 多 Store 成组、内部 RPC、快照复制及资源结束 fixture。
- `server/tests/server.rs` 中的公开启动、请求拒绝、CAS、历史读取、分页与并发场景组织。

`unit/` 目录中存在真实 Scheduler、Raft 和网络场景。目录名不能直接代表依赖级别，但不同层的场景验证不同边界，不能仅因业务操作相似就视为重复测试。

### 8.5 跨边界核实文件

- `protos/kubemeta/{meta,error,kv,scheduler,raft}.proto`
- `crates/kubemeta-proto/{build.rs,src/lib.rs}`
- `scheduler/{Cargo.toml,src/lib.rs,src/config.rs}` 中与 server 依赖相关的出口
- 工作区 `Cargo.toml` 与 Cargo 实际解析出的依赖、target 信息

这些读取用于核实 client/server 的接口与依赖边界。

## 9. 文档链接与索引检查

本次保存检查对象为本报告，检查维度包括：

1. 相对源码链接的目标文件存在性。
2. 目录链接与文档实际章节的对应关系。
3. F01–F10 发现编号的唯一性与连续性。
4. 发现优先级分布与报告统计的一致性。
5. 覆盖清单与本次审计记录的对应关系。

报告按独立主题存放于 `.agents/docs/design/`。现有 Stage 索引保持原状，本次没有修改已封版文档或建立新的 Stage。

路径检查负责文件定位，源码行号、代码符号与语义结论采用本次审计的阅读和运行证据。

### 9.1 本次执行结果

**检查日期**：2026-10-20

检查脚本提取 Markdown 链接与标题，核对相对文件路径、目录目标、发现编号、优先级分布和覆盖清单条目。

|检查项|本次检查数量或结果|结论|
|---|---|---|
|相对源码链接|73 项，涉及 43 个不同目标文件|全部目标文件存在|
|目录链接|9 项|全部对应实际章节|
|发现编号|F01–F10|连续且唯一|
|发现优先级|P1 1 项、P2 6 项、P3 3 项|与报告统计一致|
|覆盖清单|手写 Go 20 项、Go 测试 12 项、Rust 源文件 41 项|与审计记录一致|
|失效路径与目录目标|0 项|检查通过|
