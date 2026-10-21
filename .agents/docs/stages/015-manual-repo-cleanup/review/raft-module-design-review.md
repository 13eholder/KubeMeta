# Raft 模块设计问题汇报

**Raft 模块的主分层是成立的，主要问题是生命周期和格式知识没有完全封装。** 我重新核对了现行代码，归纳为 **3 项直接设计问题，以及 1 项关联的命令模型问题**。

## 1. P2：创建、持有 Raft 组，却没有统一负责关闭

这是最应该先处理的一项。

### 当前结构

- `NodeStorage` 创建并持有所有 `RaftGroup`：
  [node.rs:49–104](../../../server/src/node.rs#L49-L104)。
- `RaftGroup` 只提供底层 `raft()` 和发布视图，没有组级关闭入口：
  [raft.rs:43–58](../../../server/src/raft.rs#L43-L58)。
- `Server::serve` 停止心跳、客户端服务和 Peer listener，但没有统一停止全部 Raft 组：
  [server.rs:186–204](../../../server/src/server.rs#L186-L204)。
- 测试调用方需要在 `serve` 返回后，再自行枚举 Region，调用底层 `raft().shutdown()`：
  [cluster.rs:98–113](../../../server/tests/unit/server/cluster.rs#L98-L113)。
- bootstrap 失败收尾同样只显式处理 Peer server：
  [bootstrap/node.rs:43–49](../../../server/src/bootstrap/node.rs#L43-L49)。

### 设计问题

**资源所有权与生命周期责任没有对应起来。**

调用者必须知道节点内部有多少组、从哪里取得组、如何调用 OpenRaft，才能完成节点关闭。顶层接口没有表达“这个节点所属的执行资源已经结束”。

这里确认的是关闭职责缺位，不能直接据此断言已经发生任务泄漏。

### 建议

- `RaftGroup` 提供明确的组级关闭能力。
- `NodeStorage` 负责统一结束所属组，并等待完成。
- 正常退出、启动失败和测试收尾复用节点级入口。
- Peer 执行队列的停止、已接纳任务的收束与停组顺序一起明确。

**不需要把所有 OpenRaft 方法都包装一遍，但生命周期必须由所有者负责。**

## 2. P2：内部 RPC 的真正协议，由发送端和接收端各维护一份

### 当前结构

发送端在 [raft/net.rs:199–213](../../../server/src/raft/net.rs#L199-L213) 实现 bincode 编解码。

接收端在 [server/raft.rs:77–87](../../../server/src/server/raft.rs#L77-L87) 又实现同样的编解码。

更重要的是，两端还各自维护响应类型约定：

- Vote、AppendEntries 使用 `Result<Response, Fatal<u64>>`。
- InstallSnapshot 使用 `Result<Response, RaftError<…, InstallSnapshotError>>`。

例如：

- [发送端 AppendEntries 解码](../../../server/src/raft/net.rs#L235-L244)
- [接收端 AppendEntries 编码](../../../server/src/server/raft.rs#L121-L127)

### 设计问题

真正的私有协议包含：

1. payload 使用什么编码；
2. 使用什么编码配置；
3. 每种 RPC 对应什么请求、响应类型；
4. OpenRaft 错误怎样投影进响应。

现在这些知识分散在网络适配和服务入口中。**不是简单重复了几个工具函数，而是同一份 wire 契约有两个解释位置。**

`[INFERENCE]` 后续修改错误投影或编码方式时，两端可能不同步。

### 建议

在 Raft 内集中私有 wire 定义：

- 共享 codec；
- 共享三种 RPC 的请求、响应类型约定；
- 发送端负责连接、期限和传输错误；
- 接收端负责 envelope 路由和 tonic 状态映射。

**可以继续使用 bincode 和 OpenRaft 类型。当前首先需要解决的是唯一归属，不是更换协议或新增一套 DTO。**

## 3. P3：快照格式模块没有完全封装文件布局

### 当前结构

快照已拆成：

- `format`：编码、解码和校验；
- `file`：文件句柄及临时文件所有权；
- `store`：目录扫描、快照集合和发布；
- `builder`：OpenRaft builder 适配。

这个拆分总体合理。

但 `SnapshotStore::recover` 直接使用 bincode，从文件开头读取 `SnapshotDataMeta`：
[store.rs:91–105](../../../server/src/raft/snapshot/store.rs#L91-L105)。

而文件布局由 `format` 定义：先 meta，再 records，最后 checksum：
[format.rs:98–110](../../../server/src/raft/snapshot/format.rs#L98-L110)。

### 设计问题

**目录管理模块也必须知道头部的布局和编码配置。**

修改文件头时，不能只修改 `format`，还必须同步修改 `store`，说明格式封装没有完成。

### 建议

由 `format` 提供只读头部的接口；`store` 只负责：

- 扫描文件；
- 解析文件名；
- 核对目录、文件名与解码元数据；
- 管理快照集合。

保留只读头部的扫描方式，不必为了分层读取完整 records。这是局部收口，不需要重写快照模块。

## 4. 关联问题：复制命令带有无执行语义的字段

这个问题的归属在 `command`，但会进入 Raft 日志。

### 当前结构

- `PutCommand` 包含可序列化的 `lease_id`：
  [command/kv.rs:41–45](../../../server/src/command/kv.rs#L41-L45)。
- 请求转换固定填零：
  [convert.rs:70–73](../../../server/src/service/kv/convert.rs#L70-L73)。
- MVCC 应用时不消费该字段：
  [mvcc/state_machine.rs:35–38](../../../server/src/mvcc/state_machine.rs#L35-L38)。
- 日志存储直接编码包含业务命令的 Entry：
  [log_store.rs:158–168](../../../server/src/raft/log_store.rs#L158-L168)。

### 设计问题

复制命令应当准确表达确定性状态变更。现在日志载荷包含一个没有应用效果的字段，**持久化模型比实际执行模型更宽**。

建议删除这类空语义内容，而不是为了字段存在就补实现 Lease。由于字段参与序列化，清理时需要明确现有日志文件的处置方式。

## 哪些设计应当保留

这部分同样重要，避免重构过头。

### Raft 状态机知道 MVCC，并不是职责混乱

当前 Raft 状态机负责应用点、membership、水位和应用结果组装；具体数据变更交给 MVCC：
[state_machine.rs:164–203](../../../server/src/raft/state_machine.rs#L164-L203)。

这是业务存储的 OpenRaft 适配层，不必强行改造成通用共识框架。

### 同源发布视图是清楚的读取边界

`AppliedView` 把 MVCC 视图、水位和最后应用点一起发布：
[state_machine.rs:23–37](../../../server/src/raft/state_machine.rs#L23-L37)、[103–109](../../../server/src/raft/state_machine.rs#L103-L109)。

这些状态应继续保持同源，不要拆成独立可变 getter。

### Raft 入站注册与业务 ready 注册应继续分开

组开始运行时就需要接收 Raft 消息；业务请求要等组启动完成后才能派发。这是两个真实阶段，双注册表本身不是重复设计。

## 处理顺序

**先补齐组与节点的关闭责任，再集中 wire 契约，最后收口快照格式和复制命令字段。**

目前有证据支持的问题主要在这些边界上，没有必要为了“更纯粹”重新抽象整个 Raft 模块。以上是源码结构核对结论，复制与崩溃恢复正确性需要另行专项验证。
