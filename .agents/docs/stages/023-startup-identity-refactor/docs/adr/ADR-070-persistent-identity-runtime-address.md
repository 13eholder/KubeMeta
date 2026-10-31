# ADR-070：复用领域元数据与 SharedStorage，分离持久身份和运行地址

## 状态

已接受，R4（2026-10-31）；按尚未运行的当前单模型系统重新审视，两条 reviewer 明确 AGREE R4，R-03/R-04 关闭。实现及本轮行为验收完成，两条 reviewer 对最新代码明确 AGREE 实施 R4。

## 日期

2026-10-31

## 上下文

用户裁定：Store/Region 使用既有 meta 类型，本地元数据存储复用 SharedStorage；已有 Region/Raft 数据缺必要身份即 fail-fast；元数据先同步落盘，再启动对应 Raft；地址属于运行态；启动与服务分阶段可见，正常过渡错误由客户端重试。

系统尚未部署，没有需要兼容或主动拒绝的历史数据和历史请求。设计对象只有首次运行及当前实现自己的重启。不能由“无需兼容”推导出一套历史格式检测、拒绝或切换流程。

权威规则见[系统不变量](../../../../architecture/invariants.md)，必要接口与验收见[Spec](../../spec/startup-identity.md)。已有 OpenRaft 事实见[领域正本](../../../../domain/openraft.md)。

## 决定

### D1：只保留一套领域描述

StoreMeta 是 cluster/store 身份与 `BTreeMap<u64, Region>` 的聚合、校验容器；Region/Peer 复用 command/meta 既有类型，本地 peer 由 store_id 在 Region.peers 中唯一导出。BootstrapInput 组合已有 Region。

删除 AllocatedIdentity、BoundIdentity、IdentityPeer、StoreIdentity、RegionMeta、DiscoveredRegion 等重复描述。Store 仍用于当前地址注册和发现；持久身份只保存 cluster_id/store_id，不把含地址的 Store 整值落盘，也不为了该约束强制改动 Store 的 serde 派生。

### D2：在既有 SharedStorage 就地补齐元数据能力

SharedStorage 保持现有 DB owner 与模块根出口，在 `raft/log_store.rs` 就地增加本地身份、Region 的读写与一次扫描能力，不预先拆新文件或新建存储框架。

复用现有 meta/log CF、bincode 与同步 WriteBatch。本地值直接编码身份元组或已有 Region，不额外添加为历史识别或未来演进准备的版本字节。Scheduler Store 沿用现行 `0x04 + store_id` 键与已有编码 helper，持久值缩为 ID，不新增替代前缀。

资源打开时一次取得当前身份、Region、Raft Region ID 及必要快照 inventory。当前数据缺必要身份/描述即 fail-fast；真实 I/O、解码与既有 CRC 错误保留来源，不能当作空库。身份同步提交后登记，完整 Region 同步提交后建组；取消等待真实阻塞工作完成，不回滚已完成提交。

### D3：Raft 成员只保存身份

NodeId 仍为 peer_id，Node 使用已有 command::Peer，补足固定库要求的 Default；实际成员提供完整身份 map。保留 key/target、本地 peer/store 及发布门禁。

地址不进入 membership；连接使用本次运行发现的地址，地址变化不推进 epoch 或成员日志。快照仅承接 Node 成员值的类型联动，既有文件封装、records、CRC、构建、传输和安装流程保持，泛型自动适配处不主动改写。

### D4：Scheduler 硬身份与运行登记分开

持久化 Store ID claim、Region/Bootstrap、allocator、TSO；StoreRecord 只作为运行发现值。重开恢复 claims 与拓扑，地址登记和 address_owner 为空；已 claim 但尚未登记是正常状态。

首次 PutStore 先持久化 ID，再发布地址；重登/改址只更新运行态，冲突拒绝不部分修改现有映射。GetStore 无登记返回 StoreNotFound，GetAllStores 只返回当前登记。RegionHeartbeat 按持久身份验证，不依赖地址已重登；TSO 不增加登记门禁。

这些行为服务当前启动和重启，不表示历史兼容或存活 TTL。

### D5：地址解析沿用现有通信边界

GetStore 已足够表达地址查询；通过 command 中立请求—响应端口交给现有 Client driver，raft/node 不依赖具体 Scheduler Client。

现有 NetworkFactory 持有端口和最小共享缓存，其产生的 Network 复用成功连接；Node.start 只透传端口，不新建节点级 PeerConnections 管理层，不强制 single-flight 或为未来多组共连接增加协调器。new_client 只构造句柄，实际 RPC 按需解析；排队、查询与发送共用原绝对期限，不增加 Network 内部 RPC 重放。

缓存存在时必须正确失效：当前数据面不可达及外层 TTL 取消都条件失效本次实例，取消收尾不依赖正常返回；有效 RemoteError 保留连接，迟到失败不能清除新实例。这里的“迟到”属于同次运行并发安全，不是历史请求识别。

### D6：当前消费者完整切换，删除历史分支

Client 在 Pending 可登记与处理地址查询，Active 在 StoreNotFound 后按原预算重登记。Go 当前地址缓存按实例失效，发现暂不可用可有界重试；已发送未知写仍不自动重放。

删除独立身份文件实现，不添加文件残留探测；删除 Scheduler 的 BOOTSTRAP_LEGACY_KEY、旧 Bootstrap 分类/拒绝及其历史输入专用测试。只按当前模型编解码，当前真实损坏与请求安全门禁继续有效。

全部调用方随模型一起改，不留同义别名或适配器。复用现有 proto、Server 入口及 Kubernetes/etcd 业务语义，是因为它们满足当前需求，不是为了维护部署兼容性。

## 取舍

不增加历史格式/请求探测、迁移或专用拒绝测试；不新增快照格式、连接管理框架、存储抽象层、地址 TTL、认证或 fencing。当前身份不变量、同步落盘、同版本重启、取消安全和未知写确定性是必要正确性，不因缩减范围删除。

本轮替代[ADR-064](../../../017-server-scheduler-boundaries/docs/adr/ADR-064-store-identity-and-address-recovery.md) 的独立身份文件和原地址恢复决定，不修改已封版记录。已有历史文档作为工程记录保存，不成为当前实现的兼容要求。

## 后果

首次运行直接使用当前模型；同一 Store 重启复用持久身份和本次地址。实现无需判别先前模型或先前请求。当前地址尚未登记、连接尚不可达等过渡错误正常返回；真正损坏、缺必要身份及执行安全错误保留各自处理边界。

实际结果：独立身份存储已删除，当前直接消费方完成切换；真实单Store/三Store在保留目录和身份的条件下完成换址恢复，同一公开Go Client继续读写。当前损坏、缺身份、同步提交先序与未知写边界保持，[实施证据](../../verify/design-review.md#本轮实现与验证)已归档。
