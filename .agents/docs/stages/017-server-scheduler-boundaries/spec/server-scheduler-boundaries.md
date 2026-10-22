# Spec：Server/Scheduler 边界与恢复闭环

**修订号**：R2
**状态**：已批准；R1经原设计门禁通过，R2按用户明确裁定细化OpenRaft构造失败库边界，接口/原AC保持。实施、真实验证及三包独立审查已完成，用户于2026-10-23授权封版。
**日期**：2026-10-22

## 目标与权威

用户要求命令转换统一在 command，scheduler::Client 完整封装控制面通信，底层 Node 不认识 Scheduler、只投递心跳 channel。本规范把[问题报告](../../../design/server-scheduler-boundary-review-plan.md)的 P-01～12 投影为可执行接口与验收要求；[ADR-062](../docs/adr/ADR-062-command-codec-and-domain-ownership.md)、[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)、[ADR-064](../docs/adr/ADR-064-store-identity-and-address-recovery.md)分别拥有决定理由，本规范拥有目标行为与接口。系统不变量仍由[正本](../../../architecture/invariants.md)裁定。

构造失败的库内任务边界由已接受的[ADR-065](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)补充裁定；不改变ADR-063中项目拥有资源的停止义务。

保留 Rust 2024、OpenRaft 0.9.25、Tokio 1.53.1（锁文件解析）、tonic/prost 0.14、bincode 2、现有 RocksDB 共享机制。Go module 为 client/go，Go 1.25。N Store 单 Region，默认/验收 N=3，N=1保留。协议范围、范围/epoch、读写确定性、TSO、AppliedView、持久日志/快照合同不扩展。

文档治理的两道门禁已完成，用户现已授权实施直到完成；任务依赖与各AC按实际证据验收。下游Contract消费当前已批准规范，不得自行补定语义；用户已免除重复hash检查。

## S1：领域与转换唯一归属

command 定义 ExecutionError/OutcomeUnknownCause、控制面/心跳/revision 领域模型与纯 codec；纯类型不带 wire 字段，codec 可依赖 kubemeta-proto。service 取得真实上下文值，执行 command decode→Node→command encode，不再构造业务响应字段。Client 调 command 编码/解码并拥有网络策略；command 不返回 scheduler::Error。

以下检查保持顺序：header存在/CID匹配→context/epoch存在→请求体wire→Router Region/ready/epoch→Peer完整范围→admission。服务端不重复客户端独占业务形状矩阵。ExecutionError 的内容与现有 PeerError 中立变体对应；OpenRaft 原生错误在 Peer 归约；生命周期错误不搬入 command。MVCC 不因 command codec 引入 proto/tonic 运行依赖。

UnrepresentableRange 独立编码于 Error.kind 编号16、空消息；Go ClassifyError：读 EffectReadOnly/RetryNone；写不相容为 EffectUnknown/RetryNone；MapError为codes.InvalidArgument，不新增 sentinel。未知类别继续保守。错误响应无 execution/result，业务拒绝gRPC OK；CAS四结果、absence、Range count/more、同源revision/raft_term不变。

## S2：Client 能力与调用期限

Client只依赖command/config（仅通信配置只读值）与proto/tonic，不持Node/Peer/Router/Raft/DB。发现完成后cluster不可变；所有unary显式接收绝对deadline，每次尝试min(deadline, now+rpc_deadline)，退避计入原期限。Bootstrap单次调用所有重试复用同一完整请求，TSO废号合法。没有Client创建时的长期budget。

Client内部Store、Region心跳和TSO独立驱动；一条Region流或TSO流最多一个在途exchange。所有流、连接、网络失败计数、重连、ACK、退避归Client，不输出RegionHeartbeatStream。assemble不spawn；Server在Node.start成功后调用Client::run并监督其结果。

## S3：心跳发布与ACK

Node持watch Sender<Arc<HeartbeatState>>，初始Pending；全部描述Peer register后Active，Active是完整Store+全部已登记Region状态，不是增量。Peer从metrics/AppliedView/RegionMeta直接构造command模型；Node本地观察周期=min(既有1秒角色tick、Store报告周期、Region报告周期)，装配传Duration，不读endpoint/ACK/retry策略。本地健康检查同循环但不等待网络；不宣称新检测SLA。Node发布follower与unknown角色，首次立即发布，watch借用不跨await。

代际只随角色/term/成员身份改变推进，F/index/progress更新不推进。Client处理当前watch值再等changed；建流、ACK、退避、报告周期中都消费新值。身份改变取消旧exchange并丢流，不计网络失败；普通更新只替换后续输入，不重建deadline，不饿死已就绪ACK/定时器。

ACK以region_id/local_peer_id/observation_generation/stream_generation关联在途请求；codec校验cluster/region。readiness携带已消费观察身份集合；Server在Node.start完成后，核对readiness与最新Active身份集合一致才listen。只有Client确认的当前leader ACK或Active follower可满足，Pending/发送成功/旧身份不得开门。核对不读取Raft，不存在不带身份的oneshot true。核对与listen之间无await；不宣称该同步段与Raft选举原子。保留一次性开门，不引入换届反复关监听。

既有默认通信边界保持：Store/Region配置报告周期，ACK 5秒、失败退避1秒、连续失败5次终止；不增加用户配置。channel意外关闭必须类型化终结，不永久发送最后旧快照。Client错误经Server统一停止，不用panic表达真实通信故障。

## S4：revision端口与批次取消

独立有界mpsc+oneshot，容量为本地全部已描述Region admission_permits受检求和；不与心跳共FIFO/串行等待。PeerExecution是长期sender owner；Node只在start/assemble_peer调用帧透传，无长期revision字段。队列入队、排队、RPC、退避、reply等待同原deadline；过期/取消未发送者不发RPC。在途观察reply.closed、deadline与stop，取消未完成exchange丢整条流，迟到响应不复用。不能回退本地号、旧peek或重放未知业务写。

写调用正常完成不广播取消，无关批次取消不影响当前取号；仅实际批次成员变化触发取号取消/剔除。最后成员离开终止等待。保留permit、min/max deadline、RevisionReject首次外最多3次替换与close重入门禁。

## S5：监督与统一停止

Server入口即观察shutdown，各可等待启动步骤保留资源owner；创建中的组先取得真实完成结果并纳入owner，再响应取消，不简单drop/abort有资源的future。所有stage Peer由Router纳入stop；同步/阻塞身份提交、存储打开、Raft创建的完成凭证覆盖实际资源工作。

本项目直接拥有的driver、Peer、TaskSet与阻塞工作须有真实结束凭证。固定OpenRaft 0.9.25的Raft::new初始读取失败、尚未返回句柄时，库内tick仅由上游Drop发取消，调用方没有可等待的JoinHandle；该路径传播真实错误并明确记录未取得tick join凭证，不能宣称库内任务已退出。成功返回的Raft仍显式shutdown，库worker按既有公开能力及资源释放观察收束；本边界不扩大到项目直接拥有的任务或创建future。

正常停止/通信失败共同执行：停止client接入且Node.begin_stop→停止并join Node观察与Client driver（driver关闭心跳、关闭revision receiver，结清reply）→Node.stop停Raft并等TaskSet→关闭并等待peer listener→finish_stop清Router。client graceful drain不得先无限等待。begin_stop幂等且不能让随后stop跳过清理；stop仍只有Server为唯一流程owner，旧重复stop不重复清理语义保留。TaskSet下一完成消费者退出后才交给wait，长驻任务不作为永不结束的数据TaskSet根任务。

非预期driver提前返回、取消、真实错误均上报；source链保留，primary与cleanup同时报告。不变量panic仍fail-fast，不能吞掉。数据admission后的回执未知保持OutcomeUnknown。

## S6：持久身份与地址恢复

Server::bind经bootstrap根只读identity，原port0配置复用原实际端口，IP/显式非零端口冲突、记录损坏/版本不符、占用均具名BindError；无写、无DB、无Scheduler副作用。记录随Server交assemble。首次无记录绑定配置地址，GetMembers后分配StoreID，持久Allocated先于PutStore，持久Bound先于Raft创建。

Allocated/Bound均先严格核验cluster。Bound先GetAllStores+GetRegionById核验存在、身份/地址/范围/epoch/全部成员映射，再同ID同地址PutStore无-op。Allocated同ID同地址PutStore，GetRegion(/registry/)存在则校验采纳；RegionNotFound时bootstrap=true走等待全部Store/候选ID/Bootstrap，AlreadyBootstrapped走GetRegionById，join有界轮询。RPC重试复用完整request，跨进程候选ID空洞合法，不覆盖旧拓扑。

身份写入：完整临时文件→sync文件→rename→sync目录，新建父目录项同步；失败不发布成功。既有Raft业务目录缺身份、记录损坏、远端缺失/冲突具名失败并保留数据。只做恢复必要识别，无泛化新部署审计。无地址迁移/旧格式迁移/自动补身份。原实际地址在membership中，不因Scheduler支持搬迁而改变。

## S7：工程范围与执行边界

六个crate根出口Config/CONFIG_FILE/ConfigLoadError/Server/BindError/RunError及Server::bind/run对外签名保持。内部干净切换，旧类型/转换/流出口删除，无alias/shim。SocketAddrV4保持IPv4，独立scheduler crate只作dev-dependency。单Arc NodeContext、唯一Router、RaftGroup窄出口、TaskSet本身合同不重构。

新文件用模块名.rs+目录；测试server/tests/unit镜像，真实端到端server/tests/server.rs；保留既有被迁代码注释，不新增代码注释。禁止新依赖、mock、注入、模拟集群、生产测试钩子和冒烟测试。真实库/RPC/进程行为与纯状态转换测试可用；不以默认值/文案/wiring/源码文本断言验收。旧Proxy注入测试在受影响范围转为允许路径，不扩大到无关全仓清理。

## I1：KV与执行错误出口（拟新增，冻结目标）

所有新增符号均经command根导出，内部文件不供其他顶层模块路径依赖。未列出的现有TxnCommand/RangeCommand/RaftCommand/RaftOutcome/result/RegionEpoch签名保持。

- `command::ExecutionError`：现有PeerError变体原样迁移：Unavailable{diagnostic:Option<Arc<str>>}、OutcomeUnknown{cause:OutcomeUnknownCause}、FutureRevision{requested_revision:i64,current_revision:i64}、RegionMismatch{requested_region_id:u64,actual_region_id:u64}、RegionNotFound{region_id:u64}、EpochMismatch{region_id:u64,requested_epoch:RegionEpoch,current_epoch:RegionEpoch}、KeyOutOfRegion、NotLeader{leader_peer_id:Option<u64>,leader_store_id:Option<u64>}。
- `command::OutcomeUnknownCause::{Timeout,ReplyLost}`；`command::UnavailablePath::{Read,Write}`。
- `command_meta(header:Option<native::RequestHeader>, context:Option<native::RegionContext>, expected_cluster_id:u64)->Result<CommandMeta,native::Error>`。
- `TryFrom<native::RangeRequest> for RangeCommand`、`TryFrom<native::CasRequest> for TxnCommand`，Error为native::Error，迁入command codec。
- `execution_error(error:ExecutionError, region_id:u64, requested_range:Option<native::KeyRange>, current_range:Option<&KeyRange>, path:UnavailablePath)->native::Error`。
- `response_header(cluster_id:u64,error:Option<native::Error>)->native::ResponseHeader`；`result_meta(store_id:u64,region_id:u64,revision:i64,raft_term:u64)->native::ResultMeta`。
- `range_response(cluster_id:u64,store_id:u64,region_id:u64,outcome:RangeOutcome)->native::RangeResponse`、`cas_response(...,outcome:TxnOutcome)->native::CasResponse`，其前三参数同range_response。
- `range_error(cluster_id:u64,error:native::Error)->native::RangeResponse`、`cas_error(cluster_id:u64,error:native::Error)->native::CasResponse`；`invalid_argument(field:&str,reason:&str)->native::Error`、`cluster_id_mismatch(expected:u64,actual:u64)->native::Error`。
- `native_key_value`和真实范围转换为codec私有helper，不作为跨模块出口。
- NodeStorage::txn/range、Router::txn/range、Peer::txn/range等原签名仅将返回PeerError替换ExecutionError，其余执行入口不变。service不再依赖peer错误定义。

## I2：控制面领域与codec（拟迁移/新增）

`PeerIdentity{peer_id:u64,store_id:u64}`、`PeerProgress{peer_id:u64,matched_index:Option<u64>}`、`StoreRecord{store_id:u64,client_address:String,peer_address:String}`、`IdRange{first_id:u64,count:u32}`。

`RegionRoute{region_id:u64,start_key:Bytes,end_key:Bytes,epoch:RegionEpoch,peers:Vec<PeerIdentity>,leader:Option<PeerIdentity>,leader_term:Option<u64>}`。
`BootstrapInput{store_id:u64,region_id:u64,peers:Vec<PeerIdentity>,start_key:Bytes,end_key:Bytes,epoch:RegionEpoch}`。地址字符串是通告值；socket验证归装配。

`ControlDecodeError`有Protocol(&'static str)与Remote(RemoteRejection)；`RemoteRejection`对外提供`is_region_not_found()->bool`、`already_bootstrapped_region_id()->Option<u64>`、Display，私有保真wire负载不暴露给node/peer。network retry分类不属于它。

codec出入口按RPC具体命名，不创建泛型RPC框架：

| RPC | encode输入（均显式cluster_id） | decode输入（响应按值，含校验上下文） | 输出 |
|---|---|---|---|
| GetMembers | 无请求内容 | native::GetMembersResponse | u64非零cluster |
| AllocId | count:u32 | response,cluster_id,count | IdRange |
| PutStore | &StoreRecord | response,cluster_id,store_id | () |
| Bootstrap | &BootstrapInput | response,cluster_id | () |
| GetRegion | key:Bytes | response,cluster_id,key:&[u8] | RegionRoute |
| GetRegionById | region_id:u64 | response,cluster_id,region_id | RegionRoute |
| GetAllStores | 无请求内容 | response,cluster_id | Vec<StoreRecord> |

函数名统一为`encode_get_members()`、`decode_get_members(response)`；其余`encode_<rpc>(cluster_id, 表中输入)->native::<Rpc>Request`与`decode_<rpc>(表中输入)->Result<表中输出,ControlDecodeError>`。encode_bootstrap按peer_id排序，RPC重试不再编码新内容。原仅测试使用is_bootstrapped从生产出口删除，相关协议存在不代表必须扩展Client。

## I3：心跳领域与codec（拟新增）

`StoreHeartbeat{store_id:u64,capacity_bytes:u64,available_bytes:u64,replica_count:u32}`。
`RegionHeartbeat{region_id:u64,store_id:u64,start_key:Bytes,end_key:Bytes,peer_id:u64,epoch:RegionEpoch,peers:Vec<PeerIdentity>,leader_id:Option<u64>,leader_store_id:Option<u64>,leader_term:u64,watermark:i64,leader_last_log_index:Option<u64>,progress:Vec<PeerProgress>}`。
`RegionObservation{generation:u64,heartbeat:RegionHeartbeat}`；`HeartbeatState::{Pending,Active{store:StoreHeartbeat,regions:BTreeMap<u64,RegionObservation>}}`。
`ObservationIdentity{region_id:u64,local_peer_id:u64,generation:u64}`，为进程内身份，不做序列化；成员变化也推进generation，溢出fail-fast。

- `encode_store_heartbeat(cluster_id:u64,input:&StoreHeartbeat)->native::StoreHeartbeatRequest`。
- `encode_region_heartbeat(cluster_id:u64,input:&RegionHeartbeat)->Result<native::RegionHeartbeatRequest,ControlDecodeError>`，仅本地leader发送；缺内部必要映射fail-fast，不造leader。
- `decode_store_heartbeat(response:native::StoreHeartbeatResponse,cluster_id:u64)->Result<(),ControlDecodeError>`；`decode_region_heartbeat(response:native::RegionHeartbeatResponse,cluster_id:u64,region_id:u64)->Result<(),ControlDecodeError>`。
- `Peer::heartbeat_snapshot(&self)->RegionHeartbeat`补齐本组静态范围；NodeStorage::heartbeat_snapshot(&self,region_id:u64)->RegionHeartbeat保留供内部采集/测试，不向Client暴露回调。

## I4：revision端口（拟新增）

```rust
pub(crate) enum RevisionRequest {
    Allocate { count: NonZeroU32, min_revision: i64, deadline: Instant,
        reply: oneshot::Sender<Result<TsoRange, RevisionFailure>> },
    Peek { min_revision: i64, deadline: Instant,
        reply: oneshot::Sender<Result<i64, RevisionFailure>> },
}
pub(crate) struct TsoRange {
    pub(crate) first_revision: i64,
    pub(crate) count: NonZeroU32,
    pub(crate) current_revision: i64,
}
```

`RevisionFailure::{DeadlineExceeded,Closed,Transport(Arc<str>),Remote(Arc<str>),Protocol(Arc<str>)}`。Peer只消费类别/诊断；Client unary/生命周期仍保留原始source，不能用该数据路径诊断类型压平所有运行错误。

标准发送端类型`mpsc::Sender<RevisionRequest>`；无网络句柄wrapper。command仅提供端口等待helper：`allocate_revision(sender:&mpsc::Sender<RevisionRequest>,count:NonZeroU32,min_revision:i64,deadline:Instant)->Result<TsoRange,RevisionFailure>`、`peek_revision(sender:&mpsc::Sender<RevisionRequest>,min_revision:i64,deadline:Instant)->Result<i64,RevisionFailure>`，两者仅处理入队/reply/原deadline，释放调用future即关闭reply receiver。

codec：`encode_tso_allocate(cluster_id:u64,count:NonZeroU32,min_revision:i64)->Result<native::TsoRequest,ControlDecodeError>`、`encode_tso_peek(cluster_id:u64,min_revision:i64)->Result<native::TsoRequest,ControlDecodeError>`；`decode_tso_allocation(response:native::TsoResponse,cluster_id:u64,count:NonZeroU32,min_revision:i64)->Result<TsoRange,ControlDecodeError>`；`decode_tso_peek(response:native::TsoResponse,cluster_id:u64,min_revision:i64)->Result<i64,ControlDecodeError>`。区间算术/count/current/下界检查保持既有合同。

## I5：Client、配置与运行出口（拟新增/修改）

`Client::connect(endpoint:&str,deadline:Instant)->Result<Client,Error>`完成发现并绑定cluster；`cluster_id(&self)->u64`。原get_members改为connect内部发现，不导出可重新绑定身份的get_members；原connect_with仅测试配置路径可保留私有。Client自身可Clone共享不可变身份及Channel，不复制独立启动budget。

`alloc_id(&mut self,count:u32,deadline:Instant)->Result<IdRange,Error>`；`put_store(&mut self,store:&StoreRecord,deadline:Instant)->Result<(),Error>`；`bootstrap(&mut self,input:&BootstrapInput,deadline:Instant)->Result<(),Error>`；`get_region(&mut self,key:Bytes,deadline:Instant)->Result<RegionRoute,Error>`；`get_region_by_id(&mut self,region_id:u64,deadline:Instant)->Result<RegionRoute,Error>`；`get_all_stores(&mut self,deadline:Instant)->Result<Vec<StoreRecord>,Error>`。

`Error`保留Endpoint(tonic::transport::Error)/Transport(tonic::Status)/DeadlineExceeded，增加Decode(ControlDecodeError)；保留实际来源。`ControlPlaneOperation`继续归scheduler错误操作上下文，不搬入Node。

`HeartbeatConfig{store_interval,region_interval,ack_deadline,retry_backoff:Duration,max_consecutive_failures:u32}`真实迁入scheduler，由Server/装配传值，不从server反向引用。`ControlPlaneReadiness::{Pending,Ready{observations:Vec<ObservationIdentity>}}`归scheduler根出口，Server消费，不传Node。

`Client::run(self,heartbeat_rx:watch::Receiver<Arc<HeartbeatState>>,revision_rx:mpsc::Receiver<RevisionRequest>,ready_tx:watch::Sender<ControlPlaneReadiness>,config:HeartbeatConfig,stop:watch::Receiver<bool>)->Result<(),ClientRunError>`。它返回未来而不是内部detach；Server持join。收到stop true后关闭全部内部worker及receiver、结清reply、等待子任务再返回；意外输入结束/worker提前结束不能返回正常。ClientRunError包含来源、操作、store/region、连续失败次数或异常JoinError，具体私有enum拆分由实现者决定，不泄给Node。

## I6：Node与Peer生命周期出口（拟修改）

`NodeStorage::new(ctx:Arc<NodeContext>,storage:SharedStorage,heartbeats:watch::Sender<Arc<HeartbeatState>>)->Self`；只保存心跳sender，不保存revision。

`NodeStorage::start(&self,plan:BTreeMap<u64,PeerStartMode>,revision_tx:mpsc::Sender<RevisionRequest>,stop:watch::Receiver<bool>)->Result<(),NodeStartError>`。取消增加具名Canceled内部变体；stop信号只在安全转移边界生效，不能drop正在创建的Raft资源。`assemble_peer(&self,region_id:u64,revision_tx:mpsc::Sender<RevisionRequest>)->Result<Peer,RaftStartError>`私有。

`Peer::new(peer_id:u64,region_id:u64,ctx:Arc<NodeContext>,raft_group:RaftGroup,revision_tx:mpsc::Sender<RevisionRequest>,tasks:Arc<TaskSet>)->Self`；`PeerExecution::new(permit_capacity:usize,revision_tx:mpsc::Sender<RevisionRequest>,tasks:Arc<TaskSet>)->Self`；其内部函数原TsoClient/TsoRange改消费command端口和结果，执行语义不变。

`NodeStorage::observe(self:Arc<Self>,interval:Duration,stop:watch::Receiver<bool>)->Result<(),NodeRuntimeError>`由Server启动，负责首次/周期快照、generation与本地健康；`begin_stop(&self)`幂等关闭接纳但不跳过后续stop；`stop(&self)->Result<(),NodeStopError>`和`finish_stop(&self)`保持签名。清理执行状态与stopping接纳标志分别处理，不能用同一swap导致begin_stop后stop早退。重复stop由唯一Server流程串行使用，既有重复不重复执行行为保留，不新增多调用者错误结果缓存。

## I7：装配及公开Server出口（拟修改）

`bootstrap::prepare_bind(config:&Config)->Result<PreparedBind,IdentityError>`只读；`PreparedBind{client_address:SocketAddrV4,peer_address:SocketAddrV4,identity:Option<StoreIdentity>}`，字段为已解析恢复地址及读入唯一记录。

`bootstrap::assemble(config:Config,client_local_addr:SocketAddrV4,peer_local_addr:SocketAddrV4,identity:Option<StoreIdentity>,stop:watch::Receiver<bool>)->Result<AssembledNode,BootstrapError>`。在不丢失阻塞/存储owner前提下协作取消。`AssembledNode{node:Arc<NodeStorage>,plan:BTreeMap<u64,PeerStartMode>,client:Client,heartbeat_rx:watch::Receiver<Arc<HeartbeatState>>,revision_tx:mpsc::Sender<RevisionRequest>,revision_rx:mpsc::Receiver<RevisionRequest>,heartbeats:HeartbeatConfig,observation_interval:Duration}`。

`bootstrap_node(config:Config,store_meta:StoreMeta,heartbeats:watch::Sender<Arc<HeartbeatState>>)->Result<(Arc<NodeStorage>,BTreeMap<u64,PeerStartMode>),BootstrapError>`；不再接TSO，不spawn。

Server保留Config、双socket/实际地址，新增identity:Option<StoreIdentity>私有字段。`Server::bind(Config)->Result<Server,BindError>`、`client_addr(&self)->SocketAddr`、`run<F>(self,shutdown:F)->Result<(),RunError>`（F:Future<Output=()>+Send）外部不变。BindError内部新增Identity来源，RunError新增通信运行来源；公开错误不透明且source保真。客户端关闭、stop信号、worker join都在run拥有；server::raft复制适配不改协议。

## I8：本地身份格式与接口（拟新增）

`bootstrap/identity.rs`内部私有，根仅导出装配所需类型/函数。文件名store-identity.bin，前8字节magic为ASCII `KMIDENT1`，后4字节little-endian u32版本1，剩余bincode2 standard编码StoreIdentity；解码检查消费全部payload。临时文件同目录store-identity.bin.tmp，成功rename覆盖正式记录；恢复只读正式文件，临时文件不作为有效身份；下一次持久化可覆盖本模块自己的临时文件，不清理其他文件。

`AllocatedIdentity{cluster_id:u64,store_id:u64,client_address:SocketAddrV4,peer_address:SocketAddrV4}`；`BoundIdentity{allocated:AllocatedIdentity,region_id:u64,local_peer_id:u64,start_key:Bytes,end_key:Bytes,epoch:RegionEpoch,peers:BTreeMap<u64,IdentityPeer>}`；`IdentityPeer{store_id:u64,peer_address:String}`为身份文件描述，不引用context::PeerNode；`StoreIdentity::{Allocated(AllocatedIdentity),Bound(BoundIdentity)}`。这些持久类型serde编码，代际/ACK不持久化。

`load_identity(data_dir:&Path)->Result<Option<StoreIdentity>,IdentityError>`、`persist_identity(data_dir:&Path,identity:&StoreIdentity)->Result<(),IdentityError>`；纯`encode_identity(&StoreIdentity)->Result<Vec<u8>,IdentityError>`、`decode_identity(&[u8])->Result<StoreIdentity,IdentityError>`，均拟新增。IdentityError具名区分路径I/O来源、格式/版本、地址/身份冲突；不把实际I/O转换panic。load只读，不创建目录；persist实际工作需完成后才向owner回执，禁止取消等待后假装停止。并发多个进程共享data_dir不是本轮前提。

## A1：本轮实现成功标准

| 编号 | 可观察成功标准 | 主要任务 |
|---|---|---|
| A01 | command唯一转换owner，依赖无环，实时门禁/错误确定性保持 | 001～004 |
| A02 | UnrepresentableRange由Rust/Go按类型识别，无字符串分类 | 002 |
| A03 | Node/Peer无scheduler具体依赖，Node长期只有心跳通信字段 | 004/006 |
| A04 | 完整watch快照、角色撤销、ACK代际/readiness核对正确，普通更新不饿死通信 | 007 |
| A05 | revision排队/取消/原期限/迟到响应/关闭结清正确，独立于心跳 | 005/006 |
| A06 | 启动取消/失败与正常停止统一收尾，TaskSet单消费者归零 | 008 |
| A07 | 固定/首次port0部署通过公开Server入口同目录重启，身份/地址/数据/F保持 | 009/010 |
| A08 | 版本/格式/cluster/地址冲突拒绝，不覆盖已有远端或本地业务数据 | 009/010 |
| A09 | 生产依赖无独立scheduler crate，bootstrap不反向依赖server，旧出口无残留 | 011 |
| A10 | 允许验证的真实路径、测试、调用方、fixtures、活文档齐全且证据新鲜 | 012 |

## V1：命令与验证策略

- 构建（仓库根）：`cargo build --locked -p server --bin server -p scheduler --bin scheduler`。
- 查看测试：`cargo test --locked -p server --lib -- --list`；实现者选择受影响且允许的行为测试，契约给具体filter。旧注入测试不能被机械纳入门禁。
- Proto生成：`bash client/go/generate.sh`；Go工作目录client/go：`go test ./internal/compat -run 'TestErrorDecision(Classify|Map)|TestDecode(Range|Cas)Response'`。
- 依赖：`cargo tree -p server --edges normal --depth 1`；符号迁移先LSP references，架构核对不能只靠测试。
- 验证文件位置和场景：纯codec在tests/unit/command/；取消在tests/unit/peer/；心跳/TSO在tests/unit/scheduler/；身份纯格式与真实文件在tests/unit/bootstrap/identity.rs；真实公开启动/重启在tests/server.rs。新增测试符号在Contract中标拟新增，不冒充已存在。
- 不运行完整旧测试套件来掩盖禁用注入；未执行分支诚实注明静态审查，不拿掉电保证冒充正常重开。新增非平凡状态有确定性行为测试或真实assert验证，拒绝echo/wiring测试。
- 代码风格采用现有Rust enum+Result、Bytes move/clone；例如既有`RaftCommand::Txn { revision, command }`表达显式revision，禁止本地fallback。文档中文，无新代码注释。

## 边界与待决项

始终保持不变量、来源链和干净切换；需要新增依赖、改地址迁移/membership或放宽错误确定性时停止回到上游。当前架构未决项为无；R2仅落实用户批准的ADR-065库边界，I1～I8与AC正文不变，局部helper和函数体仍由执行者决定。
