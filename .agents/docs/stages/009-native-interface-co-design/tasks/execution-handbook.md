# 执行知识手册：无需对话背景或外部调研

**修订**：v1，2026-10-11。
**适用人**：接手 TASK-001–012 的实现 sub agent。本手册是主模型已核实的执行输入；不是要求你重新读 Kubernetes/etcd 找结论，也不是额外架构来源。

## 0. 必须怎样使用

阅读顺序固定：自己的完整 Contract → 本手册对应章节 → Contract 指定的 Spec/API段落 → 只读自己的目标/已列调用者文件作为编辑上下文。Native字段以 [API v2](../design/native-api-contract.md)唯一来源，兼容六文件以 [完整兼容素材](../design/compatibility-materials.md)唯一来源。

- 不自行核实用户 Kubernetes 调用清单，不去 ../kubernetes 或 ../etcd 调查闭包、默认值、error或类型；本手册已经给出事实、接口和例子。
- 如需要上游版权素材，按指定已知源路径机械读取/复制，不将它当调查/语义选择任务。生成所需现有gogo.proto可作为编译输入。
- 允许读取自己的repo目标文件、已列callers/前置输出，获取编辑锚点、编译接口和必要自查。真实代码与手册矛盾就停报具体差异，不能重复建立上游validation或自己重裁定。
- 修改已导出Rust符号时，按工具政策执行LSP references只为迁移实际callers；主模型已沉淀下面调用者集合。不借此再研究K8s/etcd行为；新出现未授权caller必须上报。
- 所有Contract当前DRAFT。执行前上游/计划批准、前置交付和READY必须有证据，不能把手册存在当作实现授权。

## 1. 已确定的 Kubernetes 调用面（用户证据，勿重跑调查）

### 1.1 五方法与用途

| 方法 | 真实用途 | 参数/结果依赖 |
|------|----------|---------------|
| kubernetes.Get | 点读、GetList的key形态、当前ResourceVersion | GetOptions.Revision；未命中KV=nil；Revision来自响应Header |
| List | prefix分页 | Revision/Limit/Continue；Kvs、Count、Revision |
| Count | 统计匹配对象 | prefix+CountOptions{}；返回Range.Count |
| OptimisticPut | Create(expected=0)、GuaranteedUpdate | 同key ModRevision等值、Put、按GetOnFailure选择失败回读；LeaseID类型须保留 |
| OptimisticDelete | Delete | 同key ModRevision等值、Delete、按GetOnFailure回读；期望版本>0的读取失败模板属于当前子集 |

store.go调用证据由用户核实为Get:244/908/988，List:904，Count:658，Put:317/597，Delete:434。行号只追溯，不让worker再校验。

### 1.2 其他必需编译面

- KV.Get：健康探针 `/registry/health`、watch前同步读、journal读回。
- KV.Txn：compactor journal Version CAS。
- KV.Compact；Watcher.Watch/RequestProgress；Lease.Grant；Maintenance.Status；Client.Close/Ctx/Endpoints；WithRequireLeader。
- kubeadm需要MemberList/Add/AddAsLearner/Remove/Promote与Status；它们只保必要编译签名，本轮网络能力panic，不实现原生Cluster。
- Client的KV/Watcher/Lease/Maintenance/Cluster字段与提升方法不能省略；kubernetes.Client除匿名*Client还必须有公开可替换`Kubernetes Interface`字段。未来New成功后该字段设为自己；本轮底层New不可用。
- 未使用裸KV.Put/Delete/Do、Lease.KeepAlive/Revoke/TimeToLive/Leases、MemberUpdate、其他Maintenance/Auth，不为完整clientv3而复制。

## 2. 闭包、命名与生成已经确定

### 2.1 源/包关系

- Native：四源meta/error/kv/scheduler，package kubemeta.v1，现代Go与prost；Rust native bytes用Bytes。
- Compatible：六源mvcc/kv/watch/lease/maintenance/cluster，见完整素材；Go用gofast v1.3.2，不由worker换工具。
- Own module：github.com/13eholder/KubeMeta/client；原client/v3与api/v3 imports分别替换成其client/v3与api/v3后缀，不改调用表达式。
- Native包`api/kubemetapb`；compat包`api/v3/mvccpb`与`api/v3/etcdserverpb`；namespace是kubemeta.compat.*，源路径etcdcompat/*，不会与canonical descriptor同名。
- 只留gogo的有效生成options；mvcc的enum_prefix=false令常量PUT/DELETE不带EventType前缀。rpc同包没有这个全局false，Compare枚举仍为Compare_EQUAL/Compare_MOD等。
- 大小写是ABI：Member.ID/PeerURLs/ClientURLs/IsLearner，LeaseGrantResponse.ID/TTL，StatusResponse.DbSize/RaftIndex/RaftAppliedIndex等不得“现代化”。兼容Header只有ClusterId/MemberId/Revision/RaftTerm，不加RegionId。
- StatusResponse需要DowngradeInfo类型依赖，但不实现Downgrade。RequestOp/ResponseOp必须保留递归Txn case以保DTO形状，正规化拒绝嵌套，不执行通用事务。

### 2.2 生成命令约定

`client/go/generate.sh`的行为固定，函数体组织自由：

- 在module根运行，从唯一`../../proto/protos`取输入；输出到本module的api/路径。
- protoc由已有vendored固定版本提供，native插件为protoc-gen-go v1.36.8与go-grpc v1.5.1，compat插件为gofast v1.3.2。
- Native用go_package/module选项产生api/kubemetapb；compat输出逻辑路径按go_package映射到api/v3两个包，不能留在etcdcompat临时目录。插件/CLI选项要以真实生成证明，但不让worker决定包名。
- Native总是四文件；compat只生成实际已落库文件，004只mvcc/kv可独立生成，005加入其余四文件自动纳入。
- `./generate.sh`重复运行不得改正常生成内容；不生成gateway/openapi或grpc etdc服务。
- 记录工具和源版本，不手改生成物。IDL语法、Go字段ABI、实际行为是三种证据，不互相冒充。

## 3. 必要 Go 声明，不需要再查源

完整方法签名和五方法/options结果见API §7.2/§7.3。补充精确关系：

```go
type GetResponse pb.RangeResponse
type TxnResponse pb.TxnResponse
type CompactResponse pb.CompactionResponse
type StatusResponse pb.StatusResponse
type Member pb.Member
type MemberAddResponse pb.MemberAddResponse
type MemberRemoveResponse pb.MemberRemoveResponse
type MemberListResponse pb.MemberListResponse
type MemberPromoteResponse pb.MemberPromoteResponse
type LeaseID int64
const NoLease LeaseID = 0
type LeaseGrantResponse struct {
    *pb.ResponseHeader
    ID LeaseID
    TTL int64
    Error string
}
type Event mvccpb.Event
type WatchChan <-chan WatchResponse
const EventTypePut = mvccpb.PUT
const EventTypeDelete = mvccpb.DELETE
type WatchResponse struct {
    Header pb.ResponseHeader
    Events []*Event
    CompactRevision int64
    Canceled bool
    Created bool
    closeErr error
    cancelReason string
}
```

Config字段精确声明（imports为context、crypto/tls、time、zap、grpc；不需要ConfigSpec/AuthConfig/SecureConfig与加载runtime）：

```go
type Config struct {
    Endpoints []string `json:"endpoints"`
    AutoSyncInterval time.Duration `json:"auto-sync-interval"`
    DialTimeout time.Duration `json:"dial-timeout"`
    DialKeepAliveTime time.Duration `json:"dial-keep-alive-time"`
    DialKeepAliveTimeout time.Duration `json:"dial-keep-alive-timeout"`
    MaxCallSendMsgSize int
    MaxCallRecvMsgSize int
    TLS *tls.Config
    Username string `json:"username"`
    Password string `json:"password"`
    RejectOldCluster bool `json:"reject-old-cluster"`
    DialOptions []grpc.DialOption
    Context context.Context
    Logger *zap.Logger
    LogConfig *zap.Config
    PermitWithoutStream bool `json:"permit-without-stream"`
    MaxUnaryRetries uint `json:"max-unary-retries"`
    BackoffWaitBetween time.Duration `json:"backoff-wait-between"`
    BackoffJitterFraction float64 `json:"backoff-jitter-fraction"`
}
```

必要网络接口都已在API明确。Client.New、Close/Ctx/Endpoints以及网络Get/Txn.Commit/管理方法不在本轮运行交付，明确panic。pure构造/helpers/正规化/结果方法必须是真实行为，不用nil或空结果伪实现。构造panic是能力限制，不能新增trivial永久测试。

## 4. options/Compare/包装行为事实

### 4.1 必要helper签名与效果

| helper | 签名/效果 |
|--------|-----------|
| OpGet | `(key string, opts ...OpOption) Op`；Range类型，key bytes，其余零值，再按顺序apply options |
| OpPut | `(key,val string,opts ...OpOption) Op`；Put类型/value bytes；原有不合该op的options构造panic可保留，不丢弃lease/prev flags |
| OpDelete | `(key string,opts ...OpOption) Op`；Delete类型；保留range/prev flags用于后续拒绝，不将它当普通成功 |
| OpOption | `func(*Op)`；按传入顺序作用；私有表示可精简，必须保留API列出的实际flags |
| WithRange | `(endKey string) OpOption`；设置end bytes |
| WithPrefix/GetPrefixRangeEnd | 给prefix复制后从右向左第一个非FF字节+1并截断；all-FF返回单0字节sentinel；WithPrefix空key时key/end都单0；不把sentinel当字面finite上界 |
| WithRev/WithLimit | `(int64) OpOption`；保存原数值，负数不能默默变成latest/不限，正规化拒绝 |
| WithCountOnly/KeysOnly/PrevKV/ProgressNotify/CreatedNotify | `() OpOption`；设置对应flag，不能先丢弃不支持flag |
| WithLease | `(LeaseID) OpOption`；保存ID，非零在正规化拒绝，不忽略 |
| Version/ModRevision | `(key string) Cmp`；Cmp是pb.Compare named type；仅设置Key/Target，union待Compare设置 |
| Compare | `(Cmp,result string,v any) Cmp`；=、!=、>、<对应EQUAL/NOT_EQUAL/GREATER/LESS；MOD/VERSION的v仅int或int64；其他类型/未知result保原构造panic；正规化只支持=与MOD/VERSION且非负 |
| WithRequireLeader | `(context.Context) context.Context`；复制已有outgoing metadata后设置hasleader=true，保留其他key，不引入version自动注入 |
| WithCompactPhysical | `() CompactOption`；CompactOption为func(*CompactOp)，保存physical=true；网络Compact仍panic |

`getPrefix("foo")="fop"`，`getPrefix([61,ff])=[62]`，`getPrefix([ff,ff])=[00]`。只保上述helpers，不新导出WithFromKey/Sort/Value/LeaseValue或OpTxn；DTO仍保不支持字段供正规化明确拒绝。

### 4.2 wrapper的确切输入/输出

- Get：KV.Get(key,WithRev(R),WithLimit(1))；Revision=Header.H；只有恰一条时KV=该条，否则nil，不覆盖成R。
- List：start=Continue（非空）否则prefix，end=prefix_end(prefix)；KV.Get(start,WithRange(end),WithLimit(limit),WithRev(R))；Kvs/Count/Revision直接取Range结果。
- Count：KV.Get(prefix,WithPrefix(),WithCountOnly())，返回Count；不是len(Kvs)。
- Put：Compare(ModRevision(key),"=",expected)；Then OpPut(key,string(value),WithLease(LeaseID))；GetOnFailure才Else OpGet；Succeeded与Revision来自Txn；只有失败且要求回读才填KV，成功KV保持nil。
- Delete：同Mod比较；Then OpDelete，按GetOnFailure回读；同样不填成功KV。GetOnFailure=false所构造的Delete/Nothing不是当前native模板，不能在正规化放宽。
- `kvFromTxnResponse`只取ResponseRange内恰一条，否则nil；无返回结果时不得造KV。源码wrapper需要的错误使用真实输入诊断，不靠匹配这段字符串判native错误。
- Count是当前请求[start,end)总数，不受limit；Continue改变start后其Count是剩余区间数量，不是固定原prefix首屏总数。

### 4.3 Watch/Event纯方法（无stream实现）

- Event.IsCreate：Type=PUT 且 Kv.CreateRevision==Kv.ModRevision；IsModify为PUT且不等。
- WatchResponse.Err优先级：closeErr非nil→rpctypes.Error(closeErr)；否则CompactRevision非0→ErrCompacted；否则Canceled且cancelReason非空→转换FailedPrecondition reason；Canceled无reason→ErrFutureRev；其余nil。
- IsProgressNotify：Events空、Canceled=false、Created=false、CompactRevision=0、Header.Revision!=0。
- 这些只保证必要类型/纯方法，不运行watch loop、不开close channel假装watch结束。合法Event要求Kv已存在，不能为trivial nil输入发明新的上游语义。

## 5. 受支持与拒绝模板（TASK-007/009/011直接消费）

所有etcd DTO比较必须：一个Compare、EQUAL、MOD/VERSION、非负union值、compare.range_end为空；success一个同key Put/Delete；failure为空或一个同key最新点Get。然后只保下面四行：

| MOD/VERSION输入 | success | failure | native结果可能 |
|----------------|---------|---------|----------------|
| MOD=0 | Put | 空 | AppliedPut/FailedNothing |
| MOD=n≥0 | Put | 最新Get | AppliedPut/FailedReadCurrent |
| MOD=n>0 | Delete | 最新Get | AppliedDelete/FailedReadCurrent |
| VERSION=n≥0 | Put | 最新Get | AppliedPut/FailedReadCurrent |

Put仅lease=0、prev/ignore flags=false；Delete.range_end空、prev=false；failure Get的range_end空、revision/limit=0、sort NONE/KEY、serializable/keys_only/count_only=false、四filters=0。Range独立请求允许非负revision/limit与keys/count，但sort仅NONE/KEY、serializable=false、四filters=0。

拒绝例子：两个compare，两个success，range delete，nested RequestTxn，不同key，MOD>0 Put/Nothing，VERSION Delete，failure带历史/limit/keys-only，lease非0，put prev=true，negative expectation，range sentinel/unbounded或跨资源。返回兼容参数错误，不能删除参数后执行。

已核实journal：key=compact_rev_key，Version==expectVersion，Put(strconv.FormatInt(rev,10)) / Get，无options，无嵌套。它对应第四行；生产有限Region不覆盖这个key，本轮不特殊放行、不运行compactor。

## 6. 具体行为输入/预期输出

所有RPC fixture显式配置cluster=1/store=1/Region=1，范围[/registry/,/registry0)，epoch=(1,1)。这些是受信测试输入，不是库默认路由。key使用区域内 `/registry/pods/default/a`（简称a）。

### 6.1 CAS与revision

1. MOD=0,Put(a,"v1"),Nothing → AppliedPut，rev1，兼容Succeeded=true/ResponsePut/PrevKv=nil。
2. 再次MOD=0,Put(a,"bad"),Nothing → FailedNothing，rev仍1，responses空；a仍v1。
3. MOD=1,Put(a,"v2"),ReadCurrent → AppliedPut，rev2。
4. MOD=1,Put(a,"bad"),ReadCurrent → FailedReadCurrent(v2,mod2)，rev仍2；a仍v2。
5. VERSION=2,Put(a,"v3"),ReadCurrent → AppliedPut，rev3；这是真实区域内journal同形状见证。
6. MOD=3,Delete(a),ReadCurrent → AppliedDelete(previous=a)，rev4，deleted1。
7. 再用MOD=3删除已不存在a → FailedReadCurrent(nil)，rev仍4，failed Range.Kvs空/count0，不是RPC错误。
8. 领域AppliedDelete(None)转换为Succeeded=true/deleted0；不因此允许外部MOD0 Delete或制造一个永久仅测forwarding用例。

Native所有成功的ExecutionMeta来自同次outcome：cluster/header=1，store/member=1，region=1，revision/term事实一致，不从别的metrics拼term。

### 6.2 历史、分页、projection

在独立fixture：先写a=v1(rev1)，更新a=v2(rev2)，再创建b=vB(rev3)、c=vC(rev4)。

- Point(a),R=1 → v1/mod1；native与兼容Header H=4，Get包装Revision=4，不改成1。
- prefix `/registry/pods/default/`,R=4,limit1 → [a]、count3、moretrue；Continue=a+00，end仍prefix_end → [b]、count2、moretrue；下一页[c]、count1、morefalse。不漏/重、不将count写成页长或首屏固定3。
- count_only=true（即使keys_only=true/limit1）→ kvs空,count3,morefalse。
- keys_only=true → value空，create/mod/version保留；不是“整条空KV”。
- Point(missing) → 空,count0,morefalse；FutureR=5→FutureRevision(5,4)，不读未来、不重试到成功。

### 6.3 拒绝与确定性

- 缺header/context/epoch、emptykey、negative limit/R、不支持CAS→header.InvalidRequest，数据/revision不变。
- 请求cluster2→Header.cluster1、InvalidRequest.ClusterIdMismatch{expected1,actual2}，不重绑定。
- region0/9未注册（业务shape有效）→RegionNotFound，没有默认1；epoch(2,1)→EpochMismatch current(1,1)，不降缓存。
- 同资源有限请求超出已描述范围→KeyOutOfRegion，未占permit/不写。
- RegionMismatch只比region_id，发生在admission前；受信peer_id矛盾fail-fast，不编码PeerMismatch。
- native错误信封带成功result、未知kind、cause UNKNOWN/UNSPECIFIED或写回执来源无法确认→按协议错误/结果未知保守处理，不声称未生效、不能重放。

## 7. 公开错误确切素材与处理

只复制下表明确的必要客户端sentinel或ErrGRPC基础值、EtcdError/转换函数，不复制auth/error全枚举；控制面未运行错误不对KV假映射。取消/截止仅有ErrGRPC基础值，没有对应ErrCanceled/ErrDeadlineExceeded客户端别名，不得从命名规律外推创建。

| 名称 | gRPC类别 | 固定上游描述 |
|------|----------|--------------|
| ErrEmptyKey | InvalidArgument | etcdserver: key is not provided |
| ErrCompacted | OutOfRange | etcdserver: mvcc: required revision has been compacted |
| ErrFutureRev | OutOfRange | etcdserver: mvcc: required revision is a future revision |
| ErrClusterIDMismatch | FailedPrecondition | etcdserver: cluster ID mismatch |
| ErrNoLeader | Unavailable | etcdserver: no leader |
| ErrNotLeader | FailedPrecondition | etcdserver: not leader |
| ErrStopped | Unavailable | etcdserver: server stopped |
| ErrGRPCCanceled（仅基础值） | Canceled | etcdserver: request canceled |
| ErrGRPCDeadlineExceeded（仅基础值） | DeadlineExceeded | etcdserver: context deadline exceeded |

需保相应ErrGRPC*基础值；MetadataRequireLeaderKey="hasleader"、MetadataHasLeader="true"。不要加入已弃用ClusterId大小写alias，用户调用面需要的是ID拼写。EtcdError为可比较值，Code()/Error()保类别/描述；rpctypes.Error(nil)=nil，已知描述映射canonical基础值后转EtcdError，未知error原样返回；ErrorDesc对可解析Status取message，否则err.Error。

这里的旧格式转换只服务兼容纯方法，不用于native判定。native先按API9 typed kind+operation确定NoEffect/ReadOnly/Unknown、可修复/不可修复，再映射；不能从上述描述推断写是否已生效。

## 8. 当前 Rust 符号/调用者知识（主模型已LSP核对）

### 8.1 不得制造过渡断编译

- 原CommandMeta字段cluster_id/member_id/region_id；来自service::command_meta、Peer/Router/NodeStorage参数及测试literal。TASK-010不删旧字段，TASK-011一次迁移成region_id/epoch。
- RegionEpoch拟新增在command根（version/conf_ver纯u64，initial为1/1），RegionMeta目前只有key_range；RegionMeta::interval签名不变并真实保存epoch。当前Node描述共享后不可变，无catalog/动态peer模型。
- Router::resolve当前精确id miss→Unavailable；目标RegionNotFound必须由真实注册miss确定。peer region mismatch在range/txn开头，之后才范围/permit；不缓存配置、不反向调用装配。
- PeerError当前unit variants Unavailable/OutcomeUnknown/FutureRevision/RegionMismatch/KeyOutOfRegion，source见已授权自身文件。新信息由发生处保留：RegionNotFound(id)、requested/actual region、requested/current revision、timeout/reply-lost、可得真实diagnostic。无全局KubeMetaError。

### 8.2 已确定caller集合

- CommandMeta：`server/src/{service.rs,node.rs,peer.rs}`、`server/src/node/router.rs`；tests `server/tests/unit/{node.rs,peer.rs,raft.rs}`、`node/{global_ctx.rs,router.rs}`的route/meta/literal。
- RegionMeta：`server/src/lib.rs::start`、node根/GlobalCtx、tests `unit/{node.rs,peer.rs,raft.rs}`、`node/{global_ctx.rs,router.rs}`、`service/kv.rs`；大多数用interval签名无需变，global_ctx测试有literal要补真实epoch。
- PeerError：node/Router、Peer、service::peer_status、tests `unit/{node.rs,peer.rs,service.rs}`、`node/{global_ctx.rs,router.rs}`；现在59refs主要同符号多次match，不等于59编辑文件。
- 实现改变导出时工具政策的LSP引用步骤仍执行；这里只让它查本repo迁移漏项，不做外部调研。新增未列生产caller或白名单冲突停止。

### 8.3 验证/测试规则

每Contract给自己V1…命令/场景/预期。普通真实RPC和已有行为回归允许；不执行故障注入/冒烟，不加生产cfg(test)埋点。不要重新pin原有wording、默认结构或helper getter测试；实际KV/版本/副作用/transition才是永久测试目的。panic能力只文档/编译面，不建trivial panic测试。

worker不承担接口决策/知识校验。源与本资料不符、生成ABI失败、必需新输入/接口未规定或必须越权，报告具体差异交主模型，不去外部仓库查一个‘更方便’解释。
