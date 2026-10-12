# Stage 009 字段级 API 契约

**日期**：2026-10-11。
**版本**：v2（R1–R6 修订，reviewer 已达成一致）。
**状态**：reviewer 共识版，待用户 Spec 确认；不是已实现 API，也不产生编码许可。

## 1. 权威与适用范围

本文件是本轮消息、字段编号、必要 Go 调用面和错误转换的唯一字段级来源。[Spec](../spec/native-interface-refactor.md)规定行为与验收，不重复另一套字段表。依据为 [ADR-040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)、[ADR-041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)、[系统不变量](../../../architecture/invariants.md)及[user_design.md](../../../../../user_design.md)。

- 原生运行服务只有 `Kv.Range`、`Kv.CompareAndMutate`。
- Scheduler 只交付 v2 本计划的 13 个 RPC schema，不注册/启动 Scheduler 服务；不加入 RemoveStore、Compact、LeaseGrant、AskSplit、ReportSplit、CreateReplica 或调度指令。
- Go 兼容面与纯正规化/结果/错误适配产物交付；Go Client.New、连接、自动发现/路由、重试运行路径延后。生成的原生 Go gRPC stub 可以由真实调用者显式提供上下文调用，不等于完整 KubeMetaClient 已可运行。
- 本轮不改变生产 Region 1 的有限范围、单 voter、fresh-start、按组 revision 或 ensure_linearizable 读屏障。

## 2. 来源与生成布局

| 用途 | 源文件 | Go 出口 | Rust 出口 |
|------|--------|---------|-----------|
| 原生 | `proto/protos/kubemetapb/{meta,error,kv,scheduler}.proto` | `github.com/13eholder/KubeMeta/client/api/kubemetapb` | `proto::kubemetapb` |
| 必要 etcd 派生消息 | `proto/protos/etcdcompat/{mvcc,kv,watch,lease,maintenance,cluster}.proto` | `github.com/13eholder/KubeMeta/client/api/v3/{mvccpb,etcdserverpb}` | 不生成；Rust 生产路径不依赖兼容类型 |
| Go 兼容代码 | `client/go/client/v3/`、`client/go/client/v3/kubernetes/`、`client/go/api/v3/v3rpc/rpctypes/` | 对应相同后缀的自有 import 路径 | 无 |

Go 模块根为 `client/go/go.mod`，module 为 `github.com/13eholder/KubeMeta/client`，Go 基线 1.25。它是现有方向的目录/namespace 细化，不是新增 Go 运行架构。

原生四文件统一 `package kubemeta.v1`，统一 `go_package = "github.com/13eholder/KubeMeta/client/api/kubemetapb;kubemetapb"`。本文件 §3–§6 的 protobuf 块分别是对应文件的完整 schema；字段名、类型和编号只在这里维护。

兼容 schema 是 etcd v3.6.5 的必要依赖闭包，不从本项目已经扩展过 RequestHeader/ResponseHeader 的旧 vendor 文件直接拷贝。保持上游必要字段编号、Go 类型/字段名、enum/oneof，以及影响 Go ABI/生成的 gogo options（marshaler、sizer、nullable 等）；不保留 versionpb/etcd_version、google.api.http、openapiv2 等非生成注解及其无消费者扩展 imports，不引入 auth/version/http/openapi 整套闭包。不得增加 region_id、epoch、peer_id。兼容 protobuf package 改为 `kubemeta.compat.mvccpb`、`kubemeta.compat.etcdserverpb`，逻辑源路径使用 `etcdcompat/`，避免与上游 protobuf descriptor 同名。修改的是源 schema/options，生成物不手改。

兼容六文件的完整字段/大小写/option/import闭包已精确化为 [执行素材](compatibility-materials.md)，作为兼容schema唯一落库输入；native四文件仍只在本契约定义。执行者直接消费成文素材，不再调查上游闭包或重选字段。必要Go字段/helpers/wrapper/结果语义与确切例子见 [执行知识手册](../tasks/execution-handbook.md)。

生成分工：

- 原生 Rust：现有 tonic-prost-build/prost 0.14 与 protoc-bin-vendored，输出仍在 Cargo OUT_DIR；原生 bytes 字段生成 `bytes::Bytes`，避免请求/结果额外深拷贝。
- 原生 Go：protoc-gen-go v1.36.8、protoc-gen-go-grpc v1.5.1；只生成原生 message 与 stub，不注册未来服务。
- 兼容 Go：保留 etcd 的 protoc-gen-gofast v1.3.2 路径和所需 gogo options，不能直接换为现代 Go generator 后让调用者改字段名。无需生成 grpc-gateway/openapi 或无消费者的兼容 RPC stub。
- 工具/依赖固定进 Go module 的工具记录与来源清单；版本、原始路径、裁剪/namespace 修改和许可证必须可追溯。Go 生成物纳入 `client/go/api/`；Rust OUT_DIR 不纳入仓库。

## 3. meta.proto

```protobuf
syntax = "proto3";
package kubemeta.v1;
option go_package = "github.com/13eholder/KubeMeta/client/api/kubemetapb;kubemetapb";

message RegionEpoch {
  uint64 version = 1;
  uint64 conf_ver = 2;
}
message RegionRange {
  optional bytes start_key = 1;
  optional bytes end_key = 2;
}
message Peer {
  uint64 id = 1;
  uint64 store_id = 2;
}
message Store {
  uint64 id = 1;
  string address = 2;
}
enum StoreState {
  STORE_STATE_UNSPECIFIED = 0;
  STORE_STATE_UP = 1;
}
message Region {
  uint64 id = 1;
  RegionRange range = 2;
  RegionEpoch epoch = 3;
  repeated Peer peers = 4;
}
message RegionRoute {
  Region region = 1;
  Peer leader = 2;
  optional uint64 leader_term = 3;
}
message RegionContext {
  uint64 region_id = 1;
  RegionEpoch epoch = 2;
}
message KeyInterval {
  bytes start_key = 1;
  optional bytes end_key = 2;
}
message KeyRange {
  oneof kind {
    bytes point_key = 1;
    KeyInterval interval = 2;
  }
}
```

语义：

- RegionRange 是描述区间，半开 `[start_key, end_key)`；字段 absent 分别表示负/正无界，present 的 bytes 是真实边界。不能用空 bytes 同时表示 absent 和有限边界。
- KeyRange 是请求形状：oneof 必须存在；Point 的 empty key 非法；Interval 的 start_key 非空，present end_key 必须大于 start_key。schema 能表达无界请求，但本轮 Range 只接受已有有限单资源形状，无界请求返回非法请求，不扩展业务能力。
- Region 与 RegionRoute 分离；无 leader 是 `leader` absent，不是伪造 Peer 0；leader_term absent 表示未知，不与数字 0 混用。每个 Region 独立 term，绝不是集群 term。
- peer_id 与 store_id、region_id 不互相替代。受信内部 Peer 身份与元数据 peer_id 矛盾时 fail-fast；外部未验证的 Bootstrap/心跳输入不能直接当受信元数据而触发此规则。
- 本轮静态 Region epoch 为 `(version=1, conf_ver=1)`，作为不可变描述的真实初始协议版本；不增加动态 epoch、peer_id 分配、catalog 或成员变更。KV 上下文不带目标 Peer/term。

## 4. error.proto

```protobuf
syntax = "proto3";
package kubemeta.v1;
option go_package = "github.com/13eholder/KubeMeta/client/api/kubemetapb;kubemetapb";
import "kubemetapb/meta.proto";

message RequestHeader { uint64 cluster_id = 1; }
message ResponseHeader {
  uint64 cluster_id = 1;
  Error error = 2;
}
message Error {
  string message = 1;
  oneof kind {
    InvalidRequest invalid_request = 2;
    RegionNotFound region_not_found = 3;
    RegionMismatch region_mismatch = 4;
    EpochMismatch epoch_mismatch = 5;
    KeyOutOfRegion key_out_of_region = 6;
    NotAdmitted not_admitted = 7;
    ReadUnavailable read_unavailable = 8;
    OutcomeUnknown outcome_unknown = 9;
    FutureRevision future_revision = 10;
    AlreadyBootstrapped already_bootstrapped = 11;
    AddressOccupied address_occupied = 12;
  }
}
message InvalidArgument {
  string field = 1;
  string reason = 2;
}
message ClusterIdMismatch {
  uint64 expected_cluster_id = 1;
  uint64 actual_cluster_id = 2;
}
message InvalidRequest {
  oneof cause {
    InvalidArgument argument = 1;
    ClusterIdMismatch cluster_id_mismatch = 2;
  }
}
message RegionNotFound { uint64 region_id = 1; }
message RegionMismatch {
  uint64 requested_region_id = 1;
  uint64 actual_region_id = 2;
}
message EpochMismatch {
  uint64 region_id = 1;
  RegionEpoch requested_epoch = 2;
  RegionEpoch current_epoch = 3;
}
message KeyOutOfRegion {
  uint64 region_id = 1;
  KeyRange requested_range = 2;
  RegionRange current_range = 3;
}
message NotAdmitted { string reason = 1; }
message ReadUnavailable { string reason = 1; }
message OutcomeUnknown {
  enum Cause {
    CAUSE_UNSPECIFIED = 0;
    CAUSE_TIMEOUT = 1;
    CAUSE_REPLY_LOST = 2;
  }
  Cause cause = 1;
  string reason = 2;
}
message FutureRevision {
  int64 requested_revision = 1;
  int64 current_revision = 2;
}
message AlreadyBootstrapped {
  uint64 store_id = 1;
  uint64 region_id = 2;
  uint64 peer_id = 3;
}
message AddressOccupied {
  string address = 1;
  uint64 owner_store_id = 2;
}
```

规则：

1. 所有业务错误通过响应头，gRPC 返回 OK；codec、消息尺寸、连接、取消和无法形成正常响应的 RPC 本身失败通过 gRPC status，不伪造成功响应。
2. response.header 必须存在。header.error absent 才能读取成功 payload；存在但变体未知/缺失，一律失败。InvalidRequest 的 cause 必须存在；文本只作诊断，不用于重试判定或类别匹配。
3. 成功要求 execution/result 具备完整形状；错误响应不得同时含成功 execution/result。错误不能填假的 revision/raft_term。
4. cluster_id 不匹配属于 InvalidRequest，但结构化原因保留 expected/actual；这里 expected 是服务端配置，actual 是请求值，永不自动重新绑定集群。
5. RegionMismatch 只比较 region_id。PeerMismatch 不属于 schema：受信 peer_id 矛盾在发现处 fail-fast，不返回错误、不重试。
6. NotAdmitted 仅用于确定本次写未生效；ReadUnavailable 仅用于读取等待/屏障失败，不降级成旧视图。OutcomeUnknown 不证明执行成功或失败，不允许重放写。
7. 当前单 voter 普通写的追加前拒绝可以归 NotAdmitted；不能把所有多节点 ForwardToLeader 都归此类。错误字段在发生处可得的诊断必须保留；不得编造连接丢失、leader、DB 原因。
8. RegionNotFound 包括缺失注册和 region_id=0 精确 miss；本轮不把 0 当默认 Region。原生请求 Context 本身 absent 是 InvalidRequest，不猜身份。
9. AlreadyBootstrapped/AddressOccupied 是 Scheduler 协议产物；本轮没有实现者。其他未来错误按新 field number 追加，不预留 PeerMismatch、LeaseNotFound、Compacted、NOT_LEADER 等当前无实现的变体。

## 5. kv.proto

```protobuf
syntax = "proto3";
package kubemeta.v1;
option go_package = "github.com/13eholder/KubeMeta/client/api/kubemetapb;kubemetapb";
import "kubemetapb/meta.proto";
import "kubemetapb/error.proto";

service Kv {
  rpc Range(RangeRequest) returns (RangeResponse);
  rpc CompareAndMutate(CasRequest) returns (CasResponse);
}
message ExecutionMeta {
  uint64 store_id = 1;
  uint64 region_id = 2;
  int64 revision = 3;
  uint64 raft_term = 4;
}
message KeyValue {
  bytes key = 1;
  bytes value = 2;
  int64 create_revision = 3;
  int64 mod_revision = 4;
  int64 version = 5;
}
message RangeRequest {
  RequestHeader header = 1;
  RegionContext context = 2;
  KeyRange range = 3;
  int64 revision = 4;
  int64 limit = 5;
  bool keys_only = 6;
  bool count_only = 7;
}
message RangeResult {
  repeated KeyValue kvs = 1;
  int64 count = 2;
  bool more = 3;
}
message RangeResponse {
  ResponseHeader header = 1;
  ExecutionMeta execution = 2;
  RangeResult result = 3;
}
message CasCondition {
  oneof kind {
    int64 mod_revision = 1;
    int64 version = 2;
  }
}
message DeleteMutation {}
message CasMutation {
  oneof kind {
    bytes put_value = 1;
    DeleteMutation delete = 2;
  }
}
enum CasFailure {
  CAS_FAILURE_UNSPECIFIED = 0;
  CAS_FAILURE_NOTHING = 1;
  CAS_FAILURE_READ_CURRENT = 2;
}
message CasRequest {
  RequestHeader header = 1;
  RegionContext context = 2;
  bytes key = 3;
  CasCondition condition = 4;
  CasMutation mutation = 5;
  CasFailure failure = 6;
}
message AppliedPut { KeyValue current = 1; }
message AppliedDelete { KeyValue previous = 1; }
message FailedNothing {}
message FailedReadCurrent { KeyValue current = 1; }
message CasResult {
  oneof kind {
    AppliedPut applied_put = 1;
    AppliedDelete applied_delete = 2;
    FailedNothing failed_nothing = 3;
    FailedReadCurrent failed_read_current = 4;
  }
}
message CasResponse {
  ResponseHeader header = 1;
  ExecutionMeta execution = 2;
  CasResult result = 3;
}
```

服务完整方法名是 `/kubemeta.v1.Kv/Range`、`/kubemeta.v1.Kv/CompareAndMutate`。不注册 etcd KV/Watch/Lease/Maintenance，也不注册空原生 Watch/Lease/Status 服务。

### 5.1 验证顺序

依次执行：protobuf 解码 → header 存在与 cluster_id 精确相等 → context/epoch 消息存在 → 业务字段/模板合法 → 精确 region_id 查找 → epoch 与不可变描述相等 → Peer region_id 与范围门禁 → permit/执行。

- 缺失 head/context/epoch、未知 failure、缺失 oneof、不支持范围/模板是 InvalidRequest；禁止 panic 或补默认 Region。
- 有效 business shape 的 region_id=0/未注册返回 RegionNotFound。
- epoch 数值用 u64，schema 不把数值 0 解释为“不校验”；与当前 `(1,1)` 不等返回 EpochMismatch，包括客户端值更高的情况，不能把当前值回写成客户端更低的缓存版本。
- 未知 protobuf 普通字段按 protobuf 演进规则保留/忽略，不从中读取 peer_id；未知 enum/oneof 必需值不能当作成功默认。

### 5.2 唯一受支持的 CAS 矩阵

| 条件 | 成功动作 | failure | 约束 |
|------|----------|---------|------|
| ModRevision=0 | Put | Nothing | 创建 |
| ModRevision=n | Put | ReadCurrent | n≥0；包括 n=0 的失败回读形状 |
| ModRevision=n | Delete | ReadCurrent | n>0 |
| Version=n | Put | ReadCurrent | n≥0；journal |

没有其他组合。尤其不接受 ModRevision>0＋Put＋Nothing、Delete＋Nothing、Version＋Delete；不得将 API union 可表示的组合视作已经支持。key 非空；期望值非负；put_value 的 oneof 存在即为 Put，空 value 合法；Lease/prev_kv/ignore flags 根本不在原生消息中。

结果无 succeeded 冗余布尔值：Applied* 表示 compare 成立，Failed* 表示 compare 不成立。FailedReadCurrent.current absent 是正常未命中；AppliedDelete.previous absent 对应领域 no-op，deleted=0，不能编码为删除 1。AppliedPut.current 按领域 Option 编码，缺失时不伪造 KV，也不借此新增未裁定的内部 panic。当前实际 MVCC 成功 Put 返回记录。

## 6. scheduler.proto（仅协议定义）

```protobuf
syntax = "proto3";
package kubemeta.v1;
option go_package = "github.com/13eholder/KubeMeta/client/api/kubemetapb;kubemetapb";
import "kubemetapb/meta.proto";
import "kubemetapb/error.proto";

service Scheduler {
  rpc GetMembers(GetMembersRequest) returns (GetMembersResponse);
  rpc IsBootstrapped(IsBootstrappedRequest) returns (IsBootstrappedResponse);
  rpc Bootstrap(BootstrapRequest) returns (BootstrapResponse);
  rpc AllocId(AllocIdRequest) returns (AllocIdResponse);
  rpc PutStore(PutStoreRequest) returns (PutStoreResponse);
  rpc GetStore(GetStoreRequest) returns (GetStoreResponse);
  rpc GetAllStores(GetAllStoresRequest) returns (GetAllStoresResponse);
  rpc StoreHeartbeat(StoreHeartbeatRequest) returns (StoreHeartbeatResponse);
  rpc RegionHeartbeat(stream RegionHeartbeatRequest) returns (stream RegionHeartbeatResponse);
  rpc Tso(stream TsoRequest) returns (stream TsoResponse);
  rpc GetRegion(GetRegionRequest) returns (GetRegionResponse);
  rpc GetRegionById(GetRegionByIdRequest) returns (GetRegionByIdResponse);
  rpc ScanRegions(ScanRegionsRequest) returns (ScanRegionsResponse);
}
message SchedulerMember { uint64 id = 1; string address = 2; }
message GetMembersRequest {}
message GetMembersResponse {
  ResponseHeader header = 1;
  repeated SchedulerMember members = 2;
  optional uint64 leader_member_id = 3;
}
message IsBootstrappedRequest { RequestHeader header = 1; }
message IsBootstrappedResponse { ResponseHeader header = 1; bool bootstrapped = 2; }
message BootstrapRequest {
  RequestHeader header = 1;
  Store store = 2;
  Region region = 3;
}
message BootstrapResponse { ResponseHeader header = 1; }
message AllocIdRequest { RequestHeader header = 1; uint32 count = 2; }
message AllocIdResponse {
  ResponseHeader header = 1;
  uint64 first_id = 2;
  uint32 count = 3;
}
message PutStoreRequest { RequestHeader header = 1; Store store = 2; }
message PutStoreResponse { ResponseHeader header = 1; }
message GetStoreRequest { RequestHeader header = 1; uint64 store_id = 2; }
message GetStoreResponse { ResponseHeader header = 1; Store store = 2; }
message GetAllStoresRequest { RequestHeader header = 1; }
message GetAllStoresResponse { ResponseHeader header = 1; repeated Store stores = 2; }
message StoreHeartbeatRequest {
  RequestHeader header = 1;
  uint64 store_id = 2;
  uint64 capacity_bytes = 3;
  uint64 available_bytes = 4;
  uint32 replica_count = 5;
}
message StoreHeartbeatResponse {
  ResponseHeader header = 1;
  int64 scheduler_time_unix_ms = 2;
  StoreState store_state = 3;
}
message PeerProgress { uint64 peer_id = 1; optional uint64 matched_index = 2; }
message RegionHeartbeatRequest {
  RequestHeader header = 1;
  Region region = 2;
  Peer leader = 3;
  uint64 leader_term = 4;
  int64 watermark = 5;
  int64 compact_revision = 6;
  optional uint64 leader_last_log_index = 7;
  repeated PeerProgress progress = 8;
}
message RegionHeartbeatResponse { ResponseHeader header = 1; uint64 region_id = 2; }
message TsoRequest {
  RequestHeader header = 1;
  uint32 count = 2;
  bool peek = 3;
  int64 min_revision = 4;
}
message TsoResponse {
  ResponseHeader header = 1;
  int64 first_revision = 2;
  uint32 count = 3;
  int64 current_revision = 4;
}
message GetRegionRequest { RequestHeader header = 1; bytes key = 2; }
message GetRegionResponse { ResponseHeader header = 1; RegionRoute route = 2; }
message GetRegionByIdRequest { RequestHeader header = 1; uint64 region_id = 2; }
message GetRegionByIdResponse { ResponseHeader header = 1; RegionRoute route = 2; }
message ScanRegionsRequest {
  RequestHeader header = 1;
  optional bytes start_key = 2;
  optional bytes end_key = 3;
  uint32 limit = 4;
}
message ScanRegionsResponse {
  ResponseHeader header = 1;
  repeated RegionRoute routes = 2;
  bool more = 3;
}
```

这些是 wire 结果含义，不是在本轮承诺运行实现：

| 方法 | 字段含义/最低语义 |
|------|------------------|
| GetMembers | 唯一不校验请求 cluster_id 的发现调用；members 为 Scheduler 身份/地址，不是 Raft Peer；header.cluster_id 用于后续绑定 |
| IsBootstrapped | 返回标记，不创建 Region |
| Bootstrap | Store/Region/唯一初始 Peer 的三元组幂等 CAS；外部消息必须先验证，不能直接作为受信 metadata；不同胜出记录返回 AlreadyBootstrapped |
| AllocId | count 1–1000；成功区间 `[first_id, first_id+count)`；store/region/peer 共用序列；不复用，缺号合法；不是 revision |
| PutStore | 同 ID 注册/地址更新；地址被其他 ID 占用返回 AddressOccupied；不预定义离线/墓碑状态 |
| GetStore | store absent 表示未找到，不能填地址为空的伪 Store |
| GetAllStores | 返回已有 Store，按 ID 递增，不创造默认节点 |
| StoreHeartbeat | capacity/available 为 data_dir 所在文件系统总/可用 bytes，replica_count 为已登记副本数；时钟为 Unix 毫秒。响应回带 store_state：注册生命周期状态，不是心跳软存活标记；当前子集成功状态仅 UP，UNSPECIFIED/未知值不能当 UP，OFFLINE/TOMBSTONE 随 RemoveStore 后续追加。本轮无容量策略、采样、状态或时钟实现 |
| RegionHeartbeat | leader/term、同组 watermark、compact_revision、日志 index/匹配进度来自同一组视图；unknown index 用 absent；响应只确认 region_id，无调度字段。请求按流顺序处理，每请求一个同序响应；错误不被当成功确认 |
| Tso | 非 peek 时 count 1–1000，分配连续区间，current_revision 是本次原子取号后的快照；peek 必须 count=0，只返回 current_revision。两者 min_revision≥0，推高下界后回答；不预取、不让客户端取号。本轮只定义 schema，不改变实际 MVCC |
| GetRegion/GetRegionById | route absent 表示缓存未命中；route 存在而 leader absent 表示 Region 已知、leader 未知。空查询 key 是元数据定位边界，不等于 KV 接受空 key |
| ScanRegions | 请求半开区间，absent 上下界为无界；返回与区间相交的 Region，按下界递增。limit=0 不限；more 表示限额外仍有相交 Region；不能遗漏覆盖 start_key 的 Region。仅元数据查询可跨 Region，不扩展 KV 多 Region 能力 |

后续运行阶段必须分别补齐持久化/纯内存范围、时钟与容量策略、实际错误来源和流生命周期的 Spec；本轮不创建空 Scheduler handler，不用此表当作其已验证实现。未知未来错误变体仍按 §4 的非成功规则处理。

## 7. 必要 Go ABI 与复制闭包

### 7.1 包替换规则

仅替换以下业务 import 前缀，不改调用表达式：

| 上游 | 自有 |
|------|------|
| `go.etcd.io/etcd/client/v3` | `github.com/13eholder/KubeMeta/client/client/v3` |
| `go.etcd.io/etcd/api/v3` | `github.com/13eholder/KubeMeta/client/api/v3` |

调用者使用的 client/pkg/v3 transport 等无业务执行的工具可继续作为固定版本依赖，不为了复制 SDK 再复制整个 client/pkg。pb、mvccpb、rpctypes 都必须一致替换，不能把本地派生消息伪装为上游类型别名。

### 7.2 五方法包装（完整签名）

```go
type Interface interface {
    Get(ctx context.Context, key string, opts GetOptions) (GetResponse, error)
    List(ctx context.Context, prefix string, opts ListOptions) (ListResponse, error)
    Count(ctx context.Context, prefix string, opts CountOptions) (int64, error)
    OptimisticPut(ctx context.Context, key string, value []byte, expectedRevision int64, opts PutOptions) (PutResponse, error)
    OptimisticDelete(ctx context.Context, key string, expectedRevision int64, opts DeleteOptions) (DeleteResponse, error)
}
type GetOptions struct { Revision int64 }
type ListOptions struct { Revision int64; Limit int64; Continue string }
type CountOptions struct{}
type PutOptions struct { GetOnFailure bool; LeaseID clientv3.LeaseID }
type DeleteOptions struct { GetOnFailure bool }
type GetResponse struct { KV *mvccpb.KeyValue; Revision int64 }
type ListResponse struct { Kvs []*mvccpb.KeyValue; Count int64; Revision int64 }
type PutResponse struct { KV *mvccpb.KeyValue; Succeeded bool; Revision int64 }
type DeleteResponse struct { KV *mvccpb.KeyValue; Succeeded bool; Revision int64 }
```

`kubernetes.Client` 的必要结构必须完整保留：匿名嵌入提供 Ctx/Endpoints/Watch/RequestProgress/Close 等必要提升方法，命名字段提供 `client.Kubernetes.Get/...` 访问及调用者替换包装的能力。

```go
type Client struct {
    *clientv3.Client
    Kubernetes Interface
}
```

`kubernetes.New(cfg clientv3.Config) (*Client, error)` 签名不改；未来返回成功时必须设置 `kc.Kubernetes = kc`，字段不能改成私有或只读。本轮下层 `clientv3.New` 明确 panic，不把该初始化规则宣称为成功构造已经实现。CountOptions 是上游消费者所需声明，不是为未来扩展新建的空业务模块。

### 7.3 client/v3 的最小方法集合

| 归属 | 必需签名 |
|------|----------|
| 构造 | `New(Config) (*Client, error)` |
| Client | `Close() error`、`Ctx() context.Context`、`Endpoints() []string` |
| KV | `Get(context.Context, string, ...OpOption) (*GetResponse,error)`、`Txn(context.Context) Txn`、`Compact(context.Context,int64,...CompactOption) (*CompactResponse,error)` |
| Txn | `If(...Cmp) Txn`、`Then(...Op) Txn`、`Else(...Op) Txn`、`Commit() (*TxnResponse,error)` |
| Watcher | `Watch(context.Context,string,...OpOption) WatchChan`、`RequestProgress(context.Context) error`、`Close() error` |
| Lease | `Grant(context.Context,int64) (*LeaseGrantResponse,error)` |
| Maintenance | `Status(context.Context,string) (*StatusResponse,error)` |
| Cluster | `MemberList(context.Context,...OpOption) (*MemberListResponse,error)`、`MemberAdd(context.Context,[]string) (*MemberAddResponse,error)`、`MemberAddAsLearner(context.Context,[]string) (*MemberAddResponse,error)`、`MemberRemove(context.Context,uint64) (*MemberRemoveResponse,error)`、`MemberPromote(context.Context,uint64) (*MemberPromoteResponse,error)` |

Client 必须保留对应 KV/Watcher/Lease/Maintenance/Cluster 字段及方法提升关系，Client.Close 自身明确声明，不能因两个嵌入 Close 产生歧义。未使用的裸 Put/Delete/Do、Auth、额外 Cluster/Maintenance/Lease 方法不为完整接口而复制。

必需构造/辅助符号为：Cmp、Compare、Version、ModRevision、Op、OpOption、OpGet、OpPut、OpDelete、GetPrefixRangeEnd、WithRange、WithPrefix、WithRev、WithLimit、WithCountOnly、WithKeysOnly、WithLease、WithPrevKV、WithProgressNotify、WithCreatedNotify、WithRequireLeader、CompactOption/WithCompactPhysical；声明与必要转译闭包按上游签名保留。WithLease 非零、WithPrevKV 真值等不支持参数不能被丢弃；在可返回 error 的执行/正规化入口拒绝。

结果闭包包括 GetResponse/TxnResponse/CompactResponse 的上游 named type 关系、LeaseID/NoLease、LeaseGrantResponse 的嵌入 Header/ID/TTL/Error、StatusResponse、Member*Response/Member，以及 WatchChan/Event/WatchResponse、EventTypePut/Delete、WatchResponse.Err/IsProgressNotify、Event.IsCreate/IsModify。公共字段、指针/值、oneof case 与枚举名称按 etcd v3.6.5 保留，不重写成自有无关 DTO。

Config 复制上游声明，保留 Endpoints、AutoSyncInterval、DialTimeout、DialKeepAliveTime/Timeout、MaxCallSendMsgSize/RecvMsgSize、TLS、Username/Password、RejectOldCluster、DialOptions、Context、Logger/LogConfig、PermitWithoutStream、MaxUnaryRetries、BackoffWaitBetween、BackoffJitterFraction 的类型与必要 JSON tags；复制声明不等于本轮执行其中的连接/认证/重试语义。

### 7.4 本轮 Go 运行边界

- 纯 options/范围构造、受限事务正规化、结果/错误适配是真实现，不返回伪成功；验证行为靠合法与非法形状、结果语义和明确映射。
- 完整 Client.New/连接/Ctx/Endpoints/Close 运行及由它派发的网络 Get/Txn 不在本轮运行验收；保留源码声明的不可用入口调用即明确 panic，不留空返回或 nil 接口意外 panic 作为替代。
- 无服务端能力的 Watch/RequestProgress/Compact/Grant/Status/Member* 运行入口按用户要求明确 panic；不得用关闭空 channel、成功 nil、默认 header 或本地假 leader 代替。
- 上述 panic 入口不安排 trivial 永久测试，不宣称完整 K8s 可运行。必要 ABI 用编译原调用者/编译见证验证，而不是改其表达式、反射计数字段或源码文本匹配。

### 7.5 复制来源清单

| 上游文件/范围 | 本地用途 |
|---------------|----------|
| `client/v3/kubernetes/interface.go` | 五方法、options、结果声明 |
| `client/v3/kubernetes/client.go` | 包装结果行为与必要方法提升；替换通用 etcd 远端执行依赖 |
| `client/v3/{kv,txn,op,compare,compact_op,ctx,config,client}.go` 的必要符号 | ABI、构造/正规化、上下文 marker、Config 与 Client 声明；不搬完整 retry/balancer/runtime |
| `client/v3/{watch,lease,maintenance,cluster}.go` 的已列声明/纯结果方法 | panic 能力边界所需类型，不复制后台 watch/keepalive 等 loop |
| `api/{mvccpb/kv.proto,etcdserverpb/rpc.proto}` 的闭包 | 必要消息/enum/oneof，拆为上述六文件；不保留无消费者 RPC 服务 |
| `api/v3rpc/rpctypes/error.go` 的必要错误/识别函数 | 与调用者需要的 Err* 值及 gRPC 类别兼容；不以描述文本判定原生错误 |
| 上游 LICENSE/版权头、gogo option 依赖 | 固定来源与生成必需依赖，非无用途兼容模块 |

删除旧 etdc Rust 服务及生成消费者后，原来的 etdc/auth/version Rust 出口不保留 re-export/shim；旧源文件有消费者迁入兼容闭包则迁移，无消费者才删除，不能顺手删除无关代码。

## 8. 结果转换规则

| 原生结果 | 兼容结果 |
|----------|----------|
| Range | pb.RangeResponse 的 kvs/count/more；Header 的 cluster/member/revision/term 分别来自 common header、execution.store_id、execution.revision/raft_term；不加 region 字段 |
| AppliedPut | TxnResponse.Succeeded=true，一个 ResponsePut，PrevKv=nil；不因为原生含 current 而向上游不填的包装 KV 擅自填值 |
| AppliedDelete | Succeeded=true，一个 ResponseDeleteRange；deleted 为 previous 存在性 0/1，PrevKvs 空；不把 no-op 编成 1 |
| FailedNothing | Succeeded=false，responses 空 |
| FailedReadCurrent | Succeeded=false，一个 ResponseRange；current absent 时 kvs 空/count=0，否则一条/count=1；more=false |

外层与嵌套兼容 Header 的事实必须一致。KeyValue 的 lease=0 仅表达本轮无 lease；KeysOnly 保留实际 KV 元数据并返回空 value，不把未命中包装为全零 KV。Get 未命中 KV=nil；List.Count 是总匹配数，不是页长。Get/List 的包装 Revision 恒取 RangeResponse.Header.Revision，即本次 execution.revision 的当前 H；OptimisticPut/Delete 的包装 Revision 恒取 TxnResponse.Header.Revision，即本次 CAS outcome revision。无论指定历史 R 与否都不能用请求 R 覆盖包装 Revision；请求 R 只控制 KV 历史版本。

CAS Outcome revision 只在真实 Put/Delete keyspace change 后递增；失败回读使用同次 compare 的 current，不发第二次 Get。历史 Range 的 execution.revision 是本次发布视图的当前 revision，不是请求历史 R；指定 R 与此值不可混用。

## 9. 错误处置与公开映射

顺序是读取 error → 识别确定性/可恢复性 → 必要修复与有限重试 → 最终公开映射。当前没有完整客户端循环，实现阶段不可用空缓存表演成功重路由。

| 原生类型 | 写确定性与内部处置契约 | 最终公开类别 |
|----------|------------------------|--------------|
| InvalidRequest.argument：空 key | 未执行，不重试 | rpctypes.ErrEmptyKey |
| 其他 InvalidRequest.argument | 未执行，不重试 | gRPC InvalidArgument |
| InvalidRequest.cluster_id_mismatch | 未执行，永久拒绝，不重新绑定 | rpctypes.ErrClusterIDMismatch |
| RegionNotFound/RegionMismatch/EpochMismatch/KeyOutOfRegion | 在 admission 前拒绝；目标客户端刷新相关元数据后有限重试，不能单凭名称猜可恢复 | 路由耗尽按原因给 Unavailable/FailedPrecondition；内部派发身份仍矛盾时可给 Internal，不伪装业务成功 |
| NotAdmitted | 确定未生效，预算内可重试 | gRPC Unavailable；有真实更具体原因时才使用相应 etcd sentinel |
| ReadUnavailable | 没有成功读结果，预算内可重试，不返回旧数据 | gRPC Unavailable |
| FutureRevision | 非业务可用版本，不靠重试掩盖 | rpctypes.ErrFutureRev |
| OutcomeUnknown.cause=TIMEOUT | 未知，不重放 | DeadlineExceeded/对应实际 context deadline error |
| OutcomeUnknown.cause=REPLY_LOST | 未知，不重放，不编造超时 | gRPC Unknown，说明可能已生效 |
| OutcomeUnknown.cause=UNSPECIFIED/未知数值 | 原因缺失或本版未知，仍是未知，不视为成功、不重放、不编造超时 | gRPC Unknown，保留可得诊断；服务端不得主动省略已知真实原因 |
| 未知变体/非法响应，或已发出写后的传输失败 | 写保守未知，不重放；读可按预算处理 | 有实际依据的传输 error 或 gRPC Unknown/Internal，不新增公开 NativeError/ErrOutcomeUnknown |
| AlreadyBootstrapped/AddressOccupied | 由未来 Store→Scheduler 调用者处理，不向 KV 调用者假映射 | 控制面结构化结果；本轮无运行调用者 |

直接返回对应的兼容 sentinel，避免普遍包裹破坏既有 `err == Err*`；保留实际可得诊断但不按错误字符串推断原生类别。header.cluster_id 与绑定集群不符也是永久拒绝，不能在错误响应上更新绑定。

## 10. 演进与验证边界

- 本轮从未发布的旧实验 wire 做 clean cutover，不新增双协议升级桥；未来本 native v1 只追加字段，不复用编号。删除字段时 reserved 名称/编号。
- 原生 schema 的语法/依赖由真实 protoc 编译验证；这不证明业务语义或 Go ABI。
- 兼容生成必须以实际必要调用点编译验证，尤其 gogo/现代 generator 的 Go 字段区别、Client 方法提升与 helper 签名；不凭 protobuf wire 相似宣称 drop-in。
- 用户确认本 Spec/API 后才进入 Plan/Task/代码；reviewer 同意仅为审查门禁，不代替用户批准，也不宣称 Stage 已封版。
