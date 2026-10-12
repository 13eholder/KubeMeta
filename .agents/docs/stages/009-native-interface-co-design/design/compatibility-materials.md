# 兼容消息执行素材：无需重新调查的六文件定义

**修订**：v1，2026-10-11。主模型已核实 etcd v3.6.5 来源、字段、注解和依赖闭包；本文件将 API §2/§7 的必要兼容 schema 精确化，供执行者直接落库，不把闭包选择留给 worker。

## 使用规则

先读 [执行手册](../tasks/execution-handbook.md)，再读 [API 契约](native-api-contract.md) 的 ABI/结果规则。下面六块分别写到 `proto/protos/etcdcompat/` 对应文件。字段、大小写、编号、enum/oneof 与Go初始ism都已经确定，不需要去 ../etcd 或 ../kubernetes 查证。来源只用于追溯，不是阅读作业。

- 兼容消息不是原生 RPC；不注册任何 etdc 服务，不加 header.region_id/epoch/peer_id。
- 每文件保留有用的gogo生成options；rpc同包文件只保marshaler/unmarshaler，mvcc另外保sizer/getters/enum-prefix差异。
- 唯一额外import是自有闭包和现有 `proto/protos/gogoproto/gogo.proto` 生成选项素材。不要复制versionpb/authpb/google.api/openapi扩展。
- 生成用gofast v1.3.2，不手改pb.go。源命名ID/TTL/peerURLs/dbSize等照写，不能现代化为Id/Ttl/peer_urls；否则Go字段形状变化。
- RequestOp/ResponseOp内nested Txn消息只是保留必要兼容DTO的形状，正规化必须拒绝嵌套；不等于通用执行器。

## 1. mvcc.proto（TASK-004）

```protobuf
syntax = "proto3";
package kubemeta.compat.mvccpb;
option go_package = "github.com/13eholder/KubeMeta/client/api/v3/mvccpb;mvccpb";
import "gogoproto/gogo.proto";
option (gogoproto.marshaler_all) = true;
option (gogoproto.sizer_all) = true;
option (gogoproto.unmarshaler_all) = true;
option (gogoproto.goproto_getters_all) = false;
option (gogoproto.goproto_enum_prefix_all) = false;
message KeyValue {
  bytes key = 1;
  int64 create_revision = 2;
  int64 mod_revision = 3;
  int64 version = 4;
  bytes value = 5;
  int64 lease = 6;
}
message Event {
  enum EventType { PUT = 0; DELETE = 1; }
  EventType type = 1;
  KeyValue kv = 2;
  KeyValue prev_kv = 3;
}
```

Go常量为 `mvccpb.PUT`/`DELETE`，Event/Kv/PrevKv指针形状必须保持；不要把它们改成现代native字段类型。

## 2. kv.proto（TASK-004）

```protobuf
syntax = "proto3";
package kubemeta.compat.etcdserverpb;
option go_package = "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb;etcdserverpb";
import "gogoproto/gogo.proto";
import "etcdcompat/mvcc.proto";
option (gogoproto.marshaler_all) = true;
option (gogoproto.unmarshaler_all) = true;
message ResponseHeader {
  uint64 cluster_id = 1;
  uint64 member_id = 2;
  int64 revision = 3;
  uint64 raft_term = 4;
}
message RangeRequest {
  enum SortOrder { NONE = 0; ASCEND = 1; DESCEND = 2; }
  enum SortTarget { KEY = 0; VERSION = 1; CREATE = 2; MOD = 3; VALUE = 4; }
  bytes key = 1;
  bytes range_end = 2;
  int64 limit = 3;
  int64 revision = 4;
  SortOrder sort_order = 5;
  SortTarget sort_target = 6;
  bool serializable = 7;
  bool keys_only = 8;
  bool count_only = 9;
  int64 min_mod_revision = 10;
  int64 max_mod_revision = 11;
  int64 min_create_revision = 12;
  int64 max_create_revision = 13;
}
message RangeResponse {
  ResponseHeader header = 1;
  repeated kubemeta.compat.mvccpb.KeyValue kvs = 2;
  bool more = 3;
  int64 count = 4;
}
message PutRequest {
  bytes key = 1;
  bytes value = 2;
  int64 lease = 3;
  bool prev_kv = 4;
  bool ignore_value = 5;
  bool ignore_lease = 6;
}
message PutResponse { ResponseHeader header = 1; kubemeta.compat.mvccpb.KeyValue prev_kv = 2; }
message DeleteRangeRequest { bytes key = 1; bytes range_end = 2; bool prev_kv = 3; }
message DeleteRangeResponse {
  ResponseHeader header = 1;
  int64 deleted = 2;
  repeated kubemeta.compat.mvccpb.KeyValue prev_kvs = 3;
}
message RequestOp {
  oneof request {
    RangeRequest request_range = 1;
    PutRequest request_put = 2;
    DeleteRangeRequest request_delete_range = 3;
    TxnRequest request_txn = 4;
  }
}
message ResponseOp {
  oneof response {
    RangeResponse response_range = 1;
    PutResponse response_put = 2;
    DeleteRangeResponse response_delete_range = 3;
    TxnResponse response_txn = 4;
  }
}
message Compare {
  enum CompareResult { EQUAL = 0; GREATER = 1; LESS = 2; NOT_EQUAL = 3; }
  enum CompareTarget { VERSION = 0; CREATE = 1; MOD = 2; VALUE = 3; LEASE = 4; }
  CompareResult result = 1;
  CompareTarget target = 2;
  bytes key = 3;
  oneof target_union {
    int64 version = 4;
    int64 create_revision = 5;
    int64 mod_revision = 6;
    bytes value = 7;
    int64 lease = 8;
  }
  bytes range_end = 64;
}
message TxnRequest { repeated Compare compare = 1; repeated RequestOp success = 2; repeated RequestOp failure = 3; }
message TxnResponse { ResponseHeader header = 1; bool succeeded = 2; repeated ResponseOp responses = 3; }
message CompactionRequest { int64 revision = 1; bool physical = 2; }
message CompactionResponse { ResponseHeader header = 1; }
```

Go oneof case名保持 `RequestOp_RequestRange/RequestPut/RequestDeleteRange/RequestTxn`、`ResponseOp_ResponseRange/ResponsePut/ResponseDeleteRange/ResponseTxn`、`Compare_ModRevision/Version` 等；nil与case-zero不同。留出的不支持字段是拒绝的依据，不能先删除/丢弃让非法options悄悄变合法。

## 3. watch.proto（TASK-005）

```protobuf
syntax = "proto3";
package kubemeta.compat.etcdserverpb;
option go_package = "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb;etcdserverpb";
import "gogoproto/gogo.proto";
import "etcdcompat/kv.proto";
import "etcdcompat/mvcc.proto";
option (gogoproto.marshaler_all) = true;
option (gogoproto.unmarshaler_all) = true;
message WatchRequest {
  oneof request_union {
    WatchCreateRequest create_request = 1;
    WatchCancelRequest cancel_request = 2;
    WatchProgressRequest progress_request = 3;
  }
}
message WatchCreateRequest {
  enum FilterType { NOPUT = 0; NODELETE = 1; }
  bytes key = 1;
  bytes range_end = 2;
  int64 start_revision = 3;
  bool progress_notify = 4;
  repeated FilterType filters = 5;
  bool prev_kv = 6;
  int64 watch_id = 7;
  bool fragment = 8;
}
message WatchCancelRequest { int64 watch_id = 1; }
message WatchProgressRequest {}
message WatchResponse {
  ResponseHeader header = 1;
  int64 watch_id = 2;
  bool created = 3;
  bool canceled = 4;
  int64 compact_revision = 5;
  string cancel_reason = 6;
  bool fragment = 7;
  repeated kubemeta.compat.mvccpb.Event events = 11;
}
```

## 4. lease.proto（TASK-005）

```protobuf
syntax = "proto3";
package kubemeta.compat.etcdserverpb;
option go_package = "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb;etcdserverpb";
import "gogoproto/gogo.proto";
import "etcdcompat/kv.proto";
option (gogoproto.marshaler_all) = true;
option (gogoproto.unmarshaler_all) = true;
message LeaseGrantRequest { int64 TTL = 1; int64 ID = 2; }
message LeaseGrantResponse { ResponseHeader header = 1; int64 ID = 2; int64 TTL = 3; string error = 4; }
```

## 5. maintenance.proto（TASK-005）

```protobuf
syntax = "proto3";
package kubemeta.compat.etcdserverpb;
option go_package = "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb;etcdserverpb";
import "gogoproto/gogo.proto";
import "etcdcompat/kv.proto";
option (gogoproto.marshaler_all) = true;
option (gogoproto.unmarshaler_all) = true;
message StatusRequest {}
message StatusResponse {
  ResponseHeader header = 1;
  string version = 2;
  int64 dbSize = 3;
  uint64 leader = 4;
  uint64 raftIndex = 5;
  uint64 raftTerm = 6;
  uint64 raftAppliedIndex = 7;
  repeated string errors = 8;
  int64 dbSizeInUse = 9;
  bool isLearner = 10;
  string storageVersion = 11;
  int64 dbSizeQuota = 12;
  DowngradeInfo downgradeInfo = 13;
}
message DowngradeInfo { bool enabled = 1; string targetVersion = 2; }
```

DowngradeInfo因Status结构依赖必须保留，不意味着实现Downgrade；不要由执行者重新裁剪这个字段导致Go结构不同。

## 6. cluster.proto（TASK-005）

```protobuf
syntax = "proto3";
package kubemeta.compat.etcdserverpb;
option go_package = "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb;etcdserverpb";
import "gogoproto/gogo.proto";
import "etcdcompat/kv.proto";
option (gogoproto.marshaler_all) = true;
option (gogoproto.unmarshaler_all) = true;
message Member { uint64 ID = 1; string name = 2; repeated string peerURLs = 3; repeated string clientURLs = 4; bool isLearner = 5; }
message MemberAddRequest { repeated string peerURLs = 1; bool isLearner = 2; }
message MemberAddResponse { ResponseHeader header = 1; Member member = 2; repeated Member members = 3; }
message MemberRemoveRequest { uint64 ID = 1; }
message MemberRemoveResponse { ResponseHeader header = 1; repeated Member members = 2; }
message MemberListRequest { bool linearizable = 1; }
message MemberListResponse { ResponseHeader header = 1; repeated Member members = 2; }
message MemberPromoteRequest { uint64 ID = 1; }
message MemberPromoteResponse { ResponseHeader header = 1; repeated Member members = 2; }
```

## 已核实来源与禁止额外调查

来源是 etcd v3.6.5 `api/mvccpb/kv.proto` 与 `api/etcdserverpb/rpc.proto` 的上述完整闭包。原RPC包含version/auth/http/openapi注解，本文件已给出去除后的确切目标；worker只写所列文件并真实生成，不能再判断“还需要哪些消息”。

源码事实与作用：gofast生成保留ID/TTL/camel字段、gogo旧Message接口及oneof形状，native现代Go生成不取代它。变更Go public形状必须停止交主模型，不在worker中重查外部库或扩大闭包。可读取自身目标文件/现有gogo.proto作为编辑/编译输入，不把它当研究目标。

本素材尚未落成生产schema；后续真实生成/调用者编译是验收，不是调查接口语义。当前本文件中的消息presence/flags与原native分开，所有运行业务仍受7C限制。
