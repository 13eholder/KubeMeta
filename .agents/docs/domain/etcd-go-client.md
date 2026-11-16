# Kubernetes v1.35.5 存储层与 etcd v3.6.5 客户端契约

**最后核实**：2026-12-10

## 适用范围与证据来源

### 适用版本与核实方法

- **Kubernetes 基线**：`v1.35.5`，核心核实路径为 `staging/src/k8s.io/apiserver/pkg/storage/etcd3`、`staging/src/k8s.io/apiserver/pkg/storage/cacher`、`staging/src/k8s.io/apiserver/pkg/server/options/etcd.go`、`staging/src/k8s.io/apiserver/pkg/server/storage/storage_factory.go`、`staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go` 与 `staging/src/k8s.io/apiserver/pkg/storage/feature/feature_support_checker.go`。
- **etcd 与客户端依赖基线**：etcd `v3.6.5`（`client/v3`、`client/v3/kubernetes`、`api/v3rpc/rpctypes`、`api/etcdserverpb/rpc.proto`、`api/go.mod`、`scripts/genproto.sh`）、`github.com/gogo/protobuf v1.3.2`，以及本仓自研兼容客户端（`client/go/go.mod`）固定的 `google.golang.org/grpc v1.65.0`（`grpc-go` `clientconn.go`、`internal/transport/http2_client.go`）。
- **上游源码与本地实测核实**（2026-10-11、2026-10-31、2026-12-10）：直接只读审查上述固定版本标签的上游源码、核对本仓 `client/go` 与 `server/src/service/kv/convert.rs`，并在真实三 Store 集群上执行共享连接取消回归验证。
- **外部文章与真实流量双源交叉核实**（2026-12-10 逐项核对原文）：
  - **文章元数据**：作者 `13eholder`，标题《[KubeFoundation-K8S使用的Etcd api-subset 分析](https://13eholder.github.io/2026/12/03/KubeFoundation-K8S%E4%BD%BF%E7%94%A8%E7%9A%84Etcd%20api-subset%20%E5%88%86%E6%9E%90/)》，发布日期 `2026-12-03`，配套工具集 `13eholder/etcd_k8s_toolkit`。
  - **交叉方法**：将 `kube-apiserver` 存储层静态源码审查与 `etcd-proxy` 截流抓取的两份真实 `jsonl` 请求日志（合计 70+ 万条请求）交叉印证：
    1. **Sonobuoy Conformance**：社区全量一致性测试，覆盖全功能路径实际触达的接口、字段与错误分支；
    2. **KWOK Density**：通过 `KWOK` 启动 `2,000` 个虚拟节点、`ClusterLoader2` 压测 `40,000` 个 `Pod` 收敛全过程（`38.5` 分钟窗口内记录 `535,702` 次 `Put`），提取大规模控制面的键分布、对象体积与热点覆写特征。
- **证据分层**：下文严格区分**源码事实**（固定版本源码与协议定义直接确立的行为）、**实验观察**（`etcd-proxy` 截流统计与本仓三 Store 集群实测现象）、**推断**（由控制面机制与协议语义导出的成因或工程约束）与**文章观点**（作者关于架构路线与存储布局取舍的判断）。

### 成立条件与不保证事项

- 标准 Kubernetes 控制面中只有 `kube-apiserver` 直接访问 etcd，本文结论聚焦默认不透明序列化（Protobuf / JSON）路径下 `kube-apiserver` 存储栈的运行期行为。
- **不保证事项**：本文未覆盖 KMS / 信封静态数据加密扩展、未覆盖 etcd 原生 RBAC 鉴权（控制面组件间认证走传输层 TLS），亦不含 `kubeadm` 部署或运维内置托管 etcd 集群时的成员管理操作。升级 Kubernetes 次版本、变更存储特性门控或切换 `grpc-go` 版本时须重新核实。KubeMeta 对外协议范围与当前实现状态由 [API 子集](../architecture/api-subset.md) 唯一裁定。

---

## 服务子集、元数据消费边界与 Revision 单调性契约

### 四服务最小 RPC 调用面与 `client/v3/kubernetes` 窄接口

- **源码事实与实验观察**（K8s `v1.35.5` `storage/etcd3` + Sonobuoy Conformance / KWOK Density 70+ 万条请求日志）：`clientv3.Client` 暴露 `Cluster`、`KV`、`Lease`、`Watcher`、`Auth`、`Maintenance` 6 组服务；`kube-apiserver` 运行时仅调用 `KV`、`Watcher`、`Lease`、`Maintenance` 4 组服务，实际消费 **5 个一元 RPC**（`KV.Range`、`KV.Txn`、`KV.Compact`、`Lease.LeaseGrant`、`Maintenance.Status`）与 **1 个双向流式 RPC**（`Watcher.Watch`）。`Auth` 服务运行时零调用；`Cluster` 服务仅在 `kubeadm` 托管运维内置 etcd 集群成员时调用，独立外部存储后端无调用。
- **源码事实**（etcd `v3.6.5` [`client/v3/kubernetes/interface.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/interface.go)、[`client/v3/kubernetes/client.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/client.go)）：K8s `v1.35.5` 已将常规业务 KV 存取收口至 `kubernetes.Interface` 的 5 个方法：`Get`、`List`、`Count`、`OptimisticPut`、`OptimisticDelete`。`kubernetes.Client` 匿名嵌入 `*clientv3.Client` 并额外公开自引用字段 `Kubernetes Interface`（`New` 内部调用 `clientv3.New` 并设置 `client.Kubernetes = client`）；`PutOptions.LeaseID` 引用 `clientv3.LeaseID`，读方法调用 `clientv3.KV`，乐观写调用 `clientv3.KV.Txn` 通用构造器。`Get` 与 `List` 返回包装中的 `Revision` 直接取自 `RangeResponse.Header.Revision`，即便 `opts.Revision > 0` 指定了历史版本，包装结果仍保留响应头携带的当前最新 `Revision`。
- **推断（工程约束）**：向 `kube-apiserver` 提供 drop-in 兼容客户端时，公开类型需保留 `Kubernetes` 字段与方法提升，区分请求侧历史快照目标 `opts.Revision` 与响应侧最新水位 `Header.Revision`；替换底层传输时，单次乐观写的“条件比较 + 变更 + 失败回读”必须在一次原子 RPC 内完成，避免直接拷贝上游实现带入完整 `*clientv3.Client` 传输栈或拆分为多轮独立请求。

### 通用元数据字段消费边界与 `CreateRevision` 跨层核实

- **源码事实**（etcd `v3.6.5` `api/etcdserverpb/rpc.proto`、`api/mvccpb/kv.proto`；K8s `v1.35.5` `staging/src/k8s.io/apiserver/pkg/storage/etcd3`）：
  - **`ResponseHeader`**：`kube-apiserver` 存储层仅读取 `revision`，作为 `LIST` 响应 `ResourceVersion`（RV）与 `Watch` 起始同步位点的唯一依据；`cluster_id`、`member_id`、`raft_term` 在 `kube-apiserver` 存储层中未读取。
  - **`KeyValue`**：业务路径读取 `key`、`value`（不透明序列化字节流，原样持久化与返回）与 `mod_revision`（经 `api_object_versioner.go` 直接映射为 `metadata.resourceVersion` 用于乐观并发控制 OCC）；`version`（单键当前存活周期内的修改计数，首次创建为 `1`）在业务对象路径未消费，全仓仅压缩协调键 `compact_rev_key` 读取并用于 `Version` CAS；读侧返回的 `lease` 字段未读取。
  - **`create_revision` 跨层交叉核实**：`kube-apiserver` 的 KV 读写路径（`Get`/`List`/`Txn`）不直接读取 `KeyValue.CreateRevision`；但在 Watch 事件转换路径中，`staging/src/k8s.io/apiserver/pkg/storage/etcd3/event.go`（`parseEvent`）调用 `clientv3.Event.IsCreate()` 区分 `watch.Added` 与 `watch.Modified` 事件，而 `client/v3/watch.go`（及本仓 [`client/go/client/v3/watch.go`](../../../client/go/client/v3/watch.go)）中 `Event.IsCreate()` 定义为 `e.Type == EventTypePut && e.Kv.CreateRevision == e.Kv.ModRevision`。因此承载 Watch 的 MVCC 状态机与事件编码必须在键首次创建时置 `create_revision == mod_revision`，在原地更新时保持原 `create_revision` 不变。

### 按 `GroupResource` 隔离客户端与 Revision 单调非连续契约

- **源码事实**（K8s `v1.35.5` 存储工厂链路）：
  1. `staging/src/k8s.io/apiserver/pkg/server/options/etcd.go`：声明 `--etcd-servers-overrides`（格式 `group/resource#servers`，如 `/pods#...`、`/events#...`），支持为指定资源配置独立后端集群；
  2. `staging/src/k8s.io/apiserver/pkg/server/storage/storage_factory.go`：`DefaultStorageFactory.NewConfig(groupResource, example)` 按 `GroupResource` 拷贝 `StorageConfig` 并应用覆盖配置，生成独立的 `storagebackend.ConfigForResource`；
  3. `staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go`：`newETCD3Storage` 按 `c.Transport` 去重调用 `startCompactorOnce(c.Transport, c.CompactionInterval)`（同一后端集群共享单个 Compactor），同时为每个 `GroupResource` 调用 `newETCD3Client(c.Transport)` 创建独立的 `*clientv3.Client`、`etcd3.store` 与 `Cacher`。
- **推断**：由于不同 `GroupResource` 在存储层拥有独立的 `etcd3.store` 与客户端实例且可指向物理隔离的后端集群，`kube-apiserver` 天然无跨资源类型的原子事务，也无跨资源类型的范围扫描。
- **源码事实（Revision 单调性契约）**：`kube-apiserver` 不跨资源类型比较 `Revision` / `ResourceVersion`；在同一资源所属存储域内，仅要求 `Revision` 为正 `int64`（`> 0`）且随事务提交严格单调递增，允许相邻写事务之间出现数值跳跃与空洞（无需连续 `+1`）。
- **成立条件**：凡共享同一快照读、`List` 分页或前缀 `Watch` 域的键集合，其 `Revision` 必须在该存储域内保持全局单调递增与快照一致性；`0`（请求最新态）与 `-1`（分页过期续扫哨兵）具有协议保留语义，提交产生的业务 `Revision` 必须为正整数。

---

## KV Range 分页契约、单键 CAS 四模板与 Compactor 协调

### `RangeRequest` 参数矩阵与分页/缓存行为

- **源码事实与实验观察**：`KV` 服务的顶层 `Put` 与 `DeleteRange` 在 `kube-apiserver` 运行时零调用；所有读取统一走 `KV.Range`，所有写入与删除统一走 `KV.Txn`。综合 `client/v3/kubernetes` 与 `staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go`，`RangeRequest` 字段使用边界如下：

| 参数 / 选项 | 是否使用 | 调用来源 | 参数配置与行为契约 |
|---|---|---|---|
| `key`（`range_end` 为空） | 是 | `kubernetes.Get`、`/healthz/etcd`、`Txn` 失败回读 | 独立点查固定 `limit=1`，`Txn` 内嵌 `OpGet` 为 `limit=0`；键不存在返回空 `Kvs`，上层转 `404` |
| `key` + `range_end` | 是 | `kubernetes.List`、`kubernetes.Count`、`store.go::getKeys` | 前缀半开区间扫描，`range_end = clientv3.GetPrefixRangeEnd(prefix)`（末字节 `+1`） |
| `limit` + 响应 `Count` | 是 | `List` 分页循环 | 客户端依靠未截断总匹配数 `Count` 判断是否仍有后续页 |
| `revision`（`> 0`） | 是 | 精确 RV 查询、跨页 `List` 续扫 | 指定历史快照版本以维持跨页视图一致；`0` 表示读取最新态 |
| `count_only` | 是 | `kubernetes.Count` | 配合 `--etcd-count-metric-poll-period`（默认 `1m`）按资源前缀采集活跃对象数指标 |
| `keys_only` | 是 | `store.go::getKeys` | 在 `SizeBasedListCostEstimate` 特性下仅拉取键名估算对象规模 |
| `serializable` | 否（恒 `false`） | 全部存储层读请求 | 生产路径未调用 `WithSerializable()`，穿透缓存到达存储层的读均要求线性一致 |
| `sort_order` / `sort_target` | 否（恒 `NONE`/`KEY`） | — | 未使用服务端排序，依赖默认按 `Key` 字节字典序升序返回 |
| `min_*_revision` / `max_*_revision` | 否（恒 `0`） | — | 未使用服务端版本区间过滤，过滤在 `kube-apiserver` 内存中完成 |

- **源码事实（分页与缓存核心细节）**：
  1. **续扫游标与快照锁定**：首屏 `List` 以资源或命名空间前缀为 `key`、`GetPrefixRangeEnd(prefix)` 为 `range_end`；后续分页保持 `range_end` 不变，将请求起点（`ListOptions.Continue`）置为上一页末键追加零字节 `lastKey + "\x00"`，并将首屏响应 `Header.Revision` 固定填入后续页的 `revision`。
  2. **终止判定依赖 `Count` 而非 `More`**：`kube-apiserver` 不读取 `RangeResponse.More`，而是通过 `len(resp.Kvs) < resp.Count` 判定当前 `[rangeStart, rangeEnd)` 区间内是否还有未读完的键；因此带 `limit` 的范围查询**必须准确返回当前扫描区间未截断前的匹配总数 `Count`**。
  3. **自适应 `limit` 倍增**：当内存过滤命中率较低导致单次 `Range` 过滤后剩余对象远少于目标页大小时，`store.go` 在循环中将 `limit` 从默认 `500` 起逐步倍增至上限 `10000`，以减少网络往返。
  4. **Watch Cache 写前读旁路**：默认启用 `Watch Cache` 时，`CacheDelegator` 在执行 `Update` 或 `Delete` 前优先从本地内存缓存读取对象及 `ModRevision` 并直接发起 `Txn`，省略写前独立 `Range` 点查；仅当缓存未命中、资源禁用缓存（如 `Events`）、执行强一致 `LIST` 或探针检查时才发出独立 `Range`。

### `KV.Txn` 四种单键 CAS 模板与禁止边界

- **源码事实**（[`client/v3/kubernetes/client.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/client.go)、[`client/v3/op.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/op.go)、[`client/v3/compare.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/compare.go)、K8s [`storage/etcd3/compact.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go)）：`kube-apiserver` 运行时发出的全部 `TxnRequest` 严格收敛于以下 4 种单层单键 CAS 模板：

| 事务模板 | `If (Compare)` | `Then (Success)` | `Else (Failure)` | 调用路径与业务语义 |
|---|---|---|---|---|
| `Create` | `ModRevision(key) == 0` | `Put(key, val, lease?)` | 空 | 键不存在时创建；失败则上层返回 `409 AlreadyExists` |
| `GuaranteedUpdate` | `ModRevision(key) == n` | `Put(key, val, lease?)` | `Range(key)` | 版本匹配时覆写；冲突时同次事务回读最新值供 `store.go` 原地重试 |
| `Delete` | `ModRevision(key) == n` | `DeleteRange(key)`（单点） | `Range(key)` | 版本匹配时单键删除；冲突时回读最新值（若已不存在则转 `404`） |
| `Compactor Journal` | `Version(compact_rev_key) == v` | `Put(compact_rev_key, revStr)` | `Range(compact_rev_key)` | `compact.go::Compact` 多副本压缩互斥协调，全仓唯一使用 `Version` 比较的位置 |

- **源码事实（协议与客户端包装约束）**：
  - **单条件、单操作、无嵌套**：每个 `Txn` 仅含 1 个 `Compare`，比较符恒为 `EQUAL`（`=`），目标仅为 `MOD` 或 `VERSION`（不使用 `VALUE`、`CREATE`、`LEASE`）；`Success` 与 `Failure` 分支各自最多 1 个同键操作，无多键事务、无嵌套 `Txn`。
  - **无范围删与写附加选项**：`DeleteRange` 仅作为单键点删出现在 `Delete` 模板的 `Success` 分支（无 `range_end`）；用户发起 `DeleteCollection` 或删除 `Namespace` 时，`kube-apiserver` 先 `LIST` 再逐对象执行 `OptimisticDelete` 以处理 Finalizer 并生成精确 Watch 事件。`OpPut`、`OpDelete`、`OpGet` 均不携带 `prev_kv`、`ignore_value`、`ignore_lease`、范围、排序或历史版本选项。
  - **成功写不回填包装 `KV`**：`client/v3/kubernetes/client.go` 的 `OptimisticPut` 与 `OptimisticDelete` 在 `txnResp.Succeeded == true` 时保持返回结构体中的 `KV` 字段为空（不回填写入后的键值），仅在比较失败且 `GetOnFailure == true` 时从 `Else` 分支 `Range` 结果填充最新键值。本仓 [`server/src/service/kv/convert.rs`](../../../server/src/service/kv/convert.rs) 的 `CasRequest -> TxnCommand` 已完整覆盖 `IfModRevision`/`IfVersion`、`Put`/`Delete` 与 `Nothing`/`ReadCurrent`。

### `KV.Compact` 滞后一周期压缩与协调边界

- **源码事实**（K8s `v1.35.5` [`staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go) `compactRevKey`、`Compact`）：每个 `kube-apiserver` 实例按默认 `--etcd-compaction-interval=5m`（`300s`）周期触发 `Compact`，通过根级键 `compact_rev_key` 执行 `Version(compact_rev_key) == expectVersion` 单点 CAS 写入十进制 `strconv.FormatInt(rev, 10)`：
  - 首次启动 Tick（`rev == 0`）仅完成 `Txn` 记录当前 `resp.Header.Revision`，**不发起 `Compact` RPC**；
  - 后续 Tick 在 CAS 成功后调用 `client.Compact(ctx, rev)`，传入的 `rev` 是**上一周期（5 分钟前）**记录的历史 `currentRev`，为慢速 `Watch` 流、分页 `LIST` 快照与 `PrevKV` 提取保留 5 分钟追赶窗口，降低触发 `410 Gone` 重列的概率；CAS 失败时从同次事务 `Else` 分支解析其他副本已写入的 `Version` 与压缩水位同步本地状态；
  - `CompactionRequest.physical` 恒为 `false`（仅推进逻辑压缩水位触发后端异步回收），且 `kube-apiserver` 从不调用 `Maintenance.Defragment`。
- **本仓边界对照**：KubeMeta 当前生产 Region 范围固定为 `[/registry/, /registry0)` 且服务端未暴露 `Compact` RPC（见 [API 子集](../architecture/api-subset.md)），根级键 `compact_rev_key` 位于当前业务 Region 区间之外。

---

## Key 空间区间规则、特殊系统 Key 与写倾斜负载特征

### 五条区间扫描规则与特殊系统 Key

- **源码事实与实验观察**：`kube-apiserver` 所有对象平铺于字节序键空间，标准路径为 `/registry/<resource>/<namespace>/<name>`（集群级资源无 `<namespace>`），构造 `Range` 扫描区间严格遵循 5 条规则：
  1. 范围扫描仅发生在“单种资源全量”或“单资源单命名空间”内部，不存在跨资源类型扫描；
  2. 尾部不带 `/` 的全资源扫描区间为 `["/registry/pods", "/registry/podt")`（末字节 ASCII `+1`）；
  3. 尾部带 `/` 的全资源扫描区间为 `["/registry/pods/", "/registry/pods0")`（`'/'` 即 `0x2f`，`+1` 为 `'0'` 即 `0x30`）；
  4. 单命名空间扫描强制补齐尾部 `/`，即 `["/registry/pods/default/", "/registry/pods/default0")`，防止同前缀命名空间（如 `default-2`）越界混入；
  5. 分页续扫保持 `range_end` 不变，起点替换为 `lastReadKey + "\x00"`。
- **源码事实与实验观察（特殊系统 Key 与非标准段数路径）**：
  - `compact_rev_key`：根级压缩协调键，**无 `/registry` 前缀**，全仓唯一消费 `KeyValue.Version` 的键；
  - `/registry/health`：`/healthz/etcd` 存活与就绪探针键，在存储中**恒不存在**，通过线性一致单点 `Range`（`limit=1`）检验共识读链路健康并返回空 `Kvs`；
  - 非标准段数内部键：如 `/registry/masterleases/<ip>`、`/registry/peerserverleases/<id>`、`/registry/ranges/servicenodeports`、`/registry/ranges/serviceips` 等，位于 `/registry/` 前缀下并遵循标准 KV/Lease 语义，但路径层级与 `<resource>/<namespace>/<name>` 不同，前缀解析与路由层不可对 `/registry/` 下的斜杠段数做固定强假设。

### KWOK Density 大规模负载写倾斜特征

- **实验观察**（`13eholder` 文章使用 `etcd-proxy` 截流 `KWOK` `2,000` 虚拟节点、`ClusterLoader2` `40,000` `Pod` 收敛全过程，`38.5` 分钟窗口共 `535,702` 次 `Put`）：

| 资源前缀 | Put 总次数 | 唯一 Key 数 | 单 Key 写放大 | Value 均值（峰值） | 实测访问特征 |
|---|---:|---:|---:|---:|---|
| `/registry/pods/<ns>/*` | 455,975 | 42,001 | 10.9× | 9.7 KB（23.1 KB） | 经历创建、调度绑定、状态流转多轮原地更新；体积呈双峰分布（`2~4KB` 占 `69%`，`16~32KB` 占 `31%`） |
| `/registry/events/<ns>/*` | 45,698 | 45,432 | 1.0× | 677 B（688 B） | 单事件单键一次性写入，挂载 `3660s` etcd 原生租约，基本无后续更新 |
| `/registry/minions/*`（Node） | 21,315 | 2,003 | 10.6× | 3.1 KB（10.3 KB） | 节点状态与容量信息周期性原地覆写 |
| `/registry/deployments/<ns>/*` | 3,418 | 20 | 170.9× | 22.8 KB（22.9 KB） | 写入 100% 落入 `16~32KB` 区间；20 个对象产生约 `78 MB` 原始写入载荷 |
| `/registry/replicasets/<ns>/*` | 3,379 | 20 | 168.9× | 22.6 KB（22.7 KB） | 写入 100% 落入 `16~32KB` 区间；滚动与扩缩容期间高频刷新 `status` 计数 |
| `/registry/leases/<ns>/*` | 3,206 | 6 | 534.3× | 466 B（615 B） | 控制面选主 `coordination.k8s.io/v1 Lease`（普通 KV，无 etcd 租约，约 `1.4/s`） |
| `/registry/daemonsets/<ns>/*` | 2,408 | 1 | 2408.0× | 2.8 KB（2.9 KB） | 单个系统 `DaemonSet` 对象在 `38.5` 分钟内被原地改写 `2,408` 次 |

- **实验观察（恒定背景流量）**：无业务变更时，存储层仍持续承受每 `300s` 一次 `Compact`、每 `10s` 一次 `masterleases` 换绑、约 `1.3/s` 的 `/registry/health` 线性点查探测，以及各资源客户端随机超时触发的约 `6~7min` 周期全量 `re-LIST`。
- **推断（热点写放大机理）**：该写倾斜源于 Kubernetes 控制器水平触发的 `Reconcile` 调谐循环与键值存储全量序列化覆写语义的叠加。大规模收敛期子对象（`Pod`）每次状态变更经 `Watch` 驱动上级控制器（`Deployment`、`ReplicaSet`、`DaemonSet`）刷新父对象聚合 `status`；由于存储层无字段级增量修改，每次仅变更单个计数器也必须将包含完整 `spec` 与 `managedFields` 的整份数十 KB 对象重新序列化并执行单键 CAS 全量覆写，并发更新时还会叠加 `GuaranteedUpdate` 冲突回读重试。
- **文章观点**（`13eholder` 于《KubeFoundation-K8S使用的Etcd api-subset 分析》中提出的架构判断，记录供跨方案对照，本仓架构决策以活文档契约为准）：
  1. *Multiple-Raft 拆分粒度与跨组 Watch 排序代价*：作者认为 K8s 已原生提供 `--etcd-servers-overrides` 资源级拆分机制；若 Multiple-Raft 仅拆分到资源级则与 K8s 原生能力重合，若细化至同一资源内按 `Namespace` 拆分，因单资源前缀 `Watch` 要求事件有序且唯一推送，任一 Raft 组完成提交后无法确认其他组是否存在完成时间戳更小的在途事务，必须等待跨组同步才能对外推送 Watch 事件，导致多组吞吐与延迟反受跨组同步拖累。
  2. *单机存储布局与 FoundationDB 三层键空间取舍*：作者认为极少数热点键百倍至千倍原地覆写与数十 KB 多版本追加在 etcd 单 Raft 组串行提交及 `bbolt` 4KB 页级 COW B+ 树下放大了写延迟与空间开销（单机引擎方向宜改为 KV 分离 LSM-Tree 加统一恢复路径）；而基于 FoundationDB 构建无状态对等兼容层（`KubeFoundation`）时，可利用 FDB `Versionstamp` 直接生成单调非连续 `Revision`，并将键空间拆分为“最新态视图 + 显式多版本历史表（突破 FDB 原生 5 秒 MVCC 限制以覆盖 K8s 5 分钟 `Compact` 窗口）+ 增量变更日志”三层解耦结构。

---

## Watch、Lease 与 Maintenance 最小运行时契约

### Watch 常驻流、必选选项与 `hasleader` 元数据

- **源码事实**（K8s `v1.35.5` `staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go`、`store.go`；etcd `v3.6.5` `client/v3/ctx.go`）：
  - **两类常驻流**：① `Cacher` / `Reflector` 为每种启用 `Watch Cache` 的内置资源与 CRD 建立的一条资源前缀长连接流；② 各 `kube-apiserver` 副本感知压缩水位推进的 `compact_rev_key` 单键流。
  - **固定建流参数与必传 `WithPrevKV`**：`watcher.go` 固定以 `clientv3.WithRev(wc.initialRev + 1)` 与 `clientv3.WithPrevKV()` 建流，递归资源流附加 `WithPrefix()`，特性开启时附加 `WithProgressNotify()`（配合运行期主动 `WatchProgressRequest` 及取消时 `WatchCancelRequest`）；`prev_kv = true` 为硬依赖，修改与删除事件的转换均依赖变更前对象快照。客户端建流 `watch_id` 恒传 `0`（由服务端分配）。
  - **未使用选项**：生产路径不使用服务端 `filters`（`NOPUT`/`NODELETE`）、`fragment`、`WithCreatedNotify` 与 `send_initial_events`（K8s `WatchList` 初始事件流在 `kube-apiserver` 内存中通过分页 `LIST` 与本地合成 `Bookmark` 实现）。
  - **gRPC Outgoing Metadata `hasleader: "true"`**：`store.go::watchContext` 固定调用 `clientv3.WithRequireLeader(ctx)`，该选项并非 `WatchCreateRequest` 的 protobuf 字段，而是在 gRPC Outgoing Metadata 中注入键值对 `hasleader: "true"`（`rpctypes.MetadataRequireLeaderKey` / `MetadataHasLeader`）。当服务端节点失主超过阈值（etcd 默认 3 个选举周期）时，需解析该 Metadata 主动取消流并返回 `codes.Unavailable`，促使 `kube-apiserver` 及时切换至健康副本。

### Lease 单方法契约、双约束复用池与三类对象区分

- **源码事实**（K8s `v1.35.5` `staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go`）：
  - **仅调用 `LeaseGrant`**：`Lease` 服务的 5 个方法中，`kube-apiserver` 运行时仅调用 `LeaseGrant`（传入 `TTL > 0`，`ID` 恒为 `0` 由服务端分配）；`LeaseKeepAlive`、`LeaseRevoke`、`LeaseTimeToLive`、`LeaseLeases` 均零调用。
  - **换绑新租约替代续约**：对象需要延长存活期时，`kube-apiserver` 不发起 `KeepAlive` 保活流，而是调用 `LeaseGrant` 申请新 `LeaseID` 并通过 `Txn Put` 重写该 Key 改绑新租约；旧租约不显式调用 `LeaseRevoke`，到期自然回收且因目标 Key 已解绑而不会误删数据。
  - **双约束租约复用池**：对高频短命对象（核心为 `Events`，默认 `--event-ttl=3600s`），`leaseManager.GetLease` 附加 `reuseDurationSeconds = min(0.05 * ttl, 60s)` 的复用余量（`Events` 实际申请 `TTL = 3660s`）。当缓存租约剩余寿命同时满足窗口有效性（`now + ttl < prevExpiration` 且 `now + ttl + reuseDuration > prevExpiration`）且累计挂载对象数 `<= 1000`（`leaseMaxAttachedObjectCount`）时，新写入对象直接复用当前 `prevLeaseID`。租约到期时，存储后端自动删除仍绑定在该租约上的全部 Key，并向 `Watch` 流推送携带 `PrevKv` 的 `DELETE` 事件。
  - **三类命名相近对象的底层机制区分**：
    1. `/registry/events/*`：绑定 etcd 原生租约（`TTL = 3660s`，启用双约束复用池），一次性写入后不再续期，依赖后端到期清理；
    2. `/registry/masterleases/<ip>` 与 `/registry/peerserverleases/<id>`：`kube-apiserver` 存活端点与对等身份登记，绑定 etcd 原生短租约（默认 `TTL = 15s`，因 `int64(0.05 * 15) == 0` 不触发池复用），每 `10s` 重新 `LeaseGrant` 并 `Txn Put` 覆写换绑；
    3. `/registry/leases/<ns>/<name>`（`coordination.k8s.io/v1` `Lease` 资源）：承载 `kubelet` 节点心跳与 `kube-controller-manager` / `kube-scheduler` 选主，**不使用 etcd 原生租约（`lease = 0`）**，本质是普通 KV 对象，由客户端周期性通过单键 `Txn CAS` 更新对象体内的 `spec.renewTime`。

### Maintenance `Status` 三字段消费边界

- **源码事实**（K8s `v1.35.5` `staging/src/k8s.io/apiserver/pkg/storage/feature/feature_support_checker.go`）：`Maintenance` 服务运行时仅调用 `Status`（`Defragment`、`Snapshot`、`Alarm`、`Hash`、`HashKV`、`MoveLeader`、`Downgrade` 均零调用），`StatusResponse` 仅消费 3 个字段：
  1. `DbSize`：按 `--etcd-db-metric-poll-interval`（默认 `30s`）轮询后端存储字节数以暴露 Prometheus 监控指标；
  2. `Version`：`feature_support_checker.go` 在启动期读取该字符串做全仓唯一一处 etcd 版本门控——若版本低于 `3.4.31` 或处于 `3.5.0 ~ 3.5.12` 区间，则自动禁用 `RequestWatchProgress`；返回 `"3.6.5"` 等受支持版本号即启用完整 Watch 进度通知；
  3. `Errors`：供 `kubeadm` 等运维工具核验后端告警（`kube-apiserver` 自身的 `/healthz/etcd` 探针不调用 `Maintenance.Status`，仅执行 `Range Get("/registry/health")`）。

---

## 错误哨兵映射、未决写容错、生成器 ABI 与共享连接生命周期

### `rpctypes.Error` 文本查表边界与五类核心错误语义

- **源码事实**（etcd `v3.6.5` [`api/v3rpc/rpctypes/error.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/api/v3rpc/rpctypes/error.go) `EtcdError`、`Error`、`ErrorDesc`、`errStringToError`）：上游客户端 `rpctypes.Error(err)` 从 gRPC 状态提取 `ErrorDesc` 描述字符串，通过静态表 `errStringToError` 还原为哨兵错误常量，未命中的错误原样返回；而 `staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go` 对关键错误直接采用哨兵等值判断（如 `err == etcdrpc.ErrCompacted`）。
- **推断（工程约束）**：标准 etcd gRPC 兼容服务端必须精确对齐 gRPC `codes.Code` 与 `errStringToError` 文案；采用独立类型化错误信封的客户端（如本仓 `client/go/internal/compat`）则应直接按原生结构化错误变体映射为对应的 `rpctypes` 哨兵对象，避免服务端拼装仿造 etcd 文本，亦不凭文本反推写请求是否已生效（原生错误确定性与重试规则见 [错误处理约定](../conventions/error-handling.md)）。
- **源码事实（五类关键错误与 `kube-apiserver` 容错协同）**：
  1. **`ErrCompacted`（请求 `revision < compactRevision`）**：
     - 协议形态：一元 RPC 返回 `codes.OutOfRange` + `"etcdserver: mvcc: required revision has been compacted"`；`Watch` 流下发 `Canceled = true` 且 `CompactRevision != 0` 的 `WatchResponse` 帧（`WatchResponse.Err()` 将其还原为 `rpctypes.ErrCompacted`）。
     - K8s 处理：`etcd3/errors.go` 经 `err == etcdrpc.ErrCompacted` 匹配后转为 HTTP `410 Gone (ResourceExpired)`（文案或状态码偏差会使等值判断失败并退化为 `500`）。普通 Watch 客户端丢弃旧游标重做全量 `re-LIST`；带 `continue` 令牌的分页 `LIST` 经 `handleCompactedErrorForPaging` 在 `410` 响应中附带 `ResourceVersion = -1` 的新 `continue` 令牌，允许客户端从最新版本继续拉取剩余分页。
  2. **`ErrFutureRev`（请求 `revision > currentRevision`）**：
     - 协议形态：返回 `codes.OutOfRange` + `"etcdserver: mvcc: required revision is a future revision"`（`rpctypes.ErrFutureRev`）；此外 `etcd3/store.go` 通过 `validateMinimumResourceVersion` 防御性校验响应头 `Header.Revision >= requiredRV`。
     - K8s 处理：转译为 `TooLargeResourceVersionError`，向调用方返回 HTTP `504 GatewayTimeout` 与 `Retry-After` 响应头驱动退避重试。
  3. **`ErrNoSpace`（存储配额耗尽）**：
     - 协议形态：返回 `codes.ResourceExhausted` + `"etcdserver: mvcc: database space exceeded"`（`ErrGRPCNoSpace`）。
     - K8s 处理：`kube-apiserver` 存储层与 Registry 层均无专门降级逻辑，错误原样直穿顶层返回 HTTP `500 Internal Server Error`。
  4. **Watch `Canceled` 静默退出与 `Unavailable` 30s 原地续订**：
     - 主动取消：调用方取消上下文或收到 `codes.Canceled` / `ErrGRPCWatchCanceled` 时，`etcd3/watcher.go::isCancelError` 静默吞掉，不向下游发送错误事件。
     - 失主或瞬态故障：收到 `codes.Unavailable`（如 `"etcdserver: no leader"`）时，`watcher.go` 将其包装为 `500 InternalError` 的 `watch.Error` 事件送入 `Cacher`。`Cacher` 为内部 `Reflector` 设置 `MaxInternalErrorRetryDuration = 30s`（`cacher.go`）：在 `30s` 窗口内保留内存缓存并从上次同步的 `ResourceVersion` 原地重建 Watch 流，避免短暂切主引发全量 `re-LIST` 风暴；超出 `30s` 仍未恢复才退化为全量 `LIST` 后重建 Watch。
  5. **未决写（`Txn` 遇 `codes.Unavailable`）与单键 `ModRevision` CAS 端到端幂等收敛**：
     - 客户端重试边界（etcd `v3.6.5` `client/v3/retry_interceptor.go`、`retry.go`）：只读 RPC（`Range`、`Status`）走 `isSafeRetryImmutableRPC`，遇 `codes.Unavailable` 在上下文有效期内自动切换端点重试；写 RPC（`Txn`）走 `isSafeRetryMutableRPC`，仅在明确未建连或未送达时重试，一旦请求已进入共识管线并在提交途中因断连、切主或超时陷入结果未决状态，客户端立即停止自动重试并向上返回 `codes.Unavailable`（由 `kube-apiserver` 返回 HTTP `500`），守住传输层 at-most-once 边界。
     - 端到端收敛机制：因所有业务写均封装为 `ModRevision(key) == expectedRevision` 的单键 CAS，上层控制器（`workqueue` 退避重入队）或调用方重试时可自动无损收敛——若前次未决事务**未提交**，目标键 `ModRevision` 未变，重试条件通过并完成提交；若前次未决事务**已提交**，`ModRevision` 已经递增，`Create`（`== 0`）比较失败转为 `409 AlreadyExists` 阻止重复创建，`GuaranteedUpdate` / `Delete`（`== n`）在循环中取出 `Else` 分支回读的最新对象重跑更新回调，若预期状态已生效则无副作用退出，且不会覆盖期间的并发修改。

### `gogo/protobuf v1.3.2` + `protoc-gen-gofast` 生成器 ABI 边界

- **源码事实**（etcd `v3.6.5` [`api/go.mod`](https://github.com/etcd-io/etcd/blob/v3.6.5/api/go.mod)、[`scripts/genproto.sh`](https://github.com/etcd-io/etcd/blob/v3.6.5/scripts/genproto.sh)）：上游 `v3.6.5` `api/go.mod` 固定依赖 `github.com/gogo/protobuf v1.3.2`，生成脚本 `scripts/genproto.sh` 使用 `protoc-gen-gofast` 生成公开 Go 消息类型并保留 gogo 扩展选项决定的结构体字段、枚举与 `oneof` 方法签名。
- **推断（工程约束）**：兼容客户端内部可同时使用现代生成器生成的原生 wire 消息（如 `kubemeta` proto）与上游兼容消息类型，但对外暴露给 `kube-apiserver` 的兼容消息包必须保留上游 `gogo/protobuf` + `gofast` 的公开 Go 字段形状并通过真实调用方编译验证，同时确保同一兼容 protobuf 类型在进程内仅存在唯一一份 descriptor 定义。

### `grpc-go v1.65.0` `ClientConn.Close` 共享连接关闭边界

- **源码事实**（`grpc-go v1.65.0` [`clientconn.go#L1115-L1168`](https://github.com/grpc/grpc-go/blob/v1.65.0/clientconn.go#L1115-L1168) `ClientConn.Close`、[`internal/transport/http2_client.go#L985-L1031`](https://github.com/grpc/grpc-go/blob/v1.65.0/internal/transport/http2_client.go#L985-L1031) HTTP/2 transport `Close`）：`ClientConn.Close` 将整条客户端连接置为 `Shutdown`，关闭 `resolver`、`picker`、`balancer` 并拆毁所有 `addrConn`；底层 HTTP/2 transport 的 `Close` 会取出全部在途 `activeStreams`、关闭连接并以 `codes.Unavailable` 结束这些流。`Close` 的作用域是整个共享 `ClientConn`，而非发起取消的单次 RPC。
- **实验观察**（本仓真实三 Store 集群实测，2026-10-31）：在已预热共享连接上主动取消（`context.Canceled`）单次公开 `Get` 时，早期客户端曾误关共享 `ClientConn`，实测直接观察到连接进入 `Shutdown`；修正后在同一三 Store 集群回归验证确认，`Get` 与 `Txn` 主动取消均保留原共享连接，随后独立 CAS 与 `Range` 正常成功，业务键首次写入 `version` 为 `1`（具体路由与连接行为见 [请求生命周期](../architecture/request-flow.md#go-client-发现与请求路径)）。
- **推断（工程约束）**：单次调用的 `context.Canceled` 只结束该次调用本身，严禁触发共享 `ClientConn.Close`（否则会以 `Unavailable` 中断同连接上其他并发写请求的回执，人为制造未决写）；地址变更退休旧连接时须按实际 `ClientConn` 实例核对引用，并在缓存锁外执行关闭。
