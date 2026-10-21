# ADR-056：通告地址合同从 URL 收敛为 IPv4 规范地址

## 状态

已接受（用户主刀实施后补记）

## 日期

2026-10-19

## 上下文

011 起通告端点（scheduler advertise、store client/peer、scheduler endpoint）全链路使用 URL 串 `scheme://host:port`，由 `CanonicalUrl` 规范化，`url = "2"` crate 支撑。2026-10-19 审查确认 URL 形态是死重：

- scheme 全系统恒为 `http`：server 启动拒绝非 http、Go client 拒绝非 http、devstart 校验 `Scheme == "http"`；scheduler 维护的 https 路径生产不可达。
- 消费方反向剥壳：Go `dialTarget` 剥 `http://` 前缀构造 grpc target，Rust 拨号点到处 `format!("http://{addr}")` 重拼。
- 校验三处重复：`UrlError` 9 变体中 6 个只拒 URL 语法噪音；server bootstrap 用字符串手术自查 scheme；devstart 用 `net/url` 再查一遍。
- 配置双语法：`[network]` 监听用 SocketAddr、通告用 URL；端口 0 替换在 URL 串上动刀。
- 判重与持久化携带虚假维度：`http://a:1` 与 `https://a:1` 理论可分属两 store；每条 StoreRecord 与 `PeerNode`（bincode 进 Raft snapshot）重复存常量前缀。

裁决依据见[URL→规范地址手术单](../../design/url-to-address.md)。本轮由用户主刀实施，代码先行落地，本 ADR 补记。

## 决定

1. **地址类型收敛为 `CanonicalAddress(SocketAddrV4)`**（`scheduler/src/config.rs`）：`std` 的 `SocketAddrV4::from_str` 解析，即 `IPv4:port` 字面地址、显式端口必填；`Display` 直接复用 `SocketAddrV4`；`Copy` 值类型，不再 `Arc<str>`。**域名、IPv6、IDNA 规范化全部出局**（见后果）。
2. **删除 `url` crate**：workspace 与 `scheduler/Cargo.toml` 移除 `url` 依赖。IPv4 字面地址无需主机规范化，std 解析即规范形，无第二套规范化逻辑的必要。
3. **错误面收敛**：`UrlError` 9 变体删除，`AddressError` 只剩 `Parse(std::net::AddrParseError)`；带 scheme、userinfo、path 的输入在地址语法下天然解析失败，不再需要逐项具名变体。`ConfigError::InvalidAdvertiseUrl` → `InvalidAdvertiseAddress`。
4. **`CanonicalAddress` 为 scheduler crate 公共导出**（`lib.rs` `pub use`），server 直接复用，全系统唯一规范化点；server 侧自制的 scheme 三连检查与 `url_port`/`replace_zero_port` 字符串手术删除，`validate_network_config` 三处统一 `CanonicalAddress::parse`；端口 0 通告替换改为地址运算 `with_port`。
5. **proto 合同更换**：`Store.client_url=2` → `client_address=2`、`peer_url=3` → `peer_address=3`（字段号不动）；`SchedulerMember.address` 名字不变、内容语义改为规范地址。
6. **`http://` 前缀只在 tonic 拨号点合成**：`raft/net.rs` peer 连接、`scheduler::Client::connect_with`；其余一切配置、proto、持久化、内存模型传规范地址。
7. **持久化格式同步更换**：Scheduler StoreRecord 存地址串，重载 `check_address` 重 parse 并逐字比对；`PeerNode.peer_url` → `peer_address` 随 bincode 进 Raft snapshot。旧 URL 格式数据目录与 snapshot 不做兼容读取，parse 失败按 CorruptState fail-fast，不写迁移。
8. **判重维度显式化**：`address_owner: HashMap<CanonicalAddress, StoreId>`，同 `host:port` 唯一 owner；`AddressOccupied.address`、`client_address != peer_address` 校验语义不变。
9. **Go 侧**：native 消费改 `GetClientAddress()`；`dialTarget` 保留 `http://` 前缀剥离（`Config.Endpoints` 是用户入口，etcd clientv3 惯例，宽容入口不属于缺陷）；devstart 改写 `advertise_address`/`client_address`/`peer_address` TOML，`net/url` 依赖移除。

## 考虑的替代方案

### 保留 url crate 做 `url::Host::parse` 主机规范化（手术单原方案）

优点：支持域名、IDNA、IPv6，未来部署面宽。

拒绝原因：当前部署拓扑（devstart `127.0.0.1`、k8s pod IP）全是 IPv4 字面地址；域名规范化是 url crate 的唯一刚需，砍掉域名支持后 std 即可完备，整个依赖可删。需要域名时再随部署需求引入带规范化的地址类型，届时另立决策。

### 保留 URL 形态对齐 etcd/PD 惯例

优点：per-endpoint scheme 为未来 TLS 预留，生态一致。

拒绝原因：全系统 http-only 且 insecure credentials，scheme 是死数据；etcd/PD 选 URL 因其真支持 per-endpoint TLS，本项目不支持。未来 TLS 以全局开关引入，不回 per-endpoint scheme。

### 兼容读旧 URL 持久化记录

优点：旧数据目录平滑升级。

拒绝原因：beta 阶段允许破坏性重构且 fail-fast 优先；迁移代码是一次性包袱。

## 后果

- **集群通告拓扑限定 IPv4 字面地址**：client/peer/scheduler endpoint 配置、PutStore 注册、GetMembers 返回均不再接受域名与 IPv6；bind 侧固定 `TcpSocket::new_v4()`。这是有意的阶段性收窄，域名/IPv6 需求出现时须扩展 `CanonicalAddress` 并重开决策。
- 错误信息变粗：非法地址输入统一为 `AddrParseError` 文案，proto `InvalidArgument.reason` 不再区分 scheme/userinfo/path 等成因。
- 依赖树减一个 crate；`UrlError` 相关错误映射、URL 等价性测试（大小写/IDNA/默认端口消隐）随之删除，测试面转为地址 parse 等价与拒绝。
- 旧 Scheduler 数据目录与既有 Raft snapshot 作废，重启按 CorruptState 拒绝，需换新目录部署。
- 未来 TLS 引入时以全局传输配置表达，本合同的地址形态不受影响。
