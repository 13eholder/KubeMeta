# Scheduler 运行时依赖事实

**最后核实**：2026-10-15

## 适用版本与配置

- `rust-rocksdb` 0.25.0，crate 路径 `rust_rocksdb`；Scheduler 经共享机制 crate `kubemeta-rocksdb` 消费其同步写机制，不直接声明该依赖。
- `tonic` 0.14.6。
- `url` 2.5.8 文档行为；Scheduler 计划以 workspace `url = "2"` 引入，实际锁定版本变化时重新核实。
- `bincode` 2.0.1，Serde API，`config::standard()`。

## RocksDB 同步写

`WriteOptions::set_sync(true)` 使写操作在完成前从操作系统 buffer cache 刷出；默认值是 false。WAL 默认启用，只有显式 `disable_wal(true)` 才关闭。Scheduler 硬状态使用单个 `WriteBatch` 配合 `sync=true`，不关闭 WAL。

该 API 的成功定义支持“同步写成功后才发布内存和响应”；API 返回错误时不提供“确定未写入”的保证，因此 Scheduler 把结果视为未知并停止当前实例继续服务。

来源：

- rust-rocksdb 0.25.0 `WriteOptions`：https://docs.rs/rust-rocksdb/0.25.0/rust_rocksdb/struct.WriteOptions.html
- 仓库既有同版本模式：共享 `kubemeta-rocksdb` crate 的 `Db::write_sync`（`WriteOptions::set_sync(true)` 经 `DB::write_opt` 提交）。

## RocksDB 内建 default CF 边界

适用 `rust-rocksdb` 0.25.0 与其锁定的 `rust-librocksdb-sys` 0.21.0+9.1.1／RocksDB 9.1.1。`DB::open_cf_descriptors` 在非空 descriptor 列表缺少 default 时会以 `Options::default()` 自动补入引擎 default CF。

共享 `Db::open` 为引擎 default CF 和业务调用方给出的每个具名 CF 显式提供 `DBCompressionType::None` descriptor，再一次调用 `DB::open_cf_descriptors`。业务模块只使用具名 CF；显式列出 default 仅用于满足 RocksDB 重开时“必须打开全部现存 CF”的要求并固定无压缩选项。共享 crate 不对调用方名称做重复校验。升级 wrapper 或底层 RocksDB 后必须重新核对全部 CF 打开合同。

来源与核实方法：

- rust-rocksdb 0.25.0 `DBCommon::open_cf_descriptors_internal`：非空列表缺失 default 时补 `Options::default()`，https://docs.rs/rust-rocksdb/0.25.0/src/rust_rocksdb/db.rs.html#612-660
- 2026-10-15 对照 `Cargo.lock` 锁定版本、本地依赖源码与 `crates/kubemeta-rocksdb/tests/db.rs` 的具名 CF 真实打开测试核实。

## URL 解析与默认端口

`Url::parse` 解析绝对 URL；`scheme()` 返回小写 scheme，`host()`／`host_str()` 提供规范化 host，`path()`、`query()`、`fragment()` 用于限制端点形状。

默认端口不会保留在 URL 的序列化形式中；需要默认端口数值时使用 `port_or_known_default()`。因此，要同时满足“原输入必须显式写端口”和“`:80`／`:443` 可规范化”，不能只检查解析后的 `port()`，也不能直接把 `Url::Display` 当持久化字符串。Scheduler 必须从原始 authority 验证显式端口，再使用解析后的 scheme/host 与恢复出的端口手工拼接规范串。

来源：

- url `Url` API：https://docs.rs/url/2.5.8/url/struct.Url.html
- url 源码及 `port_or_known_default` 示例：https://docs.rs/url/2.5.8/src/url/lib.rs.html

不保证事项：URL 规范结果是持久化兼容条件；升级 url 主版本或改变规范规则前，必须用实际已存记录核验，不能假设跨版本字节稳定。

## tonic 服务关闭

Tonic Server/Router 提供 `serve_with_shutdown` 和 `serve_with_incoming_shutdown`，shutdown future 完成后进入服务关闭。Scheduler 已预留 socket，使用 incoming 变体；内部 hard-state fatal 与外部关闭信号竞争触发 shutdown。

长时间存在的双向流必须同时监听内部 fatal 信号并主动结束，否则 graceful shutdown 会等待流结束，不能满足 hard-state 失败后的实例停服合同。

来源：

- tonic 0.14.6 Server：https://docs.rs/tonic/0.14.6/tonic/transport/struct.Server.html
- 仓库既有 incoming/shutdown 模式：`server/src/server.rs`。

## 核实方法

- 对照根 `Cargo.toml`、`Cargo.lock` 与 scheduler、kubemeta-rocksdb、kubemeta-proto 包依赖确认版本。
- 对照 docs.rs 对应版本 API 文档。
- 对照生成的 tonic 0.14.6 Scheduler trait，确认 unary async 签名及双向流关联类型。
- 对照共享 `kubemeta-rocksdb` 与 server 的 tonic 封装，确认仓库内可复用模式。