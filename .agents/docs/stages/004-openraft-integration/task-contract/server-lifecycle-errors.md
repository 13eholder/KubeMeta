# Task Contract：server-lifecycle-errors

## Status

COMPLETED

## Task

- ID：server-lifecycle-errors
- Result：ServerError 只承载生命周期错误，server crate 使用 anyhow context 保留配置、IO、存储、Raft 与 transport 错误链。

## Authority Sources

- Repository policy：仓库 AGENTS 分工规范，Main 亲自执行，不委派。
- ADR：`../docs/adr/ADR-027-error-mvcc-boundary-convergence.md` §2。
- Spec：`../spec/error-mvcc-boundary-convergence.md`「生命周期错误与 anyhow」。
- Depends on：peer-error-semantics COMPLETED。

## Preconditions

- NodeStorage::txn/range 已直接返回 PeerError；Service 不消费 ServerError。
- DbError/SharedStorage 已稳定；领域层错误均实现 std::error::Error。
- workspace 已声明 anyhow，本任务仅为 server crate 启用。

## Postconditions

- ServerError 无 Peer 变体，仅有 InvalidArgument/Io/Network/Internal 生命周期类别。
- bin/Node/Server 通过 anyhow Context 添加动态操作/路径并保留原始 chain/downcast。
- load_config 不再将 io/toml 错误先格式化成 String。
- 领域模块签名中不出现 anyhow::Error。

## Owns

- `server/src/server.rs`
- `server/src/node.rs` 中生命周期装配错误转换
- `server/src/bin/server.rs`
- `server/Cargo.toml`
- `Cargo.lock` 中由依赖解析产生的必要变化

## Does Not Own

- Peer/Router/Service 请求错误、DbError/MVCC、路径重叠规则、bootstrap 阶段策略、proto、snapshot/network。

## Invariants

- ADR-027：请求面与生命周期面分离；领域错误保持 thiserror 类型化。
- 启动仍按 validate→socket bind→storage/Raft→listen；端口冲突无目录副作用。
- main 保持启动错误 panic 的既有用户决定，但诊断包含完整上下文链。

## Interfaces

- Consumes：Peer task 已完成的 Node 请求签名、SharedStorage/DbError、ConfigError 后续冻结占位。
- Produces：生命周期 ServerError 四类、anyhow 上下文转换、`load_config -> anyhow::Result<Config>`。

## Allowed

- 增加 `anyhow.workspace = true`；删除手写 boxing/context helper；调整生命周期错误测试。
- 运行聚焦配置加载/ServerError 测试；完整门禁由 integration Task 运行。

## Ask First

- 需要新增依赖、改变 main panic/退出码、改变 ServerError 四类或服务启动顺序。

## Forbidden

- 领域层返回 anyhow；重新把 Peer 放入 ServerError；把 Db/Raft 错误字符串化。
- 修改路径重叠/bootstrap 策略、协议、存储格式、MVCC、snapshot/network。
- 手工编辑无关 Cargo.lock 内容或提交。

## Verification

- 错误链可 downcast 到原始 io/toml/OpenRaft/DbError（按可达路径验证）。
- 搜索确认 anyhow 只在 bin/node/server 装配边界；ServerError 无 Peer。
- 既有启动诊断类别和端口冲突行为保持。

- 修改文件列表：`server/src/server.rs`（ServerError 收敛为 InvalidArgument/Io/Network/Internal，删除 Peer 变体与 context+Box 同构字段及 boxing helper，Io/Network/Internal 载荷为 anyhow 链）、`server/src/node.rs`（生命周期错误全部经 anyhow context 构造）、`server/src/bin/server.rs`（load_config 返回 anyhow::Result，panic 打印完整链）、`server/Cargo.toml`（+anyhow.workspace）。
- 依赖变化：仅新增 `anyhow.workspace = true`；Cargo.lock 随解析更新（anyhow 已在 workspace，无新引入）。
- 错误链证据：smoke 实测缺配置 panic 输出 `read config server/config/config.toml: No such file or directory (os error 2)`（保留 io 原始链）；端口冲突 panic 输出 `io failure: bind server listener: Address already in use (os error 98)`；集成测试 `test_bind_conflict_preserves_fresh_directories` 经 `chain.downcast_ref::<std::io::Error>()` 断言 AddrInUse 可达。
- 聚焦测试：`cargo test -p server` 47→53 项通过（本任务时点 47 项）。
- 静态检查：anyhow 只出现于 `bin/server.rs`、`node.rs`、`server.rs`（grep 复核；log_store/rocksdb 命中均为"不依赖 anyhow"注释）；ServerError 无 Peer。
- Contract deviation：none（anyhow::Error 无法作 thiserror `#[source]`，类别变体以 `{0:#}` Display 承载完整链——符合"删除同构字段、保留 cause chain"的决定意图）。
- 上游假设冲突：none。

## Stop Conditions

- anyhow 无法保留公开 ServerError 所需链；必须改变退出策略；ConfigError 形状未稳定且阻塞生命周期接口；需要修改 Owns 外文件。
