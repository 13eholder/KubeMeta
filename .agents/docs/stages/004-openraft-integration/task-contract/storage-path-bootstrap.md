# Task Contract：storage-path-bootstrap

## Status

COMPLETED

## Task

- ID：storage-path-bootstrap
- Result：ConfigError 类型化校验 data/snap 路径与 fresh 条件，并明确 bootstrap-consumed 的 fail-closed 诊断。

## Authority Sources

- Repository policy：仓库 AGENTS 分工规范，Main 亲自执行，不委派。
- ADR：`../docs/adr/ADR-027-error-mvcc-boundary-convergence.md` §5。
- Spec：`../spec/error-mvcc-boundary-convergence.md`「ConfigError、路径重叠与 bootstrap」。
- Depends on：server-lifecycle-errors COMPLETED。

## Preconditions

- 生命周期 ServerError/anyhow 边界已稳定。
- SharedStorage::open 是 StorageOpened 边界；启动顺序保持 socket reserve 后打开存储、最后 listen。
- fresh-start 不恢复旧目录，也不自动删除用户路径。

## Postconditions

- ConfigError 类型化表达零身份、最大 Region、非 fresh、路径重叠。
- data/snap 相同、双向包含、`..` 等价路径、已有符号链接重叠均在副作用前拒绝。
- StorageOpened 前失败可原配置重试；之后失败诊断含 fresh directory consumed 和路径，保留现场。
- 端口占用无目录副作用回归保持。

## Owns

- `server/src/node.rs` 的 StorageConfig 校验/路径正规化/bootstrap 阶段
- `server/src/server.rs` 的 bootstrap 阶段上下文
- `server/tests/server.rs` 的配置与启动行为回归
- 如确有必要，可在 `server/src/server.rs` 内定义私有 ConfigError；新模块须 Ask First

## Does Not Own

- ServerError 类别、Peer/Router/Service、SharedStorage/DbError 实现、MVCC、proto、snapshot/network、自动恢复。

## Invariants

- 校验阶段不创建目录；端口冲突不消费路径。
- 最近存在祖先 canonicalize 后判断相等/祖先关系；目标目录无需预先存在。
- StorageOpened 后失败不自动删除目录，不伪装为可原地重试。

## Interfaces

- Consumes：生命周期 ServerError/anyhow、SharedStorage::open、ServerConfig/StorageConfig。
- Produces：ConfigError、正规化后的有效 data/snap 路径、bootstrap-consumed 诊断。

## Allowed

- 在 Owns 内增加纯路径 helper、Unix 条件 symlink 测试和启动行为测试。
- 使用标准库；不新增依赖。

## Ask First

- 需要新 config 模块、平台专用依赖、持久 bootstrap marker、自动清理或改变配置文件格式。

## Forbidden

- 仅比较原始 PathBuf；忽略 symlink/`..`；校验时创建目录。
- 自动删除非空目录；实现恢复旧 DB；改变 socket/Raft 正常启动顺序。
- 修改其他 Task 文件、文档或提交。

## Verification

- 表驱动行为覆盖相同、data 包含 snap、snap 包含 data、`..`、Unix symlink、独立路径。
- 每个拒绝场景断言 data/snap 无新副作用；端口释放后原配置仍可启动。
- bootstrap-consumed helper/可达失败路径断言明确诊断且目录保留。

- 修改文件列表：`server/src/server.rs`（pub `ConfigError` 四变体、InvalidArgument 载荷类型化、listen 失败附 consumed 诊断）、`server/src/node.rs`（validate 重写：身份/上界/重叠/fresh；`normalize_absolute`；`consumed_fresh_directory`；单测）、`server/src/lib.rs`（导出 ConfigError）、`server/tests/server.rs`（MaxRegion 断言类型化、新增 overlap 集成用例）。
- 路径矩阵结果：单元测试覆盖相同路径、`..` 等价、双向嵌套、Unix symlink 重叠、独立路径通过；校验失败后断言无目录副作用。`normalize_absolute` 单独覆盖相对路径、词法 `..`、存在 symlink 解析、不存在尾部分量不创建。
- 副作用证据：集成 `test_overlapping_directories_rejected_before_side_effects` 与 smoke 实测（重叠 exit 101 且 data 不存在；端口冲突 exit 101 且 data/snap 均不存在，释放端口后原配置可启动由既有 `test_bind_conflict_preserves_fresh_directories` 覆盖）。
- bootstrap-consumed：无稳定故障注入点，按 spec 使用局部 helper 行为测试 `test_consumed_diagnosis_annotates_and_preserves_chain`（诊断含 "fresh directory consumed" 与路径、类别保留、原始链可 downcast）；server.rs listen 失败路径静态附加同一诊断。
- Contract deviation：ConfigError 为 `pub` 并从 lib 导出（pub ServerError::InvalidArgument 载荷的类型可达性要求，与 Stage 003 PeerError pub 先例一致）；悬空符号链接 canonicalize 失败归 Io（fail-closed），不新增 ConfigError 变体。
- 平台限定：symlink 用例 `#[cfg(unix)]`。
- 上游假设冲突：none。

## Stop Conditions

- 无法无副作用正规化不存在路径；Windows/Unix 语义需要新产品决策；必须自动删除或引入 marker；需修改 ServerError 类别。
