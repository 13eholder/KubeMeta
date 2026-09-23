# Stage 007 Task r4（待审阅）

总门禁：[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)其余提议和[Spec r4](../spec/error-handling.md)须获整体批准；现有描述先行模式、导出薄包装及最小底层类型分支方向已有逐项用户裁定，但合同仍非 READY。以下各项均为**待实施**，AC 是未来验收条件而非本轮已通过结果。代码修改串行，最终由 Main 统一验证。

| Task | 状态 | 依赖 | 范围 |
|---|---|---|---|
| TASK-001 | 草案 | ADR/Spec 获批 | StoreMeta 与 Router 描述/登记不变量 |
| TASK-003 | 草案 | ADR/Spec 获批 | OpenRaft 日志回调和错误分类 |
| TASK-004 | 草案 | TASK-001/003 的最终行为 | Peer/service 分类与活文档 |
| TASK-002 | 草案 | ADR/Spec/Task 整体获批、最小底层错误类型及来源链在 READY 契约冻结 | Node/Config/Server 启动错误路径 |

## TASK-001：描述与登记冲突 fail-fast

- 责任：`server/src/node.rs::{StoreMeta::add_region,region_bounds,NodeStorage::add_peer,bootstrap}` 的描述/登记调用，`server/src/router.rs::{Router::register,RegisterError}`、两文件现有测试；`server/src/server.rs::Server::bind` 的固定 Region 描述调用尾端、`server/src/peer.rs` 测试 helper `ctx_with_region` 与 `server/src/service/kv.rs` 测试 helper `store`/`test_multiple_regions_response_identity` 中的 `.add_region(...).unwrap()` 仅作返回 `()` 的机械迁移。不得更动这些跨文件位置的其余逻辑，也不触碰 `create_peer` 参数/发布时序。
- TASK-001/AC-01：内部非法 ID、非法有限区间、重复描述、重叠描述 fail-fast；不插入冲突条目。已共享描述保持不可变。
- TASK-001/AC-02：同 Region 重复登记 fail-fast，不替换已有 Peer；未登记 Region 经请求路由返回 `Unavailable`，不 panic。
- TASK-001/AC-03：所有旧 `Result`/`RegisterError` 调用方（含 server.rs 生产固定描述调用及 peer.rs、service/kv.rs 测试 helper）与“重复返回 Err”旧测试迁移，生产固定 Region 路径和现有测试目标可编译运行。

## TASK-002：保留启动错误来源与边界

- 责任：`server/src/node.rs::{create_peer,bootstrap,build_raft,ready}`、`server/src/config.rs::{Config::load,from_toml}`、`server/src/server.rs::Server::bind`、`server/src/raft/rocksdb.rs::SharedStorage::open`、`server/src/lib.rs` 与 `server/src/bin/server.rs` 的相关调用；`Server::serve` 签名不在范围内。
- TASK-002/AC-01：真实文件系统/DB/解析/Raft/监听错误按其实际到达的底层类型最小透明包装：直接 `SharedStorage::open` 失败保留原始 `rust_rocksdb::Error`；经 OpenRaft storage trait 返回的失败只承诺保留其原生 `StorageError` 与 `AnyError` 诊断快照，不声称恢复或 downcast 原始 DB 对象。`source()` 对实际持有的错误可达；同类 `io::Error` 不按操作阶段强行拆公开分支，最终 CLI 立即停止启动并报告可得的来源链。
- TASK-002/AC-02：沿用描述先加入 `StoreMeta` 并共享、仅创建已描述 Region 的 Peer、之后登记到 Router 的现有顺序；`create_peer` 对未描述 ID fail-fast，真实 Raft 启动失败返回错误；装配中途失败不进入 listen，已持有句柄按现有 drop 释放，不承诺删除持久文件或等待 OpenRaft `Raft::new` 失败路径内部 task 实际退出。
- TASK-002/AC-03：导出 `Config::load`、`Server::bind` 的错误类型及所有消费者按实际可达底层类型分类；仅在类型无法直接表达时使用最薄必要组合层，不使用文本匹配或 `Box<dyn Error>` downcast 作为常规分类；`Server::serve` 签名不变，监听预留先于目录触碰、装配完成后 listen；`Server::bind` 的固定描述调用机械迁移已属 TASK-001，不在本任务重复修改。
- 审阅门禁：三项接口方向已裁定，仍待 ADR/Spec/Task 整体接受以及实际 OpenRaft 错误类型、最薄必要组合层、现有调用方在 READY 契约核定；创建/发布机制不再是架构阻断。

## TASK-003：日志 append 双出口统一分类

- 责任：`server/src/raft/log_store.rs::append` 及相关已有行为测试；不得修改 OpenRaft 上游或持久化协议。
- TASK-003/AC-01：成功回调发生在同步持久化之后，空/非空 append 与真实写失败均恰好一次回调；失败返回 `StorageError<NodeId>` 而非 panic。
- TASK-003/AC-02：失败回调的 `io::Error` 与返回值由同一 `StorageError` 产生，均保留 `Logs/Write` 上下文；不声称可从 OpenRaft `AnyError` downcast 回原始 RocksDB 错误。

## TASK-004：请求分类与活文档对齐

- 责任：`server/src/peer.rs` 的写入注释/确有偏差的分类及读屏障完整 `LogId` 比较、`server/src/service.rs::peer_status`、现有行为测试和 `server/src/command.rs` 的相关注释；`.agents/docs/architecture/{overview,request-flow}.md` 中冲突的现行描述；不改历史 Stage 文档。
- TASK-004/AC-01：未注册/0 Region、错 Region、越界、admission 前失败、内层拒绝、admission 后结果未知及读屏障失败/落后水位分别满足 Spec 错误矩阵；同组屏障成功后比较完整 `last_applied` 与 `read_log_id` 而非仅 index；保留 permit 交接与线性读不变量，不增加无依据的可重试承诺。
- TASK-004/AC-02：活文档与实际代码/系统不变量一致；不再将 Region 0 描述成 service 校验，或将重复注册描述成可恢复错误。已有覆盖改断言行为而非错误措辞。

## 完成定义

四项有效任务全部满足各自 AC，合同 COMPLETED，验证记录含真实命令/输出、未覆盖范围；TASK-002 在整体批准、契约 READY 并完成之前不封版。若批准后调整任务，先修订 Spec/Task/合同及 Stage 索引状态，再执行；不把被撤销任务计为已完成。
