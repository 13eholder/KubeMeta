# 统一错误处理实施计划 r4（待审阅）

## 前置门禁

[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)中的描述先行、公开薄包装、按底层类型最小分支三项方向已有用户逐项裁定；[Spec r4](../spec/error-handling.md)和[Task r4](todo.md)及其余 ADR 提议尚待整体接受。编码前仍须接受 ADR/Spec/Task，契约按对应输入版本核验为 READY 后才可委派。TASK-002 不新增发布机制，导出错误不按目录/套接字等同源 `io::Error` 的阶段自动拆分；直接 DB 打开保留原始来源，OpenRaft storage trait 转换后的故障只能保留其原生 `StorageError` 诊断快照。实际 OpenRaft 类型与必要组合层在 READY 前核对。

## 序列与边界

1. **TASK-001**：在描述与登记入口建立 fail-fast，迁移 `NodeStorage::add_peer` 的登记返回和全部调用/测试；还负责 `server/src/server.rs::Server::bind` 固定描述调用尾端及 `server/src/peer.rs`、`server/src/service/kv.rs` 测试 helper 的 `.add_region(...).unwrap()` 机械迁移，不更改这些文件的其他逻辑。LSP 再核对符号引用以确保生产与测试目标可编译；TASK-002 才改 `Server::bind` 的其余启动错误出口。
2. **TASK-003**：独立调整 `RaftLogStore::append` 回调/返回值统一 `StorageError` 分类；不改变实际同步写顺序。这项与 001 在概念上独立，但仓库规则要求所有代码写者串行。
3. **TASK-004**：核对 Peer 内外层失败、read barrier、service 映射；保留已正确行为，修订误导性注释/命名及真正冲突的测试，更新活文档；在最终源码形态确定后执行。
4. **TASK-002**：在既有描述先行/创建后登记顺序中将未描述 `create_peer` 调用改为 fail-fast；`Config::load` 与 `Server::bind` 按实际可达的错误类型透明包装，必要时用最薄组合层承载不同 Rust 类型，不尝试从 OpenRaft `AnyError` 恢复原始 RocksDB 对象。库启动失败立即返回、CLI 立即终止并报告可得来源链；`Server::serve` 不改公开签名，所有导出调用方同步迁移。

## 验证与交付

每个代码任务由唯一写者执行；修改前用可用 LSP references 核对导出符号及调用方。下发给 agent 的任务不运行全局格式、lint、测试。Main 统一运行项目指定格式/静态检查与针对性 `server` 测试，验证重复装配 panic、未注册/错 Region 可捕获、读写分类与 append 回调；真实服务启动/错误退出路径做 smoke。系统不变量、架构概览、请求路径与当前行为保持一致，不改 Stage 006 历史。验证证据落在本 Stage 验证文档（实施时创建），记录实际命令、结果和任何未覆盖路径；本轮仅设计，不以历史验证冒充本轮结果。
