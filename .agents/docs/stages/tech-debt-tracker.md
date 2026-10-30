# 技术债台账

**机制**：Stage 封版时，应然 vs 实然差异表中标"否"（不回溯更新应然文档）的行、以及实现中显式 defer 的决策，必须登记到本表。本表是下一轮 Stage backlog 的候选输入。

| 登记日期 | 来源 | 债务/待定项 | 背景 | 状态 |
|---|---|---|---|---|
| 2026-09-16 | Stage 005 差异表 | 代码注释不引用 ADR/spec（清除 62 处） | 差异行标"否"：属编码规范而非设计，无需回溯应然文档 | closed：后续由 `AGENTS.md` 的“不新增注释、迁移保留原有注释”硬规则取代，原注释规范文档已删除 |
| 2026-09-16 | Stage 005 契约·资源生命周期；Stage 006 ADR-031/TASK-001 | 未来 Region 分裂取号策略 | Stage 005 契约明示"分裂取号策略后续 Stage 裁定"；其局部 `AtomicU64` fetch_add 计数器已由 Stage 006 删除，当前描述在共享前显式建立，生产固定 Region 1；未来分裂取号策略仍待裁定，不以本项恢复历史计数器 | open：远期待定，当前不实现分裂 |
| 2026-09-16 | Stage 004 差异表 | 分布式路由、Go 客户端及共享设施 | ADR 长期描述包含这些能力，实际代码尚无；不以占位实现冒充完成 | open |
| 2026-09-18 | check-docs 首次运行 | 历史 Stage 文档链接腐烂：004 三篇 ADR 的跨 Stage 引用少一级 `../`（6 处失效）；003 ADR-010 反向引用 004 失效；002 API-SUBSET 引用的根目录 `ref.md` 已不存在 | 历史 Stage 文档是归档快照，`scripts/check-docs.sh` 不检查其内部链接；是否回填修复由后续 doc-gardening 决定 | open |
| 2026-09-22 | Stage 006 封版·原型收缩 | TestGate 移除后配置超时/容量隔离行为无测试覆盖；关闭收束、在途 permit 观察、DB 重开断言随关闭接口一并移除 | 用户裁定原型阶段不做故障注入/系统关闭检测/分布式正确性检测，待对外接口稳定后再实现 | open |
| 2026-09-23 | Stage 007 TASK-004 核查 | 历史 Stage（002/003/004/006）封版文档共 12 条相对链接失效（含 2026-09-18 已登记 004 三篇 ADR 少一级 `../` 等；本次全仓扫描 625 条中仅此 12 条失效，architecture/ 与 Stage 007 为 0） | 封版历史不回写；是否统一 doc-gardening 修复仍待定，与 2026-09-18 条目同属一批 | open |
| 2026-10-15 | Stage 011 R1 审查建议 | 测试 TempDir fixture 建目录前先幂等 `remove_dir_all` | 进程被 kill 后残留目录在 pid 复用时可能撞名（表现为测试失败，非静默通过）；meta_store/metadata/allocator/service 测试共用该形态 | open |
| 2026-10-15 | Stage 011 R1 审查建议 | CanonicalUrl 前导零端口（如 `:080`）接受+规范化行为补显式测试用例 | 行为正确（url 规范化），当前无测试固化 | open |
| 2026-10-15 | Stage 011 R2 N1 | 收窄 scheduler 各模块顶部 `#![allow(dead_code)]`（config/error/model/meta_store/metadata/allocator/service） | 接口已随 TASK-013～018 接线，模块级 allow 长期会掩盖真死代码；改为字段级或删除 | open |
| 2026-10-15 | Stage 011 R2 N2 | Allocator inner JoinError 由 `resume_unwind` 改 typed poison | 需 Metadata 暴露 FatalState 访问器；触发前提（共享 crate 在 Result 之外 panic）当前不可达，无盘/内存不一致窗口（R2/R3 已核实论断） | open |
| 2026-10-15 | Stage 011 R2 N5 | `metadata.rs` 错误消息 "scan limit must not exceed 10000" 改 `{MAX_SCAN_LIMIT}` 内插 | 常量-文案漂移风险（service.rs 已用内插） | open |
| 2026-10-15 | Stage 011 R3 建议 | `scheduler/src/main.rs` ctrl_c 失败视作 fatal；集成测试 `connect_channel` 的 `yield_now` 忙等改 1ms sleep | 低优先：Linux 信号驱动不可用不可达；忙等仅测试期 CPU 占用 | open |
| 2026-10-16 | Stage 012 TASK-004 验收 | Store 心跳容量数据无配置来源：capacity=available=0、replica_count=Region 数 | S1 无容量字段、kubemeta_rocksdb 无空间 API；Scheduler 仅校验 available≤capacity | open：补容量配置项后上报真实值 |
| 2026-10-16 | Stage 012 合并审查 M1 | client_url 端口 0 且监听端口非 0 的组合被原样通告（`:0` 写入 PutStore，客户端拨号必败且无具名拒绝） | Spec 字面为「否则保持独立通告值」，当前行为不违约；具名拒绝需 Spec 先裁定语义 | open |
| 2026-10-16 | Stage 012 合并审查 M2 | 控制面重试可重试集含 `Cancelled`/`Internal`/`Unknown`，宽于 Spec 枚举（连接拒绝、Unavailable、超时/DeadlineExceeded、响应前 EOF/reset） | `Internal`/`Unknown` 是 h2 EOF/reset 实际上报码；`Cancelled` 超枚举，有 10s 总预算兜底 | open：Spec 措辞对齐或收窄分类 |
| 2026-10-16 | Stage 012 合并审查 M9 | server/tests/server.rs 夹具无 Drop 兜底，断言失败时残留临时目录与后台任务（仅测试进程生命周期内） | 正常路径零残留（TASK-007 已验证）；失败路径清理属测试卫生 | open |
| 2026-10-16 | Stage 012 端到端验收观察 | 空 keyspace 响应头 revision=0、首次写 revision=1（etcd 语义为空库 revision=1） | Spec 未裁定 revision 起步值；差异影响依赖 etcd revision 起步语义的调用方 | open：兼容目标明确后裁定 |
| 2026-10-16 | Stage 012 提交前链接检查 | 全仓 md 相对链接复检：1099 条中 24 条失效——历史 Stage 002/003/004/006/009/010 内部跨 Stage 引用与 user_design.md 引用（含既有 2026-09-18/09-23 登记批次）；本轮已修复活文档 domain/openraft.md 的 bootstrap 路径漂移 | 历史 Stage 是归档快照不回写；user_design.md 属未提交设计材料 | open |
| 2026-10-16 | Stage 012 提交前链接检查；Stage 014 活文档收口 | domain/openraft.md「既有设计来源」节引用 stages/ 路径，不符合活文档防腐规则 | 本轮已把有效事实写成自包含主题，并保留固定版本源码依据，移除历史阶段回链 | closed：2026-10-18 完成，当前活文档路径与编号检查见 Stage 014 验证记录 |
| 2026-10-23 | Stage 017 封版；ReviewG2/ReviewG3非阻断建议 | 多Region部署时按Region隔离心跳失败计数与重置策略 | 当前为受信单Region，某Region成功重置共享计数的跨Region影响不可达；未来放开多Region前须裁定并验证，当前不新增功能 | open：未来多Region前处理，不阻断本轮 |
| 2026-10-23 | Stage 018 封版·A03 环境事实 | `cargo test -p server` 既有失败：`server::tests::test_cleanup_failure_preserves_primary_and_cleanup_sources`（`server/tests/unit/server.rs:668` 期望文本与 `server/src/server.rs:118-119` 实际格式不符，终审静态定位） | 017 封版态即确定性存在（终审证据只跑过滤子集未含此测试）；Stage 018 对 server 零改动、失败集合与基线一致 | open：用户裁定暂记技术债，不立即开 debug 轮次 |
| 2026-10-24 | Stage 021 ADR-067 D5 → ADR-068 | `meta::KeyRange`/`KeyInterval` 尚未接线，`kv::KeyRange` 仍是唯一生产类型 | 两者形状不同；`kv::KeyRange` 参与 `RangeCommand` 的 bincode Raft 日志编码，直接迁移会改变日志字节。当前以 `#[allow(dead_code)]` 暂存 meta 定义 | resolved：ADR-068 与 `test_key_range_bincode_compatibility` 证明编码一致后完成迁移，旧类型与 allow 已删除 |
