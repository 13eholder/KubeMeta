# 技术债台账

**机制**：Stage 封版时，应然 vs 实然差异表中标"否"（不回溯更新应然文档）的行、以及实现中显式 defer 的决策，必须登记到本表。本表是下一轮 Stage backlog 的候选输入。

| 登记日期 | 来源 | 债务/待定项 | 背景 | 状态 |
|---|---|---|---|---|
| 2026-09-16 | Stage 005 差异表 | 代码注释不引用 ADR/spec（清除 62 处） | 差异行标"否"：属编码规范而非设计，无需回溯应然文档 | closed：已编码进 conventions/comments.md |
| 2026-09-16 | Stage 005 契约·资源生命周期 | Region 计数器分裂取号策略 | 契约明示"分裂取号策略后续 Stage 裁定"；当前 `AtomicU64` fetch_add 仅覆盖单节点单 Region | open |
| 2026-09-16 | Stage 004 差异表 | 分布式路由、Go 客户端及共享设施 | ADR 长期描述包含这些能力，实际代码尚无；不以占位实现冒充完成 | open |
| 2026-09-18 | check-docs 首次运行 | 历史 Stage 文档链接腐烂：004 三篇 ADR 的跨 Stage 引用少一级 `../`（6 处失效）；003 ADR-010 反向引用 004 失效；002 API-SUBSET 引用的根目录 `ref.md` 已不存在 | 历史 Stage 文档是归档快照，`scripts/check-docs.sh` 不检查其内部链接；是否回填修复由后续 doc-gardening 决定 | open |
