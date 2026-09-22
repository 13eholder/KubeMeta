# Stage 005 任务清单

- [x] 任务 1：D/R 类型收敛与 term 补填（command/result/raft/state_machine/mvcc）
- [x] 任务 2：Config 字段调整与 config.toml 同步
- [x] 检查点 1：workspace check 全绿
- [x] 任务 3：peer.rs 重写（句柄 + 完成任务 + 三分支 + gate 钩子）
- [x] 任务 4：router.rs 注册表化 + node.rs 计数器先行装配
- [x] 检查点 2：server 单元测试全绿（gate 形状证明）
- [x] 任务 5：service 层 response_header 迁移与 identity 缓存
- [x] 任务 6：集成测试适配与并发业务回归
- [x] 检查点 3：fmt/check/test/clippy + smoke 全绿
- [x] 任务 7：验证记录与 STAGE.md 更新
- [x] 任务 8：reviewer 终审实现 diff 并关闭发现项（历史终审及增量复核见 [VERIFY](../verify/VERIFY.md)）

2026-09-22 按用户指令封版：以上任务沿用本轮既有流程与验证记录，不按新开发规范补建 Task Contract；后续工作从新 Stage 开始。
