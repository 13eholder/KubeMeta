# Stage 003 原子任务：Validated Range Command

**日期**：2026-09-07
**状态**：已完成，用户已批准提交
**规格**：[Validated Range Command规格](../spec/validated-range-command.md)
**计划**：[Validated Range Command计划](./validated-range-command-plan.md)
**ADR**：[ADR-011](../docs/adr/ADR-011-validate-range-at-command-boundary.md)

## 任务1：定义Command范围类型
- [x] Owned KeyRange与ValidatedRange；
- [x] RangeOption迁入command；
- [x] RangeCommand构造完成形状校验。

## 任务2：迁移协议转换
- [x] RangeRequest同时完成标量和形状校验；
- [x] 错误映射InvalidArgument；
- [x] 合法形状测试覆盖。

## 任务3：收敛MVCC接口
- [x] Backend/State/Snapshot Range不可失败；
- [x] PeerError删除InvalidRange；
- [x] FutureRev保持Peer判断；
- [x] Txn compare使用point get。

## 任务4：迁移测试
- [x] State契约使用ValidatedRange helper；
- [x] Peer/Server合法Command使用构造器；
- [x] 不存在下层非法Range测试。

## 任务5：验证评审
- [x] 聚焦和全量测试；
- [x] fmt、clippy、workspace check；
- [x] 独立code-reviewer复审PASS；
- [x] 唯一Important已修复，Critical/Important清零；
- [x] 用户审阅前工作区保持未提交，现已批准提交。
