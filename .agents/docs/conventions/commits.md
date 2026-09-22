# 提交信息规范

**来源**：AGENTS.md 语言规范
**最后核实**：Stage 005（2026-09-16）

## 规则

- 文档、提交信息一律使用中文编写。
- 提交信息必须以类型前缀开头：`feat:`、`chore:`、`style:`、`fix:`、`refactor:`、`docs:`、`test:`，前缀后具体内容使用中文。

## 示例

取自本仓库真实提交：

```text
✅ feat: 落地 ADR-030 异步调用流程与 Router 注册表化重构
✅ refactor: 收敛配置错误边界并结束 OpenRaft Stage
✅ test: 扁平化测试模块嵌套,去除冗余领域子模块
✅ docs: 封版 Stage 003 Fake Raft 门面
✅ fix: …（前缀 + 中文描述）

❌ feat: add router registry            —— 描述部分不是中文
❌ 落地 ADR-030 重构                     —— 缺少类型前缀
❌ feature: …                           —— 前缀不在约定集合内
```
