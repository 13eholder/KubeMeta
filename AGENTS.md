# AGENTS.md

## 语言规范

- 文档、提交信息（commit message）一律使用中文编写。
- 提交信息必须以类型前缀开头（如 `feat:`、`chore:`、`style:`、`fix:`、`refactor:`、`docs:`、`test:`），前缀后具体内容使用中文。

## 分工规范

- 主 Agent 只负责编排调度、分析汇总。
- 具体执行任务交给 smol/task 模型执行。
- 代码审查交给 advisor 模型执行。
