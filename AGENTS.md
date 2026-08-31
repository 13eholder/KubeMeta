# AGENTS.md

## 项目定位
- 本系统唯一服务的上层应用是 Kubernetes v1.35.5。
- 本系统的协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes v1.35.5 实际使用的 etcd API 子集为准。

## 语言规范

- 文档、提交信息（commit message）一律使用中文编写。
- 提交信息必须以类型前缀开头（如 `feat:`、`chore:`、`style:`、`fix:`、`refactor:`、`docs:`、`test:`），前缀后具体内容使用中文。

## 文档规范

- 开发文档（Stage、计划、ADR 等）统一存放到 `.agents/docs/` 目录下。

## 分工规范

- 主 Agent 负责编排调度、分析汇总，简单的任务直接做。
- 复杂任务拆解后，具体执行任务交给 smol/task 模型执行。
- 代码审查交给 advisor 模型执行。
