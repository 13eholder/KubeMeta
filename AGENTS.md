# AGENTS.md

## 项目定位
- 本系统唯一服务的上层应用是 Kubernetes v1.35.5。
- 本系统的协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes v1.35.5 实际使用的 etcd API 子集为准。

## 语言规范

- 文档、提交信息（commit message）一律使用中文编写。
- 提交信息必须以类型前缀开头（如 `feat:`、`chore:`、`style:`、`fix:`、`refactor:`、`docs:`、`test:`），前缀后具体内容使用中文。

## 文档规范

- 开发文档（Stage、计划、ADR 等）统一存放到 `.agents/docs/` 目录下。

## 测试规范

- Rust 单元测试函数统一命名为 `test_<场景>_<行为>`。
- 场景和行为使用业务语义；行为不得写成“动词 + 名词”的冗长形式，不重复测试场景已经隐含的前置条件。例如 `test_txn_create` 已隐含 `Compare(ModRevision == 0) + Success(Put) + NoFailure`。
- trivial的场景不做测试,如getter/setter/unimplement等
- 测试的是模块的可观测行为而非内部实现

## 分工规范
- 主模型负责代码阅读、调研、任务编排调度、文档编写、调试、工作验收与代码审阅
- 主模型必须维护系统设计的概念一致性
- 主模型亲自执行任务，不得委托给其他模型

## Stage文档规范
- 讨论、行为与当前阶段的目标、设计保持一致
- 不需要与历史阶段文档保持一致，这种不一致更凸显架构变化和设计