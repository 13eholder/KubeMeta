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
- 每个文件的测试必须按领域放入 `tests` 下的子模块，不得直接放在 `tests` 根模块。例如 Command KV 转换测试位于 `tests::command::kv`，MVCC State 测试位于 `tests::mvcc::state`。

## 分工规范

- 主 Agent 负责编排调度、分析汇总、任务执行。
- 代码审查交给 advisor 模型执行。
- 除非用户指定，否则主 Agent不得将代码修改和文档编写任务交给sub agent
