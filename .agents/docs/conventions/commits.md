# 提交信息规范

**来源**：AGENTS.md 语言规范
**最后核实**：2026-09-22 提交信息格式修订

## 规则

- 文档、提交信息一律使用中文编写。
- 提交信息必须以类型前缀开头：`feat:`、`chore:`、`style:`、`fix:`、`refactor:`、`docs:`、`test:`，前缀后具体内容使用中文。
- 标题是一句简要的变更描述，只说做了什么；不得出现 Stage 编号、ADR 编号、轮次等溯源或过程标记。
- 正文用若干条目列出本次更改内容；条目自足：不读 Stage 文档也能看懂本次改了什么。为什么、怎么做的完整记录写入 Stage 文档，不在提交信息中展开。
- 尾部以固定格式链接对应 Stage 文档，与正文空行分隔；无对应 Stage 的提交可省略：

  ```text
  Stage: .agents/docs/stages/<NNN>-<slug>/STAGE.md
  ```

## 格式

```text
<类型前缀>: <一句简要描述>

- 更改内容 1
- 更改内容 2

Stage: .agents/docs/stages/005-single-node-raft-flow/STAGE.md
```

## 示例

取自本仓库真实提交（2026-09-22 历史改写后）：

```text
✅ feat: 落地异步调用流程与 Router 注册表化重构
✅ refactor: Peer actor 化与 Router 邮箱管道
✅ docs: 封版 Fake Raft 门面阶段

❌ feat: 落地 ADR-030 异步调用流程与 Router 注册表化重构 —— 标题含 ADR 编号
❌ docs: 封版 Stage 003 Fake Raft 门面                    —— 标题含 Stage 编号
❌ refactor: Peer actor 化与 Router 邮箱管道（第二轮）     —— 标题含轮次标记
❌ feat: add router registry                              —— 描述部分不是中文
❌ 落地异步调用流程与 Router 注册表化重构                  —— 缺少类型前缀
```
