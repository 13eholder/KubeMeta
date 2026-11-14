# 提交信息规范

**最后核实**：2026-11-14

## 规则

- 提交信息一律使用英文编写。
- 提交信息必须以类型前缀开头：`feat:`、`chore:`、`style:`、`fix:`、`refactor:`、`docs:`、`test:`。
- 标题是一句简要的变更描述，只说做了什么；不得出现 Stage 编号、ADR 编号、轮次等溯源或过程标记。
- 正文用若干条目列出本次更改内容；条目自足：不读 Stage 文档也能看懂本次改了什么。为什么、怎么做的完整记录写入 Stage 文档，不在提交信息中展开。
- 尾部以固定格式链接对应 Stage 文档，与正文空行分隔；无对应 Stage 的提交可省略：

  ```text
  Stage: .agents/docs/stages/<NNN>-<slug>/STAGE.md
  ```

## 格式

```text
<type>: <concise change description>

- Change 1
- Change 2

Stage: .agents/docs/stages/005-single-node-raft-flow/STAGE.md
```

## 示例

取自本仓库真实提交：

```text
✅ feat: Implement asynchronous call flow and refactor Router into a registry
✅ refactor: Convert Peer to an actor and add a Router mailbox pipeline
✅ docs: Finalize the Fake Raft facade work

❌ feat: Implement ADR-030 asynchronous call flow          —— 标题含 ADR 编号
❌ docs: Finalize Stage 003 Fake Raft facade               —— 标题含 Stage 编号
❌ refactor: Convert Peer to an actor (round 2)            —— 标题含轮次标记
❌ feat: 落地异步调用流程与 Router 注册表化重构            —— 描述部分不是英文
❌ Implement asynchronous call flow                       —— 缺少类型前缀
```
