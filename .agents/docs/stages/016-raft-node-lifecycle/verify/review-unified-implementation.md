# Stage 16 统一实现审查记录

**日期**：2026-10-22  
**范围**：TASK-001～TASK-006 的合并代码、测试、活文档与验收证据。  
**审查方式**：独立 reviewer 只读统一审查；主模型按发现委派修复并复验。  
**最终结论**：AGREE（confidence 0.97；Blocker 0，Required 0）。

## 初审结论

初审结论：REQUEST_CHANGES（confidence 0.99）。

| 级别 | 发现 | 处置 |
|---|---|---|
| Blocker | AdmissionGate 仅用 AtomicBool 检查，close 与 Waiting→Admitting、RevisionReject 重入、读 Advance 接纳没有共同临界区 | 改为同步 Mutex 门禁；`begin_admission` 与 `reenter_waiting` 在同一临界区完成状态转换；新增两个真实门禁单测 |
| Blocker | run 消费 PeerServer JoinHandle 后，失败收尾再次 await 同一 handle，Tokio 1.53.1 会 panic | run 记录 `peer_consumed`；`finalize_stop` 只接收 Option<JoinHandle>，已消费路径不再等待；新增收尾单测 |
| Required | 首要失败存在时丢弃 finalize_stop 错误 | 新增私有 `RunFailure::Cleanup { primary, cleanup }`；公开 RunError 保持不透明，source 保留 primary，Display 同时输出 cleanup 来源链 |
| Required | 缺少同一持久目录重启时 `region_has_state` → Join 的真实接线回归 | 新增真实 RocksDB/Raft/TSO 重启用例，先断言恢复 watermark，再读旧数据并继续写入 |

## 复审结论

复审结论：REQUEST_CHANGES（confidence 0.96）。两个原 Blocker 关闭，剩余两项 Required：

1. Cleanup 的底层来源未进入公开 Display/source 报告路径；
2. 重启用例未在首次业务读前断言恢复 watermark，无法排除 Advance 补齐。

## 最终修复与复核

- `RunError::Display` 在 Cleanup 场景追加 cleanup 的逐层 `source()`；`RunError::source()` 继续保留 primary 链。公开测试断言 primary、cleanup 顶层与底层 `listener gone` 均可见。
- 重启测试在停止前记录 heartbeat watermark，重启 start 成功后、首次 range 前断言相等；原有数据恢复与后续 revision 断言保留。
- 最终 reviewer 只读复核结论：AGREE，confidence 0.97；剩余 Blocker/Required 为零。

## 主模型最终验证

reviewer 未运行构建。主模型于 2026-10-22 在最终代码上执行：

```text
cargo +nightly fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked -p server
cargo test --locked --workspace
```

结果：fmt 与 clippy 通过；server 204 passed/0 failed（4 suites）；workspace 375 passed/0 failed（13 suites）。

## 边界

统一 review 为只读审查；所有修复由 task sub agent 实施、主模型验收。未使用故障注入、mock、模拟集群或冒烟测试。
