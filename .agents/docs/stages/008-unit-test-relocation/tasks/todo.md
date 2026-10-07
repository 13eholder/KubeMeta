# Todo：单元测试文件迁移（Stage 008）

- [x] TASK-001：样板迁移 `src/mvcc/state_machine.rs`
  - AC-01（单文件）、AC-02、AC-03（聚焦）、AC-04（fmt）；聚焦测试 4 项全绿
- [x] TASK-002：纯逻辑组迁移（mvcc/state、config、service 全家，7 文件）
  - AC-01、AC-02、AC-03、AC-04（fmt + `cargo test --lib`）
- [x] TASK-003：依赖组迁移（node、peer、raft×3、router、server、service/kv，7 文件）
  - AC-01、AC-02、AC-03、AC-04（fmt + `cargo test --lib`）、AC-05（test_support 引用不变）
- [x] TASK-004：全量验证与文档同步
  - AC-01—05 全量核验通过（[VERIFY.md](../verify/VERIFY.md)）；STAGE/ADR 已回填；等待用户审阅

状态标记：`[ ]` 未开始、`[-]` 进行中、`[x]` 完成。
