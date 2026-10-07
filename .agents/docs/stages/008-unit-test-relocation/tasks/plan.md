# Plan：单元测试文件迁移（Stage 008）

**依据**：Spec r1、ADR-039；执行者为主模型（用户指令），无委派。

## 阶段 0：基线（已完成）

- `cargo test --lib -- --list` 清单固化到 `verify/baseline-tests.txt`：50 项。

## 阶段 1：样板迁移（TASK-001）

- 只迁 `src/mvcc/state_machine.rs`，验证规则与工具链（编译、聚焦测试、fmt）。
- 失败即停，修正规则后再扩大范围。

## 阶段 2：纯逻辑组（TASK-002）

- 迁 #2–#8（mvcc/state、config、service 全家）：无 `test_support` 依赖。
- 门禁：`cargo test --lib` 全绿 + `--list` 与基线一致 + `cargo fmt --check`。

## 阶段 3：依赖组（TASK-003）

- 迁 #9–#15（node、peer、raft、raft/log_store、raft/state_machine、router、server、service/kv）：测试消费 `crate::node::test_support`，验证引用不变。
- 门禁同阶段 2。

## 阶段 4：全量验证与文档同步（TASK-004）

- `cargo test`（全目标，含 `tests/server.rs` 集成测试）。
- `cargo clippy --all-targets` 无新警告。
- AC-01/02/05 结构核验：源文件无残留测试体、新文件集合与映射表一致、排除项保留、禁设文件不存在。
- 回填 STAGE.md 实然/差异/验证与 ADR 实际后果；等待用户审阅，不提交、不封版。

## 风险与缓解

| 风险 | 缓解 |
|---|---|
| 机械去缩进破坏 raw string 内容 | 内容逐字保留，缩进交 rustfmt（ADR-039 D3） |
| 误建 `tests/unit.rs`/`tests/unit/main.rs` | 只创建映射表 15 个文件，阶段 4 显式核验 |
| 误切 `test_support` 或 item 级 cfg(test) | 按行范围切割，排除项列于 Spec |
| 测试丢失/重复 | 前后 `--list` 清单 diff 为空 |
