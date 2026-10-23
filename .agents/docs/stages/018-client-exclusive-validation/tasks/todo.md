# Todo：客户端独占校验闭环

**修订号**：R1
**日期**：2026-10-23

验收编号引用 Spec R3 的 A 表；正文以 Spec 为准。

- [x] TASK-001：Go 资源形状正规化端口与测试迁移（委派，见 Contract TASK-001）
  - AC-01：对应 Spec A01——通过。`TestNormalizeResourceRangeShapes` 逐行覆盖 A1～A8/R1～R8，证据见 Contract 验收回填。
  - AC-02：对应 Spec A02——通过。`TestGetRejectsShapesBeforeDataRPC` 断言 InvalidArgument、`regionCalls()==0`、`rangeCalls()==0`；点读测试通过。
  - 验证：Contract TASK-001 的 V1～V3。
  - 文件：`client/go/internal/compat/normalize.go`、`normalize_range.go`、`normalize_test.go`、`client/go/client/v3/kv_test.go`。
- [x] TASK-002：文档澄清与等价/回归证据（主模型自执行，无 Contract）
  - AC-01：对应 Spec A03——通过（基线一致）：零改动 diff 成立；`cargo test --locked -p server` 209/1，唯一失败为 017 封版态既有失败，与本轮零改动路径无关。
  - AC-02：对应 Spec A04——通过：LeaseID 既有注释一句修正，与 normalizer 一致。
  - AC-03：对应 Spec A05——通过：api-subset 三处澄清完成；链接/索引检查通过并记录于 verify/final-implementation.md。
  - AC-04：对应 Spec A06——通过：verify/rust-equivalence.md 交付逐行推演与两侧覆盖清单。
  - 验证：Spec V1 对应命令；证据落 `verify/`。
  - 文件：`client/go/client/v3/kubernetes/interface.go`（一句既有注释）、`.agents/docs/architecture/api-subset.md`、`verify/final-implementation.md`、`verify/rust-equivalence.md`。
