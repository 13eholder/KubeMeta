# 任务2：全部Task Contract独立审查

**日期**：2026-10-22
**状态**：首轮REQUEST_CHANGES → R2修订 → 第二轮明确AGREE，无开放阻断项。
**新的审查者**：StageContractGateReview；与任务1的StageDesignGateReview不同，且未复用此前报告reviewer。
**输入**：三ADR/Spec R1保持不变；12份Contract R1已完整读取；当前修订为Contract R2、Plan/Todo R2。

## 两道门禁顺序

任务1的新reviewer明确AGREE后，主模型才创建12份Contract，并即时加入Stage前向索引。第二reviewer全文读取12份契约及其上游、源码，核验36项AC、真实符号、输入指纹、消息生产消费侧、权限和状态；未运行代码或生成器。

## 首轮异议与处理

| ID | 异议 | 处理 | 复审落点 |
|---|---|---|---|
| F1 | 006验收需007/008而后两份又要求006先验收，形成READY/验收循环 | 接受。最小原子包WP-A由同一owner执行006→007→008，外部004/005验收后共同READY，008整链后各自AC独立回写/分别验收；不造stub、不提前006 COMPLETED | Plan/Todo R2；006～008状态/前置/依赖/验证，010门禁与Stage摘要 |
| F2 | test_concurrent_txn_pipelined在tests/server.rs，--lib匹配0 | 接受。改用--test server；仅执行现有集成用例，不扩该文件编辑权 | TASK-005/V3 |
| F3 | 12份Postconditions循环回指AC，缺任务级可观察保证 | 接受。36项P逐项写明类型/状态/取消/期限/恢复/来源/证据结果，引用实际C，不再空转 | 全部Contract Postconditions |
| F4 | File行模板未逐路径标新增/修改/删除 | 接受。逐路径标性质，明确上游创建后的修改、生成器输出及删除旧convert | 全部Contract Change Targets |

reviewer在讨论中明确同意WP-A为保持冻结Client::run接口且不引入stub的最小执行安排；Spec/ADR/父36项AC未改变。007建立run，008同一owner后续编辑完成stop/join，交叠文件禁止并发。与实现依赖未满足有关的DRAFT是诚实门禁，不是文档缺失。

## 最终复审与证据边界

StageContractGateReview重新全文读取Plan/Todo R2、全部12份Contract R2、Stage及本审查记录，独立核验Spec/ADR未变化与新的父输入指纹后，明确回复：“复审结论：AGREE”“整组契约文档无剩余阻断”。overall_correctness=correct，confidence=0.9（reviewer自述，非运行覆盖率）。

四项F均确认闭环：WP-A从Plan/Todo到三契约门禁/owner/AC再到Stage一致；005测试target正确；36条P逐项为可观察保证；File逐路径标性质。父36项AC正文逐字未变；Plan SHA为82dd9995c7fb779ea53e12bad0073da7e7741cf03f39e980fc32250dee32c604，Todo SHA为f700657781d9c7473fc2882cff2928ffa0cc8bd6cf2b4b92ce20b95c27954025。

复审后仅更新批准/状态/证据元数据：001无实现前置，经主模型门禁核验为READY；002～012因实际实现前置未满足仍DRAFT。全部实现未开始，Required Evidence中的执行结果待执行；技术同意不是代码已满足，Stage保持draft。

未运行构建/测试/生成器；reviewer未以历史测试代替证据。若Spec/ADR/Task相关语义再次变化，受影响Contract按规则退回DRAFT并重新核验，不以本次AGREE永久授权。
