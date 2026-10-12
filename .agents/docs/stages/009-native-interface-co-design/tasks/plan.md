# 执行计划：原生接口重构与必要 Go 兼容产物

**修订**：v1（2026-10-11，原 Stage009SpecReviewer 已agree、剩余问题0；待用户计划确认）。
**当前权限**：本轮仅落地并审查计划/任务/契约，不修改生产代码、不分派实现。全部 Contract 为 DRAFT；用户接受上游与计划、前置依赖有实际证据后，逐项核验 READY，不批量假标 READY。

**执行者知识边界**：用户明确要求实现sub agent不依赖主模型对话知识，也不再核实K8s/etcd源码。执行前完整读取 [执行知识手册](execution-handbook.md)、[兼容六文件素材](../design/compatibility-materials.md)、[验证recipe](verification-recipes.md) 与自己的Contract；source链接只追溯，不把调查/闭包决定外包给worker。自己的目标/caller文件只作编辑上下文，实际源码与资料不符停止报主模型。

## 1. 目标与关闭的范围

按 [Spec v2](../spec/native-interface-refactor.md) 与 [唯一 API 契约 v2](../design/native-api-contract.md)交付原生 meta/error/KV/Scheduler schema、Rust Range/CAS、必要 Go ABI/纯正规化/结果错误适配。用户选择 7C：完整 Go New/连接/自动路由、Scheduler/TSO 运行延后。Region 保持现有有限范围，fresh-start、MVCC revision 与读屏障不变；没有 PeerMismatch 请求错误或默认 Region 兜底。

详细目标、接口、编辑权限只放在对应 Task Contract；[Todo](todo.md)维护父 Task 的 AC 正文与依赖，本计划维护执行安排，避免三份变更表漂移。

## 2. Input Revisions

本次直接执行 sha256sum 固定输入。以下摘要不是用户代码改动检查，也不证明实现通过。

| 权威输入 | 已核验版本 | SHA-256 |
|----------|------------|---------|
| Spec | v2 reviewer共识，补执行资料/治理链接；规范正文未改 | abc74db3286c51c9bba1525d2bc8c004aa886f297ae37407a98837930030a7bd |
| API 契约 | v2 reviewer共识，补兼容素材唯一来源链接；native字段未改 | 96d54c59205249e44ca371e3cb3b25987b8bba1178a23083ad0a97f93c92c5cb |
| ADR-040 | 2026-10-11 已接受方向 | 9c9ee264a8d789e6d6602f7153b8d1a709172499df84bb03b06a963185ffb494 |
| ADR-041 | 2026-10-11 已接受范围/错误/身份裁决 | 8d8447e9dcc252ee4e37bd5c2a6f22d3c27354bdac7c5131e729acde1244db68 |

ADR 文件分别为 [ADR-040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)、[ADR-041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)。计划/父 Task 输入修订为本次 v1；review 后若相关 AC/依赖/接口改变，受影响契约更新修订与核验记录，不能继续沿用旧 READY。

本轮新增执行输入的明确修订为：execution-handbook.md v1、compatibility-materials.md v1、verification-recipes.md v1；完整事实/声明/字段/例子与命令已由主模型沉淀，Contract逐项列阅读顺序。它们精确化已有Spec/API，不另起架构；worker不得重裁定或外部研究。

本轮用户明确授权从既有 Spec 生成计划，未授权编码。Spec/API 当前人类确认/执行权限不能用 reviewer agree 替代；首次进入实现前须记录用户对上游与计划的明确接受。

## 3. 十二个稳定工作单元

| ID | 结果 | 直接依赖 | 对应 Spec AC |
|----|------|----------|--------------|
| TASK-001 | 原生 meta/error 两份完整 schema | 无 | AC-01、AC-11 |
| TASK-002 | native KV/Scheduler schema 与增量 Rust 生成 | 001 | AC-01 |
| TASK-003 | Go module/固定生成工具/来源基线 | 002 | AC-01、AC-02 |
| TASK-004 | 必要兼容 KV/MVCC proto 与基础错误定义 | 003 | AC-02、AC-08 |
| TASK-005 | Watch/Lease/Status/Member 兼容消息闭包 | 004 | AC-02 |
| TASK-006 | 必要 Go 核心 ABI/type 与明确不可用入口 | 005 | AC-02 |
| TASK-007 | Go options/Compare/受限 Txn 表达 | 006 | AC-02、AC-06、AC-07 |
| TASK-008 | Kubernetes 五方法包装与附属纯结果方法 | 007 | AC-02、AC-08 |
| TASK-009 | Go 纯正规化/结果/错误适配 | 002、005、007 | AC-06、AC-07、AC-08、AC-09 |
| TASK-010 | 静态 epoch 与最小领域错误信息准备 | 002 | AC-07、AC-10、AC-11、AC-13 |
| TASK-011 | 原生服务原子切换、全部 Rust 调用者迁移 | 002、010 | AC-03～AC-07、AC-10～AC-13 |
| TASK-012 | 跨产物验收、真实调用/ABI 见证、活文档同步 | 008、009、011 | AC-01～AC-14 |

ID 在本轮不随执行顺序变化。实际依赖不等于默认串行次序：009 不依赖包装008，010/011 不依赖 Go 完整 runtime。当前唯一写者，默认顺序001→012；没有并行写分派、写者锁或额外工作区并发检查。

### 3.1 边界分配

- 001/002 拥有唯一 native schema；003只负责工具和 source generation，不擅改 schema。
- 004/005分别拥有兼容基本与附属消息；006之后不手改生成物。
- 006建立完整 ABI 声明/type与 runtime panic；007接续同包实现纯 options/受限表达；008只拥有包装与附属纯结果方法。共享文件的接续编辑是显式串行交接，不是同时双 ownership。
- 009只消费生成的本地兼容 DTO/native DTO，不 import client/v3 或 kubernetes，避免“facade→compat→facade”循环。
- 010建立 RegionEpoch/RegionMeta.epoch 和必要 PeerError 信息，但不提前改变 CommandMeta 的 wire 转换形状。
- 011一次完成 CommandMeta 形状、Router epoch 校验、native Service、注册/旧消费者删除和所有调用者 fixture 的联动；不制造需要下一任务修复的编译断点。
- 012不再实现遗漏的产品能力。出现遗漏回到对应未完成 Task 或新增获批准 Task，不能在验收阶段越权改整个生产树。

## 4. 过渡编译与切换

### 4.1 Rust

TASK-002 增量生成 native，但旧 etdc exports 暂时保留，因为旧 Service/测试还消费它们；这不是双协议运行或最终 shim。此时仍只运行现有入口。

TASK-010保留旧 CommandMeta 三字段与旧wire身份语义；新增静态描述 epoch，捕获错误的真实region/revision/cause/诊断。为保持编译，同任务明确授权旧 `peer_status` 的枚举匹配适配与必要 test fixture 机械迁移，旧 service 的 wire行为不切换。

TASK-011是切换单元：CommandMeta 改为 region_id/epoch 的同时，Service、Router、所有 Rust struct literal/匹配测试一起迁移；此后只注册 native Kv 两方法。旧 Watch/Lease/Maintenance service及孤立转换消费者删除后，再删除旧 etdc/auth/version Rust exports、生成输入/空 versionpb 写入。不能先删type/export让现有调用者悬空。

允许不同任务短暂存在“待切换的 generated native + 仍使用旧 wire 的消费者”，不允许同时对外注册两套协议或在错误时回退旧路径；终态必须 clean cutover。

### 4.2 Go

003初始化 module，native生成可用；004先有 KV/MVCC基础，005补其余闭包。每个 proto fragment的 imports/公共类型必须由前置产物满足，不能写一个导入尚未存在文件的不可生成中间态。

006建立能够独立编译的必要 types/接口/别名、Config/Client/Op/Cmp/Txn声明。Op/Cmp内部表示按精简来源选择，但全包的相互引用在同任务关闭；007补真实 helpers/options/表达存储，不能靠一个尚未创建的 Op 类型让006悬空。008封装在已具备的 Client类型上，Client.New仍按7C明确不可用。009消费protobuf DTO而非facade Op对象，分别支持该包的真实纯行为。

整套真实 Kubernetes ABI见证在008/009完成后于012进行。中间任务的go build只是对应包可编译，不提前宣称所有消费者drop-in验收。

## 5. 检查点与证据

| 检查点 | 时机 | 最低证据 |
|--------|------|----------|
| CP-01 | 002完成 | 四份native IDL真实生成/Rust编译，15方法/包与API一致；未注册Scheduler |
| CP-02 | 005完成 | fixed工具两种Go生成路径、完整兼容消息闭包可生成/编译，无重复descriptor/额外auth/version闭包 |
| CP-03 | 009完成 | 必要Go ABI包可编译，纯合法/非法形状及结果/错误行为验证；无网络runtime假成功 |
| CP-04 | 011完成 | native真实RPC覆盖Range/CAS/拒绝无副作用，旧wire不再消费/注册；当前permit/发布/startup回归保持 |
| CP-05 | 012完成 | 实际调用者编译、原生薄调用见证、全套构建/回归/文档检查及Task AC证据完整 |

每个 Task 自带受影响行为测试，不等012才补测试。验证项只在具体执行时跑并记录结果；当前计划不假称通过。按契约 Required Evidence 记录实际文件/符号、命令/输出、AC链接、deviation与上游假设。

允许生成物数量多于手写业务文件；精确符号/文件在Contract中列出。少数Rust任务附带LSP已查到的必要测试/匹配机械迁移，不因此获得无限测试树权限。发现新的独立业务切片需要拆分时，用新稳定ID、更新Todo/契约；不硬塞既有Task、不默默扩大范围。

## 6. 执行门禁

- Contract均DRAFT且不是实现分派。后续先批准Spec/API/计划；检查依赖COMPLETED实证、输入版本与源码定位，再逐项READY并同步前向索引。
- Source/invariant不成立则停止，不重复上游validation、不填默认region/epoch、不特殊放行key。外部metadata未验证前不是受信peer_id断言来源。
- 不做注入/冒烟，不新增生产test钩子；永久测试只验证消费者可见行为。IDL/编译/静态scope证明与运行证据分别记录。
- 12份Contract只正向由Stage索引，正文不包含Stage字段或STAGE.md反向链接；取消/接管/变更按Stage联动规则，不把CANCELLED或交接当验收。
- 本轮只复用已启动的Stage009SpecReviewer做只读审查；它的agree不代替人类计划批准或运行验证。

## 7. 风险与处理

| 风险 | 行动 |
|------|------|
| protobuf wire相似但Go字段/方法提升不兼容 | 004–008保gofast/源符号，012真实消费者仅换import编译 |
| epoch/错误准备破坏旧 Service 编译 | 010同步旧匹配但不删旧字段；011原子切换全部调用者 |
| DTO适配导入facade形成Go循环 | 009只import本地api消息/rpctypes/标准grpc；Txn表达与网络runtime分开 |
| 当作metadata过期重试未知写 | 按NoEffect/Unknown分类，012用纯决策与实际拒绝前后数据证据，不做故障注入 |
| 持续膨胀为完整SDK/Scheduler/恢复 | Contract Forbidden/Stop Conditions立即阻断，保持7C和有限范围 |

## 8. 当前未决与完成含义

没有新增待裁定的产品语义；只有人类计划确认、前置实现与执行实证尚未完成，故DRAFT而非BLOCKED_BY_ARCHITECTURE。review发现真正的上游语义矛盾时明确记录，不在Contract里创造架构事实。

所有有效Task的AC通过、Contract合规证据完备且COMPLETED后，才能提交Stage封版请求。本次生成计划与reviewer共识不完成这些实现Task。
