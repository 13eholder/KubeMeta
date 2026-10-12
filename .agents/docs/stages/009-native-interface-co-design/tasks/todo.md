# Task／Todo：原生接口重构

**修订**：v1（2026-10-11，计划/契约已获原 reviewer 共识；任务仍pending，未执行）。
**执行状态**：全部 pending，Contract 全部 DRAFT；本次只准备计划，不执行实现、不虚标依赖已完成。相关 Spec/API 与计划的人类确认、依赖实证和 READY 核验完成后才开始。

任务目标/AC 正文只在此维护；精确文件/接口/ownership/验证命令以对应 Contract 为准。[Plan](plan.md)只安排顺序。Spec AC 指 [Spec §9](../spec/native-interface-refactor.md)；Task 局部 AC 编号在自己的 TASK-ID 下唯一，不与 Spec AC 混同。

用户要求无对话背景也可执行：所有实现者消费 [执行手册](execution-handbook.md)、[完整兼容素材](../design/compatibility-materials.md)、[验证recipe](verification-recipes.md) 与完整Contract；不自行外查K8s/etcd、重决定闭包/类型/语义。目标文件阅读用于编辑，差异停止报主模型。

## 总览

- [x] TASK-001 原生元数据与错误协议
- [x] TASK-002 原生服务 IDL 与 Rust 生成接入
- [x] TASK-003 Go module 与生成/来源基线
- [x] TASK-004 兼容 KV/MVCC 消息与基础错误
- [x] TASK-005 附属兼容消息闭包
- [x] TASK-006 Go 核心 ABI 与不可用运行入口
- [x] TASK-007 Go options 与受限 Txn 表达
- [x] TASK-008 Kubernetes 包装与附属纯结果方法
- [x] TASK-009 Go 正规化与结果/错误适配
- [x] TASK-010 静态 epoch 与领域错误信息准备
- [x] TASK-011 原生服务原子切换与 Rust 调用者迁移
- [x] TASK-012 跨产物验收与活文档同步

<a id="task-001"></a>
## TASK-001：原生元数据与错误协议

- 状态：completed（2026-10-11 Contract COMPLETED；证据：V1 复核 exit=0/descriptor 3589B、与 API §3/§4 字节级等同，见 Contract Required Evidence）；直接依赖：无。
- 结果：API §3/§4 的完整 meta/error schema，不新增 PeerMismatch、未接受生命周期或运行 handler。
- AC-01：metadata 身份、范围/presence、初始 epoch 与字段编号符合 API；region/peer/store 不混用。
- AC-02：错误信封/变体表达明确拒绝、read unavailable 与 outcome unknown；cluster mismatch 归参数类，未知原因不误作成功。
- AC-03：两份 schema 真实 protoc 可编译，引用/namespace 正确；无未来空服务与 PeerMismatch 请求类型。
- Spec 映射：AC-01、AC-11。
- Contract：[TASK-001](../task-contract/TASK-001.md)；验证与证据：V1–V2。

<a id="task-002"></a>
## TASK-002：原生服务 IDL 与 Rust 生成接入

- 状态：completed（2026-10-11 Contract COMPLETED；证据：V1 复核 10906B/15 方法断言、V2 复核 build+50 passed、旧出口逐字节不变，见 Contract Required Evidence）；直接依赖：TASK-001。
- AC-01：Kv 两个方法、Scheduler13方法/stream/字段与 API 一致；本轮无控制面注册/运行。
- AC-02：四文件可真实生成，native bytes 为 Bytes，`proto::kubemetapb` 可编译使用。
- AC-03：旧消费者尚在时保留旧生成出口，workspace与当前 RPC 回归仍可编译/运行；不同时注册第二协议。
- Spec 映射：AC-01。
- Contract：[TASK-002](../task-contract/TASK-002.md)；验证与证据：V1–V3。

<a id="task-003"></a>
## TASK-003：Go module 与生成/来源基线

- 状态：completed（2026-10-11 Contract COMPLETED；证据：generate.sh/go build 复核 exit=0、4 次重复聚合 sha 恒等、失败路径显式；见 Contract Required Evidence）；直接依赖：TASK-002。
- 结果：固定 Go module/工具/生成入口、native Go binding 与来源/许可证记录。
- AC-01：Go1.25/module路径与 API一致；native/兼容工具分别固定，不靠系统未固定 generator。
- AC-02：唯一 proto 源生成 native Go；脚本可重复执行，兼容源只枚举已存在文件，无缺失 imports 中间态。
- AC-03：来源/许可证/生成记录可追溯，无手改生成物、descriptor重名、无完整etcd runtime依赖。
- Spec 映射：AC-01、AC-02。
- Contract：[TASK-003](../task-contract/TASK-003.md)；验证与证据：V1–V3。

<a id="task-004"></a>
## TASK-004：兼容 KV/MVCC 消息与基础错误

- 状态：completed（2026-10-11 Contract COMPLETED；证据：generate/build/test 复核通过、rpctypes 3/3 PASS、素材 sha256 固定；见 Contract Required Evidence）；直接依赖：TASK-003。
- 结果：本地必要 KV/MVCC/比较/事务 DTO 与基础 rpctypes，不加入原生路由字段。
- AC-01：消息依赖闭包、field/oneof/enum/Go形状保持上游必要 ABI，namespace/sourcepath隔离。
- AC-02：gofast真实生成后基础 api 包可编译；非生成注解/auth/version/http/openapi闭包不被拖入。
- AC-03：必要错误常量/识别保留公开 etdc语义；不以文本判定 native 重试、不新增公开 NativeError。
- Spec 映射：AC-02、AC-08。
- Contract：[TASK-004](../task-contract/TASK-004.md)；验证与证据：V1–V3。

<a id="task-005"></a>
## TASK-005：附属兼容消息闭包

- 状态：completed（2026-10-11 Contract COMPLETED；证据：generate/build 复核 exit=0、素材逐字全等、重复 sha 一致；见 Contract Required Evidence）；直接依赖：TASK-004。
- 结果：Watch/Lease/Status/Member必要消息与生成，满足fake运行入口的源码声明而非服务实现。
- AC-01：四类消息/result/header/enum/public field依赖闭包完整；不复制无消费者消息或auth/version注解。
- AC-02：gofast可生成/编译，Member.ID等源字段形状不为现代生成器改写。
- AC-03：只有类型产物，不注册native/etcd附属服务、不后台keepalive/watch、不构造fake成功。
- Spec 映射：AC-02。
- Contract：[TASK-005](../task-contract/TASK-005.md)；验证与证据：V1–V2。

<a id="task-006"></a>
## TASK-006：Go 核心 ABI 与不可用运行入口

- 状态：completed（2026-10-11 Contract COMPLETED；证据：build/vet/gofmt 复核全净、导出面与 API §7.3 一致、ABI 见证编译通过；见 Contract Required Evidence）；直接依赖：TASK-005。
- 结果：必要 Config/Client/接口/结果/Op/Cmp/Txn类型完整声明与明确不可用的runtime入口，包可独立编译。
- AC-01：API §7.3 的方法/字段/alias/type关系完整，所有声明相互引用已满足，不依赖尚不存在的Op等类型。
- AC-02：Client方法提升与显式Close无歧义；New/网络/管理能力按7C明确不可用，不用nil/空channel假成功。
- AC-03：生成api+core包可编译，未复制整套balancer/retry/认证/连接loop；不声称全部消费者见证已通过。
- Spec 映射：AC-02。
- Contract：[TASK-006](../task-contract/TASK-006.md)；验证与证据：V1–V2。

<a id="task-007"></a>
## TASK-007：Go options 与受限 Txn 表达

- 状态：completed（2026-10-11 Contract COMPLETED；证据：build/vet/test 复核全净、prefix/options/Txn DTO 转换实证；见 Contract Required Evidence）；直接依赖：TASK-006。
- 结果：必要真实Op/Cmp/options/上下文helpers与单层Txn表达；网络Commit依旧不运行。
- AC-01：所需构造签名与options语义保留，prefix end/continue/历史版本参数不丢失。
- AC-02：必要If/Then/Else表达可以记录cmp/op形成同一DTO输入，非法/不支持字段保留给正规化拒绝，不先丢掉。
- AC-03：不加入通用多key/嵌套执行器/隐式元数据/网络重试；纯helpers与已建立ABI包可编译。
- Spec 映射：AC-02、AC-06、AC-07。
- Contract：[TASK-007](../task-contract/TASK-007.md)；验证与证据：V1–V3。

<a id="task-008"></a>
## TASK-008：Kubernetes 包装与附属纯结果方法

- 状态：completed（2026-10-11 Contract COMPLETED；证据：build/vet/witness/纯方法测试复核通过、Revision=H 与失败同次回读实证；见 Contract Required Evidence）；直接依赖：TASK-007。
- 结果：五方法/options/结果与Client.Kubernetes字段完整，必要Watch等结果纯方法保留，不实现连接runtime。
- AC-01：公开可替换Kubernetes Interface、匿名Client方法提升、未来成功New自赋值条件与五方法完整签名符合API。
- AC-02：Get/List Revision保持实际Header H；CAS包装Succeeded/KV失败回读行为与上游一致，不填上游未填的成功KV。
- AC-03：附属纯Err/IsProgressNotify/Event方法保留必要语义；不为了编译删除调用/改类型或使网络能力fake成功。
- Spec 映射：AC-02、AC-08。
- Contract：[TASK-008](../task-contract/TASK-008.md)；验证与证据：V1–V3。

<a id="task-009"></a>
## TASK-009：Go 正规化与结果/错误适配

- 状态：completed（2026-10-11 Contract COMPLETED；证据：141 子测试/build/vet/无循环复核通过；见 Contract Required Evidence）；直接依赖：TASK-002、TASK-005、TASK-007。
- 结果：兼容DTO与nativeDTO的单一纯适配/确定性分类，不建立Go facade导入循环或fake客户端。
- AC-01：Range及四种同key单层Txn模板正确正规化；多key/嵌套/flags/lease等不支持输入返回兼容错误，不silent strip。
- AC-02：未命中、历史H/R、FailedNothing/ReadCurrent、delete0/1与嵌套Header转换真实，无额外Get/假KV。
- AC-03：先验证信封再分类可修复/未知并映射etcd错误；malformed/unknown cause/已发出写的传输失败不判未生效，不执行循环重放。
- Spec 映射：AC-06、AC-07、AC-08、AC-09。
- Contract：[TASK-009](../task-contract/TASK-009.md)；验证与证据：V1–V4。

<a id="task-010"></a>
## TASK-010：静态 epoch 与领域错误信息准备

- 状态：completed（2026-10-11 Contract COMPLETED；证据：cargo build/51 passed 复核、旧 wire codes 保持、epoch=(1,1) 断言；见 Contract Required Evidence）；直接依赖：TASK-002。
- 结果：真实不可变初始epoch与足够表达native错误的数据，在旧服务仍编译的前提下准备，不提前拆坏CommandMeta。
- AC-01：RegionEpoch/RegionMeta.epoch真实为初始(1,1)，保持有限/不可变/启动身份不变量，不引入动态metadata、peer_id字段或恢复。
- AC-02：RegionNotFound、requested/actual region、future revision与真实timeout/reply-lost/diagnostic在发生处保留；不重建全局Rust错误树。
- AC-03：旧CommandMeta字段/旧wire接口尚未切换；同步旧mapper与必要tests后当前workspace仍编译，permit/admission/发布/startup语义不变。
- Spec 映射：AC-07、AC-10、AC-11、AC-13。
- Contract：[TASK-010](../task-contract/TASK-010.md)；验证与证据：V1–V4。

<a id="task-011"></a>
## TASK-011：原生服务原子切换与 Rust 调用者迁移

- 状态：completed（2026-10-11 Contract COMPLETED；证据：V1 9 passed/V3 V5 workspace 全绿复核、旧 wire 0 残留、typed 信封；见 Contract Required Evidence）；直接依赖：TASK-002、TASK-010。
- 结果：CommandMeta/Router/native service/所有Rust使用者一次切换，终态只有native真实Range/CAS。
- AC-01：header/cluster/context/shape/epoch/范围验证、Range/CAS与错误信封符合API，实际RPC保持原子性与读写发布/容量保证。
- AC-02：CommandMeta与全部LSP查明调用者fixture同步；旧wire模块/匹配/exports/生成消费者移除后仍可编译，不以中间断编译或shim交付。
- AC-03：真实RPC验证历史/分页/四CAS/拒绝无副作用，启动来源与生命周期回归不退化；不注册Scheduler或空服务，不特殊放行journalkey。
- Spec 映射：AC-03、AC-04、AC-05、AC-06、AC-07、AC-10、AC-11、AC-12、AC-13。
- Contract：[TASK-011](../task-contract/TASK-011.md)；验证与证据：V1–V5。

<a id="task-012"></a>
## TASK-012：跨产物验收与活文档同步

- 状态：completed（2026-10-11 Contract COMPLETED；证据：ABI 见证/真实互通/全量构建/四活文档迁移/AC-01…14 闭环，见 verify/ 两份证据文件）；直接依赖：TASK-008、TASK-009、TASK-011。
- 结果：真实消费者与native调用见证、构建/回归/当前活文档及AC证据闭环，不在验收Task补未授权生产能力。
- AC-01：实际K8s必要调用只换import可编译；显式上下文的生成stub薄调用与实际Rustendpoint互通，不使用Go New或假Scheduler。
- AC-02：汇总所有Spec有效AC的实际生成/编译/行为/边界证据，区分当前与未来检查；没有注入/冒烟/生产钩子/forwarding或措辞测试冒充行为。
- AC-03：api-subset/request-flow/module-boundaries/design传输选择更新为真实已交付能力；相对链接与任务/Contract单向索引一致，无旧wire/shim/遗留脚手架。
- Spec 映射：AC-01～AC-14（AC-11明确为规则/schema审查，不虚造当前peer_id运行测试）。
- Contract：[TASK-012](../task-contract/TASK-012.md)；验证与证据：V1–V5。

## 完成与取消

Task 只有全部局部AC、Spec对应要求与Contract合规证据满足，且Contract为COMPLETED时才能勾选。取消/替代保持原ID与原因/变更处置，不算交付；依赖未实证不进入实现。输入发生相关变化先退回DRAFT或BLOCKED_BY_ARCHITECTURE，再核验，不能用Stage差异表授权越界。
