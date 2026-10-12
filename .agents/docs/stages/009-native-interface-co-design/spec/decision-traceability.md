# D01–D40 裁决到 Spec 的追踪

**日期**：2026-10-11。
**用途**：核对用户裁决是否遗漏；不建立第二套消息或行为契约。具体字段以 [API 契约](../design/native-api-contract.md)为准，行为以 [Spec](native-interface-refactor.md)为准；[user_design.md](../../../../../user_design.md) 保留用户原文不改写。

“后续运行”是用户 D37/7C 已明确的边界，不是尚未做完而留占位的本轮承诺。保留 Go 编译面/不可用入口不证明业务可运行。

| 议题 | 已接受结论/本轮归属 | 唯一正文位置 |
|------|-------------------|--------------|
| D01 | 用户核实的五方法与原生 A/B/C 必要签名、辅助类型；未实现运行入口明确 panic | API §7；Spec §6.1 |
| D02 | 必要两类结果共享单一原生表达/适配，不建双执行路径 | API §8；Spec §6.1 |
| D03 | 必要源码 drop-in，仅替换业务 import，不改表达式或假冒上游类型身份 | API §7.1–7.3；Spec §2.3/§6.1 |
| D04 | 有 error 出口的执行非法输入返回兼容错误；构造 helper 保持必要签名；Server 不因外部非法请求 panic | API §5.1/§7；Spec §3/§6.1 |
| D05 | 复制必要声明/算法，不搬完整 runtime/通用 Txn/etcd retry；保留受限链式语法 | API §7.5；Spec §5.1 |
| D06 | 必要 proto 依赖闭包，不添加 KubeMeta 路由字段；不用扩展后的旧 vendor 作为上游源 | API §2/§7.5 |
| D07 | v3.6.5 来源/许可证/生成记录；生成物不手改 | API §2；Spec §2/§7 |
| D08 | 原生四文件 meta/error/kv/scheduler；同 namespace 与明确 Go/Rust 出口 | API §2–§6 |
| D09 | 集群请求头与 Region context 分开；公共响应头不混 MVCC/Raft 值 | API §3–§5；Spec §3 |
| D10 | 元数据共源；Region 与 leader 提示分离；ID 分开；受信 peer_id 矛盾 fail-fast | API §3/§4；Spec §1.3/§6.2 |
| D11 | RPC 边界转换；Command/MVCC 不依赖 proto/tonic | Spec §2.2/§3；API §3 |
| D12 | 显式点/区间与当前单资源形状；不定义 sort/filters/serializable | API §5；Spec §4.1 |
| D13 | native 当前 Header revision 与历史 R 分开；public 窄包装保持上游行为；不切 TSO | API §8；Spec §4.3/§4.4 |
| D14 | 字节序、Continue、固定历史版本、总 count/more 及 projection 语义 | Spec §4；API §8 |
| D15 | 单 key 条件/动作/失败模式；严格四模板，不提供通用操作树 | API §5.2；Spec §5.1 |
| D16 | 四类原子结果；可选 KV、不 fake deleted/header、不额外 Get | API §5.2/§8；Spec §5.2 |
| D17 | compare/分支/失败回读同一次 apply；范围/epoch 在进入执行前拒绝；本轮描述不变 | Spec §3.1/§5；API §5.1 |
| D18 | 请求/路由/确定拒绝/结果未知/未来版本；集群不匹配属 InvalidRequest 的专用原因 | API §4/§9；Spec §3 |
| D19 | 类型化 oneof 与必要诊断，不按文本或 retryable 布尔值决策 | API §4；Spec §3.2 |
| D20 | 原生业务错误响应头；无法形成普通响应的 RPC/codec 失败仍 gRPC | API §4；Spec §3 |
| D21 | 先确定性/修复再公开映射，etcd sentinel 或有依据 gRPC Status；不新增公开 NativeError/ErrOutcomeUnknown | API §9；Spec §3.3/§6.1 |
| D22 | unknown/missing/矛盾 error/result 不当成功；写保守未知，不重放 | API §4/§9；Spec §3.3 |
| D23 | 已追加裁定不重建；沿用 PeerError/启动来源，只补实际需要信息 | Spec §3.2；ADR-041 §6 |
| D24 | 将来绑定不自动切集群；本轮由显式 native caller 给上下文，不假装 GetMembers 已运行 | API §4/§9；Spec §1.2/§6 |
| D25 | Go 目标只发现/查询，不进入 Store 管理操作；Scheduler 13 schema 不是运行实现 | API §6；Spec §6.2 |
| D26 | 缓存按范围、epoch、leader term、地址分开；运行延后 | Spec §6.3 |
| D27 | 完整 Range 归属，不裁剪/跨组拆分；将来元数据修正不得降低已知版本 | Spec §3.3/§4.1/§6.3 |
| D28 | 先看确定性再重试；读/写规则分开；本轮无客户端循环 | API §9；Spec §3.3 |
| D29 | admission 前已拒绝、admission 后未知分别编码；reply-lost 不能伪造 timeout | API §4/§9；Spec §3.2/§5.3 |
| D30 | 尝试共用原 context；当前 server 一次配置 deadline/permit 机制保持，取消不撤销 | Spec §3.3/§5.3；API §7.4 |
| D31 | 不做去重或未知写透明恢复；不重放 OutcomeUnknown | API §9；Spec §5.3 |
| D32 | 本轮只保留必要 Config/Endpoint 方法类型；真实配置/连接语义后续运行 | API §7.3/§7.4；Spec §6.1 |
| D33 | 完整连接/并发/Close 运行延后；不使用意外 nil interface panic 冒充显式不可用 | API §7.4；Spec §6.1 |
| D34 | Watch/Progress 必要 ABI 保留、明确 panic；不注册 native空服务、不生成成功channel | API §7；Spec §1.3/§6 |
| D35 | Compact/Grant 必要 ABI 保留、明确 panic；不增加 native control RPC 或运行实现 | API §6/§7；Spec §1.3/§5.4 |
| D36 | Status 必要 ABI 保留、明确 panic；不 fake 集群 leader/term/revision | API §7；Spec §1.3 |
| D37 | 原生协议＋Range/CAS；7C，完整 Go构造/路由和 Scheduler/TSO 延后；当前 finite Region保持 | Spec §1；ADR-041 §7 |
| D38 | 迁移 native入口、旧wire消费者/测试/生成/活文档；Go运行迁移不假装本轮已完成 | Spec §7 |
| D39 | 列出当前行为验收，编译/IDL/运行/未来门禁明确分开，不注入/冒烟 | Spec §9 |
| D40 | Spec/API 经 review 与用户确认后才 Plan/Task/代码；本轮不借审查直接编码 | Spec §10；Stage 实现计划 |

## 源码边界补记

- journal 的受支持结论是单层同 key Version CAS，生产范围不覆盖该 key；不以此宣称 compactor 可运行。
- 当前 PeerError::RegionMismatch 比较 region_id，发生在 admission 前；metadata 缓存不是其源码已证明的唯一原因。peer_id 是独立受信身份门禁，不能借此新增普通 PeerMismatch。
- 当前 Go 原型路径不可读；复制与 ABI 来源是用户证据、当前可读取的上游 v3.6.5 代码与目标 apiserver模块。文档不得要求恢复不存在的原型。
