# Server、Client、Scheduler 协同设计边界

**日期**：2026-10-11。
**状态**：讨论基线；明确已接受方向与待裁定接口，不是冻结 API 契约或实现许可。

## 目标与唯一议题来源

本轮按用户指令重构服务端接口，同时设计 Go Client、原生 Server、Scheduler。不能先把 Server 定成 etcd wire 服务，再要求 Client 适应它；也不能先复制完整 etcd-client，再保留其通用操作树和单集群连接模型。

完整议题只维护在 [D01–D40 清单](../../../design/kubemeta-client-server-scheduler-discussion.md)，本文组织三方责任、当前基线与裁定门禁，不复制第二份议题清单。


## 用户裁决后的本轮边界

[user_design.md](../../../../../user_design.md) 已明确 D37：本轮只完成原生协议定义＋Range/CAS；用户随后选择方案 7C，Go 完整构造/自动路由运行路径延后，不增加 Store 握手或最小 Scheduler。D03 必要调用面保持源码 drop-in，单层 journal Txn 保留原调用语法并转换为既有 Version CAS；D20 原生错误放响应头，D21 对外与 etcd 一致，D23 不重建 Rust 错误体系均已裁定。

用户要求未实现的 Go 方法保留不可用入口并 panic；这只描述本阶段能力限制，不构成完整 Kubernetes 运行兼容。正常 Kubernetes 路径会触及 Watch/Grant/Status 等方法，不能将编译通过当作可运行证明。非法参数是否 panic 依 D04 允许的选择与高优先级请求错误规则细化，不自动扩大成一切请求失败都 panic。

已接受方向见 [ADR-040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)：Go 精简调用面、必要 etcd 派生结果与错误、原生 `kubemetapb`、客户端转换、Rust 原生服务端。具体方法/字段/错误已落成 [Spec](../spec/native-interface-refactor.md) 与 [唯一字段级契约](native-api-contract.md) v2 reviewer 共识版，待用户确认；本文不维护第二份字段定义。

追加决定见 [ADR-041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)。客户端目标处理顺序为：识别原生错误与结果确定性 → 判断能否修正元数据/有限重试 → 最终映射公开错误。当前 PeerError::RegionMismatch 发生在 admission 前，确定无写入副作用，但 Router 精确匹配代码不能证明其原因总是缓存过期；协议与将来客户端处理不得仅凭同名推断安全性。

身份比较进一步分开：RegionMismatch 只比较 region_id，按请求路由错误处理；受信元数据与实际 Peer 的 peer_id 不一致是内部不变量破坏，发现处 fail-fast。不定义可返回的 PeerMismatch，不用客户端重试修复此类元数据矛盾；本轮不因此增加目标 Peer 请求字段。

## 三个契约

| 契约 | 提供方与消费者 | 责任 | 不承担的责任 |
|------|----------------|------|--------------|
| Go 兼容调用面 | Go Client → kube-apiserver 等调用者 | 必要方法与参数、兼容结果、可识别的错误、context 与生命周期行为 | 完整 clientv3 API、调用者手工填 Region、伪造尚未实现能力 |
| 原生 RPC | Client ↔ Scheduler / Store；Store ↔ Scheduler | 原生业务消息、元数据表示、集群与路由上下文、类型化请求错误 | 在 etcd proto 中添加 KubeMeta 路由字段；把单个 Region 的 leader/term 说成集群级状态 |
| 领域执行 | Service → Command → Node/Peer/Raft/MVCC | 已正规化的读与单点条件写、事务原子性、结果确定性、现有不变量 | proto/tonic 进入 Command 或 MVCC；客户端拆分 compare/写入/失败回读 |

这是职责划分，不授权新建抽象层、空模块或任意新增跨模块依赖。

## 协同设计产物

### Client

- D01–D07：用户提供的 Kubernetes 调用清单直接作为依据，不重复验证；导出方法、options、结果与辅助符号按源码 drop-in 依赖闭包列入 API 契约，精确到来源文件/符号，后续以实际消费者编译验收。
- D21、D24–D33：定义原生分类、集群绑定、路由、重试与生命周期契约；用户选择 7C，Go 完整构造与自动路由/重试运行路径延后。本轮以原生 Server Range/CAS 和必要协议/兼容产物为交付，不假装 Go 运行客户端已经可用。
- 复制代码固定 etcd v3.6.5 来源并保留许可证；protobuf namespace、生成工具与必要 Go 字段形状见 API 契约；本地生成类型不因此成为上游 Go 类型别名。
- 早前讨论的 `_kubemeta_client` 原型在当前读取位置不存在，本项目当前没有 `client/` 目录。本轮来源为用户证据与固定上游 API，最终代码归当前项目，不能要求恢复不存在的原型或维护两份权威客户端。

### Server

- D09、D11–D23：原生 RPC 到 Command 的转换、原生结果与错误编码、Range/单点 CAS 的行为、输入验证与原子性。
- 只删除因完整 etcd 消息而产生的多余形状检查；保留原生外部输入合法性、Region 归属与执行点的必要校验。
- compare 失败、未命中读取、删除不存在的 key 保持正常业务结果。不变量破坏仍 fail-fast，真实运行失败保留实际可得来源；原生请求错误不接管所有启动/DB/OpenRaft 错误。
- `server/src/server.rs` 目前注册 etcd KV/Watch/Lease/Maintenance 服务，`service/kv/convert.rs` 目前转换完整 etcd 消息；这些是待替换的入口，不表示本轮已修改。

### Scheduler

- D08–D10、D24–D27：统一 Store/Peer/Region/epoch 表示，定义发现、集群绑定与路由查询所需的请求/响应。
- 启动分配不等于路由可用：路由还需要 Region 描述、leader/Store 地址来源、更新与失效规则。不能用固定 Region 1 或遍历 Status 猜一个全局 leader 来代替。
- Scheduler 对客户端提供元数据提示，Store 在执行处负责正确性判定；客户端不承担 TSO 取号或水位推进。
- `scheduler/src/` 当前只有骨架入口。D37 不交付 Scheduler/TSO/持久化/恢复运行实现；7C 排除额外 Store 元数据握手与最小 Scheduler。原生 Server 的 RPC 验收由真实调用者显式给出原生上下文完成，不以自动发现或客户端缓存为前置，也不增加隐式默认 Region 兜底。

## 当前约束与设计目标的差异

### 已有有效规则

[系统不变量](../../../architecture/invariants.md)优先级最高。目前正文仍描述有限不可变 Region、固定 Region 1、单 voter、fresh-start、Raft 应用进度读屏障与当前 revision 语义。[模块边界](../../../architecture/module-boundaries.md)仍限制生产模块依赖。原生 RPC 替换不自动撤销这些内部约束。

[现行 API 子集](../../../architecture/api-subset.md)中真正接通业务的是 Range 与单点 Txn；Watch、Compact、LeaseGrant、Status 仍不是可用能力。复制其消息、存在 Command 或登记讨论项都不等于业务交付。

### 已批准但尚未同步的目标

[Multiple-Raft 设计基线](../../../design/multiple-raft-scheduler-v2.md)记录用户已批准 C1–C7，以及元数据管理、客户端路由、TSO 的计划范围；正文同时保留若干后续能力的目标设计。C1–C7 的对应条款尚未回写现行不变量/API 子集，不能以设计文档反向覆盖高优先级活文档。

本轮用户选择原生协议后，该设计基线 §8.4/阶段 0 中“继续扩展 etcd vendor 请求头”的具体传输方案不再是本轮方案；cluster/Region/epoch 等业务约束是否适用仍分别按其有效裁定执行。冻结契约时应更新有效设计的这项传输选择，不抹去历史依据。

### 实现前必须完成的同步

1. 按 D37 与 7C 区分协议、原生 Server Range/CAS、必要 Go 兼容产物与后续 Go/Scheduler 运行；本轮不要求补入初始路由发现 RPC，真实调用者显式给出原生上下文。
2. 对本轮确实要执行的 C1–C7 变更逐条映射并同步不变量、API 子集及模块依赖白名单；未进入本轮的目标不提前声明为当前能力。
3. 若纯内存/干净启动的阶段性范围与设计基线的持久化/恢复目标不同，明确批准依据、适用边界及恢复到目标的后续归属，而不是隐藏差异。
4. 更新本轮适用设计与 API 契约，保留历史 Stage/ADR 的原记录，不用代码行为反向裁定。

## 需要一次性冻结的契约包

| 契约包 | 对应议题 | 冻结时必须明确的内容 |
|--------|----------|--------------------|
| Go 调用面与复制清单 | D01–D07 | 导出符号、输入/输出类型、兼容承诺、依赖/来源与生成方式 |
| 原生协议与共享元数据 | D08–D11 | namespace、请求/响应头、身份与范围、元数据唯一来源、模块边界 |
| Range 与单点条件写 | D12–D17 | 消息形状、revision、分页/count、结果、原子性与拒绝点 |
| 原生错误与公开映射 | D18–D23、D28–D31 | 错误变体/详情、传输通道、结果确定性、重试与兼容识别 |
| 发现、路由与生命周期 | D24–D27、D30–D33 | 绑定、查询、缓存更新、endpoint 语义、预算、连接与 Close |
| 后续能力与交付 | D34–D40 | 后续接口归属、首批范围、消费者迁移、验收与实施顺序 |

D34–D36 业务仍属于后续能力，必要 Go 调用签名按用户裁决保留不可用入口；D37 已明确本轮原生协议＋Range/CAS。未进入运行范围的原生能力不注册空服务或成功兜底；是否定义其 schema 与运行交付必须分别标明，不因 proto 存在宣称服务可用。

用户明确保持现有生产 Region 范围 `[/registry/, /registry0)`，不实现 Compact、不为 compact_rev_key 特殊绕过、不切到全范围或 TSO 水位语义。journal 的事务形状被当前 CAS 子集支持，但当前 Region 不覆盖该 key；源码形状核对不等于 compactor 运行兼容验收。

## 设计与实现门禁

- 已接受的架构方向只授权按该方向继续设计；清单中的“建议”不是批准记录。
- D01–D40 的适用结论需要归入已接受 ADR 与冻结契约；延期项明确原因与后续归属。
- Spec/API 审查稿已创建；reviewer 共识不代替用户 Spec 确认。Plan/Task 随确认后的契约补齐，当前不创建装作可执行的任务或 READY Contract。
- 实施只允许一个代码写者；如安排对抗性审查，使用 reviewer sub agent，并按仓库委派规则授予读取范围。
- 验收使用实际行为的单元与真实 RPC 集成证据；不做注入/冒烟测试，不在生产逻辑增加测试埋点。不将本次文档检查当作运行时或语义一致性证明。
