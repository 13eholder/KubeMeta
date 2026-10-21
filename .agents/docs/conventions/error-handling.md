# 错误处理原则与模式

**范围**：首次部署 fresh-start 的 N Store、单全范围 Region、N voter Multiple-Raft，以及同一 Store 保留 data_dir/snap_dir 的进程重启恢复；按错误的消费者规定处理模式与封装形态。
**最后核实**：2026-10-22

## 判定顺序：先定消费者

落笔前定位错误的消费者，消费者决定处理模式与封装形态：

| 消费者 | 处理模式 | 封装形态 |
|---|---|---|
| 无——内部不变量破坏，任何调用方都无法安全继续 | 在发现处 fail-fast，不返回可恢复 `Result` 并继续服务 | 具体形态由[系统不变量](../architecture/invariants.md)裁定 |
| 客户端（业务层可决策、重试、重路由） | 类型化业务信封（`ResponseHeader.error`），协议语义由 [API 子集](../architecture/api-subset.md)裁定 | 信封类型携带结果确定性，见"跨边界错误" |
| 对端节点（复制与传输层） | 远端错误按 Raft RemoteError 传播；实例级不可用走传输层状态 | 编码保真，见"跨边界错误" |
| 本进程内上层处理点 | 类型化传播到处理点 | 见"模块内错误" |
| 最终报告出口（CLI/运维） | 报告来源链后退出 | `anyhow::Result` 只出现在这一层 |

业务正常结果（有效业务执行、空操作成功）走业务返回值，不进入错误通道。

## 跨边界错误：客户端与其他节点

- **结果确定性是客户端合同**：写回执必须区分确定未生效（可安全重试或重路由）与结果未知（OutcomeUnknown）；未知写禁止重放，也不得误判为未生效。回执机制与换号流程由[请求生命周期](../architecture/request-flow.md)裁定。
- **网络错误按语义分类**：连接失败/reset/Unavailable 为 Unreachable，deadline 到期为 Timeout，解码失败/错投为 Network；重试、退避与重路由行动按该类型驱动。
- **远端错误编码保真**：vote/append 只编码实际可能发生的 Fatal，接收方重建后按 RemoteError 传播；install_snapshot 保留完整错误类型，不把远端 Fatal 当作无错误或普通重试拒绝。

## 模块内错误：处理点与封装模式

处理点是会按错误类别做不同动作的上层调用方；中间各层只为处理点传话，不自行分类决策。

封装决策：

1. 无新增操作上下文时使用 `#[error(transparent)]` 委托内部 Display/source，不额外增加来源节点。
2. 处理点需要按类别决策时使用最小类型化枚举；同一来源类型的不同操作用显式 `map_err` 附 source 区分，不制造重复 From。
3. 多个底层类型需要一个返回类型时使用最小枚举或必要组合层；不为纯转发函数创造同义错误层。

禁止：从错误字符串、布尔标志或错误链 downcast 推导公开类别；把不同原始错误统一装入 `Box<dyn Error>`/`anyhow::Error` 迫使调用方 downcast 才能常规分类；在最终报告出口之外使用 `anyhow`。

### 第三方来源保真边界

- 共享机制 crate `kubemeta-rocksdb` 的打开、点查、迭代、同步写失败保留原始 `kubemeta_rocksdb::Error` 直达调用方。
- 经 OpenRaft storage trait 出口的 DB 故障只剩 `AnyError` 诊断快照（类型名与文本），不持有可 downcast 的原始错误对象，原始 source 经该出口不可还原；上层接到这类失败时透明包装 OpenRaft 返回的错误与可得诊断。

## 进程级：启动报告与 fatal 生命周期

- 进程入口按生命周期消费错误：配置加载返回`ConfigLoadError`；端点校验与bind失败返回公开不透明`BindError`；装配、存储/Raft状态读取、peer listen、Region启动、运行监督与统一收尾失败返回公开不透明`RunError`。二者保留可得source链，内部来源枚举不对外匹配；库内使用类型化错误，不引入anyhow。进程入口遍历source链报告后退出，不把真实故障统一改成panic。
- **fatal/poison 模式**：同步硬写失败时该批次写入结果未知——保留首错（并发 poison 不覆盖、迟订阅可见）、失败批次不发布内存状态、停止对外服务；实例级不可用经传输层状态表达，不编码进业务信封。

## 验证要求

变更错误处理时按消费者给证据：客户端可捕获分类且确定性不误判、跨边界编码保真、来源链在处理点可还原、不变量破坏在发现处 fail-fast；不以错误措辞或无意义 mock echo 代替行为证据。

**优先级**：[系统不变量与错误边界](../architecture/invariants.md)裁定失败性质分类与具体不变量，冲突时优先于本文；[OpenRaft 领域事实](../domain/openraft.md)记录特定版本下回执、屏障与存储 trait 的核实结论。
