# Task Contract：请求首字段及 proto 测试清理

## Status

COMPLETED

## Task

- ID：request-header-first
- Result：按 Main 已完成的代码阅读结论，将 41 个 RPC 输入的 header 置首且编号为 1，删除 proto 下测试。

## Authority Sources

- 用户最新五项要求优先于旧 ADR 的编号保留决定。
- Spec：../spec/adr-interface-integration.md 的本轮修订。

## Preconditions

Main 已亲自读取 rpc.proto、proto 生成入口、原测试及全部相关请求字段。当前 41 个 RPC 输入均有末尾 header=100；无额外 Router/配置行为修改需求。实现者不承担代码研究或审阅职责。

## Postconditions

每个原有 header=100 的请求，其第一个字段为 RequestHeader header=1，原业务字段编号+1。WatchRequest oneof 成员+1。Range/Alarm/Downgrade 的 enum 数值不变。proto/tests/routing_metadata.rs 删除。

## Owns

仅执行主代理指定的 schema 修改和删除文件。

## Does Not Own

代码阅读分析、范围发现、设计、规格、契约、主审、测试策略、文档和所有 server 代码均归 Main 或其他执行者。

## Interfaces

RequestHeader 自身三个 optional uint64 的编号1/2/3不变；ResponseHeader.region_id=5不变；RPC签名、响应与非RPC辅助message不变。生成后的Rust字段名与类型不变，只改变wire编号和声明顺序。

## Allowed

只可修改 proto/protos/etcd/api/etcdserverpb/rpc.proto，以及删除 proto/tests/routing_metadata.rs；可删除清空后的 proto/tests 目录。必要的目标文件读取仅用于定位编辑锚点，不能开展探索、审阅或自主决定修改。

执行步骤：对所有当前含 RequestHeader header=100 的message，将header移动到message option之后、业务注释/enum/oneof之前，编号改1；其原业务字段tag全部+1（包括oneof成员），不改enum常量、version option或辅助message。RequestHeader上方说明将field100改为field1，并说明业务字段从2开始。不保留旧编号兼容字段。删除整个独立测试文件，不搬迁其测试。

## Invariants

只有上述41个请求的字段号可改变；RequestOp、Compare、WatchCreate/Cancel/ProgressRequest、LeaseCheckpointRequest等不变。不得误改嵌套enum的0起始值。不要自行改服务拒绝元数据的行为。

## Ask First

文件与Main描述不一致、需要范围外编辑或出现无法机械执行的歧义，立即报告Main。

## Forbidden

禁止代码探索/分析任务、再委派、修改server/Cargo/生成物/文档、git操作、protoc、cargo、rustfmt、lint、测试或任何临时探针（包括工作区外）。Main唯一拥有阅读审阅与运行验证职责。

## Verification

Main完成后读取差异、核对41个请求首字段与全部编号、正式编译生成协议、工作区测试和严格Clippy。执行者不运行任何验证。

## Required Evidence

只返回实际编辑文件、执行的机械修改、是否停止待决、deviation（无则none）。不宣称校验通过，不编辑契约状态。

## Stop Conditions

需要代码研究、改变既定语义或越权修改时停止并报告Main；不得自作决定。

## Main 验收

41个请求首字段及编号逐项核对通过；proto测试文件已删除。全workspace/all-targets构建、49项测试、严格Clippy通过。执行者自述额外检查Cargo测试入口及路径引用，超出必要编辑锚点读取；Main未采信为验证证据，已独立完成正式验收。
