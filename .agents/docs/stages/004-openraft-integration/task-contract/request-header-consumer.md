# Task Contract：真实服务消费首字段协议

## Status

COMPLETED

## Task

- ID：request-header-consumer
- Result：在已有真实RPC行为测试中补充field-1请求的消费场景，不增加proto测试。

## Authority Sources

- 用户最新要求：代码阅读由Main完成，执行交给sub-agent，proto目录不测试。
- Spec：../spec/adr-interface-integration.md 本轮修订。

## Preconditions

Main已亲自读取server/tests/server.rs。现有test_server_rejects_explicit_routing_metadata启动真实TCP服务，包含KvClient、KEY、assert_routing_rejected及无副作用检查。仅需补充固定外部字段号请求，不需要探索其他代码。

## Postconditions

同一现有测试新增一个从固定wire字节解码的RangeRequest：header=1，key=2，header.region_id显式0。断言解码后的key等于KEY，经KvClient调用后得到既有显式路由拒绝且key未创建。

## Owns

只修改server/tests/server.rs的import和上述测试内的新场景。

## Does Not Own

代码阅读/审阅、schema、服务业务代码、原6个proto测试、规格契约和全部文档。

## Interfaces

生成RangeRequest.header:Option<RequestHeader>与key:Vec<u8>类型不变。header字段1编码0x0A，RequestHeader.region_id字段3显式0编码0x18 0x00，key字段2编码0x12。固定消息仍为explicit routing metadata is not supported。

## Allowed

编辑server/tests/server.rs。必要目标读取仅为应用锚点，不探索/设计。

精确步骤：添加use prost::Message；在test_server_rejects_explicit_routing_metadata建立kv后添加wire场景：构造字节[0x0A,0x02,0x18,0x00,0x12]，push u8::try_from(KEY.len()).unwrap()，追加KEY；调用RangeRequest::decode(wire.as_slice()).unwrap()；断言decoded.key==KEY；调用现有assert_routing_rejected(kv.range(decoded).await.unwrap_err())，随后assert!(!key_exists(&mut kv,KEY).await)。其余已有测试保持。无需新增函数、测试文件、宏或移动旧proto测试。

## Invariants

不改变业务拒绝语义、不放宽错误断言、不添加新依赖。此测试使用固定外部字段号，而非通过同一生成类型构造再编码，能发现请求头未移动或key未顺延。

## Ask First

现有文件与Main定位不符或需要范围外修改，立即报告Main。

## Forbidden

禁止代码探索/分析、再委派、修改proto/业务源码/Cargo/文档、运行任何build/test/formatter/lint/探针（工作区外亦禁止）、git操作。

## Verification

Main完成独立代码审阅、正式cargo build/test/clippy。执行者不运行验证。

## Required Evidence

返回实际文件与实施步骤、deviation（无则none）。不宣称运行通过，不编辑契约状态。

## Stop Conditions

未决语义、需代码研究或越权修改时停止并向Main报告。

## Main 验收

Main已读取新增场景，确认仅增加固定field-1输入、解码key和真实RPC拒绝/无副作用断言；随工作区49项测试通过。全部targets构建与严格Clippy通过。
