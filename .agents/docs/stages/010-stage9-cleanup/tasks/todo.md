# Stage 010 任务列表

## TASK-001：更名 etcd 派生 schema

- [x] AC-01：六份 schema 移至 `proto/protos/etcd/`，package 前缀为 `kubemeta.etcd`，后缀保持 `mvccpb` / `etcdserverpb`。
- [x] AC-02：imports 与生成入口同步切换；消息内容、go_package 与 gogo options 不变。

验证：固定工具执行 `client/go/generate.sh` 成功；六份生成 FileDescriptorProto 保留 gogo options 比较，除请求的命名变化外全部相同。

## TASK-002：生成、验证及来源同步

依赖：TASK-001。

- [x] AC-01：全部生成物由固定生成入口生成，重复运行逐字节一致；新 descriptor 名称生效。
- [x] AC-02：`client/go` 下 `go test ./...` 通过。
- [x] AC-03：现行来源文档及 Stage 回链完成，Markdown 相对链接与 Stage 索引校验完成；历史文档不重写为本次验证。

验证：生成物 SHA-256 比较、Go 测试、本次文档链接/索引检查。

## TASK-003：统一原生命名

- [x] AC-01：四份 schema 移至 `proto/protos/kubemeta/`，protobuf package 为 `kubemeta`，Go 包为 `api/kubemeta`，Rust 出口为 `proto::kubemeta`。
- [x] AC-02：全部 Go/Rust 消费者与测试迁移；除命名相关变化外四份 schema 内容不变，Rust bytes 继续使用 `bytes::Bytes`。

验证：源文本按本次命名映射比较；固定生成入口成功，workspace 编译覆盖所有消费者。

## TASK-004：原生更名验证及文档同步

依赖：TASK-003。

- [x] AC-01：连续生成的 12 份 Go 产物一致；etcd 六份生成物不变。
- [x] AC-02：Go 全模块测试及 Rust workspace 测试通过；现有 server 集成测试验证新 gRPC 客户端/服务端通信。
- [x] AC-03：活文档、来源及 Stage 回链同步，执行本次相对链接/索引检查；历史验证保留原文。

验证：生成物 SHA-256、`go test ./...`、`cargo test --workspace` 和文档检查。

结果：本次相对链接检查覆盖 13 篇文档、33 个目标，既有讨论清单 `../../../user_design.md` 目标缺失保留；Stage 010 目录/状态与索引一致，Stage 006 既有索引缺口保留。不改写无关历史输入。

## TASK-005：同步用户 proto 清理

- [x] AC-01：四份原生及六份 etcd 派生源全量生成 Go 产物，Rust 原生类型/stub 从当前源重新生成。
- [x] AC-02：Rust 服务、Go 适配和现有测试使用 ResultMeta；装配函数改为 result_meta，不留旧别名，execution 字段不额外更名。
- [x] AC-03：除 CasFailure 零值改为 CAS_FAILURE_UNSPECIFIED 以消除包级重名、Scheduler 注释改用 UP 外，proto 保持用户输入；身份字段/枚举数值不变，不提前实现 Scheduler。

验证：固定生成入口、proto SHA-256 比较、编译与旧类型引用检查。

## TASK-006：清理同步验证及文档

依赖：TASK-005。

- [x] AC-01：两次全量生成的 12 份 Go 产物一致。
- [x] AC-02：Go 全模块测试、Rust workspace 测试及格式检查通过。
- [x] AC-03：来源、活文档与 Stage 回链更新，记录本次文档链接/索引检查，不冒用历史证据。

验证：`./generate.sh`、生成物 SHA-256、`go test ./...`、`cargo test --workspace`、fmt 及文档检查。

结果：两次最终生成 12 份输出一致；9/11 输入 SHA-256 相同，另两份仅有声明重名修正/注释旧名同步；Go 全模块通过，Rust 单元 46、服务集成 9 通过。9 篇相关文档的 25 个相对目标均存在；Stage 010 索引一致，006 既有缺口保留。

## TASK-007：活文档治理与并发模型调整

依据：ADR-045、ADR-046（用户逐项裁定，授权后执行）。

- [x] AC-01：AGENTS.md 与十篇活文档重写；错误映射统一为 ResponseHeader.error 信封表述，失配示例更换为现存真实示例。
- [x] AC-02：五条防腐规则入 AGENTS.md；黑洞句、stages 引用、重复叙述清除；启动流程与 MVCC 不变量收敛到唯一正本。
- [x] AC-03：delegation.md 并发约束改为文件集互斥下的默认并行与批量审批，AGENTS.md 分工节同步，旧串行表述零残留。
- [x] AC-04：注释约定放开自包含因果，peer.rs 写读路径两处注释按新约定重写。

验证：残留模式全库扫描、示例与代码逐字比较、`cargo check -p server`。

## TASK-008：工程师文档目录与来源合并

依据：ADR-047。

- [x] AC-01：docs/client.md 与 docs/proto.md 落盘，含错误桥接双表与源到产物映射；两张浅色 SVG 置于 docs/assets/。
- [x] AC-02：两份 SOURCES.md 删除，许可溯源并入 docs/proto.md「来源与许可」节；module-boundaries、generate.sh、docs/client.md 引用同步。
- [x] AC-03：文档不含 Stage/ADR 编号与日期时点；示例与代码事实一致。

验证：SVG 良构与视觉检查、相对链接解析、SOURCES 活引用扫描、`bash -n generate.sh`。
