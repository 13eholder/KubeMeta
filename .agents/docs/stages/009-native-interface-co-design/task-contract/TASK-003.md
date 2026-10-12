# Task Contract：Go module 与生成/来源基线

## Status

COMPLETED（2026-10-11 主模型验收含 R2 修复：原验收证据有效；R2 minor 修复后复核——正常 exit=0、PROTOC=3.11.2 exit=1 版本不符、同版本副本 exit=0、生成物聚合 sha 与修复前一致、PATH 兜底已删；执行者披露 include 冻结 crate 回退与 SOURCES.md 同步，R2 复查裁定可接受；deviation：2 处必要扩展（已披露、已复核）；上游冲突 none）。Required Evidence 见执行者报告（agent transcript ExecT003/FixT003）与 R2 复查记录。

## Task

- ID：TASK-003；Source：[Todo](../tasks/todo.md#task-003)。
- Result：可复现Go工具与native生成基线，无SDK网络runtime。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §2/§6、[API v2](../design/native-api-contract.md) §2/§7；[ADR040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)复制方向与[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)7C；[testing](../../../conventions/testing.md)。Input Revisions：[Plan §2](../tasks/plan.md)固定摘要，Todo v1；Depends on：TASK-002四源。

## Read Order / Trusted Knowledge

完整Contract → [执行手册](../tasks/execution-handbook.md) §0/§2/§3 → API §2 → TASK-002四源与自身module/script编辑上下文；不得去上游搜索generator/闭包。

确定输入：native四源已给，module/go_package/API目录固定；原生现代Go插件1.36.8/1.5.1、兼容gofast1.3.2；后者的gogo选项是ABI所需，不是可以随意删除的旧注解。仅机械读取已指定许可证/gogo.proto素材，不调查K8s调用、etcd版本或字段。脚本recipe与输出映射直接取手册§2.2；生成/编译是验收，不是让worker决定语义。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-003/AC-01 | C1/P1 | V1、V3 |
| TASK-003/AC-02 | C2/P1 | V1、V2 |
| TASK-003/AC-03 | C3/P2 | V2、V3 |

## Change Targets

### C1：module/tool固定（拟新增）

- Files：`client/go/go.mod`、`client/go/go.sum`；配置键module/go/require/tool版本。
- Type/Function：不适用，module/生成工具记录。
- Current Behavior：client/不存在。
- Target Behavior：API固定module和Go1.25；protobuf/go-grpc/gofast版本固定；必要google grpc/protobuf/gogo与zap等来源明确，不依赖完整clientv3 runtime。
- Interface：I1。

### C2：生成入口（拟新增）

- Files：`client/go/generate.sh`；输出`client/go/api/kubemetapb/*.pb.go`及`*_grpc.pb.go`为生成物。
- Function：脚本入口；内部函数由执行者选择。
- Target Behavior：从唯一native四源生成，现代native与gofast兼容路径分开；只枚举实际已存在的兼容源，不导入未落库file；后续004/005无需修改脚本即可按新增源生成。可重复，生成物不手改。
- Interface：I2。

### C3：来源/许可证（拟新增）

- Files：`client/go/SOURCES.md`、`client/go/LICENSE.etcd`、`proto/protos/etcdcompat/SOURCES.md`。
- Structure：版本/路径/裁剪/namespace/generator记录，许可证正文。
- Target Behavior：固定v3.6.5与真实来源，明确native不是etcd wire；不声称尚未执行的生成/ABI通过。
- Interface：I3。

## Preconditions

002源IDL与输出权威存在；可用Go1.25和固定工具可得。缺失工具先报告，不改版本兜底。

## Postconditions

- P1：module/native输出可真实生成/编译，004/005的增量兼容输入自动纳入已有入口。
- P2：来源/许可证/生成差异有唯一记录，无重复descriptor或runtime假实现。

## Owns

C1–C3与native Go生成物；后续compat生成物由对应输入任务更新，不获得schema编辑权。

## Does Not Own

全部proto schema、Go facade/适配、Rust生成、任意网络/控制面。

## Invariants

API2版本/路径/gofast保ABI；7C；不手改generated，不以metadata包名撞上upstream。

## Interfaces

- I1：module=`github.com/13eholder/KubeMeta/client`、go1.25、native输出路径和工具版本按API2。
- I2：`./generate.sh`在client/go执行，source root从仓库相对路径定位；native两服务stub只生成不注册。
- I3：来源文档字段必须如实；不改变上游许可。
- Callers：004/005新增compat源消费C2，006–009消费generated包，012依赖可重现生成。

## Allowed

仅C1–C3及其生成输出；工具安装固定版本、module下载、真实生成/build；局部脚本方式自由。

## Ask First

toolchain/依赖主版本变化，新增未接受工具或proto源，无法保持路径/命名。

## Forbidden

手改pb.go、复制完整etcd SDK、替换为不兼容generator、注册空服务、认证/连接loop、改Rust/root lockfile。

## Verification

- V1：C1/C2→`./generate.sh`、`go build ./api/kubemetapb`（client/go）→真实成功，错误工具/输入明确失败不静默跳过native源。
- V2：重复同命令验证受控生成物一致；输出descriptor逻辑路径不撞canonical；不建永久“抄写/length增长”测试。
- V3：C3与实际module/tool/source范围人工核对，生成输出与schema来源对应，未增加runtime。

## Required Evidence

工具版本/来源与命令输出、module/脚本/生成文件列表、源差异记录、AC证据、deviation或none、假设冲突或none；待执行。

## Stop Conditions

002输入不完整；固定工具不可得；生成必须改变API/导入不必要扩展/修改不拥有文件。
