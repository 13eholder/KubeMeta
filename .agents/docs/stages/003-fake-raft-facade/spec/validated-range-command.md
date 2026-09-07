# 规格：Validated Range Command

**日期**：2026-09-07
**状态**：已批准
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**ADR**：[ADR-011](../docs/adr/ADR-011-validate-range-at-command-boundary.md)

## 目标

在 `RangeRequest → RangeCommand` 边界完成全部无状态校验和Kubernetes范围正则化，使Router、Peer、MVCC和Backend只接收可执行的 `ValidatedRange`，不再传播RangeError。

## 技术与结构

不新增依赖。使用Bytes拥有原始key/range_end并通过slice构造resource/local视图。

```rust
struct RangeCommand {
    range: ValidatedRange,
    option: RangeOption,
}

struct ValidatedRange {
    full: KeyRange,
    resource: Bytes,
    local: KeyRange,
}

enum KeyRange {
    Point(Bytes),
    Interval { start: Bytes, end: Option<Bytes> },
}
```

`RangeOption` 从mvcc::state移到command；它包含at_revision、limit、count_only、keys_only。

## 校验边界

Command构造拒绝：

- 空key、负limit、负revision；
- sort、serializable、revision filter；
- key >= range_end；
- 跨Kubernetes resource；
- 不支持的非resource范围。

Command接受：点读、带/不带尾斜线resource LIST、continuation、同resource有界区间及API group资源。

FutureRev依赖当前快照，继续由Peer判断。下层Range接口返回具体结果，不返回RangeError。

## 执行接口

- Backend增加point `get`，供Txn compare直接读取；
- Backend::range接收 `&ValidatedRange`、已解析at_revision和RangeOption，返回RangeResult；
- State::range与MvccSnapshot::range不可失败；
- MvccSnapshot把at_revision=0解析为自身revision；
- Peer只处理可用性和FutureRev。

## 测试

- Command转换测试覆盖全部合法和非法形状；
- Service保留跨资源InvalidArgument行为测试；
- 三Backend generic contract通过ValidatedRange helper运行；
- Txn、Peer、Server行为保持；
- 不测试Backend收到非法范围，因为该状态不可构造。

## 边界

- 始终：非法Range在Router前拒绝；FutureRev在快照边界判断；Bytes视图避免底层复制；独立评审通过。
- 先询问：修改支持的Kubernetes范围集合、FutureRev语义、公共Server API。
- 永远不：在Backend重复校验Range形状；把proto/tonic依赖引入command；提交未经用户审阅的更改。

## 成功标准

1. RangeCommand只通过ValidatedRange构造；
2. Backend/State/Snapshot不返回RangeError；
3. PeerError无InvalidRange；
4. 非法范围返回InvalidArgument且不进入Router；
5. FutureRev code与消息不变；
6. 三Backend、38项Server测试、fmt、clippy、workspace check通过；
7. 独立code-reviewer PASS；
8. 工作区保持未提交。

## 命令

```bash
cargo test -p server range
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
```
