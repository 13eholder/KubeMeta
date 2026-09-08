# ADR-011：在 RangeRequest 到 RangeCommand 边界完成范围正则化

## 状态

已接受并实现，独立代码复审通过。本 ADR 取代 ADR-009 中“Range语义形状由MVCC normalizer校验”的决定；FutureRev及未来ErrCompacted仍由掌握状态水位的Peer/MVCC边界判断。

## 日期

2026-09-07

## 上下文

Range逆序、跨资源和不支持的Kubernetes范围形状完全由请求字段决定，不依赖当前revision、数据或Backend。现有路径把原始key/range_end传到Backend后再构造NormalizedRange并返回RangeError，使客户端参数错误穿过Router、Peer、Snapshot和State，Backend也被迫承担协议子集校验。

现在已经存在 `Service → Router → Peer` 门面，Request到Command是唯一不可信输入边界。Command应只表示下层可执行的合法状态。

## 决定

- `RangeRequest → RangeCommand` 同时完成原始标量校验和Kubernetes Range形状正则化；
- RangeCommand持有owned `ValidatedRange`，使用Bytes切片共享原始缓冲；
- `RangeOption` 移到command层并由RangeCommand直接携带；
- Backend、State和MvccSnapshot Range改为不可失败接口；
- 删除 `PeerError::InvalidRange`，RangeError只在Command构造时映射为InvalidArgument；
- FutureRev继续由Peer基于同一MvccSnapshot判断；
- 状态机Txn compare使用独立Backend point-get路径，不为内部点读构造RangeCommand。

只有不带尾斜线的resource root需要合成一次canonical前缀；其他full/resource/local视图使用Bytes clone/slice，不复制底层key。

## 不变量

```text
非法Range无法进入Router
RangeCommand无法携带未正则化形状
Backend不返回客户端参数错误
FutureRev不在Command层判断
command不依赖proto、tonic或mvcc
```

## 关联

- [Stage 003](../../STAGE.md)
- [ADR-003：在 Backend 默认 Range 入口统一正规化单资源范围（已被本 ADR 取代）](../../../002-project-skeleton-data-model/docs/adr/ADR-003-backend-range-normalization.md)
- [ADR-008](./ADR-008-minimal-server-router-peer-facade.md)
- [ADR-009](./ADR-009-test-suite-contract-boundaries.md)
- [Validated Range Command规格](../../spec/validated-range-command.md)
- [Validated Range Command验证记录](../../verify/validated-range-command.md)
