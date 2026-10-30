# ADR-068：KeyRange 单一正本与 Raft 日志编码兼容

## 状态

已接受（2026-10-24，用户要求执行元数据迁移，实施前）。

## 日期

2026-10-24

## 上下文

ADR-067 D5 将 `KeyRange`/`KeyInterval` 暂缓，原因是 `KeyRange` 参与 `RangeCommand` 的 bincode Raft 日志编码。当前 `command/kv.rs` 的 `KeyRange::{Point, Interval{start,end}}` 与 `command/meta.rs` 的 `KeyRange::{PointKey, Interval(KeyInterval)}` 并存，后者带 `#[allow(dead_code)]`。用户要求完成元数据迁移，因此需要在不改变持久化日志字节的前提下删除重复表示。

bincode 2 `standard()` 对 enum 的编码为变体索引 + 变体内容；struct variant 的字段按声明顺序编码，newtype variant 只编码内部值。旧 `Interval { start, end }` 与新 `Interval(KeyInterval { start_key, end_key })` 的字段顺序、类型和变体索引一致，预期字节相同，但必须用回归测试固定该结论。

## 决定

### D1：`meta::KeyRange`/`KeyInterval` 成为唯一生产类型

删除 `command/kv.rs` 的 `KeyRange` 定义与 `command.rs` 的旧 re-export。所有构造、匹配、codec 与测试改用：

- `KeyRange::PointKey(Bytes)`
- `KeyRange::Interval(KeyInterval { start_key, end_key })`

不保留 alias、不增加转换层。`KeyInterval.end_key = None` 继续表示资源内无上界。

### D2：日志编码兼容由测试保证

新增回归测试，用旧 `KeyRange` 的镜像类型与新类型分别 bincode 编码，覆盖点读、有界区间、无界区间，断言：

- 新旧编码字节完全一致；
- 旧字节可由新类型解码，新字节可由旧镜像解码。

若字节不一致，本 ADR 的迁移前提不成立，必须停止并改为显式兼容序列化；不得默默接受日志格式变化。

### D3：移除暂存标记与技术债

`meta::KeyRange`/`KeyInterval` 的 `#[allow(dead_code)]` 删除；技术债台账中 Stage 021 的暂缓条目标记 resolved。`RangeCommand`/`ValidatedRange` 的字段布局与序列化 derive 不变。

### D4：行为不变

正规化规则、点读/区间语义、资源边界校验、`UnrepresentableRange`/`KeyOutOfRegion` 判定、mvcc 扫描与 `native_interval` 输出保持不变。仅类型形状与字段名变化。

## 替代方案

- 保留 `kv::KeyRange` 并让 `meta::KeyRange` 仅作 codec DTO：继续维护两套类型，拒绝。
- 用 `type KeyRange = meta::KeyRange` 保留旧名：字段名仍不统一，且 `Point`/`PointKey` 变体名冲突，拒绝。
- 直接接受日志字节变化：beta 虽允许重构，但无法证明旧日志可读，拒绝；先测后迁移。

## 后果

- `command/meta.rs` 的十个类型全部接线，模块级 `allow(dead_code)` 消失。
- 新增一个序列化兼容回归测试；若未来修改 `KeyRange` 形状，测试会阻断。
- 旧 Raft 日志在字节一致的前提下可直接解码；不需要迁移工具。
