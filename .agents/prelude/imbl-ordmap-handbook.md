# imbl::OrdMap 使用手册（Handbook）

> 适用版本：`imbl = "7"`（7.0.1）
> 本手册基于 imbl 7.0.1 源码（`src/ord/map.rs`、`src/lib.rs`、`src/shared_ptr.rs`）与官方文档整理，按 API 类型分类，说明各类 API 的适用场景并给出示例。

---

## 1. 定位与核心语义

`imbl::OrdMap<K, V>` 是一个**不可变（persistent / immutable）有序映射**，底层实现为 **B+ 树**。

与 `std::collections::BTreeMap` 的本质区别：

| 维度 | `imbl::OrdMap` | `std::collections::BTreeMap` |
|---|---|---|
| 修改语义 | 持久化数据结构：修改产生新版本，旧版本依然有效 | 原地修改 |
| `clone()` | **O(1)**，仅复制根指针 + 引用计数 | O(n)，深拷贝全部数据 |
| 结构共享 | 各版本间共享未修改的子树 | 无 |
| 写时复制（CoW） | `&mut` 方法就地修改，仅在节点被共享时才拷贝路径 | 不涉及 |
| 迭代顺序 | 键升序 | 键升序 |
| 键约束 | `Ord` | `Ord` |

与 `imbl::HashMap` 的区别：`HashMap` 要求键 `Hash + Eq`、无顺序保证、平均性能更好；`OrdMap` 只要求 `Ord`，且**键始终有序**，支持范围查询与前驱/后继查找。

**什么时候选 OrdMap：**
- 需要廉价快照（历史版本、读视图、发布-订阅）
- 需要有序遍历 / 范围扫描 / 前驱后继查找
- 写少读多、或写入方与读取方需要各自持有版本

### 线程安全与指针类型

```rust
pub type OrdMap<K, V> = GenericOrdMap<K, V, DefaultSharedPtr>;
```

- 默认 `DefaultSharedPtr = ArcK`（基于 `std::sync::Arc`），因此 `OrdMap<K, V>` 在 `K: Send + Sync, V: Send + Sync` 时是 `Send + Sync` 的。
- 若启用 crate feature `triomphe`，则默认指针切换为 `ArcTK`（`triomphe::Arc`，部分场景更快）。
- 需要单线程更高性能时可用 `GenericOrdMap<K, V, RcK>`（此时**不能跨线程**）。
- 相关类型从 `imbl` 重导出：`RcK`、`ArcK`、`ArcTK`（feature `triomphe`）、`SharedPointer`、`SharedPointerKind`。

---

## 2. 构造

场景：建表、从已有集合迁移、字面量初始化。

```rust
use imbl::{OrdMap, ordmap};

let m1: OrdMap<i32, &str> = OrdMap::new();              // 空表
let m2 = OrdMap::unit(1, "a");                          // 单元素
let m3 = ordmap! { 1 => "a", 2 => "b" };                // 字面量宏
let m4: OrdMap<_, _> = vec![(1, "a")].into_iter().collect(); // FromIterator
let m5 = OrdMap::from(vec![(1, "a"), (2, "b")]);        // From<Vec<(K, V)>>
```

其它 `From` 来源：`&[(K, V)]`、`Vec<(K, V)>`、`HashMap<K, V>`、`BTreeMap<K, V>`、`imbl::HashMap` 及其引用形式。键类型不同但可 `Into` 时会自动转换。

---

## 3. 查询 API

场景：点查、边界查询、前驱/后继定位。除注明外均为 **O(log n)**。

查找键类型为 `Q: Comparable<K> + ?Sized`（v7 起用 `equivalent::Comparable`，不再用 `Borrow`；`str`↔`String`、`[u8]`↔`Vec<u8>` 等常规借用形式都可用，例如 `OrdMap<Bytes, V>` 可直接用 `&[u8]` 查询）。

| 方法 | 签名 | 说明 |
|---|---|---|
| `len` / `is_empty` | `fn len(&self) -> usize` | O(1) |
| `clear` | `fn clear(&mut self)` | 清空 |
| `ptr_eq` | `fn ptr_eq(&self, other: &Self) -> bool` | O(1) 判断两表是否共享同一根（同一快照/未修改） |
| `get` | `fn get<Q>(&self, key: &Q) -> Option<&V>` | 按键取值 |
| `get_key_value` | `fn get_key_value<Q>(&self, key: &Q) -> Option<(&K, &V)>` | 同时返回表内存储的键 |
| `contains_key` | `fn contains_key<Q>(&self, k: &Q) -> bool` | |
| `get_min` / `get_max` | `fn get_min(&self) -> Option<&(K, V)>` | 最小/最大键值对 |
| `get_prev` / `get_next` | `fn get_prev<Q>(&self, key: &Q) -> Option<(&K, &V)>` | 距 key 最近的较小/较大项，**含等于 key 本身**（即 `≤ key` / `≥ key`）。需要严格前驱/后继时应自行排除命中项 |
| `get_mut` 等 | `get_mut` / `get_key_value_mut` / `get_prev_mut` / `get_next_mut` | 可变版本，触发 CoW |

可变借用版本（`get_mut` 等）遵循写时复制：若对应节点与其它快照共享，会先复制路径上的节点再返回 `&mut V`。

```rust
let m = ordmap! { 1 => "a", 3 => "c", 5 => "e" };

assert_eq!(m.get(&3), Some(&"c"));
assert_eq!(m.get_prev(&4), Some((&3, &"c")));  // ≤ 4 的最大项
assert_eq!(m.get_next(&4), Some((&5, &"e")));  // ≥ 4 的最小项
assert_eq!(m.get_min(), Some((&1, &"a")));
```

`get_prev` 的典型场景——"给定版本号，找该时刻可见的状态"（floor 语义）：

```rust
// versions: OrdMap<u64, Record>，key 是版本号
fn visible_at(versions: &OrdMap<u64, Record>, at: u64) -> Option<&Record> {
    versions.get_prev(&at).map(|(_, v)| v)
}
```

### 子映射关系

`is_submap` / `is_proper_submap`（按值相等比较）、`is_submap_by` / `is_proper_submap_by`（自定义比较函数）。

---

## 4. 修改 API（两种风格）

OrdMap 的修改方法分**可变引用风格**与**函数式（消费/返回新表）风格**，这是 imbl 最易误用之处，务必区分。

### 4.1 `&mut self` 风格（就地 + CoW）

场景：**单所有权的状态机**——表只有一个活跃版本，直接改。当表没有共享（无其它快照副本）时，这些操作是纯原地修改，性能接近 `BTreeMap`。

| 方法 | 签名 | 说明 |
|---|---|---|
| `insert` | `fn insert(&mut self, key: K, value: V) -> Option<V>` | 插入/覆盖，返回旧值。O(log n) |
| `remove` | `fn remove<Q>(&mut self, k: &Q) -> Option<V>` | 删除并返回旧值 |
| `remove_with_key` | `fn remove_with_key<Q>(&mut self, k: &Q) -> Option<(K, V)>` | 同时返回键 |
| `entry` | `fn entry(&mut self, key: K) -> Entry<'_, K, V, P>` | Entry API，见 §5 |

```rust
let mut m: OrdMap<u64, String> = OrdMap::new();
m.insert(1, "first".into());
m.insert(2, "second".into());
assert_eq!(m.remove(&1), Some("first".into()));
```

### 4.2 函数式风格（`&self`/`self` → `Self`）

场景：**需要保留旧版本**——发布新状态的同时旧状态仍被持有（历史查询、回滚、增量计算）。不修改原表，返回新表。

| 方法 | 签名 | 说明 |
|---|---|---|
| `update` | `fn update(&self, key: K, value: V) -> Self` | 插入/覆盖的新版本 |
| `update_with` / `update_with_key` | `fn update_with<F>(self, k: K, v: V, f: F) -> Self`，`F: FnOnce(V, V) -> V` | 冲突时用 `f(old, new)` 合并 |
| `update_lookup_with_key` | `… -> (Option<V>, Self)` | 同时返回被覆盖的旧值 |
| `alter` | `fn alter<F>(&self, f: F, k: K) -> Self`，`F: FnOnce(Option<V>) -> Option<V>` | 通用增删改：`Some→None` 删除、`None→Some` 插入 |
| `without` | `fn without<Q>(&self, k: &Q) -> Self` | 删除的新版本 |
| `extract` / `extract_with_key` | `fn extract<Q>(&self, k: &Q) -> Option<(V, Self)>` | 删除并同时返回旧值与新表 |
| `take` / `skip` | `fn take(&self, n: usize) -> Self` | 前 n 个 / 去掉前 n 个（按序） |
| `without_min` / `without_max` | `fn without_min(&self) -> (Option<V>, Self)` | 弹掉最小/最大项（带 `_with_key` 变体） |
| `split` / `split_lookup` | `fn split<Q>(&self, split: &Q) -> (Self, Self)` | 按键二分：`split` 返回 `(< k, >= k)`；`split_lookup` 返回 `(< k, Option<V>, > k)` |

```rust
let v1 = ordmap! { 1 => "a", 2 => "b" };
let v2 = v1.update(3, "c");     // v1 不变
assert_eq!(v1.len(), 2);
assert_eq!(v2.len(), 3);

// 按键二分：键区间无交集的两个部分
let (low, high) = v2.split(&2); // low = {1}, high = {2, 3}

// 弹出最小项：消费队列 / 淘汰最老条目的惯用法
let (min_val, rest) = v2.without_min();
```

> ⚠️ 命名陷阱：`update`/`without`/`take`/`skip` 不改变 `self`，**必须接收返回值**。它们标注了 `#[must_use]`，忽略返回值会触发编译警告。

### 4.3 如何选择风格

```rust
// 状态机/累加器：表归你独占 → &mut 风格
struct Engine { table: OrdMap<u64, Value> }
impl Engine {
    fn apply(&mut self, rev: u64, v: Value) { self.table.insert(rev, v); }
}

// 不可变发布：每次产生新版本，订阅者各自持有 → 函数式风格（或 clone 后改）
let published = self.table.update(k, v);   // self.table 仍是旧版
```

---

## 5. Entry API

场景：**"有则改、无则插"**——避免"先查再插"的二次查找，或插入前需要基于旧值决策。

```rust
let mut m: OrdMap<String, u64> = OrdMap::new();

m.entry("a".into()).or_insert(0);                        // 存在则返回 &mut V
m.entry("b".into()).or_insert_with(|| expensive());      // 惰性默认值
m.entry("c".into()).or_default();                        // V: Default
m.entry("a".into()).and_modify(|v| *v += 1).or_insert(1); // 计数器惯用法
```

细分类型：`OccupiedEntry`（`get`/`get_mut`/`into_mut`/`insert`/`remove`/`remove_entry`）与 `VacantEntry`（`insert`/`into_key`），语义与 `std::collections::btree_map::Entry` 一致。

嵌套结构更新（值本身是容器）：

```rust
let mut outer: OrdMap<String, OrdMap<String, u64>> = OrdMap::new();
outer
    .entry("group1".into())
    .or_default()                       // 内层 OrdMap: Default
    .insert("item".into(), 7);
```

---

## 6. 迭代与范围扫描

场景：全量遍历、范围查询、前缀扫描、分页。

| 方法 | 返回类型 | 说明 |
|---|---|---|
| `iter()` | `Iter<'_, K, V, P>` | 全表升序，产出 `&(K, V)`；`DoubleEnded + ExactSize + Fused`，`Clone` |
| `keys()` / `values()` | `Keys` / `Values` | 键/值迭代器 |
| `range(range)` | `RangedIter` | `R: RangeBounds<Q>`，如 `a..b`、`a..=b`、`..b`、`a..`、`..`。产出 `&(K, V)`，双端 |

也实现了 `IntoIterator`：`&OrdMap` → `&(K, V)`；`OrdMap`（消费）→ `(K, V)`（`ConsumingIter`，按值产出）。

```rust
let m: OrdMap<u64, &str> = (1..=100).map(|i| (i, "x")).collect();

// 半开区间 [10, 20)：KV 存储 range_end 语义
for (k, v) in m.range(10..20) { /* … */ }

// 前缀扫描：键有序时，前缀区间 = [prefix, prefix_succ)
for (k, v) in m.range(10..=19) { /* … */ }

// 分页：range 定位起点 O(log n)，之后每步 O(1) 均摊
let page: Vec<_> = m.range(cursor..).take(page_size).collect();

// 反向遍历
for (k, v) in m.iter().rev().take(5) { /* 最大的 5 个 */ }
```

---

## 7. 快照对比：`diff` 与 `ptr_eq`

场景：**两个快照之间计算增量**——事件推送、同步协议、变更审计。

```rust
fn diff<'a, 'b>(&'a self, other: &'b Self) -> DiffIter<'a, 'b, K, V, P>
```

产出 `DiffItem<K, V>` 迭代器，表示把 `self` 变成 `other` 所需的增/改/删集合：

- `DiffItem::Add(&K, &V)` — 目标中有而源中没有（键值来自 `other`）
- `DiffItem::Update { old: (&K, &V), new: (&K, &V) }` — 键相同、值不同（`old` 来自 `self`，`new` 来自 `other`）
- `DiffItem::Remove(&K, &V)` — 源中有而目标中没有（键值来自 `self`）

关键特性：**跳过两表共享的子树**。两个大体共享的快照之间做 diff 接近 O(差异量)，而非 O(n) 全扫（文档标注最坏 O(n)，n 为较大表规模）。`diff` 内部先 `ptr_eq` 短路——同一快照直接返回空迭代器。

```rust
use imbl::ordmap::DiffItem;

let snap = m.clone();            // O(1) 快照
// …… 对 m 做若干修改 ……
for item in snap.diff(&m) {
    match item {
        DiffItem::Add(k, v)            => println!("新增 {k:?} => {v:?}"),
        DiffItem::Update { old, new }  => println!("修改 {:?} -> {:?}", old.1, new.1),
        DiffItem::Remove(k, _)         => println!("删除 {k:?}"),
    }
}
```

`ptr_eq` 单独使用的场景：快速判断"自上次以来有没有动过"，O(1)：

```rust
if snapshot.ptr_eq(&current) { return; } // 没改过，跳过后续所有处理
```

---

## 8. 集合运算（两表合并）

场景：**合并/裁剪两个独立演化的表**——分片汇总、配置覆盖、黑白名单过滤。

全部消费 `self` 并返回新表，复杂度 **O(n log n)**（官方标注，非理论最优；没有暴露键区间不相交时的 O(log n) concat/join）：

| 方法 | 说明 |
|---|---|
| `union(self, other)` | 并集，冲突取 `other` 的值 |
| `union_with` / `union_with_key` | 并集 + 冲突合并函数 `f(a, b)` / `f(&K, a, b)` |
| `unions(iter)` / `unions_with` / `unions_with_key` | 多表并集 |
| `intersection` / `intersection_with` / `intersection_with_key` | 交集（冲突取 self 值 / 自定义合并） |
| `difference` / `difference_with` / `difference_with_key` | 差集（self 中有而 other 没有的键） |
| `symmetric_difference(_with/_with_key)` | 对称差 |
| `relative_complement` | `other.difference(self)` 的别名语义：从 other 中去掉 self 的键 |

```rust
let base = ordmap! { 1 => "a", 2 => "b" };
let patch = ordmap! { 2 => "B", 3 => "c" };

let merged = base.union(patch);            // {1: "a", 2: "B", 3: "c"} 冲突取后者

// 冲突时自定义合并
let base = ordmap! { 1 => 10, 2 => 20 };
let patch = ordmap! { 2 => 5, 3 => 7 };
let summed = base.union_with(patch, |a, b| a + b);  // {1: 10, 2: 25, 3: 7}

// 黑名单过滤
let visible = all_items.relative_complement(blacklist);
```

嵌套表注意：`union` 遇到同键时**整体替换**内层值，不会递归合并。要递归合并需显式下钻：

```rust
let merged = outer_a.union_with_key(outer_b, |_k, inner_a, inner_b| {
    inner_a.union(inner_b)
});
```

运算符糖：`map_a + map_b`（`Add`，等价 `union`）、`Sum`（迭代器求和并集）、`Extend<(K, V)>`。

**替代思路提醒**：如果"合并"的两侧键不相交且有序（如按时间轴切两段），先想想能否避免合并——单边 `split` / 逐个 `insert` 往往比 O(n log n) 的 `union` 更合适；`union` 的价值在于两侧都独立演化、无法预知键分布的场景。

---

## 9. Trait 实现一览

- `Clone`：**O(1)**，结构共享。
- `Default`、`Debug`、`AsRef`。
- `PartialEq` / `Eq`：逐键值比较，值相等即相等（另有 `ptr_eq` 做 O(1) 身份判断）。
- `PartialOrd` / `Ord`：按 `(K, V)` 序列字典序。
- `Hash`：按内容哈希（键值均需 `Hash`）。
- `Index<&Q>` / `IndexMut<&Q>`：`map[&key]` 语法，键不存在时 `Index` **panic**；`IndexMut` 触发 CoW。
- `FromIterator<(K, V)>` / `Extend<(K, V)>`。
- `IntoIterator`（引用与消费两种）。
- `Send` / `Sync`：默认指针为 `ArcK` 时成立（库内有 `static_assertions` 保证 `OrdMap<i32, i32>: Send + Sync`）。
- 序列化（需 feature）：`serde` → `Serialize`/`Deserialize`；`bincode` → `Encode`/`Decode`；`arbitrary`、`proptest`、`quickcheck` 各自提供测试支持。

---

## 10. 复杂度速查

| 操作 | 时间 |
|---|---|
| `clone` / `ptr_eq` | O(1) |
| `len` / `is_empty` | O(1) |
| `get` / `insert` / `remove` / `contains_key` / `get_prev` / `get_next` / `get_min` / `get_max` | O(log n) |
| `update` / `update_with(_key)` / `alter` / `without` / `extract` / `entry` | O(log n) |
| `split` / `split_lookup` / `take` / `skip` / `without_min` / `without_max` | O(log n)（B+ 树分裂/截取语义；文档未逐一标注） |
| `iter` / `range` 建立 | O(log n)（定位起点）；之后每步 O(1) 均摊 |
| 全量遍历 | O(n) |
| `union` / `intersection` / `difference` 等集合运算 | **O(n log n)**（官方文档标注，非理论最优） |
| `relative_complement` | O(m log n)，m 为另一表规模 |
| `is_submap` / `is_proper_submap` 系列 | O(n log n) |
| `diff` | 最坏 O(n)（n 为较大表）；共享结构多时跳过共享子树，远小于 n |

---

## 11. 陷阱清单

1. **混淆两种修改风格**：`insert`/`remove`/`entry` 是就地改（CoW）；`update`/`without`/`take`/`skip` 返回新表。用错方向要么白改（返回值被丢弃），要么多余拷贝路径。
2. **不要忽略 `#[must_use]`**：函数式方法的返回值才是结果。
3. **避免 `map[&k]` 的 panic 路径**：不确定键是否存在时用 `get`。
4. **大表比较优先 `ptr_eq` 再 `==`**：`ptr_eq` O(1) 可快速判定"没改过"。
5. **`get_prev`/`get_next` 含等于自身**：需要严格前驱/后继时自行排除命中项。
6. **嵌套 `union` 不递归**：同键时内层值整体替换，需要递归合并就用 `union_with_key` 下钻。
7. **集合运算不是免费的**：O(n log n)。键区间不相交的拼接场景没有快速通道，考虑重组流程避免合并。
8. **借用键查询无需构造拥有类型**：`OrdMap<Bytes, V>` / `OrdMap<String, V>` 可直接用 `&[u8]` / `&str` 查询（`Comparable` 覆盖），不要为一次查询临时分配。
9. **feature 按需启用**：序列化选 `serde` 或 `bincode`；单线程极限性能换 `RcK` 指针；`triomphe` feature 换更快的 Arc。

---

## 参考

- 源码：`~/.cargo/registry/src/…/imbl-7.0.1/src/ord/map.rs`（模块级文档即官方说明）
- 官方文档：https://docs.rs/imbl/7.0.1/imbl/struct.OrdMap.html
- B+ 树：https://en.wikipedia.org/wiki/B%2B_tree
