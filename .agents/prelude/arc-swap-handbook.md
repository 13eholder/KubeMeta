# arc-swap 使用手册（Handbook）

> 适用版本：`arc-swap = "1"`（基于 1.9.2 源码与官方文档整理）
> 本手册按 API 类型分类，说明各类 API 的适用场景并给出示例；§2 固定列出可替代方案对比。

---

## 1. 定位与核心语义

`ArcSwap<T>` 是一个**可原子替换内容的 `Arc` 容器**。语义上相当于"如果存在的话"`Atomic<Arc<T>>`，或无锁版的 `RwLock<Arc<T>>`。为**读多写少（read-mostly, write-seldom）**场景优化，性能特征一致（consistent）——高并发读不退化。

它解决的场景（官方 Motivation）：
- 服务配置、路由表、周期性重建的数据快照……
- 需要：多线程**频繁、快速、并发**地读当前版本
- 需要：**同一次处理使用同一版本**——一个请求要么走旧路由表要么走新路由表，不能混合
- 需要：更新**不打断**正在进行的处理

核心性能保证（官方 docs::performance）：
- 所有读操作 **lock-free**，绝大多数时候 **wait-free**（至少每 `usize::MAX/4` 次访问才可能等一次）
- 写操作 lock-free，但**写是贵的**——贵于无竞争 `Mutex`，部分架构上甚至贵于无竞争 `RwLock`；但竞争下比两者都快
- 读基准速度约等于无竞争 `Mutex`，但多线程并行读时**几乎不退化**（`Mutex`/`RwLock` 会快速劣化）
- 官方所说的 contention 指 **CPU 缓存行层面**的竞争，不是线程停车（parking）式竞争

---

## 2. 替代方案对比（默认章节）

选择同步原语时先过这张表。ArcSwap 的正确位置是"**读极多、写极少、每次读需要一致快照**"。

| 方案 | 读开销 | 写开销 | 读者一致性 | 优点 | 缺点 | 适用场景 |
|---|---|---|---|---|---|---|
| **`ArcSwap<T>`** | 极低（无锁，≈无竞争 Mutex，并行读不退化） | 高（但竞争下优于锁） | ✅ 一次 load 一个版本 | 读无锁且 wait-free；读者不被写者阻塞；无惊群 | 写贵；Guard 有每线程槽位限制；仅 `Sized` | 配置/路由表/快照发布 |
| `RwLock<Arc<T>>` | 中（取读锁 + clone Arc，双重原子竞争） | 中（可能被持续读者流无限推迟） | ✅ clone 后即固定 | std 自带、心智简单 | 读锁与 Arc 引用计数双重 CPU 竞争；写者可能饿死；锁内有 panic 毒化 | 读写都少、原型阶段 |
| `Mutex<Arc<T>>` | 中（互斥，读者互斥读者） | 中 | ✅ | 最简单 | 读者之间也互斥，并行度差 | 单读线程或极低频访问 |
| `tokio::sync::watch` | 低（`borrow` 无锁读最新） | 低 | ⚠️ 只能看到"最新"，中间版本会被跳过 | 天然带变更通知（`changed()`）；多消费者广播 | 语义是"最新值"不是"每次变更"；`borrow` 期间写会被阻塞（1.29+ 有 `borrow_and_update` 标记）；无 `Arc` 所有权移交的灵活性 | 配置热更新 + 订阅者需要被唤醒 |
| `crossbeam-epoch` + `Atomic<T>` | 极低 | 中 | ✅（pin 期间） | 真正的无锁原子指针，可自建任意 RCU 结构 | 手写 `pin()`/内存回收，易错；无现成"Arc 容器"语义 | 自己实现无锁数据结构 |
| `imbl::OrdMap` 等持久化结构 + `ArcSwap` 外壳 | 读 O(log n)（无锁快照） | 写 O(log n) 新版本 | ✅ 任意多版本共存 | 内部增量更新、结构共享、快照 O(1) | 单容器只换整个根；点更新要走持久结构 | 大状态、增量修改、历史快照 |
| `evmap` / `left-right` | 极低（无锁读副本） | 高（双写 + 等待读者切换） | ✅ | 支持对同一张大表做细粒度并发写 | 内存双份；写要刷两遍；`evmap` 维护状态欠佳 | 超大表、写也不算少 |
| seqlock / `arc-swap` 的 `strategy` 自定义 | 极低 | — | ⚠️ 读者需校验重试 | 数值等小数据最快 | 只适合可拷贝小数据，读者可能活锁重试 | 计数器/标志位级数据 |

**决策速查：**
- 写频率高、或每次写依赖当前值且多写者 → 别用 ArcSwap 裸 `store`，考虑 `rcu` 或换方案
- 读者需要"变更通知" → `watch`（或 ArcSwap + 自加通知通道）
- 状态大、每次只改一小部分 → 持久化结构（imbl）做内核，ArcSwap 只做外壳发布
- 只是几个 `u64`/`bool` → 直接用 `AtomicU64`/`AtomicBool`，别动用 ArcSwap

---

## 3. 核心类型

```rust
pub type ArcSwap<T> = ArcSwapAny<Arc<T>, DefaultStrategy>;          // 装 Arc<T>
pub type ArcSwapOption<T> = ArcSwapAny<Option<Arc<T>>, DefaultStrategy>; // 装 Option<Arc<T>>
```

- **`ArcSwapAny<T: RefCnt, S: Strategy>`**：底层通用类型。`ArcSwap`/`ArcSwapOption` 是它的别名。通过 `RefCnt` trait 可装其它智能指针（如 `triomphe::ThinArc`），通过 `Strategy` 可换并发策略（默认 `HybridStrategy`，另有 `IndependentStrategy`、`CaS` 等，见 `strategy` 模块；一般用默认即可）。
- **`Guard<T, S>`**：`load()` 的返回物，`Deref` 到内部的 `Arc`（再 `Deref` 到 `T`）。多数时候**借用**而非克隆，所以快。
- **`Cache<A, T>`**（`cache` 模块）：线程私有的读缓存，进一步加速读，代价是延迟回收旧值。
- **`access` 模块**：`Map`/`Constant` 等投影工具，把大配置切出只读子视图分发给组件。

Feature：`serde`（序列化）、`weak`（`Weak` 支持）、`experimental-thread-local`（nightly，no_std）。

---

## 4. 构造

```rust
use std::sync::Arc;
use arc_swap::{ArcSwap, ArcSwapOption};

let a = ArcSwap::from_pointee(42);                    // 自动包 Arc::new
let b = ArcSwap::new(Arc::new("cfg".to_string()));    // 已有 Arc
let c: ArcSwapOption<u32> = ArcSwapOption::from_pointee(42);   // Some(42)
let d: ArcSwapOption<u32> = ArcSwapOption::empty();            // None
```

共享给多线程：再套一层 `Arc`（或用 `static`/`Lazy`）——惯用形态是 **`Arc<ArcSwap<Config>>`**：

```rust
use arc_swap::ArcSwap;
use once_cell::sync::Lazy;

static CONFIG: Lazy<ArcSwap<String>> = Lazy::new(|| ArcSwap::from_pointee(String::new()));
```

---

## 5. 读 API（选对读方法是性能关键）

| 方法 | 签名 | 说明 |
|---|---|---|
| `load` | `fn load(&self) -> Guard<T>` | **默认首选**。借用式读取，不与其它读者竞争引用计数 |
| `load_full` | `fn load_full(&self) -> T`（即 `Arc<T>`） | 返回**拥有的** Arc 克隆。要长期持有、存入结构、或 API 需要 owned Arc 时用 |
| `Cache::load` | `fn load(&mut self) -> &T` | 无变更时接近访问局部变量的速度；见 §7 |

```rust
let cfg = CONFIG.load();        // Guard，Deref 用
process(&cfg);                  // 借给函数

let owned: Arc<String> = CONFIG.load_full();  // 需要 owned Arc / 长期持有
```

**load vs load_full 的选择逻辑（官方 docs::performance）：**
- `load` 通常只是借用，线程间不竞争引用计数，最快
- 但每个线程的借用槽位有限（当前 **8 个**，跨所有 Guard）；耗尽则回落为 owned 克隆
- 写者 `store` 时会把存活的 Guard 提升（promote）为 owned——所以 **Guard 不要长期持有**
- 打算长时间持有 → 直接用 `load_full`，不占用借用槽位，后续 `load` 更快

---

## 6. 写 API

| 方法 | 签名 | 说明 |
|---|---|---|
| `store` | `fn store(&self, val: T)` | 直接替换。新版本与旧值无关、或只有一个写线程时用 |
| `swap` | `fn swap(&self, new: T) -> T` | 替换并返回旧值 |
| `compare_and_swap` | `fn compare_and_swap<C: AsRaw>(&self, current: C, new: T) -> Guard<T>` | 猜中当前值才换；返回值与 `current` 指针相等即成功 |
| `rcu` | `fn rcu<R, F>(&self, f: F) -> T`，`F: FnMut(&T) -> R` | **多写者/读改写**的正解：闭包可能被多次调用重试 |

场景：**多个写线程都要基于当前值做更新**（如并发计数、追加列表）。裸 `load_full` + `store` 会丢更新：

```rust
// ❌ 竞态：load 与 store 之间别人改了，更新丢失
let inner = cnt.load_full();
cnt.store(Arc::new(*inner + 1));

// ✅ rcu：基于最新值计算，冲突自动重试（闭包必须无副作用——可能跑多次）
cnt.rcu(|cur| **cur + 1);

// 复杂结构同理：读-改-写一整份新 Arc
table.rcu(|cur| {
    let mut new = (**cur).clone();
    new.insert(key, value);
    new
});
```

`compare_and_swap` 的 `current` 可以是 `&Arc`、`Guard`、`&Guards` 或裸指针（**不能**是 owned `Arc`），见 `AsRaw` trait。多数场景 `rcu` 比手写 CAS 循环更省事。

---

## 7. 读缓存：`Cache`

场景：**工作单元极小、量极大**（如逐包路由），`load` 的开销都可测时。

```rust
use arc_swap::{ArcSwap, Cache};

let shared = std::sync::Arc::new(ArcSwap::from_pointee(RoutingTable::default()));

// 每个 worker 线程持有一个私有 Cache
let mut table = Cache::new(std::sync::Arc::clone(&shared));
loop {
    let packet = Packet::receive();
    let table = table.load();   // 无变更时 ≈ 访问局部变量
    table.route(packet);
}
```

代价（官方明示）：
- 变更后的首次 `load` 略慢（罕见路径）
- 线程不活跃时，**旧值会被 Cache 一直保活**（延迟回收）
- `Cache` 是 `&mut self` 风格，每线程一个，不共享

---

## 8. 投影：`access` 模块

场景：整份配置原子重载，但**每个组件只应看到自己的那一节**。

```rust
use arc_swap::{ArcSwap, access::Map};
use std::sync::Arc;

struct Config { db: DbConfig, log: LogConfig }

let shared: Arc<ArcSwap<Config>> = /* … */;

// 给 db 组件一个"只能看到 db 节"的只读视图，整份重载时它自动看到新值
let db_view: Map<_, _, _> = shared.clone().map(|cfg: &Config| &cfg.db);
let db_cfg = db_view.load();
```

`Constant`/`ConstantDeref` 则提供反向能力：把固定值包装成与 `ArcSwap` 相同的 `Access` 接口，便于测试中替换实现。

---

## 9. 常见模式（官方 docs::patterns 提炼）

**模式一：配置共享。** 更新线程定期 `store(Arc::new(new_config))`；worker 每个工作单元开头 `load()` 一次。工作单元结束、Guard drop，旧版本在最后一个使用者离开后自动释放。

**模式二：一致性快照（最易犯的错）。** 一个工作单元的多个阶段必须用**同一次** load：

```rust
// ✅ 一次 load，全程同版本
let config = config.load();
work.phase_1(&config);
work.phase_2(&config);

// ❌ 断裂：两次 load 之间配置可能被换掉，phase_1/2 看到不同版本
work.phase_1(&config.load());
work.phase_2(&config.load());
```

**模式三：配置缓存。** 见 §7，小包路由场景。

---

## 10. 陷阱清单（官方 docs::limitations + 实践经验）

1. **Guard 不是给你存起来的**：每线程借用槽位有限（当前 8 个，跨所有 Guard）。Guard 不要放进数据结构、**不要跨 async `.await` 点**。要长期持有 → `load_full()`。
2. **仅支持 `Sized` 类型**：`AtomicPtr` 不支持胖指针。绕过方式：双层间接 `ArcSwap<Box<[u8]>>`，或用 `triomphe::ThinArc`（需开 feature）。
3. **没有 `Clone`**：`clone()` 会造出一个**完全独立**的容器（旧版有此 API，因误导性被移除）。想要独立副本：`ArcSwap::new(old.load_full())`。
4. **写是贵的**：写频率高就不是 ArcSwap 的场景（回 §2 选型）。
5. **多写者读改写必须用 `rcu`**：`load_full`+`store` 丢更新。
6. **`rcu` 闭包必须无副作用**：冲突时会重跑多次。
7. **1.9 版本修了若干过弱的 ordering**：官方承认这可能带来性能回退；关键性能场景自行 bench，官方数字高度依赖机器（x86/ARM、AMD/Intel 差异都很大）。

---

## 参考

- 官方文档：https://docs.rs/arc-swap（内含 docs::limitations / docs::performance / docs::patterns 三篇必读）
- 源码与 bench：https://github.com/vorner/arc-swap
- 本地源码：`~/.cargo/registry/src/…/arc-swap-1.9.2/src/lib.rs`
