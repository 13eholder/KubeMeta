# Tokio 1.53.1：任务汇合与阻塞工作的结束边界

**最后核实**：2026-10-22

## 适用版本与核实方法

- 本仓库 `Cargo.lock` 解析 Tokio 1.53.1，使用多线程 runtime、任务与同步能力。
- 核实方式：只读对应版本发布包的 `src/task/join_set.rs`、`src/fs/file.rs`、`src/time/timeout.rs`，核对官方 `spawn_blocking` 文档，并检查本项目 fs-err 3.3.2 文件包装；本次没有执行故障或取消实验。
- 以下结论用于判断任务结果是否被观察、取消是否已经完成、资源是否仍可能被阻塞工作持有。

## 任务汇合与取消是不同操作

`JoinSet::spawn` 立即启动任务并持有其 JoinHandle。任务结束后，调用者通过 `join_next` 等方法观察正常返回或 JoinError。任务正常完成与任务 panic、被取消需要分别处理。

`JoinSet::shutdown` 的实现是先 `abort_all`，随后反复 `join_next` 直到集合为空，并忽略关闭过程中任务的 panic。它表达取消并等待取消完成，而不是等待已接纳工作按业务语义完成。

`abort_all` 自身也不移除任务；需要继续汇合才能观察取消完成。对持有已接纳写入回执、permit 或文件操作的任务，不能将这一操作描述为正常排空。

证据：Tokio 1.53.1 `src/task/join_set.rs` 的 `shutdown`、`abort_all`、`join_next`；[官方 JoinSet::shutdown 文档](https://docs.rs/tokio/1.53.1/tokio/task/struct.JoinSet.html#method.shutdown)。

## 已开始的 spawn_blocking 不能被 abort 终止

官方文档明确说明：阻塞闭包开始执行后，abort 不会停止它；尚未开始的任务可能被阻止执行，但不能依赖该行为作为工作已结束的证明。

因此，取消等待 `spawn_blocking` 的外层 async future，不能证明闭包中的编解码、文件同步、rename 或资源释放已经完成。需要跟踪阻塞工作的生命周期时，完成凭证必须由实际闭包持有，覆盖其真正结束点。

Tokio runtime 正常关闭会等待已经开始的阻塞工作。runtime 的 `shutdown_timeout` 只是停止等待，这些工作仍可继续运行。

证据：[Tokio 1.53.1 spawn_blocking 官方文档](https://docs.rs/tokio/1.53.1/tokio/task/fn.spawn_blocking.html)。

## 异步文件对象 Drop 不代表真实文件立即关闭

Tokio File 官方说明：存在未完成 I/O 时，File 离开作用域不会立即关闭文件。其内部 Busy 状态保存阻塞工作 JoinHandle，工作可以继续持有标准文件 Arc。

`poll_write` 启动后台阻塞写后可以立即返回已接收的字节数。因此，write_all 返回成功不能单独证明后台写已结束；partial snapshot chunk 返回后仍可能存在在途 I/O。

`into_std().await` 显式等待在途操作完成后取得同步文件。结束文件资源时，可先 flush 保存可观察的写入错误，再等待 into_std，显式 drop 标准文件后才发送文件释放完成信号。flush 不是 fsync，不新增数据落盘保证。

本项目的 fs-err 3.3.2 `tokio::File::into_std` 直接等待内部 Tokio File 的 into_std；它没有提供另一套同步 Drop 等待语义。若文件被借给 blocking 工作，资源完成凭证应跟随真正文件，而非留在外层空壳。

证据：[Tokio File 文档](https://docs.rs/tokio/1.53.1/tokio/fs/struct.File.html)、[Tokio File::into_std](https://docs.rs/tokio/1.53.1/tokio/fs/struct.File.html#method.into_std)、[fs-err File::into_std](https://docs.rs/fs-err/3.3.2/fs_err/tokio/struct.File.html#method.into_std)；源码核对 Tokio `src/fs/file.rs` 的 File/State、poll_write、into_std，以及 fs-err `src/tokio/file.rs` 的 into_std。

## 对应用设计的约束

- 正常排空通过汇合真实工作结果完成；异常取消通过独立的取消路径完成。
- 任务监督者明确区分正常短任务结束、持久驱动提前返回、panic 与主动取消。
- 完成通知跟随真正资源或工作对象，不跟随调用方等待 future。
- 纯粹观察资源释放的通知不能证明该工作的成功结果；失败信息需要在真实错误发生点交给其所属的错误处理边界。
- 协作式 async 期限无法抢占不 yield 的同步计算、数据库调用或析构，也不能把阻塞工作的取消描述为硬实时终止。

证据：[Tokio timeout 官方文档](https://docs.rs/tokio/1.53.1/tokio/time/fn.timeout.html)及对应版本 `src/time/timeout.rs` 的取消与非 yield 边界说明。

## JoinSet 空集合等待需要自己的唤醒规则

Tokio 1.53.1 `JoinSet::poll_join_next` 遇空集合返回 Ready(None)。该版本内部 `IdleNotifiedSet::pop_notified` 在长度为零时直接返回，早于消费者 waker 登记；因此不能把空集合结果直接改写成 Pending 后依赖下一次 spawn 自动唤醒。

若应用需要“运行时空集等待新任务”，应明确保留消费者 waker 或通知机制，并让登记方唤醒。等待集合完全结束则保留空集即完成的语义。一个共享 JoinSet 同时只能有一个结果消费者，登记/poll 的短锁不能跨 await。

证据：[JoinSet::poll_join_next](https://docs.rs/tokio/1.53.1/tokio/task/struct.JoinSet.html#method.poll_join_next)；对应发布包 `src/task/join_set.rs::poll_join_next_with_id`、`src/util/idle_notified_set.rs::pop_notified`（169–185）源码。

## watch 传最新状态，不传必须逐条执行的命令

Tokio 1.53.1 的 watch 只保留最后发送值。每个 Receiver 独立记录已读状态；初始值和新 subscribe 时的当前值都视为已读，因此需要先处理当前值，再等待 changed，不能依赖 changed 自动交付初始化状态。

等待变化的循环应使用 borrow_and_update 读取并标记当前值，避免 changed 就绪到 borrow 之间的新发布造成重复处理。读取 guard 应在 await 前释放；若消息用 Arc 持有快照，只克隆 Arc 后进入异步操作。完整 Store 快照可以合并旧状态，但只包含最后一个 Region 的增量会覆盖其他 Region；是否合并由应用合同决定。

changed 在发送端全部关闭且当前值已读时返回错误；最后一份未读值仍可能先被返回。应用应明确正常停止与意外关闭的行为，不能因仍有最后值就永久使用陈旧状态。

证据：[watch 官方文档](https://docs.rs/tokio/1.53.1/tokio/sync/watch/index.html)，重点为 Usage、borrow_and_update versus borrow、Closing；本次以对应版本官方 API 文档核实，没有运行状态通道实验。

## mpsc 背压与 oneshot 取消需要显式桥接

有界 mpsc 满时，发送等待接收方释放容量。Receiver.close 阻止新的普通发送，消费者仍应处理已经接纳的队列；使用 reserve/Permit 时还必须考虑已获 permit 的持有者，不能仅以 close 返回作为所有发送者结束的证据。应用的排队等待需纳入原调用 deadline。

oneshot::Sender::closed 可以观察接收端关闭。把调用转交独立 worker 后，调用方丢弃 reply receiver 不会自动取消 worker 的网络 future；worker 必须同时观察 reply 关闭、操作期限与停止信号，再按协议决定是否丢弃在途流。每个未交付 reply 最终应以结果或通道关闭结束等待。

证据：[mpsc 官方文档](https://docs.rs/tokio/1.53.1/tokio/sync/mpsc/index.html)的 Disconnection/Clean Shutdown、[Receiver::close](https://docs.rs/tokio/1.53.1/tokio/sync/mpsc/struct.Receiver.html#method.close)、[oneshot::Sender::closed](https://docs.rs/tokio/1.53.1/tokio/sync/oneshot/struct.Sender.html#method.closed)。以上是 Tokio 原语行为；网络取消后的响应关联和业务结果确定性由应用协议负责。

## 重新核实条件

升级 Tokio、改变 runtime、用其他任务容器替换 JoinSet、改变阻塞工作承载方式或其完成凭证时，重新核实相应条目。
