# tonic 0.14.6：服务关闭、连接资源与原端口重绑

**最后核实**：2026-10-30

## 适用版本与核实方法

适用于本项目固定依赖tonic 0.14.6、Tokio 1.53.1，Linux IPv4 TCP及tonic transport server。主模型与实现agent只读对应发布包源码，主模型核对tonic的transport/server/mod.rs及Tokio的net/tcp/socket.rs；运行观察与源码推断分开记录。

## serve future与连接资源

源码事实：tonic的serve_internal在接收连接后调用serve_connection；后者通过tokio::spawn独立驱动Hyper连接。serve_with_incoming_shutdown的关闭信号使接受循环退出，随后广播watch并等待所有connection watcher释放。连接任务在Hyper连接future结束、内部连接作用域释放后才drop watcher。

因此，驱动关闭并等待serve future返回，可以取得该路径下接受连接资源已经释放的完成凭证；简单drop外层serve future不是等待这些连接终结。不能把watcher释放凭证表述为外部取得并join了每个内部JoinHandle。

源码事实：连接收到watch信号后调用Hyper graceful_shutdown，再继续等待连接future。仅提出graceful请求不能证明阻塞I/O或未完成流已终结。需要有界资源退出的调用方应纳管真实IO关闭和服务future完成；项目已有受监督IO可通过取消结束读写/半握手，随后仍须驱动tonic完成，不能用abort或丢future代替证明。

证据：tonic 0.14.6发布包transport/server/mod.rs的serve_internal（827～877）和serve_connection（925～966）；[对应官方发布源码](https://docs.rs/tonic/0.14.6/src/tonic/transport/server/mod.rs.html)。

关闭信号参数 `F` 的库约束仅为 `Future<Output = ()>`，没有 `'static` 约束。入口可以让信号适配 future 借用监听结果，等待 serve future 返回后再读取结果，无需额外共享状态；引用不会替代服务完成等待。证据为同一发布源码的 `Router::serve_with_incoming_shutdown`（1094～1114）。

## socket复用与连接关闭是两件事

Tokio的TcpSocket::set_reuseaddr调用底层SO_REUSEADDR，官方示例在bind前配置该能力以支持Berkeley类socket快速重绑。行为与平台相关；Windows示例明确警告活socket复用与劫持风险，不能将Linux结论直接推广到Windows。

SO_REUSEADDR不关闭旧连接，也不是数据库/Node/连接资源释放凭证；真实活监听占用拒绝、正常关闭后原端口立即复用和资源终结须分别验证。不使用SO_REUSEPORT代替独占监听，也不以sleep、随机改端口或重绑重试掩盖生命周期问题。

证据：Tokio 1.53.1发布包net/tcp/socket.rs的说明示例（60～68）及set_reuseaddr（203～230）；[官方TcpSocket文档](https://docs.rs/tokio/1.53.1/tokio/net/struct.TcpSocket.html#method.set_reuseaddr)。

## 已观察事实与推断边界

真实三Store正常关闭场景中，保留已完成Range的旧KvClient，Server::run返回后立即同目录/原端口恢复，client bind出现AddrInUse。该观察本身只证明原地址不能立即重绑，不能单凭错误码断言是活连接、TIME_WAIT或数据库句柄泄漏。

关闭修复须结合serve/连接作用域与socket配置解释根因，并以保持旧客户端的真实恢复及活端口占用用例验证；正常关闭/重开不构成掉电或任意kill点验证。依赖版本、transport executor、IO包装或操作系统改变时，重新核实相应结论。

2026-10-23运行补核：复用既有IO取消并等待tonic serving任务、配置Linux socket复用后，保持旧KvClient的真实N3同目录/原地址恢复通过；真实Scheduler停止后的typed错误/source与原地址立即重绑、活client/peer监听占用拒绝也通过。该结果证明这些正常/已执行错误路径的资源与重绑行为，不能推广为跨平台socket语义或任意错误/掉电保证。
