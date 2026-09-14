# Task Contract：配置路径迁移与行为化测试

## Status

COMPLETED

## Task

- ID：config-path-behavior
- Result：固定配置路径迁移为进程工作目录下 `server/config/config.toml`；仓库配置示例迁入该路径；config 测试改为断言可观测行为，并新增真实监听正向用例。

## Authority Sources

- 用户指令（2026-09-14）：config.toml 应存放到 server/config/config.toml；config 相关测试专注于有意义的可观测行为，而不是几秒退出。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/adr-interface-integration.md` 三次修订、静态配置契约、验收与命令。
- ADR-015：除路径外的既有决策（固定文件入口、无 CLI/环境变量/默认值/热加载、deny_unknown_fields、bind 前失败）保持不变。

## Preconditions

- 当前 `server/src/bin/server.rs` 以 `const CONFIG_FILE: &str = "config.toml"` 读取进程工作目录相对路径；配置错误信息包含该路径字符串。
- 根 `config.toml` 未被 git 跟踪，直接移动即可。
- 测试基础设施：std::process 子进程、独立临时目录、Drop 清理；不新增依赖（TCP 连接用 `std::net::TcpStream`）。

## Postconditions

- 二进制仅从进程工作目录下 `server/config/config.toml` 读取配置；错误诊断文本仍区分「read config」与「parse config」类别。
- 仓库内示例配置位于 `server/config/config.toml`，内容不变；根 config.toml 不存在。
- tests/config.rs 全部用例以可观测行为为通过条件；新增正向用例证明真实监听。

## Owns

- `server/src/bin/server.rs`、`config.toml` → `server/config/config.toml`、`server/tests/config.rs`。

## Does Not Own

- server 库代码（ServerConfig/Server 公开形状不变）；proto；node 改名；其他测试文件；Cargo.toml/Cargo.lock（无新依赖）。

## Invariants

- ADR-015：固定文件入口、无命令行/环境变量覆盖、无默认值、未知字段拒绝、配置错误在 bind 前非零退出。
- AGENTS.md 测试规范：`test_<场景>_<行为>` 命名；测试可观测行为而非内部实现或耗时。

## Interfaces

- Consumes：进程工作目录下 `server/config/config.toml`；子进程 stderr 的 `listening on <addr>` 行。
- Produces：不变的二进制启动契约（除路径外）。

## Allowed

- `server/src/bin/server.rs`：CONFIG_FILE 常量改为 `"server/config/config.toml"` 及相关注释同步。
- 迁移根 `config.toml` 到 `server/config/config.toml`（创建目录，内容不变，删除根文件）。
- 重写 `server/tests/config.rs`：
  - 临时目录内配置路径同步为 `server/config/config.toml`（写入前创建父目录）；「不可读」场景以同名目录占位。
  - 拒绝场景保留：缺失/不可读/格式错误/非法地址/端口越界/未知字段/重复字段/缺 listen_address/旧 CLI 参数。行为词统一为 `rejected`，断言非零退出码、stderr 诊断类别、无 `listening on` 输出；有界等待仅作挂起保护，删除以退出耗时为主题的注释与断言框架。
  - 新增正向用例 `test_config_listen_address_served`：有效配置 `127.0.0.1:0` → 有界读取 stderr 的 `listening on <addr>` 行 → 解析地址，断言 loopback 且端口非零 → `TcpStream::connect` 成功建立连接。读取可以用读取线程加 channel 带超时实现；用例结束后由既有 Drop 杀死回收子进程。

## Ask First

- 认为需要信号发送（libc/外部命令）或新增 dev-dependency；认为路径应相对可执行文件而非工作目录。

## Forbidden

- 运行构建、测试、lint、格式化命令。
- 修改 server 库代码、proto、node 改名相关文件、Cargo.toml/Cargo.lock。
- 引入新依赖；以 sleep 固定时长作为同步手段；把有界等待上限作为行为断言。

## Verification

- Main 统一执行：fmt --check、build --all-targets、test --workspace、clippy -D warnings 全部通过。
- Main 从仓库根启动真实二进制 smoke：读取 server/config/config.toml、监听地址可 TCP 连接、SIGINT 正常退出。

## Required Evidence

- 修改文件列表：`server/src/bin/server.rs`、`config.toml` → `server/config/config.toml`、`server/tests/config.rs`。
- 测试清单：9 个 `*_rejected` 场景断言非零退出码、诊断类别、无 listening 输出；`test_config_listen_address_served` 断言 listening 行可解析、loopback、非零端口、TcpStream 连接成功。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt --check、build --all-targets、test --workspace（50 项通过）、clippy -D warnings 全部通过；真实二进制 smoke 监听 127.0.0.1:2379、TCP 成功、SIGINT 退出 0。

## Stop Conditions

- 二进制配置加载现状与 Preconditions 不符；满足要求需要修改库代码或新增依赖。
