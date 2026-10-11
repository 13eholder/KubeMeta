//! 原生 kubemeta.v1 的 Rust 类型与 gRPC 服务定义。
//!
//! 代码由构建脚本生成，生成文件位于 Cargo 的 `OUT_DIR`，不会写入仓库：
//! 原生类型来自 `proto/protos/kubemetapb/` 的四份唯一 schema；
//! etcd 派生 schema 只服务 Go 兼容出口，不进入 Rust 生成/导出。

#![allow(dead_code)]

/// 原生 kubemeta.v1 类型与服务 stub；运行时服务注册在 server crate。
pub mod kubemetapb {
    include!(concat!(env!("OUT_DIR"), "/kubemeta.v1.rs"));
}
