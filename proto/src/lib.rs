//! 原生 kubemeta 的 Rust 类型与 gRPC 服务定义。
#![allow(dead_code)]

pub mod kubemeta {
    include!(concat!(env!("OUT_DIR"), "/kubemeta.rs"));
}
