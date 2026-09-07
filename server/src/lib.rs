// 原型阶段保留尚未接入的接口与实现，统一放宽未使用代码相关警告。
#![allow(dead_code, unused_imports, unused_variables)]

mod command;
mod mvcc;
mod peer;
mod router;
mod server;
mod service;

pub use server::{Server, ServerConfig, ServerError};
