//! etcd v3.6.5 API 与原生 kubemeta.v1 的 Rust 类型与 gRPC 服务定义。
//!
//! 代码由构建脚本生成，生成文件位于 Cargo 的 `OUT_DIR`，不会写入仓库：
//! etcd 类型来自 `proto/protos/etcd/` 下 vendor 的 etcd v3.6.5 proto；
//! 原生类型来自 `proto/protos/kubemetapb/`。

#![allow(dead_code)]

pub mod mvccpb {
    include!(concat!(env!("OUT_DIR"), "/mvccpb.rs"));
}

pub mod etcdserverpb {
    include!(concat!(env!("OUT_DIR"), "/etcdserverpb.rs"));
}

mod authpb {
    include!(concat!(env!("OUT_DIR"), "/authpb.rs"));
}

mod versionpb {
    include!(concat!(env!("OUT_DIR"), "/versionpb.rs"));
}

/// 原生 kubemeta.v1 类型与服务 stub；本轮只生成，不注册任何服务。
pub mod kubemetapb {
    include!(concat!(env!("OUT_DIR"), "/kubemeta.v1.rs"));
}
