//! etcd v3.6.5 API 的 Rust 类型与 gRPC 服务定义。
//!
//! 代码由构建脚本根据 `proto/protos/etcd/` 下 vendor 的 etcd v3.6.5
//! proto 文件生成，生成文件位于 Cargo 的 `OUT_DIR`，不会写入仓库。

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

