use std::env;
use std::path::PathBuf;

use anyhow::Context;

fn main() -> anyhow::Result<()> {
    let proto_root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?).join("../../protos");
    let protoc_include = protoc_bin_vendored::include_path()?;
    let protoc = protoc_bin_vendored::protoc_bin_path()?;

    // 使用 crate 自带的 protoc，避免构建环境依赖系统安装的 protoc。
    // Rust 2024 将修改进程环境变量标记为 unsafe；构建脚本是独立进程，
    // 此处不存在并发修改环境变量的风险。
    unsafe {
        env::set_var("PROTOC", &protoc);
    }
    println!("cargo:rerun-if-changed={}", proto_root.display());

    let files = [
        proto_root.join("kubemeta/meta.proto"),
        proto_root.join("kubemeta/error.proto"),
        proto_root.join("kubemeta/kv.proto"),
        proto_root.join("kubemeta/scheduler.proto"),
        proto_root.join("kubemeta/raft.proto"),
    ];
    let includes = [proto_root, protoc_include];

    // tonic 0.14 将 prost 编译集成拆到 tonic-prost-build；它生成的服务代码
    // 仍由 tonic-build 的代码生成组件提供支持。
    //
    // 原生 kubemeta 的 bytes 字段生成 bytes::Bytes，避免请求/结果深拷贝；
    // 兼容 etcd 派生 schema 只服务 Go 出口，不由 Rust 编译。
    tonic_prost_build::configure()
        .bytes(".kubemeta")
        .compile_protos(&files, &includes)
        .context("编译 proto 失败")?;

    Ok(())
}
