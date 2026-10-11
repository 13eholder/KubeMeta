use std::env;
use std::path::PathBuf;

use anyhow::Context;

fn main() -> anyhow::Result<()> {
    let proto_root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?).join("protos");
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
        proto_root.join("etcd/api/mvccpb/kv.proto"),
        proto_root.join("etcd/api/authpb/auth.proto"),
        proto_root.join("etcd/api/versionpb/version.proto"),
        proto_root.join("etcd/api/etcdserverpb/rpc.proto"),
        proto_root.join("kubemetapb/meta.proto"),
        proto_root.join("kubemetapb/error.proto"),
        proto_root.join("kubemetapb/kv.proto"),
        proto_root.join("kubemetapb/scheduler.proto"),
    ];
    let includes = [proto_root, protoc_include];

    // tonic 0.14 将 prost 编译集成拆到 tonic-prost-build；它生成的服务代码
    // 仍由 tonic-build 的代码生成组件提供支持。自定义 gogoproto/openapiv2
    // option 仅用于兼容 etcd proto，prost 会忽略这些 option 的语义。
    //
    // 原生 kubemeta.v1 的 bytes 字段生成 bytes::Bytes，避免请求/结果深拷贝；
    // 只匹配原生包，etcd 兼容类型保持 prost 默认的 Vec<u8>，现有导出签名不变。
    tonic_prost_build::configure()
        .bytes(".kubemeta.v1")
        .compile_protos(&files, &includes)
        .context("编译 proto 失败")?;

    // version.proto 只声明 etcd 的元数据扩展，没有 message/enum 定义，
    // prost 因而不会生成对应文件；写入空模块以保持公开模块布局稳定。
    let out_dir = PathBuf::from(env::var("OUT_DIR").context("读取 OUT_DIR 失败")?);
    std::fs::write(out_dir.join("versionpb.rs"), "").context("写入 versionpb.rs 失败")?;
    Ok(())
}
