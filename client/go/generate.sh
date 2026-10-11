#!/usr/bin/env bash
# KubeMeta Go binding 生成入口（在 client/go，即 module 根执行）。
#
# 固定规则：
#   - 原生：proto/protos/kubemetapb/{meta,error,kv,scheduler}.proto（唯一 native 源）
#     -> api/kubemetapb/*.pb.go、api/kubemetapb/*_grpc.pb.go（生成 stub，不注册服务）
#   - 兼容：proto/protos/etcdcompat/*.proto（只枚举实际已存在的源；当前可能为空）
#     -> 各源 go_package 映射出的 client 内路径，即 api/v3/mvccpb、api/v3/etcdserverpb
#
# 固定工具（版本见 go.mod 的 tool 指令与本目录 SOURCES.md；缺失即失败，不做版本兜底）：
#   protoc             冻结 protoc-bin-vendored 3.2.0 / libprotoc 31.1；$PROTOC 覆盖必须同版本，缺失即失败、不回退 PATH
#   protoc-gen-go      v1.36.8  （原生 message）
#   protoc-gen-go-grpc v1.5.1  （原生 stub）
#   protoc-gen-gofast  v1.3.2  （兼容 message，保 etcd Go ABI 与 gogo options）
#
# 生成物不手改；本脚本可重复执行，重复运行不改变正常生成内容。

set -euo pipefail

module_path="github.com/13eholder/KubeMeta/client"
module_root="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$module_root"

repo_root="$(cd "$module_root/../.." && pwd)"
source_root="$repo_root/proto/protos"

native_rel="kubemetapb"
compat_rel="etcdcompat"
native_sources=(
  "$native_rel/meta.proto"
  "$native_rel/error.proto"
  "$native_rel/kv.proto"
  "$native_rel/scheduler.proto"
)
native_services=(kv scheduler)

die() {
  printf 'generate.sh: %s\n' "$*" >&2
  exit 1
}

# --- protoc：版本冻结为 SOURCES.md 记录的 protoc-bin-vendored 3.2.0 / libprotoc 31.1 ---
#
# 解析规则（工具版本是冻结基线的一部分，绝不回退系统 PATH）：
#   - 设置 $PROTOC 时：显式覆盖，其 --version 必须等于冻结版本，否则立即失败；
#   - 未设置时：只用 workspace 已 vendored 的固定路径；缺失即失败并给出获取指引。
command -v go >/dev/null 2>&1 || die "未找到 go：需要 Go >= 1.25（module 的 go 指令）"
[ -d "$source_root" ] || die "proto 源目录不存在：$source_root"

protoc_frozen_version="libprotoc 31.1"
vendored_crate_dir="$HOME/.cargo/registry/src/*/protoc-bin-vendored-linux-x86_64-3.2.0"

if [ -n "${PROTOC:-}" ]; then
  protoc_bin="$PROTOC"
  [ -x "$protoc_bin" ] || die "PROTOC 不可执行：$protoc_bin（冻结基线：$protoc_frozen_version）"
else
  protoc_bin=""
  for candidate in "$HOME"/.cargo/registry/src/*/protoc-bin-vendored-linux-x86_64-3.2.0/bin/protoc; do
    if [ -x "$candidate" ]; then
      protoc_bin="$candidate"
      break
    fi
  done
  [ -n "$protoc_bin" ] || die "未找到 vendored protoc（冻结基线：$protoc_frozen_version）：期望 $vendored_crate_dir/bin/protoc；获取指引：从 crates.io 取回 crate protoc-bin-vendored-linux-x86_64-3.2.0 的源码恢复该路径，或显式设置 PROTOC 指向同版本编译器（未设置 PROTOC 时不回退系统 PATH）"
fi

protoc_version="$("$protoc_bin" --version)" || die "无法执行 protoc：$protoc_bin"
[ "$protoc_version" = "$protoc_frozen_version" ] || die "protoc 版本不符冻结基线：期望 '$protoc_frozen_version'（protoc-bin-vendored 3.2.0），实际 '$protoc_version'（$protoc_bin）；请改用冻结版本，或删除 PROTOC 让脚本使用 vendored 路径"

# well-known types：gogoproto/gogo.proto 依赖 google/protobuf/descriptor.proto。
# 优先显式 PROTOC_INCLUDE，其次 protoc 同级 include，最后取冻结 crate 的 include
# （PROTOC 只覆盖编译器时，数据文件仍固定在冻结基线内）。
protoc_includes=(-I "$source_root")
protoc_include="${PROTOC_INCLUDE:-$(dirname "$protoc_bin")/../include}"
if [ ! -d "$protoc_include" ]; then
  for candidate in "$HOME"/.cargo/registry/src/*/protoc-bin-vendored-linux-x86_64-3.2.0/include; do
    if [ -d "$candidate" ]; then
      protoc_include="$candidate"
      break
    fi
  done
fi
[ -d "$protoc_include" ] || die "未找到 protoc include 目录（google/protobuf/*.proto）：请设置 PROTOC_INCLUDE=/path/to/protoc/include"
protoc_includes+=(-I "$protoc_include")

# --- 插件：版本由 go.mod tool 指令固定，go tool -n 给出已构建产物路径 ---
tool_dir="$(mktemp -d)"
native_stage="$(mktemp -d)"
compat_stage="$(mktemp -d)"
cleanup() { rm -rf "$tool_dir" "$native_stage" "$compat_stage"; }
trap cleanup EXIT

for plugin in protoc-gen-go protoc-gen-go-grpc protoc-gen-gofast; do
  plugin_path="$(go tool -n "$plugin")" || die "无法取得固定版本插件 $plugin（检查 go.mod 的 tool 指令与网络）"
  ln -sf "$plugin_path" "$tool_dir/$plugin"
done
PATH="$tool_dir:$PATH"

printf 'protoc: %s (%s)\n' "$protoc_bin" "$protoc_version"
go list -m -f '  {{.Path}} {{.Version}}' \
  google.golang.org/protobuf \
  google.golang.org/grpc/cmd/protoc-gen-go-grpc \
  github.com/gogo/protobuf

# --- 原生四源：modern 插件；module= 把 go_package 映射到本 module 内的相对路径 ---
"$protoc_bin" "${protoc_includes[@]}" \
  --go_out="$native_stage" "--go_opt=module=$module_path" \
  --go-grpc_out="$native_stage" "--go-grpc_opt=module=$module_path" \
  "${native_sources[@]}"

for source in "${native_sources[@]}"; do
  message_file="$native_stage/api/$native_rel/$(basename "${source%.proto}").pb.go"
  [ -f "$message_file" ] || die "native message 未生成：${message_file#"$native_stage/"}"
done
for service in "${native_services[@]}"; do
  stub_file="$native_stage/api/$native_rel/${service}_grpc.pb.go"
  [ -f "$stub_file" ] || die "native stub 未生成：${stub_file#"$native_stage/"}"
done

# --- 兼容源：只枚举实际已存在的 etcdcompat/*.proto，004/005 新增源无需改本脚本 ---
compat_sources=()
if [ -d "$source_root/$compat_rel" ]; then
  nested="$(find "$source_root/$compat_rel" -mindepth 2 -name '*.proto' -print -quit)"
  [ -z "$nested" ] || die "兼容源出现嵌套路径，本脚本只枚举 $compat_rel/ 直下文件：${nested#"$source_root/"}"
  while IFS= read -r source; do
    compat_sources+=("$source")
  done < <(cd "$source_root" && find "$compat_rel" -maxdepth 1 -name '*.proto' | LC_ALL=C sort)
fi

# gofast 单次只接受同一 Go package，故逐文件生成；输出路径由各源 go_package 决定（paths=import）。
if [ "${#compat_sources[@]}" -gt 0 ]; then
  for source in "${compat_sources[@]}"; do
    "$protoc_bin" "${protoc_includes[@]}" \
      --gofast_out="paths=import:$compat_stage" \
      "$source"
  done

  [ -d "$compat_stage/$module_path" ] || die "兼容源未产生输出：${compat_sources[*]}"
  # go_package 必须落在本 module 内；否则生成物会落到模块外，立即失败而不是静默丢弃。
  stray="$(cd "$compat_stage" && find . -type f -not -path "./$module_path/*" | LC_ALL=C sort)"
  [ -z "$stray" ] || die "兼容源 go_package 未映射到 $module_path：$(printf '%s ' $stray)"
fi

# --- 同步：先删上次生成物（避免源移除后残留），再整树复制；生成失败时不会删改现有输出 ---
mkdir -p api
find api -type f -name '*.pb.go' -delete
cp -R "$native_stage/." .
if [ "${#compat_sources[@]}" -gt 0 ]; then
  cp -R "$compat_stage/$module_path/." .
fi

printf 'generated:\n'
find api -type f -name '*.pb.go' | LC_ALL=C sort | sed 's/^/  /'
if [ "${#compat_sources[@]}" -eq 0 ]; then
  printf 'note: %s/ 当前无 .proto，兼容输出待 004/005 落库后自动纳入\n' "$compat_rel"
fi
