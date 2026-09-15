# Task Contract：skeleton-storage

## Status
COMPLETED

## Authority Sources
- 仓库 AGENTS 分工规范。
- ../docs/adr/ADR-017-openraft-skeleton.md
- ../spec/openraft-skeleton.md（必须完整读取，包含冻结类型、签名来源及实现清单）。

## Preconditions
用户已授权仅编译骨架，不接入执行；依赖已存在，本机 registry 有 openraft 0.9.25。共享 TypeConfig、结构名与关联类型以 spec 为准。

## Owns / Allowed
仅编辑 server/src/raft/wal.rs、server/src/raft/snapshot.rs、server/src/raft/state_machine.rs。按 spec 一次实现；可读取本机上游源码。文件夹可创建。

## Does Not Own
其他切片文件、所有文档、Cargo.lock、业务运行路径、测试由主代理或其他切片负责。

## Invariants / Interfaces
消费 spec 冻结的 TypeConfig 与关联类型。产出仅空结构体和真实 trait 签名，显式方法体为 unimplemented!；保持生产装配不变。

## Postconditions
所拥有骨架完整，对应 trait 无漏项，无假成功或新增业务实现。

## Ask First / Stop Conditions
发现源码与冻结签名冲突、需要修改边界外文件或新架构决定，停止并报告。

## Forbidden
禁止提交；禁止修改其他切片文件；禁止运行构建、测试、fmt、lint 或任何验证命令；禁止新增测试、额外依赖、实际 I/O、运行接入。

## Verification
由 Main 统一执行 spec 验证命令并审阅所有权与不接入约束；执行者只交付代码与证据，不验证。

## Required Evidence
修改路径、实现 trait/方法、执行命令、deviation（无则 none）、上游假设冲突（无则 none）。

## Evidence
- 修改限于 Owns 的三个文件；四个存储 trait 共 17 个方法显式 unimplemented!，包含 committed 保存和读取。
- Main 审阅后将具体类型关联项改为完全限定语法；无接口或范围变化。
- 执行者未运行验证命令，未提交；Main 的 check、39 项测试、严格 Clippy、fmt check 均通过。
- deviation：none；上游假设冲突：none。完整记录见 ../verify/openraft-skeleton.md。
