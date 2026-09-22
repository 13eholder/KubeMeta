# ADR-033：构造与被管理资源添加分离

## 状态

已接受，修订 r1。依据：2026-09-22 用户明确要求“资源构造和被管理资源的添加，应该拆分”，并要求同步修订文档。接受的是本原则；ADR-032 中其他待审阅提议不因此自动获批。

## 日期

2026-09-22。

## 上下文

r2 虽然保留 Router::new 后 register 的形状，却让 NodeStorage::new/with_regions 创建并登记完整组集合，StoreMeta 也直接接收完整 map。它们把管理对象构造与资源添加混在一起，不符合用户裁定。r2 的 reviewer 结论只代表当时基线，不能作为 r3 的审查证据。

## 决定

1. 管理对象构造时，被管理集合为空；通过模块公开管理 API 添加资源。公开指模块根出口，可为 pub(crate)，不要求成为外部 RPC。
2. StoreMeta 先构造节点身份，再逐项添加 Region 描述；完成描述后移入 GlobalCtx，共享后仍不可变。添加 API 是唯一的描述修改入口。
3. NodeStorage 构造不创建默认 Raft/Peer、不登记 Region；Peer 创建和登记是不同操作。Router 构造不注入 Peer，构造后通过 register 添加。
4. Peer 的 Raft、ViewReader、GlobalCtx 等必要组成可在构造时注入；SharedStorage 的 DB 句柄也是基础依赖。这些不是管理对象的子资源集合，不机械拆成可处于无效状态的 setter。
5. 固定单组策略属于显式启动编排，不属于构造函数。编排调用已拆分的公开 API，不能通过更名后的批量构造器绕过分离。
6. 创建成功但尚未登记的资源由创建调用方负责；登记失败必须保留可收尾的句柄。添加操作不隐式创建资源，也不销毁已经登记的旧实例。

## 考虑的替代方案

- 构造函数接收完整 Region/Peer 列表：绑定管理对象与部署集合，拒绝。
- 所有依赖都改为后置 setter：制造无效对象中间态，不属于本原则，拒绝。
- 将公开管理 API 解释为动态建组服务：超出当前启动期范围，拒绝。

## 后果

替代 ADR-032 r2 的批量构造提议及 Spec 中对应接口；具体 r3 API 见 [ADR-032](ADR-032-bootstrap-routing-and-shutdown.md) 和 [Spec](../../spec/multiple-raft-skeleton.md)。不变更唯一 StoreMeta、每 Store 每 Region 唯一副本、单组生产部署和 fresh-start 的前提。
