# 任务与验收条件

## TASK-001：建立 Stage、ADR 与规范

- [x] AC-01：Stage 021、ADR-067、Spec、Plan/Todo 落盘并登记 INDEX。
- [x] AC-02：ADR 先于实现，明确 `KeyRange` 不在本轮范围。

依赖：无。验证：文档链接与 INDEX 检查。范围：当前 Stage 文档。

## TASK-002：迁移 Peer、Store 与 RegionContext

- [x] AC-01：生产代码删除 `PeerIdentity`、`StoreRecord`、`CommandMeta`，统一使用 `command::meta`。
- [x] AC-02：codec、bootstrap、scheduler、node、peer 与测试只改类型/字段路径，行为与错误分类不变。
- [x] AC-03：`Peer` 与 `peer::Peer` 的冲突仅在导入处局部别名，无第二个领域名字。

依赖：TASK-001。验证：`cargo check -p server --tests`、相关单元测试。范围：command、codec、bootstrap、scheduler、node、peer、tests。

## TASK-003：迁移 RegionRoute、Region、Interval 与 StoreState

- [x] AC-01：扁平 `RegionRoute` 删除；消费方使用嵌套 `route.region.*`，无转发方法。
- [x] AC-02：`decode_route` 字段校验顺序与拒绝条件不变；`StoreState` 仍只接受 `Up`。
- [x] AC-03：`bootstrap` 拓扑创建/采纳/校验与 `Peer`/`Store` 字段访问全部迁移；启动测试通过。

依赖：TASK-002。验证：`cargo test -p server`。范围：command/codec、bootstrap、scheduler、peer、tests。

## TASK-004：拆分 bootstrap 拓扑层

- [x] AC-01：`bootstrap.rs` 只保留入口、编排、错误、常量与阻塞/取消辅助。
- [x] AC-02：拓扑发现、等待、采纳、路由映射与严格校验位于 `bootstrap/topology.rs`，依赖方向符合模块边界。
- [x] AC-03：函数体、调用顺序、期限、取消优先级与错误分类不变；测试仅更新导入路径。

依赖：TASK-003。验证：`cargo test -p server`、启动/恢复集成测试。范围：bootstrap 及其测试。

## TASK-006：迁移 KeyRange/KeyInterval

- [x] AC-01：删除 `kv::KeyRange` 与旧 re-export；生产/测试统一使用 `meta::KeyRange::{PointKey, Interval(KeyInterval)}`。
- [x] AC-02：正规化、资源边界、mvcc 扫描、`native_interval` 与错误判定行为不变。
- [x] AC-03：新增 bincode 兼容回归测试，点读/有界/无界三类新旧字节一致且双向可解码；`#[allow(dead_code)]` 删除。

依赖：TASK-003。验证：`cargo test -p server`。范围：command/kv、codec、context、peer、mvcc、tests。

## TASK-005：验证、文档与封版

- [x] AC-01：重复类型与模块级 `allow(dead_code)` 收窄；`KeyRange` 技术债登记。
- [x] AC-02：格式、Clippy、Server/Scheduler/Go 测试取得本轮真实结果。
- [x] AC-03：架构/约定文档同步；链接与 INDEX 检查通过；Stage 差异、验证与学习摘要填实。

依赖：TASK-002～004。验证：命令输出、文档检查与 Stage 记录。范围：Stage 文档、技术债台账、受影响活文档。
