# Task Contract 批次 B 审查记录（TASK-004～TASK-006）

**日期**：2026-10-21  
**范围**：`task-contract/TASK-004.md`、`TASK-005.md`、`TASK-006.md` 的 READY 门禁。  
**审查方式**：另一个独立 reviewer 只读审查；主 agent 两轮修订后由同一 reviewer 复审。  
**最终结论**：AGREE（confidence 0.97）；三份 Contract 均已置 READY。

## 首轮发现与处置

| Contract | 发现 | 处置 |
|---|---|---|
| TASK-004 | 删除 `bootstrap/region.rs` 后漏删 `bootstrap.rs::mod region`；受影响测试文件不足；运行期健康检查无 Peer 窄接口；close 线性化不完整 | 补 `bootstrap.rs` 最小授权与 context/raft/server 测试迁移；新增 `Peer::core_stop_reason` 转发；固定共享接纳门禁和已离队未 admission、Waiting→Admitting、RevisionReject 重入验证 |
| TASK-005/TASK-004 | `Router::clear` 早于 peer listener 停止，破坏已停止组仍返回真实 RemoteError 的路径 | `NodeStorage::stop` 保留登记；listener 停止并退出后经幂等 `finish_stop()` 清空 |
| TASK-005/TASK-006 | `BindError` 被写成可匹配公共枚举，违背不透明出口 | 改为公开不透明 struct + 私有来源枚举；集成测试只断言 Display/source/io kind，内部类别仅同模块树单测 |
| TASK-006 | 依赖 NodeStorage 内部能力的多节点/Peer 测试没有合法迁移路径 | 区分服务级 bind/run fixture 与内部 Node fixture；补 `unit/peer.rs` 写权限和真实 NodeStorage 装配 |

## 第二轮剩余缺口与处置

- 测试可获得 Router 内同一已登记 RaftGroup 的路径缺失：新增仅 `cfg(test)` 的 `NodeStorage::registered_raft_group_for_test(region_id)` → `Peer::raft_group_for_test()` → `RaftGroup::raft_for_test()` 访问链；不恢复生产 getter、不建第二表。
- TASK-005 切换后内部 Node fixture 编译责任滞后：TASK-005 C6 提前授权 `unit/peer.rs` 最小迁移，TASK-006 仅做最终整理。

## 复审确认

- Router stage/register 单表、NodeStorage start/stop/finish_stop、PeerStartMode 参数化、身份门禁和 close 语义闭合。
- bootstrap 只构造资源与启动计划；Server bind/run 是唯一公共生命周期；统一收尾顺序为 Node.stop → listener exit → finish_stop。
- 测试迁移保留真实写读、取消、复制、快照、恢复和类型化错误断言；V01–V05 覆盖 Spec AC01–AC10。

## 边界

READY 只表示契约可下发实施，不表示代码实现、测试或验收完成。本轮未修改生产代码，未运行构建/测试/注入/冒烟。
