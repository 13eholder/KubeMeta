# ADR-047：工程师文档目录与来源记录合并

## 状态

已接受。2026-10-12 用户裁定建立 docs/ 人类工程师文档并清理两份 SOURCES.md。

## 上下文

仓库缺少面向人类工程师的说明文档：client 桥接设计散落在 module-boundaries 活文档与代码注释中，proto 生成方式只在 SOURCES.md 的工具/映射表里。两份 SOURCES.md 混装三类内容：工具冻结与映射（可并入生成说明）、许可溯源（必须保留）、任务级验证记录与 Stage 叙述（按文档防腐约定应清除）。用户要求：docs/ 只起说明作用，不记录决策、历史、偏差；适当用表格与浅色 SVG；风格参考优秀开源项目。

## 决定与验收边界

- 新建 `docs/client.md`（三层桥接模型、compat 六函数职责、错误桥接 Effect/Retry 与公开映射双表、依赖边界、调用面状态、使用示例）与 `docs/proto.md`（三类源、etcd 消息保留清单与 ABI 保持点、Rust/Go 双生成线、源到产物映射、维护规则）。
- 浅色 SVG 两张置于 `docs/assets/`：客户端桥接数据流、proto 双语言生成管线。
- 删除 `client/go/SOURCES.md` 与 `proto/protos/etcd/SOURCES.md`；许可溯源（etcd v3.6.5 提交、Apache-2.0 与 LICENSE.etcd 位置、gogo BSD-3 及提交、工具许可）并入 docs/proto.md「来源与许可」节；任务级验证记录与 Stage 叙述随文件删除丢弃。
- 引用方同步：module-boundaries.md、generate.sh 注释、docs/client.md 目录树改指 docs/proto.md。
- 验收：文档不含 Stage/ADR/任务编号与日期时点；示例与代码事实一致（不虚构公开 API）；SVG 良构且无文字溢出；全库（封版 Stage 记录除外）无 SOURCES 活引用。

## 替代方案

保留 SOURCES.md 仅删验证记录：两处维护生成说明与许可，与 docs/ 说明文档重复，不采用。溯源表留在各生成物目录：人类读者仍无整体生成说明，不采用。

## 后果

许可溯源的唯一正本为 docs/proto.md「来源与许可」节，工具版本冻结变更时同步该节；docs/ 与 `.agents/docs/`（面向 agent 的规则）分工固定。

## 实现与验证

2026-10-12 完成：两份文档与两张 SVG 落盘；两份 SOURCES.md 删除，溯源并入 docs/proto.md；三处引用同步。验证：两 SVG XML 良构且视觉检查通过（桥接图两处溢出/交叠修复后复检）；docs 内部链接与跨目录相对链接全部解析；`bash -n generate.sh` 通过；全库 SOURCES 活引用为零。结果见 [Stage 010](../../STAGE.md)。
