# Stage 003 实现计划：Validated Range Command

**日期**：2026-09-07
**状态**：已批准
**规格**：[Validated Range Command规格](../spec/validated-range-command.md)
**ADR**：[ADR-011](../docs/adr/ADR-011-validate-range-at-command-boundary.md)

## 目标

把无状态Range形状校验与正则化前移到Request→Command边界，下层只接收ValidatedRange并使用无错Range接口。

## 顺序

1. 在command层定义owned KeyRange、ValidatedRange、RangeOption和RangeCommand构造器；
2. 迁移RangeRequest转换并扩展合法/非法形状测试；
3. Backend增加point get，Range改接收ValidatedRange；
4. State、Snapshot、Peer迁移并删除InvalidRange错误链；
5. State、Peer、Server测试改用Command构造器；
6. 执行全量门禁和独立代码评审。

## 检查点

- 非法Range在Router前返回InvalidArgument；
- Backend/State/Snapshot不返回RangeError；
- FutureRev仍由同一Snapshot水位判断；
- 除不带尾斜线resource root外不新增底层字节复制；
- command不依赖proto、tonic或mvcc；
- 工作区保持未提交。

## 验证

```bash
cargo test -p server range
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
```
