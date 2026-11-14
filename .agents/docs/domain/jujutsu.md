# Jujutsu：面向 agent 的版本管理范式

**最后核实**：2026-11-14

## 适用范围与证据

- 适用版本：本次实测 Jujutsu（JJ）0.45.1，采用 Git 后端；项目当前为 Git 共置工作区（colocated），根目录同时有 `.jj/` 与 `.git/`。这是核实时的环境事实，升级或改变共置配置后重新核实。
- 核实方法：读取 Jujutsu 官方文档，对照本机 `jj <命令> --help`，在独立临时仓库执行关键工作流；远端发布仅验证本地 Git 远端。
- 下文区分**文档事实**、**实测观察**与**使用建议**。命令选项以已安装版本的帮助为准；官方在线 CLI 参考也明确要求优先查看本机帮助。[S8]
- 示例中的 `$CHANGE`、`$SOURCE`、`$TARGET`、`$FIRST`、`$BACKUP`、`$OP` 等变量须先根据实际提交图赋值；备份书签名须唯一，期望单个修订的目标须解析为一个修订。自动执行时使用全局选项 `--no-pager --color never`，避免翻页器和颜色干扰输出。

## 1. 先理解 change，再操作 commit

**文档事实**：[S1][S2][S3]

- `@` 是当前工作副本对应的提交，`@-` 是其父提交集合；合并提交可能有多个父提交，不能总把 `@-` 当作唯一目标。
- 多数 JJ 命令会先将工作区改动自动快照到 `@`。快照后 commit ID 改变，change ID 通常保持不变；新增文件默认自动跟踪，忽略规则与 `snapshot.auto-track` 配置会改变这一行为。JJ 没有 Git 式暂存区。
- `jj describe` 设置描述，后续编辑仍会改写同一个 change。`jj new` 创建新的工作副本提交；已有改动已在父提交中，但父提交仍可能可改写。
- 本地历史整理优先使用 change ID；精确版本对比和恢复记录 commit ID。change ID 发生分歧时可对应多个版本，先查看提交图并消歧。
- 书签是命名指针，不存在“当前检出的书签”。改写提交会带动指向它的书签，但 `jj new master` 创建的新提交不会自动将 `master` 推进到新提交。

**使用建议**：把“自动快照”“整理成可交付改动”“移动发布书签”“推送远端”视为四件事。任务要求修改文件，不自动包含整理历史或发布授权。

## 2. 日常工作：先识别已有改动，再形成提交边界

接受编辑任务后，先读取实际工作区与提交图：

```sh
jj status
jj --ignore-working-copy log -r 'ancestors(@, 10) | bookmarks()'
jj --ignore-working-copy bookmark list --all-remotes
jj --ignore-working-copy diff --summary
```

**文档事实**：普通 `jj status` 也可能生成自动快照。`--ignore-working-copy` 跳过工作区快照和工作区更新，查询的是已经记录的版本，可能落后于磁盘文件；它不会把写操作变成只读操作。[S1][S8]

**使用建议**：只调查已记录状态时用 `--ignore-working-copy`；需要把最新文件纳入评估或执行历史操作时先有意识地运行 `jj status`。已有用户改动保留原样，不用 `jj restore`、`jj abandon` 或 Git reset 清空工作区来制造“干净状态”。

当 `@` 为空且用户要求形成独立提交时，采用一个 change 完成一个可验收任务：

```sh
jj describe -m 'fix: 修正请求处理边界'
# 编辑文件并执行任务要求的验证
jj diff --git
jj new
```

此后 `@` 是新的空工作副本，刚完成的任务在 `@-`。提交描述遵循[提交信息规范](../conventions/commits.md)。若 `@` 已混有其他改动，先按下一节拆分，不给整个 `@` 直接贴上本次任务的描述。

## 3. 部分提交：用 fileset 拆分，不用 Git add

**文档事实**：`jj split` 将选中的差异放入独立提交，默认形成父子关系；未选中的差异保留在后一个提交。`root:` 从工作区根目录匹配路径及其子目录，`root-file:` 匹配确切文件，避免命令运行目录改变路径含义。[S4][S5][S8]

**使用建议**：默认枚举本次任务有权处理的文件。只有用户明确要求“除指定目录外全部提交”时，才使用补集。例如排除设计与领域知识目录：

```sh
jj split -r @ -m 'refactor: 整理已验收改动' \
  'all() ~ root:.agents/docs/design ~ root:.agents/docs/domain'
jj --ignore-working-copy diff -r @- --summary
jj --ignore-working-copy diff -r @ --summary
```

**实测观察**：在 `@` 上执行该非交互式拆分后，选中改动位于 `@-`，排除文件仍在 `@`；工作区仍包含两部分文件，排除的是提交归属，不是删除文件。

需要将修正移入已有 change 时，使用显式来源、目标及文件范围：

```sh
jj squash --from "$SOURCE" --into "$TARGET" \
  --use-destination-message 'root:server'
```

**文档事实**：未指定文件范围时移动全部差异；默认源提交变空会被放弃。`--use-destination-message` 保留目标描述，只有目标描述仍准确时才使用，否则用 `-m` 明确更新描述。`squash` 是移动差异，`jj new A B` 才是建立多父合并提交，二者用途不同。[S8]

**实测观察**：按路径 squash 只移动指定文件差异，未选中的改动继续留在源提交。

## 4. 历史整理：记录恢复点，检查后代与最终文件树

**文档事实**：改写祖先会自动重放后代；`rebase -s` 移动指定提交及其后代，`rebase -r` 只移动指定提交，并将其原后代接回原父提交。两种作用范围不能互换。`A::B` 是含端点的祖先路径集合，`A..B` 则是 B 的祖先减去 A 的祖先；批量操作前先用 `jj log -r` 检查选择结果。[S4][S6][S8]

执行 squash、rebase、放弃提交或回退前，先快照，再记录完整 commit ID 与 operation ID：

```sh
jj status
jj --ignore-working-copy log --no-graph -r @ \
  -T 'change_id ++ " " ++ commit_id ++ "\n"'
jj --ignore-working-copy op log --no-graph --limit 1 -T 'id ++ "\n"'
jj bookmark create "$BACKUP" -r @
```

**文档事实**：书签会跟随改写，指向被放弃提交的书签也可能被删除。备份书签提供可见入口，已记录的 operation ID 与 commit ID 才能定位整理前的精确状态。配置中的 `immutable_heads()` 及其祖先受不可改写保护；不为绕过失败自动添加 `--ignore-immutable`。[S3][S7][S9]

移动整个改动栈时显式指定首个 change 与新基线：

```sh
jj rebase -s "$FIRST" --onto "$TARGET"
```

复杂的本地历史调整可先使用 0.45.1 的不集成操作模式预演：

```sh
jj --ignore-working-copy --no-integrate-operation squash \
  --from "$SOURCE" --into "$TARGET" --use-destination-message "$FILESET"
# 从命令输出记录 PREVIEW_OP；BEFORE_COMMIT 是预演前末端的完整 commit ID
jj --at-op "$PREVIEW_OP" log -r 'all() & conflicts()'
jj --at-op "$PREVIEW_OP" diff --from "$BEFORE_COMMIT" --to @ --summary
```

**文档事实**：该模式仍创建操作与仓库对象，但不集成到活动操作历史，也不更新工作区。它不会阻止外部副作用；`jj git push --no-integrate-operation` 仍可能真实推送。远端预览使用 `jj git push --dry-run`。`--at-op` 查询历史操作时跳过快照，对它执行写命令会产生另一条操作分支。[S8]

**实测观察**：预演保留了活动 operation ID、工作副本版本及磁盘文件。另一个场景中，把删除操作压入更早的祖先后，后续提交重新引入文件，**没有冲突但末端文件树改变**。

**使用建议**：真实执行后既检查受影响后代的冲突，也将最终文件树与整理前 commit ID 比较；纯历史整理应保持内容一致，用户授权的回退则按目标版本与保留文件清单核验。不要只比较目标提交自身，或把退出码 0 当作内容等价证明。

### 仅重写描述并保留时间

**源码事实（0.45.1）**：`metaedit` 改写时更新提交者信息；`debug.commit-timestamp` 可通过单次命令配置指定提交者时间，作者时间独立保留。Git 后端默认写入 `change-id` 头；要求原提交头精确不变时，逐提交匹配 `git.write-change-id-header`。若相同 Git 对象 ID 已对应不同的 JJ 扩展元数据，后端会递减提交者时间避碰，因此指定时间后仍须核验实际写入值。[S11][S12]

**实测观察**：在 `0.45.1+visualjj-59361a35ff2fa5c72ce36e45cc1c9a15e346c0f6` 的独立仓库副本按拓扑顺序逐提交改写，并为每次命令恢复该提交原有的提交者身份、时间及 `change-id` 头配置，可以保持文件树、作者与提交者身份及时间、其他提交头和映射后的父提交顺序。重复强制改写相同对象时观察到提交者时间退一秒；当前对象已满足目标元数据时跳过改写。

**使用建议**：先保存全部受影响后代的原始提交头与描述，在隔离副本验证；真实执行逐条比较原始提交对象，父提交 ID 按旧新映射核对。备份书签随祖先改写移动，需要恢复到记录的原始完整 commit ID；改写后的文档变更另建提交。

## 5. 冲突：先修最早冲突，再检查后代

**文档事实**：JJ 可将冲突记录在提交中，rebase 成功返回也可能产生内容冲突；书签冲突则是指针有多个候选目标，须另行检查 `jj bookmark list`。[S1][S3][S4]

```sh
jj status
jj --ignore-working-copy log -r 'all() & conflicts()'
jj --ignore-working-copy bookmark list --all-remotes
```

确定受影响栈中的最早冲突后，在它上面创建修复 change：

```sh
jj new "$CONFLICT_CHANGE"
# 编辑冲突文件，保留应有语义，或使用 jj resolve 调用合并工具
jj diff --git
jj squash --use-destination-message
```

**实测观察**：在冲突提交上创建修复、编辑文件并 squash 后，冲突消失，后代随改写更新。实际任务仍须执行覆盖冲突解决结果的行为验证。

## 6. 恢复与回退：区分文件、基线和仓库视图

**文档事实**：[S7][S8]

- `jj restore --from "$SOURCE" 'root-file:路径'` 将选定路径恢复到当前 change；不加路径范围会恢复全部路径。省略来源时通常从当前父提交恢复，可能丢弃本次差异。
- `jj new "$TARGET"` 在目标版本上新建工作副本，不会同步移动 `master`，也不会删除原来的可见历史。
- `jj undo` 撤销最近一次操作；先检查 `jj op log` 确认要撤销什么，避免撤销后续的有效操作。
- `jj op restore "$OP"` 创建一个新操作，恢复历史仓库视图，作用范围含本地提交、书签与各工作区记录。它不会撤销已发送到远端的更新，未跟踪或忽略文件也不由提交树恢复。

用户明确要求回退本地 `master`，并保留两个文档目录的当前版本时，可采用：

```sh
jj status
jj bookmark create "$BACKUP" -r @
jj new "$TARGET"
jj bookmark set master --allow-backwards -r "$TARGET"
jj restore --from "$BACKUP" \
  'root:.agents/docs/design' 'root:.agents/docs/domain'
jj diff --from "$TARGET" --to @ --summary \
  'all() ~ root:.agents/docs/design ~ root:.agents/docs/domain'
```

最后一条命令预期没有差异；保留路径另与备份比较。只授权保留某些文件时，枚举那些文件，而不是恢复整目录。`--allow-backwards` 只允许移动本地书签，不会发布远端回退。

**实测观察**：备份书签、切换基线、按路径保留、`op restore` 恢复原视图，以及 `undo` 撤销最近书签移动均已在临时仓库执行。

## 7. Git 互操作与发布：显式选择远端和书签

**文档事实**：Git 后端将 JJ 书签映射为 Git 分支。共置模式自动导入与导出 Git 引用，Git HEAD 通常指向 `@` 的父提交，不是一个随工作自动推进的当前分支；因此 Git status、Git index 与 JJ 的提交边界并不一致。[S3][S10]

可用下列命令核实后端，而不是根据是否看到 `.git/` 猜测：

```sh
jj git root
jj git colocation status
```

**使用建议**：共置模式下让 Git 服务于只读兼容工具，避免交错运行 Git commit、checkout/switch、reset、rebase、stash 或 push。非共置工作区需要显式 `jj git import`／`jj git export` 同步外部 Git 引用时，先核实方向与影响；不在共置仓库机械地重复这些命令。Git 提交 hook 不会自动成为 JJ 的提交检查门禁，必需检查须显式运行。[S10]

只有获得发布授权后，才抓取并核对远端，再将已验收的精确 change 发布：

```sh
jj git fetch --remote origin
jj bookmark list --all-remotes
jj bookmark set master -r "$PUBLISH_CHANGE"
jj git push --remote origin --bookmark master --dry-run
jj git push --remote origin --bookmark master
```

**文档事实**：fetch 会更新最后看到的远端位置，并可能合并被跟踪书签的本地变化；它不是无副作用查询。`master@origin` 是最后已知位置，不是实时远端状态。push 检查远端位置是否符合记录，并拒绝存在书签冲突的推送；这是类似 lease 的保护，不是共享历史改写的授权。[S3]

**使用建议**：显式指定书签，避免 `--all` 将备份或未验收分支一起发布；不自动使用允许空描述或冲突的发布选项。先确认发布 change 中没有排除文件，且发布书签指向它，而不是仍指向旧版本或混有待办的 `@`。

**实测观察**：本地 Git 远端的 `--dry-run` 未创建发布分支；显式推送 `master` 后，远端包含已验收内容，未包含本地备份书签和 `@` 的待办文件。Git 托管服务、认证及保护分支策略须在实际环境另行核实。

## 8. agent 并行工作与操作纪律

**文档事实**：JJ 用操作日志支持并发操作，后续命令可整合分歧；这不保证同一工作区中的文件编辑或自动快照具有任务隔离性。多个 workspace 共享仓库而拥有独立工作副本，跨工作区改写可使另一工作副本过期。[S1][S7]

**使用建议**：共享工作区内由集成负责人串行执行会快照、移动工作副本或改写历史的 JJ 操作。文件写集互斥也不能让全工作区快照自动按任务归属拆分。需要独立工作副本时使用 JJ workspace；遇到 stale 状态先确认本地改动与操作图，再按本机帮助使用 `jj workspace update-stale`，不改用 Git worktree 或硬重置。

## 核实依据

官方文档均由 Jujutsu 项目维护，在线页面为动态版本；本次读取日期见头部。命令语法另以本机 0.45.1 的 `split`、`squash`、`rebase`、`restore`、`new`、`bookmark set`、`git push`、`undo`、`op restore` 等帮助交叉核实。

临时仓库实测覆盖：自动快照与身份、部分拆分、部分 squash、改动栈 rebase、不集成预演及末端树变化、冲突记录与解决、回退与操作恢复、显式 Git 书签发布。实验数据与仓库均放在项目目录之外。

[S1]: https://docs.jj-vcs.dev/latest/working-copy/ "官方：工作副本、快照、冲突与 workspace"
[S2]: https://docs.jj-vcs.dev/latest/tutorial/ "官方：change ID 与日常工作流"
[S3]: https://docs.jj-vcs.dev/latest/bookmarks/ "官方：书签、跟踪与推送安全检查"
[S4]: https://docs.jj-vcs.dev/latest/git-comparison/ "官方：无暂存区与后代自动重放"
[S5]: https://docs.jj-vcs.dev/latest/filesets/ "官方：文件选择表达式"
[S6]: https://docs.jj-vcs.dev/latest/revsets/ "官方：修订选择表达式"
[S7]: https://docs.jj-vcs.dev/latest/operation-log/ "官方：操作日志与恢复"
[S8]: https://docs.jj-vcs.dev/latest/cli-reference/ "官方：CLI 参考与本机帮助优先级"
[S9]: https://docs.jj-vcs.dev/latest/config/#set-of-immutable-commits "官方：不可改写提交配置"
[S10]: https://docs.jj-vcs.dev/latest/git-compatibility/ "官方：Git 后端、共置、引用同步与兼容边界"
[S11]: https://github.com/jj-vcs/jj/blob/v0.45.1/lib/src/settings.rs "源码：UserSettings::signature 与 debug.commit-timestamp"
[S12]: https://github.com/jj-vcs/jj/blob/v0.45.1/lib/src/git_backend.rs "源码：GitBackend::write_commit 的 change-id 头及元数据碰撞避让"
