# 为什么工作区里只出现了部分技能？

假设团队维护写作、数据库和前端三份技能。你希望写作规范始终可用，只有涉及表结构时才加载数据库指引。先核对来源，再确认本次任务用的是哪份快照。

用单独的测试来源仓库做这次检查。项目里原本就有的技能先列出来，记下哪些是项目文件，哪些是链接。需要验证来源切换时，先保存原设置，确认不会影响正在创建的其他任务。

## 不设置来源也有两份内置技能

Worker 随包提供 [agentflow-artifact](../../app/worker/workspace/builtin_skills/agentflow-artifact/SKILL.md) 和 [agentflow-style-guide](../../app/worker/workspace/builtin_skills/agentflow-style-guide/SKILL.md)。前者说明如何构建、验证、登记并在回复中嵌入单文件应用，后者提供适合对话预览和文件栏的样式默认值。用户指定的设计优先，这些样式只用于 Artifact。

初始化工作区时，Worker 把两份技能链接到 `.agents/skills/`，不需要配置共享仓库，也不占用可选技能名额。升级 Worker 后，旧工作区在下次向模型提供技能目录时补齐链接，原来选中的共享技能和固定版本保持不变。常驻表示每次可用，是否生成交互应用取决于任务。

内置名称优先于共享仓库中的同名技能。项目已有的同名文件会保留。没有共享来源时，若项目自己的忽略规则或目录结构不允许建链，Worker 直接提供包内目录，并在编码提示中列出未建链的技能路径。可对照[安装与恢复测试](../../tests/test_workspace_skills.py)。

## 设置共享来源，再创建任务

以所有者身份打开「设置 → Skill 仓库」，选择已授权的来源仓库并保存。重新打开页面，确认仓库选择仍在，其他模型设置没有改变。选择「不指定」可取消新任务的共享来源。已固定的工作区仍可能引用旧快照。

按保存时，[`update_skill_repository`](../../app/controler/http/console.py#L228)收到目标仓库、安装 ID 和页面读到的旧仓库名。它先向 GitHub 核对安装、重读仓库信息；已归档的仓库会被拒绝。然后 [`SettingsStore.set_value`](../../app/persistence/workers.py#L49)只在数据库里的旧值仍与页面相同时改这一项。旧页面想覆盖刚保存的选择，会收到 `409 settings_conflict`；重读设置再决定要不要改。成功响应是 GitHub 确认的仓库全名，清除时是 `null`。[API 测试](../../tests/test_console_api.py)分别检查了错误授权、过期旧值和清除后的模型设置。

配置写好后，[控制端同步逻辑](../../app/controler/workers/skills.py#L33)读取最新值，为来源申请只读凭据，再由 [`poll`](../../app/controler/workers/callbacks.py#L276) 在派发任务前发送 `worker.sync_skills`。Worker 在后台克隆来源，成功后记录仓库名和提交 SHA。首次安装取当前来源最近成功同步的本地快照，不查询远端：即使下一版正在下载或下载失败，也能立即使用已有版本。没有该来源的本地版本时才等待首次同步，失败则报告准备错误。清空配置后，新 Flow 不安装共享 skill；已开始的 Flow 仍用原链接。

若任务在准备工作区时断线，[重连后的原任务](../../tests/test_remote_e2e.py)在新来源消息到达前仍可使用上次配置的本地 skill。注册成功不代表来源已清空。新连接接收新任务时，控制端若配置了来源，会先发来源再派发任务；未发来源就派发的新任务不会继承旧配置。

### 准备一个常驻项和两个可选项

在同一个来源仓库里用三个平级目录。若采用 `.agents/skills/` 布局，把它们都放到该目录下。每个文件都要有自己的 YAML 头部，第二条分隔线之后才是指引正文。[扫描器](../../app/worker/workspace/skill.py)优先读取存在的 `.agents/skills/`，否则扫描仓库根目录，不会合并两处内容。

| 文件 | 内容 | 预期 |
| --- | --- | --- |
| `writing/SKILL.md` | 写作规范，标记为常驻 | 初始化时就能读取。 |
| `database/SKILL.md` | 改表与迁移检查 | 进入可选列表。 |
| `frontend/SKILL.md` | 修改组件布局时的浏览器检查 | 也能被选中，单纯改表时一般用不到。 |

下面是常驻文件的完整示例。前端文件可以沿用这个结构，改成自己的名称和描述，并移除整个 `metadata` 段。

```yaml
---
name: writing
description: 提交交付说明时列明验证命令和结果。
metadata:
  always_on: "true"
---
说明改动影响哪些用户，附上实际运行的测试命令。
```

### 怎样让选择器认出数据库指引？

先让目录名和说明对得上。对于上面的改表任务，可以把可选指引放在来源仓库的 `database/SKILL.md`，在文件最前面写下面的头部，第二个 `---` 后面再写面向编码者的正文。若仓库使用 `.agents/skills/` 布局，就把整个 `database/` 移到该目录下。[目录扫描器](../../app/worker/workspace/skill.py)在两种布局中只取一种：只要嵌套目录存在，就从那里读取直接子目录，不再合并仓库根目录的其他候选。

```yaml
---
name: database
description: 修改数据库表结构或编写迁移时使用，说明如何核对新旧字段。
allowed-tools: Read Grep
---
```

第二条分隔线下可以写「检查旧字段读取、新字段默认值和回滚路径」。把三份文件发布到来源默认分支后，在测试项目创建一项明确要求增加数据库字段和迁移测试的任务。可选项由模型选择，真实运行不保证固定选中哪几项。

`description` 要让选择器只读一句就能判断适用情形。这里没有声明常驻，所以即使文件存在，选择器仍可以不选它。`allowed-tools` 是作者对使用范围的说明，本身不会授予凭据或工具权限。[元数据模型](../../app/worker/workspace/skill.py)会整理描述和工具列表中的空白并在拼装提示时转义特殊字符；测试特地把 `&` 放进描述，检查生成的 `<skill>` 条目出现 `&amp;`，同时检查作者信息和正文都没有混入提示。[本地扫描与建链断言](../../tests/test_workspace_skills.py)与[端到端 Ask 选 skill 测试](../../tests/test_remote_e2e.py)

遇到缺项，区分“没有列入目录”和“整次准备失败”。例如只建了 `database/README.md`，扫描器会跳过这个目录，其他合法项仍能参与选择；若建的是 `database/SKILL.md` 却写了 `name: db`，扫描器会报告 `invalid skill frontmatter`，尚未走到模型选择。前一种情况应补上入口文件，后一种应改正名称。在这两个地方反复修改任务措辞，都改变不了扫描结果。[目录校验分支](../../app/worker/workspace/skill.py)

### 在不同阶段检查同一份快照

**谁来保证选择和安装用的是同一份快照？** Worker 共享的 [`SkillService`](../../app/worker/workspace/skill.py) 管理后台同步和快照生命周期。`SkillLinks` 按槽位管理链接和安装回执。每次 ASK 都有独立的 [`WorkspaceSkills`](../../app/worker/workspace/skill.py) 保存本次候选所属的快照。

1. [INITIAL](../../app/worker/workspace/workspaces.py) 在复用目录前通过服务清除上一轮登记的链接和引用。仓库对齐后，Worker 在仓库锁外等待首次同步，[同仓库的其他工作区仍可查询差异](../../tests/test_worker_workspaces.py)。回到锁内复核分配后安装常驻项，跳过项目已有的同名项，在同一事务中保存快照提交号和待建链接。没有配置来源时跳过安装。
2. [控制端排入 ASK](../../app/controler/workflow/attempts.py#L64)，[下发工具模型设置](../../app/controler/workflow/coordinator.py)。[执行器](../../app/worker/execution/executor.py)列出可选项，已有分支且没有候选时跳过模型调用。只读回合结束后，执行器检查目录洁净、Git `HEAD` 和 jj `@` 未移动，并核对所选名称。
3. 链接前，`WorkspaceSkills` 再次比较候选来源和当前固定的提交号。即使工作区仍属同一次分配，快照已换时也会[拒绝迟到的选择并保留新链接](../../tests/test_workspace_skills.py)。正常重试只替换可选链接，保留常驻项。[CODING](../../app/worker/execution/executor.py) 通过 `SkillService.directories(checkout)` 读取目标仍与回执相符的目录。

**安装记录已经存在，为什么还要重试？** [建链时](../../app/worker/workspace/skill.py)先登记再写入软链接。进程可能在两步之间退出。工作端只在服务成功返回且工作区复核通过后才记录整体完成。[重启测试](../../tests/test_worker_workspaces.py)分别在创建软链接和写入完成状态时注入故障。重试会补齐链接，保留仓库编辑和项目自有项。[清理与替换中断测试](../../tests/test_workspace_skills.py)还会在删链和写入 `.gitignore` 时模拟失败。重试后旧链接应清除，新链接与回执一致。完成后再重连直接使用原快照。

## 用工作区里的链接判断结果

打开前面创建的改表任务。工作区初始化后检查常驻项，准备阶段结束后再检查可选项。在项目根目录可以只读核对：

```sh
ls -la .agents/skills
git status --porcelain
```

| 观察 | 解释与下一步 |
| --- | --- |
| 写作和数据库链接都在 | 这两份说明可供读取。检查实际输出是否遵守指引。 |
| 没有数据库项 | 检查是否只有 README、目录布局是否正确、描述是否适用，以及模型是否选中了它。 |
| 出现 `invalid skill frontmatter` | 检查文件头、名称和目录是否一致。修好后再验证准备流程。 |
| 已有同名项目文件 | 保留项目原件。不要为了验证链接而删除它。 |

如果选择器返回数据库指引，预期能看到写作规范和数据库指引的链接，看不到未选的前端指引。链接指向工作端取回的快照，不应作为本次业务改动出现在 Git 差异里。项目原本已有的同名项不会被覆盖。这里观察到的是“可供本次会话使用”；仅凭一个链接，无法证明模型已经阅读并采用该文件。

已有分支的任务用 `input.need_naming=false` 关闭命名。如果候选中只有 `review`，让模型返回 `{"skills":["review"]}`，应看到本地链接和带会话标识的成功回执，`output.title` 与 `output.branch_slug` 为空。加入不存在的名称后，整次选择失败，不新增任何链接。修正后可在同一工作区重试。没有候选时直接跳过模型。见[仅选择技能的测试](../../tests/test_worker_ask.py)和[重试测试](../../tests/test_coordinator.py)。

[工作区选择测试](../../tests/test_workspace_skills.py)、[Ask 只读与短路测试](../../tests/test_worker_executor.py)与[端到端工具模型选 skill 测试](../../tests/test_remote_e2e.py)固定了选择结果，分别验证常驻前置链接、可选幂等建链、拒绝目录外名字、只读工作区校验及工具模型路由。排查缺少的 skill 时，先核对控制台保存的来源，再看 `INITIAL` 固定了哪份快照，以及 `ASK` 回合识别和选中了哪些可选 skill。[工作端实现](../../app/worker/workspace/skill.py)与[执行器 `_ask`](../../app/worker/execution/executor.py)负责快照、固定引用、只读选择与本地建链，[控制端工作流](../../app/controler/workflow/attempts.py)负责串联 `INITIAL → ASK → CODING`。

**核对项目是否会提交这些链接时，查看 Git 状态。** 在上面的测试里，选择器返回 `{"skills":["database"]}` 后，`git status --porcelain` 的输出为空。工作端在目标目录生成只覆盖本次安装项和忽略文件自身的 `.gitignore`；如果项目已经拥有这个忽略文件，安装器会报告 `project owns the skill ignore file`，不会改写项目规则。复用位置前，清理器读取安装收据，逐个比对链接现在的目标：若项目把某项换成普通文件或指向另一目录，清理器就保留它。因而不应手工清空整个 `.agents/skills/` 来模拟一次重新安装。[安装收据与清理条件](../../app/worker/workspace/skill.py)及[安装后的 Git 状态断言](../../tests/test_workspace_skills.py)

### 为什么新任务和旧任务的说明不同

1. 在版本 A 的写作指引里加入可识别的一句话。启动任务，确认原工作区的链接指向 A。
2. 发布 B，在 Worker 完成同步之前创建任务，已有 A 可用时仍可能得到 A。同步成功后再检查新任务。即使下一次刷新失败，已发布的 B 仍可用。
3. 若要观察旧版本回收，另做一轮测试，让 A 始终被使用，B 发布后不分配任务，接着发布 C。新旧任务引用不同版本是预期现象。

**要验证回收，分别看 A、B、C 三版。** 旧工作区链接 A，Worker 先后同步 B、C，且没有工作区使用 B：[快照固定与回收测试](../../tests/test_remote_e2e.py)中，A 仍可读，B 已删除，C 作为最新快照保留。清空来源不会清空缓存；最后一个链接移除且槽位固定引用解除后，再次同步或清空时只保留最后发布的版本。`INITIAL` 在 SQLite 登记的槽位固定引用和正在进行的安装都算引用，即使尚未建可选软链或经历重启也不会被提前回收。控制端释放绑定后，固定引用仍会保留，直到 Worker 重新准备该目录或重新安装常驻项时才解除。归属或引用无法核实时不删除，不会为了只留一份而中断任务。

验证结束后恢复原来源设置。清空来源不会撤销已经固定的任务说明。若保存时出现冲突，先重新读取设置，确认其他人是否更新了选择。参见[技能来源与版本固定](../plan/workspace-skills.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_workspace_skills.py tests/test_worker_workspaces.py
```

核对常驻项、可选项和已有同名项。快照变化后，旧选择结果不得覆盖新链接。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/workspace-skills.md)
