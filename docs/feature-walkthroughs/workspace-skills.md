# 为什么工作区里只出现了部分 skill？

工作端只链接常驻和本次选中的 skill，并保留项目已有的同名项。所有者在控制台指定**从哪里取**，工作端在准备任务时决定**这次用哪些**。例如团队把写作规范、数据库约定和前端开发指引放在同一个来源仓库，改表的任务可以同时获得写作和数据库指引，不必引入前端规范。

## 先设置来源，再创建任务

以控制台所有者身份打开「设置 → Skill 仓库」，从已授权的仓库中选择一个来源，保存后重新打开设置，应当仍能看到该选择。模型设置不应随之改变。选择「不指定」可以取消配置。保存配置本身不会在浏览器或当前目录安装文件；见[选择与清除来源的测试](../../tests/test_console_api.py#L116)。

按保存时，[`update_skill_repository`](../../app/controler/console/api.py#L177-L197)收到目标仓库、安装 ID 和页面读到的旧仓库名。它先向 GitHub 核对安装、重读仓库信息；已归档的仓库会被拒绝。然后 [`SettingsStore.set_value`](../../app/persistence/settings.py#L33-L41)只在数据库里的旧值仍与页面相同时改这一项。旧页面想覆盖刚保存的选择，会收到 `409 settings_conflict`；重读设置再决定要不要改。成功响应是 GitHub 确认的仓库全名，清除时是 `null`。[API 测试](../../tests/test_console_api.py#L123-L137)分别检查了错误授权、过期旧值和清除后的模型设置。

配置写好后，控制端请求同步。[worker 连接的 `poll`](../../app/controler/workers/callbacks.py#L287-L312)读取最新值，为来源申请只读凭据，发送 `worker.sync_skills`。Worker 在后台克隆来源，成功后记录仓库名和提交 SHA。首次安装取当前来源最近成功同步的本地快照，不查询远端：即使下一版正在下载或下载失败，也能立即使用已有版本。没有该来源的本地版本时才等待首次同步，失败则报告准备错误。清空配置后，新 Flow 不安装共享 skill；已开始的 Flow 仍用原链接。

若任务在准备工作区时断线，[重连后的原任务](../../tests/test_controller_update_boundary.py)在新来源消息到达前仍可使用上次配置的本地 skill。注册成功不代表来源已清空。新连接接收新任务时，控制端若配置了来源，会先发来源再派发任务；未发来源就派发的新任务不会继承旧配置。

为了看出差别，可以在自己的测试来源中准备三项：一项常驻的写作规范（标准 `metadata.always_on: "true"`，亦兼容顶层 `always_on: true`），两项可选的数据库和前端指引。创建一项明显涉及改表的任务，观察这次新工作区的 `.agents/skills/`。工作端在 `INITIAL` 检出仓库后先链接可用的常驻项并上报可选候选与仓库上下文（VCS 与已安装 skill），控制端将其与分支命名合并为一次统一启动推理（`flow_naming`）来决定可选 skill，再由 `CODING` 纯本地建链。选择器看到候选名称、描述及声明的工具范围，无需把所有指引的正文放进提示里。

任务何时用到快照？[`_initialize_workspace`](../../app/worker/execution/executor.py#L135-L147) 在工作区检出后清理上次登记的链接与固定引用，取得当前来源最近发布的本地快照，并在本机 SQLite 固定该工作区槽位对快照提交号的引用。[`discover_workspace_skills`](../../app/worker/execution/skill.py#L446-L467) 校验 `SKILL.md` 头部、跳过项目已有的同名项、立即登记并链接所有常驻项，再通过 `WorkspaceInitResult.skills` 上报剩余可选候选。若存在可选候选，控制端在统一的 [`enqueue_naming`](../../app/controler/workflow/attempts.py#L224-L294) 推理中按推理路由（含优先 `__local_bub__` 或跟随 Flow 的 `coding_agent` 及工具模型设置）同时输出分支命名与受候选 `enum` 约束的 `skills`（已有分支的 Attempt 走同一路径，但完成时不采纳命名结果，仅采纳 `skills`；若已有分支且无可选候选则直接短路进入 `CODING`）。控制端拒绝任何不在候选集内的名字；校验通过后将 `SkillSelection` 写入 `CodingTask`，首次编码前 [`link_selected_skills`](../../app/worker/execution/skill.py#L470-L475) 按固定快照纯本地追加软链，不再调用任何模型。

### 怎样让选择器认出数据库指引？

先让目录名和说明对得上。对于上面的改表任务，可以把可选指引放在来源仓库的 `database/SKILL.md`，在文件最前面写下面的头部，第二个 `---` 后面再写面向编码者的正文。若仓库使用 `.agents/skills/` 布局，就把整个 `database/` 移到该目录下。[目录扫描器](../../app/worker/execution/skill.py#L270)在两种布局中只取一种：只要嵌套目录存在，就从那里读取直接子目录，不再合并仓库根目录的其他候选。

```yaml
---
name: database
description: 修改数据库表结构或编写迁移时使用，说明如何核对新旧字段。
allowed-tools: Read Grep
---
```

`description` 要让选择器只读一句就能判断适用情形。这里没有声明常驻，所以即使文件存在，选择器仍可以不选它。`allowed-tools` 是作者对使用范围的说明，本身不会授予凭据或工具权限。[元数据模型](../../app/worker/execution/skill.py#L96-L108)会整理描述和工具列表中的空白，控制端拼装提示时转义特殊字符；测试特地把 `&` 放进描述，在合并推理提示中看到 `&amp;`，同时检查作者信息和正文都没有混入提示。[本地扫描与建链断言](../../tests/test_workspace_skills.py#L18-L69)与[控制端合并推理断言](../../tests/test_coordinator.py#L550-L632)

遇到缺项，区分“没有列入目录”和“整次准备失败”。例如只建了 `database/README.md`，扫描器会跳过这个目录，其他合法项仍能参与选择；若建的是 `database/SKILL.md` 却写了 `name: db`，扫描器会报告 `invalid skill frontmatter`，尚未走到模型选择。前一种情况应补上入口文件，后一种应改正名称。在这两个地方反复修改任务措辞，都改变不了扫描结果。[目录校验分支](../../app/worker/execution/skill.py#L270)

## 用工作区里的链接判断结果

如果选择器返回数据库指引，预期能看到写作规范和数据库指引的链接，看不到未选的前端指引。链接指向工作端取回的快照，不应作为本次业务改动出现在 Git 差异里。项目原本已有的同名项不会被覆盖。这里观察到的是“可供本次会话使用”；仅凭一个链接，无法证明模型已经阅读并采用该文件。

[工作区选择测试](../../tests/test_workspace_skills.py#L18)与[端到端合并推理测试](../../tests/test_remote_e2e.py#L605)固定了选择结果，分别验证常驻前置链接、可选建链、拒绝目录外名字及工具模型路由。排查缺少的 skill 时，先分清是哪一步：控制台是否保存了正确来源，`INITIAL` 是否上报了合法候选，以及 `flow_naming` 推理返回了哪些选中项。[工作端实现](../../app/worker/execution/skill.py)负责快照、固定引用与纯本地建链，[控制端工作流](../../app/controler/workflow/attempts.py)负责把候选合并进启动推理。

**核对项目是否会提交这些链接时，查看 Git 状态。** 在上面的测试里，选择器返回 `{"skills":["database"]}` 后，`git status --porcelain` 的输出为空。工作端在目标目录生成只覆盖本次安装项和忽略文件自身的 `.gitignore`；如果项目已经拥有这个忽略文件，安装器会报告 `project owns the skill ignore file`，不会改写项目规则。复用位置前，清理器读取安装收据，逐个比对链接现在的目标：若项目把某项换成普通文件或指向另一目录，清理器就保留它。因而不应手工清空整个 `.agents/skills/` 来模拟一次重新安装。[安装收据与清理条件](../../app/worker/execution/skill.py#L297)及[安装后的 Git 状态断言](../../tests/test_workspace_skills.py#L35-L43)

**要验证回收，分别看 A、B、C 三版。** 旧工作区链接 A，Worker 先后同步 B、C，且没有工作区使用 B：[推送场景](../../tests/test_remote_e2e.py#L232-L258)中，A 仍可读，B 已删除，C 作为最新快照保留。清空来源不会清空缓存；最后一个链接移除且槽位固定引用解除后，再次同步或清空时只保留最后发布的版本。`INITIAL` 在 SQLite 登记的槽位固定引用和正在进行的安装都算引用，即使尚未建可选软链或经历重启也不会被提前回收，直到该槽位重新 `claim` 或 `release`。归属或引用无法核实时不删除，不会为了只留一份而中断任务。
