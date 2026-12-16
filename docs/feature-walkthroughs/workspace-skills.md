# 为什么工作区里只出现了部分 skill？

工作端只链接常驻和本次选中的 skill，并保留项目已有的同名项。所有者在控制台指定**从哪里取**，工作端在准备任务时决定**这次用哪些**。例如团队把写作规范、数据库约定和前端开发指引放在同一个来源仓库，改表的任务可以同时获得写作和数据库指引，不必引入前端规范。

## 先设置来源，再创建任务

以控制台所有者身份打开「设置 → Skill 仓库」，从已授权的仓库中选择一个来源，保存后重新打开设置，应当仍能看到该选择。模型设置不应随之改变。选择「不指定」可以取消配置。保存配置本身不会在浏览器或当前目录安装文件；见[选择与清除来源的测试](../../tests/test_console_api.py#L202)。

按保存时，[`update_skill_repository`](../../app/controler/http/console.py#L227-L249)收到目标仓库、安装 ID 和页面读到的旧仓库名。它先向 GitHub 核对安装、重读仓库信息；已归档的仓库会被拒绝。然后 [`SettingsStore.set_value`](../../app/persistence/workers.py#L46-L64)只在数据库里的旧值仍与页面相同时改这一项。旧页面想覆盖刚保存的选择，会收到 `409 settings_conflict`；重读设置再决定要不要改。成功响应是 GitHub 确认的仓库全名，清除时是 `null`。[API 测试](../../tests/test_console_api.py#L209-L221)分别检查了错误授权、过期旧值和清除后的模型设置。

配置写好后，[控制端同步逻辑](../../app/controler/workers/skills.py#L33-L53)读取最新值，为来源申请只读凭据，再由 [`poll`](../../app/controler/workers/callbacks.py#L274-L284) 在派发任务前发送 `worker.sync_skills`。Worker 在后台克隆来源，成功后记录仓库名和提交 SHA。首次安装取当前来源最近成功同步的本地快照，不查询远端：即使下一版正在下载或下载失败，也能立即使用已有版本。没有该来源的本地版本时才等待首次同步，失败则报告准备错误。清空配置后，新 Flow 不安装共享 skill；已开始的 Flow 仍用原链接。

若任务在准备工作区时断线，[重连后的原任务](../../tests/test_controller_update_boundary.py)在新来源消息到达前仍可使用上次配置的本地 skill。注册成功不代表来源已清空。新连接接收新任务时，控制端若配置了来源，会先发来源再派发任务；未发来源就派发的新任务不会继承旧配置。

为了看出差别，可以在自己的测试来源中准备三项：一项常驻的写作规范（标准 `metadata.always_on: "true"`，亦兼容顶层 `always_on: true`），两项可选的数据库和前端指引。创建一项明显涉及改表的任务，观察这次新工作区的 `.agents/skills/`。工作端在 `INITIAL` 检出仓库后先链接可用的常驻项并固定本地快照引用，随后在 `ASK` 阶段于同一工作区原地以只读模式结合工具模型同时完成分支命名与可选 skill 选择并在本地建软链，最终 `CODING` 直接使用已建好的链接。选择器看到候选名称、描述及声明的工具范围，无需把所有指引的正文放进提示里，也无需经控制端往返传输 skill 目录。

**谁来保证选择和安装用的是同一份快照？** Worker 共享的 [`SkillService`](../../app/worker/workspace/skill.py#L159-L195) 管理后台同步、固定引用和安装记录。每次 ASK 都有独立的 [`WorkspaceSkills`](../../app/worker/workspace/skill.py#L308-L339) 保存本次候选所属的快照。

1. [INITIAL](../../app/worker/workspace/workspaces.py#L325-L385) 在复用目录前通过服务清除上一轮登记的链接和引用。仓库对齐后，Worker 在仓库锁外等待首次同步，[同仓库的其他工作区仍可查询差异](../../tests/test_worker_workspaces.py#L558-L599)。回到锁内复核分配后安装常驻项，跳过项目已有的同名项，将快照提交号写入 SQLite。没有配置来源时跳过安装。
2. [控制端排入 ASK](../../app/controler/workflow/attempts.py#L61-L91)，[下发工具模型设置](../../app/controler/workflow/coordinator.py#L199-L241)。[执行器](../../app/worker/execution/executor.py#L237-L305)列出可选项，已有分支且没有候选时跳过模型调用。只读回合结束后，执行器检查目录洁净、Git `HEAD` 和 jj `@` 未移动，并核对所选名称。
3. 链接前，`WorkspaceSkills` 再次比较候选来源和当前固定的提交号。即使工作区仍属同一次分配，快照已换时也会[拒绝迟到的选择并保留新链接](../../tests/test_workspace_skills.py#L93-L113)。正常重试只替换可选链接，保留常驻项。[CODING](../../app/worker/execution/executor.py#L331-L359) 直接使用已经安装的目录。

**安装记录已经存在，为什么还要重试？** [建链时](../../app/worker/workspace/skill.py#L466-L480)先登记再写入软链接。进程可能在两步之间退出。工作端只在服务成功返回且工作区复核通过后才记录整体完成。[重启测试](../../tests/test_worker_workspaces.py#L480-L538)分别在创建软链接和写入完成状态时注入故障。重试会补齐链接，保留仓库编辑和项目自有项。完成后再重连直接使用原快照。

### 怎样让选择器认出数据库指引？

先让目录名和说明对得上。对于上面的改表任务，可以把可选指引放在来源仓库的 `database/SKILL.md`，在文件最前面写下面的头部，第二个 `---` 后面再写面向编码者的正文。若仓库使用 `.agents/skills/` 布局，就把整个 `database/` 移到该目录下。[目录扫描器](../../app/worker/workspace/skill.py#L345)在两种布局中只取一种：只要嵌套目录存在，就从那里读取直接子目录，不再合并仓库根目录的其他候选。

```yaml
---
name: database
description: 修改数据库表结构或编写迁移时使用，说明如何核对新旧字段。
allowed-tools: Read Grep
---
```

`description` 要让选择器只读一句就能判断适用情形。这里没有声明常驻，所以即使文件存在，选择器仍可以不选它。`allowed-tools` 是作者对使用范围的说明，本身不会授予凭据或工具权限。[元数据模型](../../app/worker/workspace/skill.py#L90-L104)会整理描述和工具列表中的空白并在拼装提示时转义特殊字符；测试特地把 `&` 放进描述，检查生成的 `<skill>` 条目出现 `&amp;`，同时检查作者信息和正文都没有混入提示。[本地扫描与建链断言](../../tests/test_workspace_skills.py#L18-L69)与[端到端 Ask 选 skill 测试](../../tests/test_remote_e2e.py#L661-L695)

遇到缺项，区分“没有列入目录”和“整次准备失败”。例如只建了 `database/README.md`，扫描器会跳过这个目录，其他合法项仍能参与选择；若建的是 `database/SKILL.md` 却写了 `name: db`，扫描器会报告 `invalid skill frontmatter`，尚未走到模型选择。前一种情况应补上入口文件，后一种应改正名称。在这两个地方反复修改任务措辞，都改变不了扫描结果。[目录校验分支](../../app/worker/workspace/skill.py#L345)

## 用工作区里的链接判断结果

如果选择器返回数据库指引，预期能看到写作规范和数据库指引的链接，看不到未选的前端指引。链接指向工作端取回的快照，不应作为本次业务改动出现在 Git 差异里。项目原本已有的同名项不会被覆盖。这里观察到的是“可供本次会话使用”；仅凭一个链接，无法证明模型已经阅读并采用该文件。

[工作区选择测试](../../tests/test_workspace_skills.py#L18)、[Ask 只读与短路测试](../../tests/test_worker_executor.py#L614)与[端到端工具模型选 skill 测试](../../tests/test_remote_e2e.py#L661)固定了选择结果，分别验证常驻前置链接、可选幂等建链、拒绝目录外名字、只读工作区校验及工具模型路由。排查缺少的 skill 时，先核对控制台保存的来源，再看 `INITIAL` 固定了哪份快照，以及 `ASK` 回合识别和选中了哪些可选 skill。[工作端实现](../../app/worker/workspace/skill.py)与[执行器 `_ask`](../../app/worker/execution/executor.py#L237-L305)负责快照、固定引用、只读选择与本地建链，[控制端工作流](../../app/controler/workflow/attempts.py)负责串联 `INITIAL → ASK → CODING`。

**核对项目是否会提交这些链接时，查看 Git 状态。** 在上面的测试里，选择器返回 `{"skills":["database"]}` 后，`git status --porcelain` 的输出为空。工作端在目标目录生成只覆盖本次安装项和忽略文件自身的 `.gitignore`；如果项目已经拥有这个忽略文件，安装器会报告 `project owns the skill ignore file`，不会改写项目规则。复用位置前，清理器读取安装收据，逐个比对链接现在的目标：若项目把某项换成普通文件或指向另一目录，清理器就保留它。因而不应手工清空整个 `.agents/skills/` 来模拟一次重新安装。[安装收据与清理条件](../../app/worker/workspace/skill.py#L377-L401)及[安装后的 Git 状态断言](../../tests/test_workspace_skills.py#L47-L59)

**要验证回收，分别看 A、B、C 三版。** 旧工作区链接 A，Worker 先后同步 B、C，且没有工作区使用 B：[快照固定与回收测试](../../tests/test_remote_e2e.py#L587-L646)中，A 仍可读，B 已删除，C 作为最新快照保留。清空来源不会清空缓存；最后一个链接移除且槽位固定引用解除后，再次同步或清空时只保留最后发布的版本。`INITIAL` 在 SQLite 登记的槽位固定引用和正在进行的安装都算引用，即使尚未建可选软链或经历重启也不会被提前回收。控制端释放绑定后，固定引用仍会保留，直到 Worker 重新准备该目录或重新安装常驻项时才解除。归属或引用无法核实时不删除，不会为了只留一份而中断任务。
