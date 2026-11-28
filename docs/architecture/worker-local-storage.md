# Worker 写哪些本地文件？需要 SQLite 吗？

**如果目标是统一管理 worker 状态，建议每个 worker root 用一个 SQLite，优先把工作区清单和执行 journal 一起迁入。** 收益在于同一次分配的两份记录可以一起提交，不必等到文件数量造成性能问题。目前运行时仍使用下列文件。控制端 PostgreSQL 继续负责派发任务和确认业务结果；worker 库只保存这台机器上的执行证据。[工作区分配和 journal 绑定](../../app/worker/execution/executor.py#L137-L149) · [控制端确认结果的边界](decisions.md)

## 哪些要跨重启保留

下表路径相对于 `AGENTFLOW_WORKER_ROOT`，默认 `~/.agentflow/workers/<worker_id>`。它列出 AgentFlow 定义的写入，以及它委托 CLI 写的目录；任意任务、依赖安装或原生 CLI 可以产生更多文件，文件名取决于实际运行的命令。[配置](../../app/worker/config.py#L24-L33) · [执行入口](../../app/worker/runtime.py#L502-L516)

| 路径 | 谁写、何时读、丢失会怎样 |
|---|---|
| `.worker-id`、`.worker.lock` | 执行 worker 首次记录 ID，以后启动时核对；进程持有锁文件上的 `flock`，防止两个执行进程共用 root。锁文件存在不表示进程还活着，运行中不要删除或替换它。[根目录锁](../../app/worker/runtime.py#L121-L159) |
| `workspace-pool.json` | 工作区管理器整份更新清单：root 路径、设备号和 inode，推理位置、各仓库槽位、Flow 绑定、分配代次、基线和清理凭据。启动、分配、复用和清理都要读；目录还在但清单丢失时拒绝接管。[结构](../../app/worker/execution/workspaces.py#L48-L98) · [校验与写入](../../app/worker/execution/workspaces.py#L140-L177) |
| `journals/flow-<flow_id>.json` | 每个 Flow 一份当前执行记录。接单、开跑、结果、停止和 ACK 分别落盘，重连可重报结果，不必再跑一次编码。普通结果 ACK 后仍可留档；成功归档并获 ACK 后才回收对应记录。旧 `assignment-journal.json` 和 `journals/current.json` 是启动迁移的输入，不是额外的现行写入点。[记录字段](../../app/worker/state/record.py#L35-L55) · [扫描、迁移与恢复](../../app/worker/state/execution.py#L62-L142) · [ACK 与回收](../../app/worker/state/execution.py#L418-L439) |
| `file-links.json` | 注册文件时保存不透明 ID、后端及来源：本地路径与设备号/inode，或 Amp 附件 URL。不复制正文；原文件被替换时不得把旧链接指向新文件。注册表跨任务保留，丢失后控制端的链接不能单独找回来源。[注册与查询](../../app/worker/state/file_links.py) · [本地身份校验](../../app/worker/coding_agent.py#L37-L60) · [控制端只存映射](../../app/persistence/file_links.py) |
| `amp-history/<session>.jsonl`、同名 `.json` | 使用 Amp 时，worker 将可展示的对话条目追加到 JSONL，JSON 检查点保存进度、条目 ID 锚点和脱敏替换内容。按会话、字节位置分页；记录不完整时可尝试原生 export 修复。不要把检查点当作可任意删除的缓存。[检查点](../../app/worker/execution/amp_history.py#L73-L96) · [追加与修复](../../app/worker/execution/amp_history.py#L121-L179) · [分页](../../app/worker/execution/amp_history.py#L258-L286) |
| `repos/<owner>/<repo>/`、`workspaces/<owner>/<repo>/<slot>/` | Worker 用 Git 刷新种子，按基线准备完整副本或 Git worktree；编码 agent 在工作区写项目文件、Git/jj 元数据、构建产物和缓存。完整副本可复用，额外的 worktree 在清理时注销并移除。配置 bot 身份还会写 Git 配置、`config.worktree` 和 `flowtool-hooks/`。[仓库准备](../../app/worker/execution/workspaces.py#L371-L412) · [清理](../../app/worker/execution/workspaces.py#L477-L517) · [Git 身份与 hooks](../../app/worker/execution/git_identity.py#L75-L115) |
| `inference/<slot>/` | 执行 worker 初始化并登记独立推理目录。配置 skills 来源后，在这里写 `skill-repositories/<sha>/` 快照和 `skill-versions.json` 版本索引；清理旧版本时保留仍有引用的快照。[推理目录](../../app/worker/execution/workspaces.py#L183-L218) · [版本发布](../../app/worker/execution/skills.py#L126-L151) · [引用检查](../../app/worker/execution/skills.py#L185-L219) |
| `skill-links-<slot>.json`、工作区内 `.agents/skills/<name>` 和 `.agents/skills/.gitignore` | 安装选中的 skills 时，worker 写根目录回执、工作区软链接及忽略规则。回执记录链接的目标；复用时据此只移除仍匹配的链接，保留项目自有文件。[回执路径](../../app/worker/execution/workspaces.py#L308-L314) · [清理和安装](../../app/worker/execution/skills.py#L249-L305) |

**备份边界大于 worker root。** Codex CLI 在 `CODEX_HOME`（默认 `~/.codex`）管理 `sessions/`、`archived_sessions/` 下的 `rollout-*.jsonl`，worker 只读；Amp 的原生登录也由 CLI 管理。保留专用 HOME、worker root 和控制端数据。把文件复制到另一块盘并不会复制原 root 或工作区的设备号和 inode；恢复时仍须通过身份校验。[Codex 历史读取](../../app/worker/execution/codex.py#L319-L359) · [部署与恢复](../deployment/docker.md#L120-L141)

## 哪些只在探活、调用或更新时写

| 位置 | 用途及生命周期 |
|---|---|
| `AGENTFLOW_WORKER_STATUS_PATH`（可选） | 每 5 秒写 PID、连接状态和时间，先写同目录 `.tmp` 后替换，退出时标记断开。路径由部署指定；不能据此释放工作区。进程日志默认到标准输出，没有对应的 worker 日志库。[心跳](../../app/worker/runtime.py#L568-L576) · [探针](../../app/worker/health.py#L12-L32) · [日志输出](../../app/telemetry/logging.py#L24-L30) |
| 编码/推理调用目录、系统临时目录 | `coding-schema-*.json` 或调用目录内的 `output-schema-*.json`；单次 Codex/Amp 目录内的任务附图、私有 `bin/gh` 与 `config/`；Codex 另有 `last-message.txt`。GitHub token 通过环境注入，不写进包装脚本或仓库配置。`execute=False` 推理另用临时 cwd，Bub 请求在临时 `BUB_HOME` 运行，不建编码 journal。[schema](../../app/worker/execution/executor.py#L434-L440) · [推理调用](../../app/worker/runtime.py#L305-L319) · [推理 schema](../../app/worker/coding_agent.py#L130-L144) · [Codex](../../app/worker/execution/codex.py#L196-L210) · [Amp](../../app/worker/execution/amp_agent.py#L439-L453) · [gh 环境](../../app/worker/execution/gh.py#L28-L53) · [Bub](../../app/worker/bub/__init__.py#L94-L108) |
| 附件下载、原生历史修复和 VCS 操作的临时目录 | 读取 Amp 附件时才下载到 `<root>/.amp-attachment-*/attachment`；历史回填在 `amp-history/` 下写候选文件。clone 在种子同级暂存，diff、修订 fetch、远端核验另用临时仓库或索引。临时数据正常退出时清理或发布，强杀可能留下残片，不能据此判断任务成功。[附件](../../app/worker/execution/amp_agent.py#L510-L536) · [历史发布](../../app/worker/execution/amp_history.py#L239-L255) · [clone](../../app/worker/execution/vcs.py#L177-L198) · [diff](../../app/worker/execution/workspace_diff.py#L25-L39) |
| worker 安装环境 | 显式 `worker --update` 会通过 uv 更新现有虚拟环境内的软件包和入口，不是每次接单的持久化步骤。[更新流程](../deployment/worker-update.md) |

## 一个库管哪些状态

目前[私有记录写入](../../app/worker/state/files.py#L17-L33)用同目录 `0600` 临时文件，先 `fsync` 文件，原子替换后再 `fsync` 目录。它保证一次发布一份完整记录。改用 `<worker_root>/worker-state.sqlite3` 后，应保留断电后的持久性，限制数据库、辅助文件和备份的访问权限。按记录建表，保留现有业务键：

- **先迁清单和 journal。** 每个槽位一行，记录目录身份、Flow 绑定、分配代次和清理凭据；每个 Flow 一条当前 journal，原样保留 job、assignment token、结果摘要、可重放的结果和 ACK。工作区准备好之后，在一个短事务内核对代次，把槽位基线和 journal 的绑定一起提交。收到控制端 ACK 是之后的另一笔事务，不能在结果落盘时提前记成已确认。[当前清单的发布点](../../app/worker/execution/workspaces.py#L390-L412) · [绑定校验](../../app/worker/state/execution.py#L335-L349) · [结果与 ACK](../../app/worker/state/execution.py#L402-L439)
- **其他索引和回执可随后进同一个库。** 文件链接保留原 ID，按来源去重，读取正文时仍核对 inode；skills 的版本索引和每个槽位的链接回执可以入库，快照和软链接留在磁盘。当前 [`FileLinks.lookup/register`](../../app/worker/state/file_links.py#L26-L57) 每次都解析整表。本机用 100、1,000、10,000 条合成记录，各交替查询和新增 11 次，查询中位数分别为 0.06、0.39、4.53 ms，新增为 0.29、0.83、7.52 ms。这是现有 JSON 的增长成本，未测量 SQLite 的提速。
- **保留有独立读者或依赖真实路径的文件。** `.worker-id` 和 `.worker.lock` 继续用于启动核对和进程独占；数据库写锁只覆盖事务。探针仍从状态文件读心跳。Amp 检查点先与它校验的 JSONL 放在一起；Git/jj 工作区、原生会话、附件、skills 快照和临时文件仍按上表管理。只备份数据库不足以恢复一台 worker。

## SQLite 提交不了 Git 操作，迁移也不能丢掉恢复证据

归档是判断事务边界的例子：先提交「允许清理哪个槽位、哪一代、哪个 job」，再执行 `git worktree remove`，核对实际目录和 Git 登记后，才提交清理结果。不在等待 Git 或网络时占着写事务。如果进程在删除后、记结果前退出，重启时用原凭据核验，不能仅凭目录消失就释放槽位。[现有清理协议](../../app/worker/execution/workspaces.py#L477-L517) · [删除后崩溃的测试](../../tests/test_workspace_archive.py#L157-L193)

切换前先停止派发、备份原 root。新版首次启动持有原进程锁，在同一事务内校验并导入旧记录，核对 worker ID、root 路径/设备号/inode、槽位代次及待重报结果，再提交格式版本。导入失败保留旧文件并停止接单；成功后只读写数据库，保留离线备份，不让旧版从过期 JSON 接单。数据库损坏也应停止恢复，不能新建空库接管已有目录。验收至少覆盖导入中断后重试、终态结果在 ACK 前重报、清理中途重启，以及错误 root 或代次被拒绝。[旧格式中断恢复测试](../../tests/test_worker_session.py#L274-L315) · [缺少归档证据时拒绝接管](../../tests/test_workspace_archive.py#L194-L213)
