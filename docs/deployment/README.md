# 部署 AgentFlow 与 Cloudflare Tunnel

容器部署见 [Docker / Compose](docker.md) 和 [Kubernetes](kubernetes.md)。
常驻服务、告警与维护见 [运维手册](../operations/runbook.md)。
用户 API 的 GitHub 登录、单账号限制和 MFA 见 [Cloudflare Access](access.md)；
本文默认仍仅公开 Webhook，不将整个 serve 暴露到公网。

本文使用现有 `agentflow serve`、`agentflow worker` 和官方 `cloudflared`，说明直接运行进程的
部署步骤。示例基于同一主机、不同 OS 账号的首次联调；容器方式使用上面的专门文档。
`/healthz` 表示 HTTP 进程可响应，`/readyz` 还检查启动状态与数据库；不提供部署管理命令。

### 从 flowtool 升级

- 将服务、脚本和私有环境文件中的命令改为 `agentflow`，配置键从 `FLOWTOOL_` 改为 `AGENTFLOW_`。保留已有数据库连接串、worker ID、token 和密钥路径的**值**。外部插件要改用 `agentflow` 入口组和 hook 标记；监控查询改用 `agentflow_` 指标。
- 先排空并停止旧 worker 和服务，禁用旧 systemd 单元或容器的自动重启。使用新虚拟环境安装 `agentflow`；两个发行包都提供 `app`，不要在同一环境叠装，也不要用旧 `worker --update` 跨越这次更名。
- Compose 的项目名会影响卷名。升级时显式指定旧项目名，或在 override 中用 `external: true` 和 `name` 指向原卷；根目录开发用 Compose 的 PostgreSQL 卷键也已更名。沿用原数据库名和角色，同步调整 `pg_isready` 健康检查。不要执行 `down -v`。
- 为已有 worker 显式保留原 `AGENTFLOW_WORKER_ROOT`、HOME 和绝对挂载路径，核对新服务账号对 checkout、journal 和凭据的权限。Kubernetes 的新 namespace／StatefulSet 不会接管旧 PVC；先准备并验证原数据的挂载或恢复、Secret 和新服务 DNS 的 TLS 证书，再启动新实例。
- 确认 `/readyz` 正常、控制台可见原有 Flow、原 worker ID 已重新上线后再撤掉旧配置。回退时先停新实例，再恢复旧程序、配置和原挂载；同一数据库或 worker root 不要同时运行两套实例。

## 1. 准备运行环境

准备 Python 3.12+、uv、PostgreSQL，以及 worker 账号可运行且已配置认证的 Codex CLI 或 Amp
CLI、Git、gh 和所需项目工具链。若项目使用 jj，还需安装 jj。Worker 通过独立的显式命令更新；
Server 部署不等待所有 Worker 升级，但连接中的 Worker 仍须通过现有协议和身份鉴权。

在 control 账号的应用检出目录执行：

```bash
uv sync --locked
cp env.example .env
chmod 600 .env
```

已有 `.env` 时直接编辑，不执行覆盖复制。按照 [GitHub App 接入说明](../architecture/github-app.md)
创建 App、安装到测试仓库、配置权限和事件。编辑 `.env` 中的以下配置：

| 配置 | 内容 |
|---|---|
| `AGENTFLOW_DATABASE_URL` | 实际 PostgreSQL 连接串 |
| `AGENTFLOW_GITHUB_APP_ID` | App ID |
| `AGENTFLOW_GITHUB_PRIVATE_KEY_PATH` | control 账号可读的私钥路径 |
| `AGENTFLOW_GITHUB_WEBHOOK_SECRET` | 与 GitHub App 设置相同的随机 secret |
| `AGENTFLOW_ALLOWLIST` / `AGENTFLOW_REVIEWERS` | 可触发用户 / 请求 review 的用户 |
| `AGENTFLOW_HOST` / `AGENTFLOW_PORT` | 本文使用 `127.0.0.1` / `8000` |

Bot login 自动取自当前 App 的 `slug[bot]`，无需手工配置；旧 `.env` 中的
`AGENTFLOW_BOT_LOGIN` 已不再读取，可以删除。解析成功后在当前进程共享，重启后重新查询。

无需提前创建 `flow`、`flow:in-review`、`flow:done`：serve 首轮后台扫描会在 App 已授权的
非归档仓库补齐缺失定义。修改名称时同步修改对应配置；已有标签的名称、颜色和描述保留。
未建齐或检查失败每 300 秒重试，确认齐全后每 24 小时复查；检查时间只保存在内存，重启后重新确认。
新安装与新增授权仓库每 300 秒发现，扫描耗时和限流会延后处理；退避不跨重启保存。
App 需有 Issues write 权限，程序不会自动申请权限或扩大仓库授权；有权限仍需等首轮完成后再添加
触发标签。`/readyz` 只验证本地启动与数据库，不代表仓库标签已建好。
Judge 配置只提供给 control，在 serve 的 `.env` 配置 `AGENTFLOW_JUDGE_MODEL`、
`AGENTFLOW_JUDGE_API_KEY`，可选 `AGENTFLOW_JUDGE_API_BASE` 和 `AGENTFLOW_JUDGE_TIMEOUT_SECONDS`。

完整配置且依赖预检通过时，control 自动管理一个仅提供 infer 的 bub mini worker，无需额外部署。
其就绪、推理槽空闲且能力匹配时优先领取；未配置、半配、忙或其他条件不满足时选普通 worker。
若只希望使用 Codex/Amp，清空 control 的 model/key/base 三项。预检失败只记录安全分类，不注册 bub。
`AGENTFLOW_JUDGE_TIMEOUT_SECONDS`（默认 60 秒）限制单次模型执行时间。排队不扣减该时间，领取时计次，启动和心跳续租。普通失败不自动重试。
worker 无需 bub key，Agent Worker（含 `AGENTFLOW_EXECUTE=false` 的纯推理原生 Worker）执行推理时优先跟随 Flow 当前 Attempt 的 `coding_agent` 并读取该后端在控制台配置的「工具模型」设置，仅在不关联 Flow、Attempt 未固定后端或本机未授权该后端时回退到 `AGENTFLOW_ALLOWED_CODING_AGENTS` 排序第一的后端。启动分支命名与可选 Skill 选择已统一迁入工作区只读 `ASK` 作业（`INITIAL → ASK → CODING`），`INITIAL` 阶段前置链接常驻项并固定本地快照，`ASK` 阶段使用当前后端的工具模型设置（不签发 GitHub 推送令牌与 MCP）原地完成命名与可选 Skill 建链（已有分支且无可选 Skill 时零模型调用短路），`CODING` 阶段不再安装 Skill。两端需[同步升级到协议 v75](../operations/upgrade.md)。能力登记只检查本机可执行文件和目录，
不证明 provider 登录、额度或外部服务可用。

将 worker root 放在任何 Git 仓库/worktree 之外。推理在其 `inference/<workspace>/answer-*` 临时目录启动独立
会话，结束、超时和取消时清理目录；不向 agent 注入 Flow/GitHub capability，也不记录推理 journal。
空目录与“只生成答案”的指令不能禁止原生工具或自定义凭据产生副作用；仍须遵守本页隔离要求。
每台 worker 一个独立推理槽，编码忙仍可推理，draining/recovering/failed 的 worker 不选用。
普通 worker 同时提供 execute/infer，无需已有 Flow/repo 绑定；推理取消不会停止编码任务。
每个 worker 初始化一个无仓库默认 workspace，不占仓库配额。本地 bub 的默认目录在 controller
进程内创建，跨连接重试保留，请求使用独立临时子目录；退出清除，不创建编码 workspace 或 journal。
断线重试可能与旧计算重叠并重复计费，不保证模型调用恰好一次。

serve 和 worker 需协调升级到 wire31，以传递网页任务附图。数据库初始化会新增 `flow_input_images` 表。wire30 的[首次编码前的 skill 选择](../plan/workspace-skills.md)仍可用。首次编码任务仍可通过 MCP 搜索本仓库的 Flow；升级前先 drain、收敛在途执行及回执。wire28 的显式修订重试恢复原会话仍然可用。数据库初始化为已有会话记录添加待投递标记，旧记录默认不重新投递。journal5 与执行结果 inbox1 不变；Control 本地归档通知保留 inbox2，无旧 wire fallback。wire27 引入的设置页模型目录仍可用，无需升级原生 CLI。
wire26 独立登记 worker 的 Codex / Amp 类型，并随 assignment 下发全局编码模型和推理强度默认值；
升级前 drain 并收敛在途执行和未决回执，再成组更新两端。启动时幂等新增 `runtime_settings`
配置表和 nullable `workers.coding_agent` 列；旧 worker 类型待重新注册后补齐，不从 inference 猜测。
通过 `/console/#settings` 下拉框保存 Codex / Amp / agy 模型与推理强度，仅影响后续新建编码会话；
数据库启动时自动新增 `runtime_settings.models` JSONB 列，初始值为 `{}`，沿用已有 revision。旧字段留存并停止读写。升级后如需沿用原先的模型偏好，请刷新控制台并重新保存。
强度为空沿用原生默认；Amp 指定强度前须选择具体模型。Amp 使用
`provider/name`，worker 镜像中的 CLI 已固定到 `0.0.1794672034-g01d6fa`。直接运行 worker 的
专用账号也须安装该版本，模型权限和原生恢复仍需实际验收；CLI 目录不验证账号可用性，不更改独立 inference / Judge。
wire24 分开记录历史交付 head、当前 PR 观察 head 和 Worker 实际 fetch 基线，允许同来源分支外部 push/rebase/force-push。升级前 drain 并收敛旧执行和未决回执，再更新两端；回滚前先收敛新版任务。历史任务/结果的 JSON 与 digest 保持不变，无数据库列迁移；不自动重跑未知执行或恢复旧 BLOCKED Flow。详见[实施记录](../plan/external-pr-updates.md)。
wire23 的 assignment 必须包含已核对的 App bot login 和用户 ID；control 在签发时读取 bot 用户，失败不回退个人账号。升级前 drain，待在途执行收敛后协调更新两端；恢复任务领取新凭据，journal 不保存身份或 token，无数据库迁移。
wire22 的 RevisionTask 冻结 answer/revise 用途；旧 worker 不能接收 answer 并按改码任务运行。升级前收敛在途任务和未确认的旧直接答复；旧 answer 继续按原 marker 核对，不转成 worker 任务重发。历史 context/decision/result digest 不重算，不自动重跑被旧上下文阻塞的批次。
任务输入使用纯文本；标题与描述性分支复用同一次推理调用（总预算 60 秒），首轮命名完成后才启动编码。
生成前或失败时依次显示 Issue 缓存标题、PR 标题、Flow 编号；此回退只用于展示，命名失败不能退回 ID 分支继续编码。
分支复用原有 delivery 保存，不新增 `branch_name` 列、占名索引或自动数字后缀；不会因 Issue 编辑自动开启会话或重新推理命名。
workers 现为 `(worker_id, workspace)` 复合主键；旧 schema 须显式迁移，不能直接启动新版本。
耗尽通知只写应用内执行记录；READY 后续扫描可创建新一轮 Job，WAITING 仍需新的有效反馈等原有触发。
页面进入执行记录或显式刷新时读取通知，不轮询、不增加推理重试按钮。

PostgreSQL 已存在时直接配置连接串。需要临时开发数据库时，可在仓库执行：

```bash
docker compose up -d postgres
```

此命令只运行现有开发数据库，不容器化应用；没有 Docker 时使用自行安装的 PostgreSQL。
仓库 Compose 的示例账号只适合本机开发。远程数据库使用独立凭据和 TLS。
serve 启动时初始化/更新 schema，数据库账号需拥有应用 schema。当前没有单独部署迁移命令；
不要并行运行新旧 serve。Webhook 驱动的 Server 镜像更新只保留定向删列检查，不执行备份、
恢复或广泛的 schema/协议兼容性检查，详见 [Server 更新](server-update.md)。

## 2. 启动 serve 和 worker

在 control 账号的应用目录启动 serve，保留该终端：

```bash
AGENTFLOW_HOST=127.0.0.1 uv run agentflow serve
```

另一个 control 终端验证：

```bash
curl --fail http://127.0.0.1:8000/healthz
uv run agentflow workers
```

预期 health 返回 `{"status":"ok"}`；此时 worker 列表可能为空。已有部署先[导入原有 worker](../operations/upgrade.md#导入原有-worker)。

在控制端为每个新实例单独运行一次 `uv run agentflow worker-token --name worker-1`。标准输出只有一次可见的 token，直接存入该实例的私有配置。省略 `--name` 时以自动生成的 UUID 为显示名。名称可重复，每次签发都会生成新身份，不能用同名签发来恢复原机器。登录记录即时生效，连接注册后才会出现在 `agentflow workers` 中。

为 worker 使用专用 OS 账号及独立应用检出目录，执行 `uv sync --locked`。确保该账号不能读取
control 的 `.env`、App 私钥和隧道凭据。仅换终端或更换 repo 目录不等同于账号隔离。
Codex、Amp 和 agy 都按 `FULL_ACCESS` 执行；路径与 TCP 策略只能独立判定，没有受限部署开关，
也不会拦截进程访问文件或网络。请继续在部署层提供隔离。

**升级前请检查授权配置。** `AGENTFLOW_TRUSTED_HOST_EXECUTION` 现在默认为 `true`。
旧版未配置此项的实例升级后会允许编码工具执行命令。只验证连接的实例请显式设置
`AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。旧的 `AGENTFLOW_EXECUTION_ISOLATION` 已被忽略，可以删除。
开启执行时，Worker 会在注册前检查进程环境，变量名不区分大小写。以下变量只要有一个非空，Worker 就会拒绝启动，报错仅列出变量名。

- `AGENTFLOW_DATABASE_URL`、`AGENTFLOW_WORKER_TOKENS`、`AGENTFLOW_JUDGE_API_KEY`、`AGENTFLOW_METRICS_TOKEN`
- `AGENTFLOW_GITHUB_APP_ID`、`AGENTFLOW_GITHUB_PRIVATE_KEY_PATH`、`AGENTFLOW_GITHUB_WEBHOOK_SECRET`
- `GH_TOKEN`、`GITHUB_TOKEN`

Worker 自己的 `AGENTFLOW_WORKER_TOKEN` 可正常使用。编码子进程不会继承此令牌或上述变量。

在 worker 账号下，将下列配置填入自己创建的私有文件（例如 `~/.config/agentflow/worker.env`），
文件仅包含 shell 变量赋值，权限设置为 `600`；替换 token、模型和 API key 占位符：

```bash
AGENTFLOW_WORKER_TOKEN='替换为本实例的token'
AGENTFLOW_SERVE_WS_URL=ws://127.0.0.1:8000/internal/workers/connect
AGENTFLOW_ALLOW_INSECURE_WORKER_WS=true
AGENTFLOW_WORKER_ROOT=~/.agentflow/workers/worker-1
AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT=2
AGENTFLOW_WORKER_WORKSPACE_BUDGET_BYTES=21474836480
AGENTFLOW_WORKER_EXECUTION_LIMIT=10
# Worker 按后端 ID 的字符串升序取首项作为启动默认值；下面的配置默认用 amp。未配置时默认只允许 codex（旧配置里的 codex-app-server 会自动归并到 codex）。
AGENTFLOW_ALLOWED_CODING_AGENTS='["codex","amp"]'
AGENTFLOW_AGY_RUN_TIMEOUT_SECONDS=1200
AGENTFLOW_AMP_RUN_TIMEOUT_SECONDS=1200
AGENTFLOW_CODEX_RUN_TIMEOUT_SECONDS=1200
```

控制端验证 token 后通过 WebSocket 握手响应头 `X-FlowTool-Worker-ID` 返回身份，反向代理必须透传此头。worker 首次连接时将 ID 保存到 `worker.sqlite3` 的 `worker/id`。重连时它必须与服务端返回值及可选的 `AGENTFLOW_WORKER_ID` 一致。若不一致，请核对凭据、控制端地址和挂载目录，保留原有记录。

同机运行多个 worker 时，为每个实例指定独立的 `AGENTFLOW_WORKER_ROOT`，并提供各自的 token。省略 `AGENTFLOW_WORKER_ROOT` 时，每次启动都会生成新的 `~/.agentflow/workers/<UUID>` 目录。重启时要复用原有身份、库存和执行记录，请将 `AGENTFLOW_WORKER_ROOT` 设为原目录。

首次升级到按 Attempt 选择编码 Agent 的版本前，先结清并归档所有 Flow，停止旧控制端写入，再更新控制端和 Worker。旧 Attempt 不回填编码 Agent，历史显示「未记录」；重新开工会创建新 Attempt。

在 Worker 账号下安装并认证所允许的 CLI。授权列表不能为空或包含重复项；增减后端后需要重启 Worker，仅调整填写顺序没有影响。在这个范围内更改控制台默认值或创建 Attempt 时选择 Agent，均不需要重启。清除控制台覆盖恢复启动默认值。

选择 `agy` 时，先在 Worker 的 PATH 中安装并配置 Antigravity CLI。可在控制台「设置」选择该 Worker 的 `agy models` 返回的模型和推理强度；未指定时使用 CLI 默认值。Worker 用 `agy -p` 执行任务，通过会话 ID 续接修订。Flow 的 HTTP MCP 配置按作业生成在仓库外。控制台的会话历史直接分页读取该 Worker 账号的本地 agy 日志，已有会话只要保留了日志也可查询。[会话历史的数据来源](../architecture/conversation-api.md) · [CLI 无界面模式](https://antigravity.google/docs/cli/headless/) · [额外工作目录的配置发现规则](https://antigravity.google/docs/customization-discovery/)

在已配置 agy 的 Worker 账号下，从仓库根目录运行 `AGENTFLOW_TEST_LIVE_AGY=1 uv run pytest -q tests/test_agy_live.py` 可验收真实 CLI。测试会消耗模型配额，可用 `AGENTFLOW_TEST_AGY_MODEL` 指定本机 `agy models` 中的模型。它在临时 Git 仓库执行首轮编码和同会话修订，核对本地远端的提交、Flow MCP 回执和评审项编号。GitHub 接收 PR 的步骤使用测试替身。

各后端的 `*_RUN_TIMEOUT_SECONDS` 均为编码的**空闲**秒数，默认 1200，必须为正有限值。
直接 CLI stdout/stderr 读到非空新数据即续期（包括半行、工具调用/结果和进度）；连续
20 分钟无新输出才终止，持续输出没有编码总时限。worker 心跳、历史查询、EOF 和进程存活
不续期；静默工具仍可能超时，持续诊断输出也算活动。历史导出 20 秒、VCS 单命令 30 秒
的总时限不变。GitHub 推送凭据独立按需换发：有效的首轮或修订任务即使运行超过一天，仍可在原会话中推送。需要换发时必须能连到 control；worker 不使用本机个人凭据兜底。
先 drain 并等待正在运行的任务收尾，再协调升级 control 与 worker 至协议 v37；版本不一致不能注册。无需数据迁移，不自动重试已失败的 Flow。

本文的明文 WS 只用于同机 loopback 联调；跨主机连接需要 WSS，不通过公开的 webhook 域名连接 worker。
Codex 所需认证在该 worker 账号下独立准备，
不复制 control 环境变量或 Judge 密钥。

Amp 同样只在该专用 worker 身份下认证：使用其专用 HOME 执行 `amp login`，或提供可选
`AMP_API_KEY`（Amp CLI 自行处理其优先级）。不要复制或挂载个人 HOME、Docker socket、control
secret 或个人 Git/gh 配置。每轮 Git/gh 继续使用 GitHub App 下发的 assignment 凭据和临时配置，
不改变个人全局配置。control 用当前 App 的 JWT 查询 `GET /app`，核对 App ID 和非空 slug，
自动使用 `slug[bot]`，再查询并核对真实 Bot 用户及正数用户 ID；身份查询失败时准备失败，
不接受其他 App 的 bot。评论恢复、Webhook 及反馈轮询共用这个身份，忽略大小写匹配；
Webhook 的身份查询遇到 GitHub 错误时按现有退避等待，并遵守 `Retry-After` 秒数或 HTTP 日期；
新事件不会提前触发查询，等待可随 controller 停止取消。receipt 保持待处理，不在数据库事务中访问 GitHub。
首次编码准备时，在当前 workspace 的 Git
`config.worktree` 中设置 bot 的 `user.*`、`author.*`、`committer.*`，保存原有效作者并安装
hooks；完成后记录 bot 身份。后续准备只核对当前 App 身份，不重写配置或 hooks。
本地 `commit-msg` hook 在追加原账号的 `Co-authored-by` 前核对实际 Author/Committer，
身份不符则拒绝提交，不自动修复配置。它覆盖 `git commit -m` 和交互编辑，保留已有 hooks
和其他 coauthor，不重复署名。显式 `--no-verify` 跳过此 hook。
linked worktree 只在共享配置启用 `extensions.worktreeConfig`（必要时迁移 main worktree 的
`core.worktree/core.bare`）；seed 与兄弟 worktree 的身份、hooks 设置不被替换。需要 Git 2.31+。
继承的 `GIT_AUTHOR_*`/`GIT_COMMITTER_*` 不传给 agent；不通过环境变量注入 bot 身份。
只读 answer 不准备署名；没有原账号时不虚构 coauthor。此机制不配置 jj 或改写已有提交，
原生 jj/`commit-tree` 等不运行 Git hooks。`--amend` 保留非 bot 作者时会被 hook 拒绝；
显式 `--reset-author` 可使用当前 bot 作者，但不能绕过既有的提交祖先与交付基线校验。
切换为 `amp` 前先 drain 并等待该
worker 的 Flow 收尾；未知续跑不自动重跑。Amp 历史是原生完整 thread 快照，可能滞后于刚发生的
外部续跑，且不承诺离线可用。adapter 新会话默认使用 `--mode low`；显式设置具体模型时改用
`--model provider/name`，不与模式参数混用；显式强度通过 `--effort` 传入。
模型和强度设置不从 worker 环境提供，resume 不加覆盖。

Amp 的最终业务 JSON 通过 Schema 提示与现有 Pydantic/VCS 核验接收，没有 Codex 的
`--output-schema` 生成约束；无效 JSON、错误终态或不完整输出均失败，不自动整理或重跑。
`threads continue` 的错误（包括尚未充分分类的 thread 不存在）不会触发自动新建；只有任务原本
没有 session 时，沿用 executor 的一次性 start fallback。ARCHIVE 继续使用既有 workspace
释放流程，不会远程删除或归档 Amp thread。

执行期间不要从其他客户端并发继续同一 worker thread；手工续跑的公开历史在后续快照刷新后可见。

历史导出单次最多 20 秒、2 MiB，最多两个并发；只缓存已脱敏的公开块，缓存至多 16 个 thread，
两秒后重新导出。页面最多 500 项、256 KiB；导出超限报告 `history_limit`，不展示不完整快照。
控制侧单次 worker 查询允许 30 秒，覆盖导出与清理预算，不在导出仍正常进行时提前按旧 10 秒超时。
公开历史与执行诊断共用脱敏规则，过滤 `sgamp_` 等 token；初始化前失败保留有界、脱敏 stderr，
仍不据此自动重跑任务。
取消/超时先 SIGTERM，等待最多三秒后升级清理捕获到的子进程组。`ps` 必须可用（Linux worker
镜像包含 procps）；进程树快照有竞态，任意双重 fork/脱离进程树的守护进程不在可靠回收保证内。
worker 容器是长期运行的，不会在每次取消后销毁；需要更强保证时必须使用外部每次执行隔离。

在 worker 应用目录加载自己编写的文件并启动：

```bash
set -a
. "$HOME/.config/agentflow/worker.env"
set +a
uv run agentflow worker
```

worker 不自动读取 `.env`，上述加载仅针对 worker 私有文件。回到 control 终端运行
`uv run agentflow workers`，确认 `worker-1` 在线。保留 worker root、journal 和会话数据，
不要为重启临时更换 identity/root。启动注册成功尚不代表真实编码闭环已通过。

只做本机连接验证时，保留 token、loopback WS 地址及明文 WS 开关，显式设置 `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。这会禁用原生编码和推理，但不会阻止控制端派发编码任务。需要调整断线重连时，在 Worker 环境设置 `AGENTFLOW_RECONNECT_MIN_BACKOFF`、`AGENTFLOW_RECONNECT_MAX_BACKOFF` 和 `AGENTFLOW_RECONNECT_JITTER`。服务端的心跳、租约与恢复宽限期则在 [control 配置](../../env.example)中设置。

正式 uv Git 安装的 Worker 使用原安装入口 `agentflow worker --update`，自动查询最新版、
原地更新并核验后退出。操作者先停共享安装的全部 Worker，成功后按原方式重启；
源码检出不执行此命令。安装合同与恢复边界见 [Worker 更新](worker-update.md)。
Compose 和 Kubernetes Worker 继续使用各自部署方式换镜像，没有后台更新或专用服务模板。

Kubernetes Server 的自动部署入口是部署主机独立端口上的仓库 Workflow runs Webhook，
事件保存本地文件，不要求主机访问集群 PostgreSQL，详见 [Server 更新](server-update.md)。
它与下文业务 GitHub App Webhook 的端口、secret 和持久化路径分开配置。

### Skills 与 MCP 继承

Amp/Codex 的 INITIAL、REVISION resume 和无 session 的 start fallback 都沿用 worker 专用
账号、HOME、原生配置位置和任务 cwd。skills/MCP 由各 CLI 按原生规则发现；不复制 controler、
当前对话或其他主机的配置，不分发 skills，也不挂载个人 HOME。所需配置和文件须事先放在
worker 身份可访问的位置。Amp 不再提供替代用户配置的 `--settings-file`，保留
`AMP_SETTINGS_FILE` 和 `.amp/settings.json[c]`；Codex 保留原有 HOME/CODEX_HOME 配置入口。
恢复原生配置也会恢复其中的工具和插件策略，不能再依赖旧 worker 的固定工具白名单。

两个后端继承自定义环境变量（如 `EXAMPLE_MCP_TOKEN`），但先清除 `AGENTFLOW_*`、`GH_*`、
`GITHUB_*`、`GIT_*`、`SSH_*`，仅保留 Git 作者/提交者的 NAME、EMAIL；清除
`AMP_CURRENT_THREAD_ID`、`AMP_THREAD_ID`、`CODEX_THREAD_ID`、`CLAUDECODE` 等父会话状态。
随后注入本轮 assignment 的 Git/gh/MCP 能力；这些保留名称不能用作自定义 MCP 凭据。
需要 GitHub 认证的自定义 MCP 应使用专用凭据配置，不能依赖原样继承个人 `GH_TOKEN`。
环境过滤不改变独立 VCS 核验的最小环境，也不能阻止 full-access agent 读取磁盘或启动其他程序。

`flow` 是 worker 保留的 MCP 名称。Amp 通过 `--mcp-config` 整项覆盖它，其他 server 不变：
INITIAL 使用当前 endpoint 和 token 引用；无当前 broker 的 REVISION/fallback 使用
`http://127.0.0.1:0/mcp` 替换旧 endpoint，并移除旧 token。此路径沿用不可连接的端口，
没有设置原生 `disabled` 字段：CLI 会重试并显示 `flow` 连接错误，其他 MCP
仍可连接。Codex 使用 `enabled=false`。agy 在附加目录写入本轮配置，没有授权时将该条目标为 `disabled`。agy 1.5.20 仍可能向项目或用户配置中的同名服务发送初始化和工具列表请求，请将 `flow` 名称专用于 Worker。

Codex 对本轮注入的 `flow` 工具设置 `default_tools_approval_mode="approve"`，避免非交互
`exec` 取消需要确认的调用。此设置只针对内置 `flow`，不改变交付校验、其他 MCP 的审批或
Codex 全局审批策略。配置损坏、缺凭据或必要工具被禁止时，worker 不扩大权限或重放未知执行。
运维仍须核查 [managed settings](https://ampcode.com/docs/cli/settings#managed-settings)、
账户插件及服务端 MCP。CLI 列表不是运行期权限证明，旧 Amp thread 是否保留创建时工具限制
尚未完成模型执行验收；升级不会主动重写旧 thread。
自定义变量、配置文件和第三方工具输出中的秘密不保证被现有脱敏识别；只注入所需凭据，
不要记录整份环境或 MCP headers，仍须专用账号、容器或 VM 隔离。
更新并重启空闲 worker 后生效，无数据迁移；回退仅恢复原启动策略，不改写原生配置。

### 仓库准备与执行位置

- 不需要提前登录个人 gh 或复制 controler token。控制端只为本次编码任务的目标仓库签发安装令牌；Worker 在启动或恢复 Agent 时传入本轮 Git/gh 环境。
  App 需授权该仓库且具备 Contents write；worker 不持有 App 私钥，不新增 PR/Issue 权限。
  PR 仍经本地 MCP `open_pr` 提交交付意图，由 controler 在结果通过校验后创建或复用。
- INITIAL 自动 clone 缺失/空的 `<worker_root>/repos/<owner>/<repo>`，使用任务的基线分支及
  remote。每次新分配位置前，已有 seed 使用本轮任务凭据 fetch 远端 `base_branch`，完整副本
  与临时 worktree 都从本次固定的远端提交开始；未推送的 seed 提交不作为新任务基线。
  同步只更新 Git 对象库的私有 ref，不移动 seed checkout、本地分支、remote-tracking refs
  或 jj bookmarks，兼容 Git 和 colocated/non-colocated jj 完整副本。fetch 失败时不回退旧代码，
  也不修改位置的绑定与代次；修复后可重试同一分配。重复确认进行中 Flow 的原绑定不刷新，
  REVISION 沿用其 PR 分支准备流程，不切换到 INITIAL 基线。
  空远端、缺分支、非空非仓库目录、symlink、缺 gh 或无法取得有效凭据均在编码前失败。SSH remote
  不在当前核验范围内，使用不含凭据的 HTTPS URL。项目依赖、LFS/submodule 另行准备。
- 执行目录位于 `<worker_root>/workspaces/<owner>/<repo>/<slot_id>`；
  `worker.sqlite3` 的 KV 表保存工作区库存，执行表按 Flow 保存分配代次、终态和停止证据。
  旧文件须在启动前[离线迁移](../architecture/worker-storage.md#迁移与验证)。启动时 worker 持有 root 锁，从 SQLite 恢复。
  旧文件保留升级时的内容，回退前需核对升级后的执行和外部操作。[迁移与存储清单](../architecture/worker-storage.md)
  不要编辑、删除清单后让程序重新接管现有目录。准备中断、未知内容和损坏清单需要人工核查；
  没有实际 checkout 的失败 clone 可安全重试，已执行或未知状态不会自动重放。
- `AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT` 默认 2、最小 1，启动时读取；完整副本、临时
  worktree、准备/清理中和隔离位置共同计数，seed 不计入，各仓库独立计数。降低上限不会删除
  既有位置；原 Flow 可继续，数量回落前不扩容。完整副本归档返回 `released` 并保留目录和
  ignored 依赖/构建缓存；worktree 返回 `removed`，经 Git 注销后删除。`flow show` 会注明目录保留。
- `AGENTFLOW_WORKER_WORKSPACE_BUDGET_BYTES` 默认 20 GiB，按所有受管仓库工作区普通文件的逻辑字节数计算。新代次初始化已有槽位时检查预算，超额时仅回收该槽位中可识别且被 Git 忽略的编译和测试产物。设为 0 时尽量清除该槽位的全部候选产物。归档和后台资源上报不触发清理。共享快照与接收件独立留存，需要单独监控磁盘占用。
- `AGENTFLOW_WORKER_EXECUTION_LIMIT` 为正整数，默认 10。每个 Worker ID 下所有仓库共享执行名额。
  Worker 启动时读取，注册时上报。调低后保留已有执行，等占用低于新值再领取。等待输入或评审
  的 Flow 只保留工作区。独立推理不占执行名额。升级至协议 v66 时请同步升级控制端与 Worker。
- controller 按等待任务发送仓库库存需求，worker 先创建并登记受管目录；没有库存时 job 排队。
  派发直接选择 `(worker_id, workspace)`，同一 worker 可在不同位置同时执行多个 job。
  配置为 3 时，同仓库最多三个 Flow 绑定；review 保留位置，同 Flow 的后续 job 串行。
- Git worktree 共享对象库，不共享可写依赖目录。tracked 修改、未知非 ignored 文件、进行中的
  VCS 操作或基线会覆盖缓存时拒绝复用，不使用 reset/clean 丢弃内容。jj 完整副本可复用；
  溢出要求独立 Git seed，只准备 Git worktree，不复制 `.jj`。本策略不提供总字节配额或后台 GC。
- Agent 运行途中令牌不会改变，长任务的第一次 push 可能因过期失败。等本轮返回后，Worker 按令牌的到期时间换发；交付未完成时，在原工作区用新环境恢复原会话。任务已停止、已结束、已改派或租约过期时拒绝换发。直接运行绝对路径 `gh` 也会继承本轮令牌；仍须专用账户/容器/VM 隔离。

取消时先持久保存停止证据，再清理受管 workspace 的未提交修改和未跟踪文件；原 copy/worktree、
已推送 commit 和 ignored 缓存保留。成功后才发送 `ExecutionStopped`，
清理或 manifest 提交失败时保留控制面绑定并重连重试，不增加 ACK 字段或清理完成回执。
收到业务 ACK 后将 job/token 结清凭据写入 pool，并上报下一代库存，位置才允许交给其他 Flow。
旧停止重放仍核对下一任务；已 dispatch 却缺 journal 的普通任务明确失败，不自动重跑。
取消期间确认合并时，数据库将原 Flow 的独占预留交接到同位置的新 generation；ARCHIVE 核对
原 journal 和清理凭据后使用该目录。不能改用其他目录，也不能让新 Flow 抢占此交接。

当前协议为 v25，使用 journal v5 / 执行结果 ResultInbox v1 / workspace manifest v3；Control 本地归档通知使用 ResultInbox v2。
文件链接扩展新增 `worker_file_links` 表；本地路径只保存在 worker root 的私有注册表中，接口见[Worker 文件链接](../plan/worker-file-links.md)。
本版允许从持久任务内容创建无 Issue Flow；六态库启动幂等增加输入列及二选一约束。
出现 NULL Issue 记录后旧程序不可直接读取，即使已归档也不能直接降级；须前向修复或按备份整体恢复。
升级前停写并备份数据库和 worker root，核对真实 workspace 身份；旧 workers 单列主键会被启动
检查拒绝，不猜造位置、不自动迁移。Flow 四态迁移工具只处理 Flow 状态，不能替代 workspace 迁移。
涉及协议或 journal 格式变更时，由操作者协调
serve/worker 使用同一 commit 或对应镜像升级；更新器不检查或等待 Worker 升级。
不混跑旧协议。受限 journal v4 / 内嵌回执 v14–v15 只读转换，正常保存才写 v5；
在没有活跃/未知执行且归档与停止 ACK 完成后升级两端。
保留旧数据作人工核查，不将旧 per-Flow 目录迁入池，详见[升级说明](../operations/upgrade.md)。

## 3. 配置 Cloudflare 入口

需要一个由 Cloudflare 管理的域名。按 [官方建隧道说明](https://developers.cloudflare.com/tunnel/features/locally-managed-tunnels/create-local-tunnel/)
安装 cloudflared；macOS 可用 `brew install cloudflared`。在能访问本机 serve 的部署账号下执行：

```bash
cloudflared --version
cloudflared tunnel login
cloudflared tunnel create agentflow
```

记录输出的隧道 UUID 和 credentials JSON 路径。创建独立文件 `~/.cloudflared/agentflow.yml`，
替换以下 UUID、绝对路径和域名；凭据由 cloudflared 使用，不交给 worker：

```yaml
tunnel: YOUR-TUNNEL-UUID
credentials-file: /absolute/path/to/YOUR-TUNNEL-UUID.json
ingress:
  - hostname: hooks.example.com
    path: ^/webhook$
    service: http://127.0.0.1:8000
  - service: http_status:404
```

直接使用官方命令创建 DNS、校验配置并运行，域名同样替换为自己的：

```bash
cloudflared tunnel route dns agentflow hooks.example.com
cloudflared tunnel --config "$HOME/.cloudflared/agentflow.yml" ingress validate
cloudflared tunnel --config "$HOME/.cloudflared/agentflow.yml" ingress rule https://hooks.example.com/webhook
cloudflared tunnel --config "$HOME/.cloudflared/agentflow.yml" ingress rule https://hooks.example.com/internal/workers/connect
cloudflared tunnel --config "$HOME/.cloudflared/agentflow.yml" run agentflow
```

两个路由检查应分别匹配 webhook 规则和 404 兜底。官方支持 hostname/path 匹配和末尾兜底，
详见 [配置说明](https://developers.cloudflare.com/tunnel/features/locally-managed-tunnels/configuration-file/)。
不要把整个应用的路径都转发到公网。首次联调保持三个进程的终端运行；常驻部署时再用宿主
进程管理器托管，cloudflared 的方式见 [官方服务运行说明](https://developers.cloudflare.com/tunnel/features/locally-managed-tunnels/run-as-service/)。

## 4. 验证 GitHub 接入

推送 `.github/workflows/` 前，启用 GitHub App 的 [Workflows 写权限](../architecture/github-app.md#a2-注册与最小权限)并让安装方批准。升级 serve 后，[已有 Flow](../feature-walkthroughs/continuation.md#作业失败目标没变在本轮重试) 需要换发凭据。

在 GitHub App 设置中填写 `https://hooks.example.com/webhook`，secret 与 serve 配置一致。
通过 App 的 Recent deliveries 检查测试 delivery；同时检查 serve 日志。公网检查：

```bash
curl -i -X POST https://hooks.example.com/webhook -H 'Content-Type: application/json' --data '{}'
curl -i https://hooks.example.com/healthz
curl -i https://hooks.example.com/internal/workers/connect
curl -i https://hooks.example.com/docs
```

无签名 POST 应返回 401，其余路径应返回 404。合法 GitHub delivery 预期返回 202；
202 表示事件已在 PostgreSQL inbox 持久接收，业务处理在后台完成；诊断和重试见
[Webhook inbox 运维](../operations/webhook-inbox.md)。隧道不存储离线事件，未到达系统的
事件仍需在 GitHub 核查并按需重新投递。

用 allowlist 账号在测试仓库触发 Flow，通过 `uv run agentflow flows --active` 和
`uv run agentflow flow show <FLOW_ID>` 查看进度，再验证 PR、review 和归档。
记录实际应用/cloudflared 版本、delivery ID、PR 和验收时间；不要将凭据写入验收记录。

## 5. 排障与停止

| 现象 | 核对项 |
|---|---|
| 公网入口不可达 | cloudflared 是否运行、DNS 指向、隧道连接日志 |
| 隧道返回 origin 错误 | 本机 `/healthz`、serve 监听地址与端口 |
| webhook 返回 401 | GitHub App 与 serve 的 webhook secret 是否一致 |
| webhook 返回 404 | hostname、精确 `/webhook` 路径和配置匹配顺序 |
| worker 不在线 | token、握手响应头、连接地址，以及是否错误继承了 control secret |
| 仓库缺少 AgentFlow 标签 | App 授权范围、Issues write 权限、是否暂停/归档；日志 `repository labels pending` / `inventory deferred` 的 kind、status、request ID；修复后等待重试 |
| delivery 成功但没有 Flow | allowlist、触发事件/标签、App 安装仓库及 serve 日志 |
| CodingAgent/Judge 失败 | worker 的工具链、独立认证、模型配置及 Flow 错误记录 |

前台进程用各自终端的 Ctrl-C 停止。维护前确认正在执行的 Flow，并保留数据库与 worker
持久目录；当前 `flow cancel` 尚不保证终止正在运行的 agent，不能把取消当成 drain。
本文已核对当前代码和官方文档，尚未在用户域名上执行真实部署或公网验收。
