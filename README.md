# AgentFlow

**自托管的编码 Agent 编排服务：把 GitHub Issue 交给 AI 编码，在 PR 里审核结果。**

[![CI](https://github.com/b1indsight/agentflow/actions/workflows/ci.yml/badge.svg)](https://github.com/b1indsight/agentflow/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue)
![Status: early development](https://img.shields.io/badge/status-early%20development-orange)

AgentFlow 把一个 GitHub Issue 或一段任务描述交给 Codex、Amp 或 Antigravity CLI 等编码 Agent。Worker 在独立环境中编码并推送分支，服务端核验后创建 PR。你在 GitHub 上像审核同事的代码一样审核，Worker 根据反馈修订；人工合并后，Flow 自动归档。看板、执行记录和时间线都在 Web 控制台查看。

> [!NOTE]
> 项目处于早期开发阶段（`0.0.x`），配置、数据库和控制端与 Worker 之间的协议仍可能出现不兼容的变化。已有实例升级前请先阅读[升级说明](docs/operations/upgrade.md)。真实 GitHub App、编码服务与目标部署的完整闭环仍待[环境验收](docs/verification/m5-live-e2e.md)。

## 目录

- [特性](#特性)
- [工作原理](#工作原理)
- [快速开始](#快速开始)
- [使用](#使用)
- [部署](#部署)
- [文档](#文档)
- [开发](#开发)
- [安全](#安全)
- [常见问题](#常见问题)
- [参与贡献](#参与贡献)
- [许可证](#许可证)

## 特性

- **两种入口**：给 Issue 添加 `flow` 标签即可触发；也可以在 Web 控制台直接提交任务，无需先建 Issue。
- **多种编码后端**：Worker 可启用 Codex、Amp 或 Antigravity CLI（`agy`）。创建 Flow 时可选择后端和模型。
- **评审闭环**：PR 上的评审意见会整理成修订任务。Worker 在原会话和工作区继续修改，并在原评论线程回复。
- **人工决定合并**：AgentFlow 只负责创建和修订 PR。是否合并由人和仓库的审核规则决定，合并后 Flow 自动归档。
- **控制端与工作端分离**：控制端保管 GitHub App 私钥和数据库。Worker 通过经过认证的 WebSocket 主动连接控制端，推送时只使用短期凭据。
- **可恢复**：任务、分配和执行结果都写入 PostgreSQL。服务或 Worker 重启后从记录恢复，已经交回的编码结果不会重新执行。
- **Agent 之间分派任务**：编码 Agent 可以通过 Flow MCP 工具创建新 Flow、向其他 Flow 追加任务，或暂停并等待人工输入。
- **Web 控制台和 CLI**：提供看板、会话历史和文件预览，也可以在命令行查看、取消或重试 Flow。

## 工作原理

```mermaid
flowchart LR
    GH["GitHub：Issue / PR"] -- Webhook --> S["控制端 agentflow serve"]
    UI["Web 控制台"] -- "HTTPS（Cloudflare Access）" --> S
    S <--> DB[("PostgreSQL")]
    S -- "核验分支、创建 PR、回复评论" --> GH
    W["工作端 agentflow worker"] -- "认证 WebSocket（主动连接）" --> S
    W -- "推送分支" --> GH
    W --- A["Codex / Amp / agy"]
```

- **控制端**（`agentflow serve`）接收 GitHub Webhook 和控制台请求，把业务状态写入 PostgreSQL，并通过 GitHub App 核验分支、创建 PR 和回复评论。
- **工作端**（`agentflow worker`）主动连接控制端，接到任务后在本机仓库中调用编码 Agent，然后推送分支。两端可以部署在同一台机器上，也可以分开部署。

一项任务的生命周期：

1. **触发**：Issue 添加标签，或从控制台提交任务。没有空闲 Worker 时任务会排队。
2. **编码**：Worker 在分配的工作区中运行编码 Agent，然后推送工作分支。
3. **创建 PR**：控制端核验推送的提交后创建 PR，并请求配置的审核人审核。
4. **修订**：审核人在 PR 上留言或请求修改，Worker 在原会话中继续修订。
5. **归档**：PR 由人工合并后，Flow 自动归档。归档后可以在原 Flow 上重新开工。

文档中常见的三个术语：**Flow** 指一项完整的工作；**Attempt** 指 Flow 的一次开工；**Job** 指一次具体执行，例如首次编码或一轮修订。详见[架构导读](docs/architecture/README.md)和[控制端与工作端的分工](docs/architecture/overview.md)。

## 快速开始

已经有部署？直接跳到[创建第一个 Flow](#创建第一个-flow)。

### 前置要求

| 组件 | 要求 |
|---|---|
| 服务端 | Python 3.12+、[uv](https://docs.astral.sh/uv/)、PostgreSQL |
| Web 控制台 | 从源码构建时需要 Node.js 24；安装已构建的发行包则不需要 |
| GitHub | 一个已安装到目标仓库的 [GitHub App](docs/architecture/github-app.md) |
| Worker | Git、gh，以及已完成认证的 Codex CLI、Amp CLI 或 Antigravity CLI 中的至少一个；仓库使用 jj 时还需安装 jj |

想用容器部署，请看 [Docker / Compose](docs/deployment/docker.md) 或 [Kubernetes](docs/deployment/kubernetes.md)。

### 1. 安装并配置服务端

在源码根目录运行：

```bash
uv sync --locked
docker compose up -d postgres   # 仅用于本地开发；已有数据库可跳过
cp -n env.example .env
chmod 600 .env
```

编辑 `.env`，至少填写以下配置。不要在对外部署中使用示例凭据。

| 配置 | 说明 |
|---|---|
| `AGENTFLOW_DATABASE_URL` | PostgreSQL 连接串 |
| `AGENTFLOW_GITHUB_APP_ID`、`AGENTFLOW_GITHUB_PRIVATE_KEY_PATH` | GitHub App ID 和私钥文件路径 |
| `AGENTFLOW_GITHUB_WEBHOOK_SECRET` | Webhook 签名密钥 |
| `AGENTFLOW_ALLOWLIST` | 允许触发任务的 GitHub 用户，逗号分隔 |
| `AGENTFLOW_REVIEWERS` | 需要请求审核的 PR 审核人，留空则不请求 |
| `AGENTFLOW_WORKER_TOKENS` | 允许连接的 Worker ID 和 token（JSON）；每个 Worker 使用独立的 ID 和 token |
| `AGENTFLOW_ACCESS_ISSUER`、`AGENTFLOW_ACCESS_AUDIENCE`、`AGENTFLOW_ACCESS_OWNER_EMAIL` | Cloudflare Access 配置；三项都留空时，控制台和用户 API 处于禁用状态 |

全部配置项见 [`env.example`](env.example) 和[部署指南](docs/deployment/README.md)。

### 2. 启动服务和控制台

按 [Cloudflare Access 接入说明](docs/deployment/access.md)为 `/console/` 和同源的 `/api/` 配置同一条 owner 策略。没有 Access 身份时，即使在本机也打不开看板。

```bash
uv run python scripts/build_console.py
AGENTFLOW_HOST=127.0.0.1 uv run agentflow serve
```

### 3. 连接 Worker

在专用账号、容器或 VM 中安装 Git、gh 和编码 CLI，并完成认证。通过进程环境变量设置 Worker 配置（Worker 不会读取 `.env`），然后启动：

```bash
export AGENTFLOW_WORKER_ID=worker-1
export AGENTFLOW_WORKER_TOKEN='与服务端 AGENTFLOW_WORKER_TOKENS 中登记的一致'
export AGENTFLOW_SERVE_WS_URL=wss://agentflow.example.com/internal/workers/connect
export AGENTFLOW_WORKER_ROOT=~/.agentflow/workers/worker-1
export AGENTFLOW_ALLOWED_CODING_AGENTS='["codex"]'   # 可选 codex、amp、agy
uv run agentflow worker
```

回到服务端，确认 Worker 已注册：

```bash
uv run agentflow workers
```

> [!IMPORTANT]
> 显示已连接只说明通信正常。开启编码权限前，请确保 Worker 读不到服务端的 `.env`、数据库凭据和 GitHub App 私钥。完整的隔离和环境变量说明见[部署指南](docs/deployment/README.md)。

### 创建第一个 Flow

- **从控制台创建**：用 owner 身份打开部署地址的 `/console/`，点击「新建 Flow」，选择已授权的仓库，然后输入任务（最多 32 KiB UTF-8）。如果提交后连接中断，先刷新看板核对，避免重复创建。
- **从 GitHub 创建**：配置好 [Webhook](docs/architecture/github-app.md) 后，由 allowlist 中的用户给目标仓库的 Issue 添加 `flow` 标签（标签名可配置）。

打开 Flow 详情可以查看执行记录、时间线和 PR，然后在 PR 上审核、留言或请求修改。想完整跟一遍任务流程，请看[功能走查](docs/feature-walkthroughs/README.md)。

## 使用

### 命令行

在能访问数据库的服务端运行（将 `42` 换成实际的 Flow ID）：

```bash
uv run agentflow flows --active      # 列出未结束的 Flow
uv run agentflow flow show 42        # 查看 Flow 详情
uv run agentflow flow history 42     # 查看 Flow 时间线
uv run agentflow flow retry 42       # 重试失败的任务
uv run agentflow flow cancel 42      # 取消 Flow
uv run agentflow workers             # 查看 Worker 状态
uv run agentflow --help              # 查看全部命令
```

Flow 受阻、取消、重试和停机的处理方法见[运维手册](docs/operations/runbook.md)和[取消与停机](docs/operations/cancel-drain.md)。

### Flow 生命周期

- 归档后可以在原 Flow 上重新开工。重新打开 Issue 或 PR 不会自动启动编码。
- 首次编码推送分支后，Agent 可以调用 `request_user_input(message)` 结束当前 Job，此时不创建 PR。Flow 会在审核栏保留待处理的说明，没有新输入就不会再派发任务。你可以直接在控制台以成功或废弃归档，也可以通过现有输入入口提交新指令或委托工作的结果；新 Job 会在原会话和工作区继续。

### Flow MCP 工具

编码 Agent 在执行期间通过 Worker 提供的 Flow MCP 服务交付结果或分派工作。首次编码和修改已有 PR 时都可以使用 `create_flow` 和 `send_coding_command`：

| 工具 | 作用 |
|---|---|
| `open_pr(title, body)` | 首次编码时使用：核验已推送的工作分支，然后创建或复用对应的 PR |
| `request_user_input(message)` | 结束当前 Job，不创建 PR，等待人工输入（见上文） |
| `search_flows` | 首次编码时使用：搜索当前仓库的 Flow |
| `create_flow(task_content, base_branch=None, model=None)` | 在当前仓库创建文本任务，返回 `flow_id` |
| `send_coding_command(flow_id, instruction)` | 按 ID 向可写的 Flow 追加编码任务，支持跨仓库和跨 GitHub App 安装 |

使用 `create_flow` 时注意：

- `base_branch` 指定新 Flow 的基准分支，例如 `"release/1.x"`。省略时以当前 Flow 的工作分支为基准，请先把该分支推送到远端。新 Flow 的工作分支名仍由模型根据新任务生成。
- `model` 接受控制台模型目录中的完整 ID，例如 `create_flow(task_content="修复登录失败", model="gpt-6.1-sol")`；省略时沿用 Worker 的默认设置。
- 控制端按在线 Worker 报告的模型 ID 精确匹配编码后端。没有匹配时返回 `model_not_available`，多个后端同名时返回 `ambiguous_model`，两种情况都不会创建 Flow。
- 选定的后端和模型保存在当前 Attempt 中，准备阶段的任务继续使用辅助模型。

`create_flow` 和 `send_coding_command` 成功时都会返回已接收任务的 Flow ID，此时任务可能仍在排队。连接中断后，请先核对看板和任务记录，避免重复提交。

## 部署

| 方式 | 文档 |
|---|---|
| 直接运行进程 + Cloudflare Tunnel | [部署指南](docs/deployment/README.md) |
| Docker / Compose | [docs/deployment/docker.md](docs/deployment/docker.md) |
| Kubernetes | [docs/deployment/kubernetes.md](docs/deployment/kubernetes.md) |
| 控制台访问控制 | [Cloudflare Access](docs/deployment/access.md) |
| 更新服务端 / Worker | [服务端更新](docs/deployment/server-update.md) · [Worker 更新](docs/deployment/worker-update.md) |
| 监控、备份与恢复 | [可观测性](docs/operations/observability.md) · [备份与恢复](docs/operations/backup-restore.md) |

`deploy/` 目录提供 Docker、Kubernetes、systemd 和监控的示例配置。`/healthz` 表示 HTTP 进程可以响应；`/readyz` 还会检查启动状态和数据库连接。

## 文档

| 想了解什么 | 入口 |
|---|---|
| 安装、隔离和更新 Worker | [部署与配置](docs/deployment/README.md) · [Worker 更新](docs/deployment/worker-update.md) |
| 处理 Flow 受阻、取消、重试或升级 | [运维手册](docs/operations/runbook.md) · [取消与停机](docs/operations/cancel-drain.md) · [升级与恢复](docs/operations/upgrade.md) |
| 项目如何运作 | [架构导读](docs/architecture/README.md) · [模块地图](docs/architecture/components.md) · [评审循环](docs/architecture/review-loop.md) |
| 跟着一次任务从提出需求走到归档 | [功能走查](docs/feature-walkthroughs/README.md) |
| 设计提案和历史决策 | [功能记录](docs/plan/README.md) · [架构决策](docs/architecture/decisions.md) |
| 版本变更 | [CHANGELOG](CHANGELOG.md) |

## 开发

### 项目结构

```text
app/
├── cli.py            # agentflow 命令行入口
├── controler/        # 控制端：HTTP / Webhook、工作流、Worker 网关、评审处理
│   └── web/          # Web 控制台前端
├── worker/           # 工作端：执行器、工作区，以及 Codex / Amp / agy 适配器
├── github/           # GitHub App 认证和 API 资源
├── persistence/      # PostgreSQL 存储和事务
├── contracts/        # 控制端与 Worker 之间的版本化协议
├── domain/           # 领域模型和纯工作流决策
├── communication/    # 连接层通信
├── plugins/          # pluggy 插件钩子
└── telemetry/        # 日志和指标
deploy/               # Docker、Kubernetes、systemd、监控配置
docs/                 # 架构、部署、运维、走查和功能记录
scripts/              # 控制台构建、迁移和冒烟脚本
tests/                # pytest 测试
```

### 本地检查

完整的 Python 测试需要 Git、jj 和一个独立的测试 PostgreSQL 数据库（不要使用生产库）：

```bash
uv sync --locked --dev
uv run ruff check app tests
uv run mypy app tests
docker compose up -d postgres
AGENTFLOW_TEST_DATABASE_URL=postgresql://agentflow:agentflow@127.0.0.1:5432/agentflow uv run pytest
```

未设置 `AGENTFLOW_TEST_DATABASE_URL` 时，数据库相关用例会被跳过。打包、前端单测和开发服务器的用法见[本地验证](docs/verification/README.md)和[控制台开发](app/controler/web/README.md)；界面改动请遵循[前端样式指南](docs/STYLE_GUIDE.md)。

## 安全

- Codex、Amp 和 agy 都以完全访问权限执行。AgentFlow 不会拦截编码进程访问文件或网络，隔离需要由部署层提供，例如专用 OS 账号、容器或 VM。
- Worker 必须与控制端的 `.env`、数据库凭据、GitHub App 私钥和隧道凭据隔离。只换终端或换目录不等于账号隔离。
- 只对公网开放 Webhook；控制台和用户 API 应放在 [Cloudflare Access](docs/deployment/access.md) 之后。
- 凭据管理见[凭据说明](docs/operations/credentials.md)。

## 常见问题

**每个 Job 都会加载 `AGENTS.md` 吗？**
Worker 不会把仓库指令文件的内容加入 Job 提示，这些文件由 [Codex](https://developers.openai.com/codex/guides/agents-md) 或 [Amp](https://ampcode.com/docs/customize/agents-md) 按各自的规则加载。如果仓库只使用 `CLAUDE.md`，需要在 Codex 中把它配置为备用文件名。

**为什么有些已归档的 Flow 标着「历史记录 · 只读」？**
这些是在当前版本升级之前归档的 Flow，保留原链接，但只能查看。升级后新建的 Flow 不受此限制，归档后仍可重新开工。

**任务提交后一直没有开始？**
没有空闲 Worker 时任务会排队。先用 `uv run agentflow workers` 确认 Worker 在线，再按[运维手册](docs/operations/runbook.md)排查。

## 参与贡献

欢迎提交 Issue 和 Pull Request。

- 提交信息和 PR 标题遵循 [Conventional Commits](https://www.conventionalcommits.org/)，例如 `fix(worker): ...`、`docs: ...`。
- 新功能或较大的改动请先在 [`docs/plan/`](docs/plan/README.md) 写功能记录，就设计达成一致后再实现；小改动可以直接提交 PR。
- 提交前请运行上文的本地检查。用户可见的行为变化需同步更新对应文档和 [CHANGELOG](CHANGELOG.md)。

## 许可证

本仓库目前尚未附带开源许可证文件。添加 `LICENSE` 之前，代码的使用、修改和分发不授予任何许可。
