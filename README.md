# AgentFlow

AgentFlow 是一个自托管的编码任务管理工具。给 GitHub Issue 加上 `flow` 标签，或在 Web 控制台写下需求，就能把任务交给 Codex、Amp 或 Antigravity。你在 GitHub 上评审 Pull Request（PR），决定何时合并。

每项任务称为一个 **Flow**。从看板打开 Flow 详情，就能查看原始需求、执行记录、编码会话和对应的 PR。

[快速开始](#快速开始) · [创建第一个 Flow](#创建第一个-flow) · [架构导读](docs/architecture/README.md) · [更新日志](CHANGELOG.md)

## 工作方式

1. **分配任务。** 控制端接收 GitHub 事件或控制台提交的需求，用 PostgreSQL 保存任务，等待空闲的工作端（Worker）接手。
2. **编码和测试。** Worker 在你准备的开发环境中调用编码工具、运行测试并推送分支。控制端核对远端分支后创建 PR。如果编码助手需要你先做决定，它可以暂停，等你在原 Flow 补充说明后继续。
3. **评审和合并。** 编码助手可以在同一个 PR 上回答问题、按评审意见修改代码，也可以在 CI 失败时尝试修复。你手动合并 PR 后，AgentFlow 自动归档这项工作。

## 快速开始

已经部署好 AgentFlow？直接[创建第一个 Flow](#创建第一个-flow)。如果要用容器部署，请看 [Docker / Compose](docs/deployment/docker.md) 或 [Kubernetes](docs/deployment/kubernetes.md)。升级现有实例前请先读[升级说明](docs/operations/upgrade.md)。

从源码启动需要 Python 3.12+、uv 和 PostgreSQL。构建 Web 控制台还需要 npm，推荐使用 Node.js 24。

### 1. 配置控制端

克隆仓库并安装依赖。已有源码时，在仓库根目录从第三条命令开始执行。

```bash
git clone https://github.com/b1indsight/agentflow.git
cd agentflow
uv sync --locked
cp -n env.example .env
chmod 600 .env
```

如果本机没有 PostgreSQL，可以用 `docker compose up -d postgres` 启动开发数据库。[示例配置](env.example)中的连接串与该数据库匹配。

1. 按 [GitHub App 接入指南](docs/architecture/github-app.md#a2-注册与最小权限)把 App 安装到测试仓库，配置权限、事件订阅和指向控制端 `/webhook` 的 HTTPS 地址。
2. 在 `.env` 中填写数据库连接、App ID、私钥路径和 Webhook 密钥。设置允许触发任务的用户和评审人。部署时请替换示例凭据。
3. 如果要使用控制台，按 [Cloudflare Access 指南](docs/deployment/access.md)为 `/console/` 和同源 `/api/` 配置同一个所有者账号。本地访问控制台也需要身份验证。

### 2. 启动服务

```bash
uv run python scripts/build_console.py
AGENTFLOW_HOST=127.0.0.1 uv run agentflow serve
```

不使用 Web 控制台时可以跳过第一条构建命令。保持服务运行，在另一个终端执行 `curl --fail http://127.0.0.1:8000/readyz`。返回 `ready` 表示控制端已启动并能连接数据库。

### 3. 连接 Worker

> **请隔离 Worker。** 编码工具有权执行本机命令。使用专用系统账号、容器或虚拟机，确保 Worker 无法读取控制端的 `.env`、数据库凭据和 GitHub App 私钥。

在控制端为每个新 Worker 签发一次令牌，妥善保存只显示一次的输出。

```bash
uv run agentflow worker-token --name worker-1
```

控制端自动生成 UUID 作为 Worker ID。省略 `--name` 时，显示名默认为该 UUID。升级已有部署时，请先[导入旧凭据](docs/operations/upgrade.md#导入原有-worker)，保留原来的 ID、令牌和工作目录。

在 Worker 的独立源码目录执行 `uv sync --locked`。准备 Git、GitHub CLI（`gh`）和目标项目的工具链，安装并认证所选编码工具。默认使用 Codex，其他后端可通过 `AGENTFLOW_ALLOWED_CODING_AGENTS` 启用。

要同时启用 Codex CLI 和 App Server，先升级控制端，再为 Worker 设置 `AGENTFLOW_ALLOWED_CODING_AGENTS='["codex","codex-app-server"]'` 并重启。按后端 ID 排序后，启动默认值仍为 CLI，可在新建 Flow 时选择「Codex App Server」。两个后端使用同一套 Codex 安装和登录信息，分别配置模型。App Server 每次执行启动独立的 stdio 进程，沿用现有会话历史、用量和超时设置。运行中追加的消息仍按原流程排队。两个后端可能提供同名模型，使用 Flow 工具创建子任务时，单凭模型名无法区分后端会返回 `ambiguous_model`。 参见[迁移待办清单](docs/plan/codex-app-server-todo.md)。

按[部署指南](docs/deployment/README.md#2-启动-serve-和-worker)将令牌设为 `AGENTFLOW_WORKER_TOKEN`，并在进程环境中配置 WebSocket 地址和固定的工作目录。Worker 不会自动读取 `.env`。**默认允许编码工具以 Worker 账号的权限执行命令**，启动前请隔离该账号。仅验证连接时请设置 `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。

在工作端运行 `uv run agentflow worker`，再回到控制端执行 `uv run agentflow workers`。状态为 `online` 表示连接成功。GitHub 权限和编码工具的登录状态还需在[真实环境中验证](docs/verification/m5-live-e2e.md)。

## 创建第一个 Flow

在已有 CSV 导出功能的测试仓库中，试着提交下面这条需求。

> 为 CSV 导出增加可选的 `export_date` 列，默认保持原有输出。开启后按 UTC 日期导出，并补一条跨日测试。输入 `2026-03-01T00:30:00+02:00` 时，日期应为 `2026-02-28`。

任选一个入口提交，避免重复创建任务。

- **GitHub** — 把需求写进 Issue，由允许名单中的用户添加 `flow` 标签。标签名可通过 `AGENTFLOW_TRIGGER_LABEL` 修改。
- **Web 控制台** — 打开部署地址下的 `/console/`，点击「新建 Flow」，选择已授权的仓库，粘贴需求并提交。
- **控制端 CLI** — 把需求保存为 `task.md`，将仓库名和 GitHub App 安装 ID 换成实际值，执行 `uv run agentflow flow create OWNER/REPO --installation-id 123 --content-file task.md`。

进入「待审核」后，打开 Flow 详情。如果编码助手留下了问题，直接在原 Flow 回答。如果已有 PR，检查跨日测试，再试着留言「请补一个关闭日期选项时列顺序不变的测试」。在同一个 PR 上查看答复和新提交，确认通过后手动合并。

也可以在控制端用 CLI 查看进度。将 `42` 换成实际的 Flow ID。

```bash
uv run agentflow flows --active
uv run agentflow flow show 42
uv run agentflow flow history 42
```

## 参与开发

在仓库根目录安装开发依赖并运行检查。完整测试需要 Git、jj 和独立的测试 PostgreSQL。未设置 `AGENTFLOW_TEST_DATABASE_URL` 时，依赖数据库的用例会跳过。

```bash
uv sync --locked --dev
uv run ruff check app tests
uv run mypy app tests
uv run pytest
```

数据库准备和发行包构建见[本地验证与打包](docs/verification/README.md)。修改 Web 界面时，参见[控制台开发指南](app/controler/web/README.md)。

## 更多文档

| 主题 | 文档 |
| --- | --- |
| 使用 AgentFlow | [完整示例](docs/feature-walkthroughs/README.md) · [评审与修订](docs/feature-walkthroughs/review.md) · [补充需求与重新开工](docs/feature-walkthroughs/continuation.md) |
| 配置与部署 | [部署指南](docs/deployment/README.md) · [Worker 更新](docs/deployment/worker-update.md) · [工作区 Skills](docs/feature-walkthroughs/workspace-skills.md) |
| 日常维护 | [运维手册](docs/operations/runbook.md) · [取消与停机](docs/operations/cancel-drain.md) · [升级与恢复](docs/operations/upgrade.md) |
| 工作原理 | [模块地图](docs/architecture/components.md) · [评审流程](docs/architecture/review-loop.md) · [Flow MCP 工具](docs/architecture/derivable-flows.md#当前可用的-flow-mcp-工具) |
