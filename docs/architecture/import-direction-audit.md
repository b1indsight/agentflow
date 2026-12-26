# 模块依赖方向与包分层状态

当前 `app/` 的全部 Python 模块（含包入口和函数内 `import`）在运行时均无模块级循环依赖，且顶层包、`app/controler/*` 子包、`app/worker/*` 子包均不存在双向运行时依赖。上述约束由 [边界测试](../../tests/test_boundaries.py) 持续守护。

下文 `A → B` 表示 A 在运行时导入 B。

## 顶层包单向分层

| 包 | 职责 | 允许依赖的内部包 |
| --- | --- | --- |
| `app/github` | 离线 GitHub 资源模型、错误/退避与惰性 SDK 操作（独立底层包） | 无（不依赖其他 `app.*` 包） |
| `app/domain` | 核心领域实体、纯业务策略与端口协议 | `app.github` |
| `app/contracts` | 跨进程协议（`protocol/` 按子协议拆为 `common` → `execution`/`tools`/`inference`/`workspace`/`queries` → `messages`）、回执、控制台与会话/文件契约 | `app.domain`、`app.github` |
| `app/communication` | 通用连接会话、消息分发、网关与请求应答 | `app.contracts` |
| `app/persistence` | PostgreSQL 连接池、表结构与领域仓储 | `app.domain`、`app.contracts`、`app.github` |
| `app/plugins` | Pluggy 生命周期钩子与内置插件 | `app.domain` |
| `app/telemetry` | 通用日志（无内部依赖）与控制端 Prometheus 指标 | `metrics.py` 依赖 `app.domain`、`app.persistence` |
| `app/releases.py` | 公开镜像/发布版本校验与有界 2 MiB GitHub JSON 拉取（`fetch_github_json`，供自身与 `worker/self_update.py` 共用） | 无 |
| `app/worker` | 工作端运行时、本地状态、工作区/VCS、编码后端、执行与传输 | `app.communication`、`app.contracts`、`app.domain`、`app.telemetry.logging`、`app.releases` |
| `app/controler` | 控制端运行时、HTTP/WS 入口、控制台服务、事件、对账、评审与工作流 | `app.communication`、`app.contracts`、`app.domain`、`app.github`、`app.persistence`、`app.plugins`、`app.telemetry`；仅装配入口 [`runtime.py`](../../app/controler/runtime.py) 桥接 [`app.worker.local_inference`](../../app/worker/local_inference.py) |
| `app/cli.py` | CLI 进程入口与命令装配 | 按命令惰性导入控制端/工作端入口 |

## 控制端与工作端内部子包单向分层

- **控制端 `app/controler/`**：
  - 基础模块：`config.py`、`tasks.py`、`access.py`
  - 业务与后台层：`review` → `workflow` → `events` / `reconciliation` / `workers` → `console`（仅 `events.py` 与 `sync.py`，不依赖 `fastapi` 或 `runtime.py`）
  - 装配入口：`runtime.py`
  - HTTP 接入层：`http/`（`api.py`、`console.py`），单向依赖 `runtime.py` 及对应业务服务。
- **工作端 `app/worker/`**：
  - `errors.py`、`async_utils.py`：共享异常（含 `WorkerStartupError`、`WorkerProtocolError`、`VcsVerificationError`）与异步不可中断收尾（`shield_join`，支持可选 `on_cancel` 回调）叶子模块（均无内部依赖）
  - `history_redaction.py`：共享历史文本/字段/条目脱敏与 `tool_summary` 规则（供 `state/history.py` 与 `agents/codex` 单向共用）
  - `state/`：纯本地 SQLite 存储与持久化记录（仅依赖 `worker.errors`；工作区清单校验与 KV 键常量归口至 `inventory.py`，`database.py` 保留兼容重导出）
  - `workspace/`：工作区清单和实时句柄（`workspaces.py`）、底层 VCS 命令与共享孤立裸仓（`vcs_cmd.py`，复用 `worker.async_utils.shield_join`）、种子与检出维护（`checkout.py`）、交付上下文与结果校验/冲突探测（`vcs.py`）、差异预览（`workspace_diff.py`）、凭据（`credentials.py`，不再依赖 `app.contracts.input_images`）、Git 身份（`git_identity.py`）、Skill（`skill.py`）、产物回收（`artifacts.py`）和目录描述符遍历（`filesystem.py`，复用 `shield_join`），内部零跨模块私有导入且严格单向依赖（仅依赖 `worker.errors`、`worker.async_utils`、`worker.state`）
  - `agents/`：编码 Agent 抽象接口、`CliCodingAgent` 共享执行信封与任务图片落盘（`base.py`）、CLI 进程（复用 `shield_join` 且统一 `stream_stdout`）/权限/模型目录/历史工具（`history_store.py` 复用 `shield_join`、`history_links.py` 由 `_spans` 专注文本目标并在 `_prepare` 合并内联媒体且短路纯文本条目）及相互隔离的 `agy`（`parse_agy_session_id` 归口 `agy/history.py`）、`amp`（`_AmpStream` 单遍流解析与 `_RepairBuilder` 修复引擎）、`bub`、`codex`（实时/回放拆离转换器与 `codex/history.py` 无存储耦合分页及初始模型设置读取）后端（仅依赖 `worker.errors`、`worker.async_utils`、`worker.history_redaction`、`worker.state`、`worker.workspace`）
  - `execution/`：任务执行编排、编码提示词、生命周期与本地 MCP 工具服务（仅依赖 `worker.errors`、`worker.async_utils`、`worker.state`、`worker.workspace`、`worker.agents.base`，不依赖具体后端与 `transport`）
  - `transport/`：共享连接就绪态与封包辅助（`framing.py`）、控制端-工作端会话回调（`state.py`、`business.py`、`inference.py`、仅在 `execute=True` 时挂载的 `workspace.py`）与连接/出站 RPC 客户端（`client.py`，持有 `Gateway`、`WebSocketTransport` 与重连循环；整个包不依赖 `worker.agents`）
  - 顶层装配与进程入口：`runtime.py`（装配根与执行/能力注册表）、`local_inference.py`、`config.py`、`health.py`、`self_update.py`、`cli.py`。

## 已解除的历史回引与循环

- **GitHub 资源与领域层**：`PushCapability` 与 `ProjectStatus` 归入 `app/github`（`domain.models` 保留 `PushCapability` 领域重导出），`review_threads.py` 并入 `threads.py`，消除了 `domain ↔ github` 双向包依赖以及 `review_threads ↔ threads` 模块循环。
- **本地推理与工作端**：原 `app/inference/` 拆解并归位：`transport.py` 移入 `app/worker/transport/inference.py`，`local.py` 移入 `app/worker/local_inference.py`，消除了 `inference ↔ worker` 双向依赖。
- **消息与文件边界**：编码后端和历史工具直接使用 `contracts.turn_content` 的 CDATA 操作。工作区包不依赖编码模板。文件传输、历史附件和产物清理共用 `workspace.filesystem.open_directory`。
- **Worker 后端依赖**由[边界测试](../../tests/test_boundaries.py)约束。`transport` 通过 Runtime 调用 Agent，`agents` 不导入 `app.communication` 或 `anyio`。共享历史代码用 [AmpAttachmentURL](../../app/worker/agents/history_file.py) 校验附件，下载能力留在 Amp。单独导入 Codex 不加载 Amp 或 `ijson`，只有大记录恢复需要流式解析器。
- **工作端内部回引**：提取 `app/worker/errors.py` 并拆分 `workspace/` 与 `agents/`，将 `history_links.py` 移出 `state/`、将 `mcp.py` 移入 `execution/`，消除了 `credentials → inventory → vcs → credentials` 三模块运行时循环及 4 对子包双向依赖；第二轮单元 2 进一步将 `workspace/vcs.py` 单向拆分为 `vcs_cmd.py` → `checkout.py` / `vcs.py`（消除 8 处跨模块私有导入与 `merge_conflict`/`workspace_diff` 孤立裸仓配置漂移），并将 `write_images()` 从 `workspace/credentials.py` 迁入 `agents/base.py`，由[边界测试](../../tests/test_boundaries.py)禁止 `worker/workspace` 导入 `app.contracts.input_images`。
- **控制端控制台 HTTP 回引**：将 `api.py` 与 `console/api.py` 统一收归 `app/controler/http/`，消除了 `console ↔ runtime` 双向依赖。
- **跨进程协议按子协议拆包**：原单文件 `app/contracts/protocol.py` 拆分为三层无环包 `app/contracts/protocol/`（`common` → 相互隔离的 `execution`、`tools`、`inference`、`workspace`、`queries` → 顶层消息封包与联合解析 `messages`），`__init__.py` 保持轻量，调用方按需直连子协议模块。

## 保留的特殊边（非运行时静态导入环）

- **仅类型检查阶段（`TYPE_CHECKING`）**：[`worker.transport.business`](../../app/worker/transport/business.py) 和 [`worker.transport.state`](../../app/worker/transport/state.py) 在 `TYPE_CHECKING` 块中标注 `WorkerRuntime` 参数类型；运行时不执行导入。
- **Worker 自更新动态校验**：[`worker.self_update`](../../app/worker/self_update.py) 在更新校验时通过 `importlib.import_module` 核对 `app.cli`、`app.releases`、`app.worker.cli` 的安装路径与 wheel `RECORD` 一致。
- **子进程隔离边界**：[`worker.agents.bub`](../../app/worker/agents/bub/__init__.py) 以 `python -I -m app.worker.agents.bub` 启动隔离进程，仅 `__main__.py` 导入 `bub` SDK。
