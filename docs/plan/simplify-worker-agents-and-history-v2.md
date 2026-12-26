# 简化 Worker 的 Agent 驱动与历史子系统（第二轮）

**目标**

在首轮三单元简化（[#413](simplify-worker-workspace-and-transfer.md)、[#414](worker-execution-state-and-sqlite-v10.md)、[#415](simplify-worker-agents-and-history.md)）、#416 只读 `run_ask` 隔离，以及第二轮单元 1（[Flow #293 方案](simplify-worker-runtime-transport-execution.md)，已通过 PR #418 合入）与单元 2（[Flow #294 方案](simplify-worker-workspace-vcs-files.md)，已通过 PR #419 合入）的基础上，本单元面向维护者与评审者进一步收敛 `app/worker/agents/`、`app/worker/history_redaction.py` 与 `app/worker/state/history.py` 中的双遍流解析、三层嵌套修复闭包、CLI 执行信封重复、实时/回放分支交织与冗余线程切换。本单元不改变任何对外功能、跨进程协议、历史 wire 格式、游标/分页语义、错误文案（含 [`app/contracts/turn_content.py`](../../app/contracts/turn_content.py) 的 `_PUBLIC_DETAILS`）、权限控制与安全防线。

第二轮按相互独立的子域拆为三个顺序交付单元，一单元对应一份方案、一个书签与一个合并回 `refactor/further-simplify-worker` 的 PR：

| 单元 | Flow | 状态 | 书签 / 范围 |
| --- | --- | --- | --- |
| [单元 1](simplify-worker-runtime-transport-execution.md) | Flow #293 | 已合入（PR #418） | `refactor/simplify-worker-runtime-core`：运行时、传输连接、执行编排、本地状态主链路与 `async_utils.shield_join` |
| [单元 2](simplify-worker-workspace-vcs-files.md) | Flow #294 | 已合入（PR #419） | `refactor/simplify-worker-workspace-vcs-files`：工作区、VCS、文件服务、自更新与 `write_images` 归位 |
| **单元 3（本 PR）** | Flow #295 | 当前计划 | `refactor/simplify-worker-agents-history`：Agent 驱动与历史子系统（Amp 单遍流解析并移除 `observe_stdout`、拆解 `amp/history.py` 修复引擎与统一安全打开、`CliCodingAgent` 共享执行信封与各端冗余清理、`codex/converter.py` 拆离实时与回放、统一条目脱敏与对齐 `codex/history.py`、精简 `history_links.py` 并短路空 span） |

**前后置与排除边界**：

- **前置基线**：基于已依次合入单元 1（PR #418）与单元 2（PR #419）的 `refactor/further-simplify-worker`，直接复用单元 1 的 [`app/worker/async_utils.py`](../../app/worker/async_utils.py)（`shield_join`）与单元 2 迁入 [`app/worker/agents/base.py`](../../app/worker/agents/base.py) 的 `write_images()`；不引入新的协议版本或 SQLite schema 版本。
- **显式排除**：不修改 `app/contracts/`、`app/communication/`、`app/controler/`、`app/worker/runtime.py`、`app/worker/transport/`、`app/worker/execution/` 或 `app/worker/workspace/`（`async_utils.py` 仅补充向后兼容的可选 `on_cancel` 回调，零内部依赖不变）。
- **严格保留**：
  - [`app/worker/permissions.py`](../../app/worker/permissions.py) 及 `permissions=FULL_ACCESS` 注入链路，以及 #416 的只读 `run_ask` 与无工具推理沙箱策略（`execution_access` 必须在 `cli_prompt` 转换之前依据原始 `AgentPrompt` 计算）；
  - [`HistoryRecovery`](../../app/worker/agents/history_store.py) 与 `HistoryStore.export_jsonl` 的完整恢复、原子替换、取消中止及导出契约；
  - [`bub/__init__.py`](../../app/worker/agents/bub/__init__.py) 与 [`bub/__main__.py`](../../app/worker/agents/bub/__main__.py) 的 `python -I` 独立子进程隔离边界（主进程不加载 `bub` SDK）；
  - [`history_links.py:_destinations`](../../app/worker/agents/history_links.py) 的 CommonMark + footnote 位置映射与解析边界；
  - [`app/contracts/turn_content.py`](../../app/contracts/turn_content.py) 的 `_PUBLIC_DETAILS` 与超时正则校验文案；
  - [`tests/test_boundaries.py`](../../tests/test_boundaries.py) 全部包边界与运行时无环约束（特别是单独导入 `app.worker.agents.codex` 不加载 `app.worker.agents.amp` 或 `ijson`，四个后端互不导入，且 `app/worker/agents/` 不导入 `app.communication` 或 `anyio`）。

## 方案

### 验收示例

在全新进程中分别验证 Amp 单遍流解析与归档、统一 CLI 执行信封与 Agy UUID 边界、Codex 延迟加载与历史分页/脱敏对齐，以及纯文本历史条目的空 span 短路（对照[会话演练](../feature-walkthroughs/conversation.md)）：

```python
import asyncio
import sys
from pathlib import Path
from pydantic import SecretStr

from app.contracts.conversation import ConversationContent, HistoryItem, HistoryQuery
from app.domain.models import CodingExecutionContext
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.codex import CodexAgent
from app.worker.agents.history_links import link_record

# 1. Importing Codex never loads Amp or ijson; Codex SQLite pagination lives in codex/history.py.
assert {"app.worker.agents.amp", "app.worker.agents.amp.history", "ijson"}.isdisjoint(sys.modules)

# 2. Amp parses streaming JSONL once via stream_stdout (no observe_stdout / 8 MiB stdout copy),
#    records initialized_thread on the first line for cancel/failure archiving, and feeds Capture.
agent = AmpCodingAgent(trusted_host=True, history_root=tmp_path / "amp-history")
result = await agent.start("inspect", tmp_path, context=CodingExecutionContext(keep_session=True))
assert result.exit_code == 0 and json_loads_calls == event_line_count
assert stdout_buffered_bytes == 0

# 3. Agy rejects malformed UUIDs without leaking ValueError from read_usage, and redacts mcp_token
#    through the shared CliCodingAgent envelope even when include_mcp_token=False.
assert await AgyAgent().read_usage("agy-not-a-uuid") is None
res = await AgyAgent(trusted_host=True).start(
    "ask", tmp_path,
    context=CodingExecutionContext(read_only=True, mcp_url="http://127.0.0.1:9/mcp", mcp_token=SecretStr("mcp-sec")),
)
assert "mcp-sec" not in (res.failure_detail or "") and "mcp-sec" not in res.last_message

# 4. Plain-text records with no links/media short-circuit link_record without _resolve or _finalize,
#    while still applying MAX_HISTORY_CONTENT bounds and FILE_URL masking.
plain = HistoryItem(id="live:1", role="assistant", kind="message",
                    content=ConversationContent(text="see /api/files/" + "a" * 32))
linked = await link_record(plain, forbid_register, deadline=asyncio.get_running_loop().time() + 5, live=True)
assert "/api/files/" not in linked.content.text
assert thread_hops == 1  # _prepare only; no _resolve TaskGroup or _finalize thread hop
```

- **改造前**：
  - [`app/worker/agents/amp/__init__.py`](../../app/worker/agents/amp/__init__.py) 通过 `observe_stdout` 一边拷贝首行 `init = bytearray()` 并由 `Capture.feed()` 逐行执行第一次 `json.loads` 与初始化校验，同时 `run_cli_process` 缓存最高 8 MiB 的完整 `stdout`，进程结束后 `_outcome()` 再对整个 `process.stdout` 执行第二次 `json.loads` 与校验；`cli_process.py` 与 `history_store.py:_settle` 各自手写 `asyncio.shield` 循环而未复用 `shield_join`。
  - [`app/worker/agents/amp/history.py`](../../app/worker/agents/amp/history.py) 中 `AmpHistory._page_or_repair` 含 102 行三层嵌套闭包（`save_item`/`flush`/`message`）；`Capture.write` 伪造 `"protocolMessageID": "stream"` 字典喂给 `_items`，修复路径用 `item.id == sid` 哨兵反推缺失原生 ID；`AmpHistory.load` 与 `AmpHistory.page` 直接使用 `Path.open`/`read_bytes` 而未统一经 `open_history_file`。
  - [`app/worker/agents/base.py`](../../app/worker/agents/base.py) 与三个 CLI 驱动（`codex`、`amp`、`agy`）重复实现 `_require_trusted_host()`、`execution_access`、`mcp_endpoint`、`TemporaryDirectory`、`_prepare_environment`、凭据列表维护与 `redact_execution_result`；`codex/__init__.py` 保留透传包装 `_codex_environment`，`codex/app_server.py` 在两处重复调用 `redact_execution_result`；`agy/__init__.py` 存在冗余 `except FileNotFoundError:`，`bub/__init__.py` 存在不可达 `if process.timed_out:`，`agy/usage.py` 缓存无用的 16 KiB stderr 且对非法 `agy-<bad-uuid>` 抛出未捕获的 `ValueError`。
  - [`app/worker/agents/codex/converter.py`](../../app/worker/agents/codex/converter.py) 将实时与回放转换混写在 `_block`、`_blocks`、`convert` 和 `_convert_item` 中（13+ 处 `if live` / `offset is None` 分支），并保留 3 个薄封装 `redact_*` 函数；Codex 读时再脱敏与 `app/worker/state/history.py:_upgrade_record` 重复实现同一套条目脱敏逻辑；`CodexAgent.read_history` 将 SQLite 分页直接写在 `__init__.py`，并为调用单个 `initial_model_settings` 额外持有 `self._history`。
  - [`app/worker/agents/history_links.py`](../../app/worker/agents/history_links.py) 的 `_spans` 不区分媒体包含语义导致 `link_history` 保留不可达的 `isinstance(path, InlineMedia)` 分支；`link_record` 在 `_prepare` 返回空 `spans` 时仍进入 `_resolve`（创建 `Semaphore`、`timeout_at`、`TaskGroup`）并再次 `asyncio.to_thread(_finalize, ...)`。
- **预期结果**：
  - Amp 经单遍增量解析器 `_AmpStream` 接入 `stream_stdout`，每行只执行一次 `json.loads` 且不保留 8 MiB `stdout` 全量缓冲；删除 `observe_stdout`、`init`、`observe()`、`_archive_initialized()`、`Capture.pending`、`Capture.feed()` 及重复初始化校验；`cli_process.py` 与 `history_store.py:_settle` 统一复用 `shield_join`（后者保留取消时立即触发 `abort.set()`）。
  - `AmpHistory._page_or_repair` 拆平为显式 `_RepairBuilder`，实时捕获与导出修复共用 `_project_block`（一次收集环境凭据）与 `_append_record`，消除伪造 `"protocolMessageID": "stream"` 与 `item.id == sid` 哨兵；`AmpHistory.load` 与 `AmpHistory.page` 统一走 `open_history_file(self.root, path)`（`O_NOFOLLOW` + `O_NONBLOCK` + `S_ISREG`）。
  - `CliCodingAgent` 提供模板 `_run()`、共享 `_environment()`、类属性（`extra_env`、`include_mcp_token`）与可选 `_validate_session_id` 钩子，统一执行信封、#416 沙箱判定、含 `mcp_token` 的脱敏集合及结果脱敏；三个后端及 `bub`、`codex/app_server.py`、`agy/usage.py` 全部冗余清除，Agy 会话 ID 解析归口至 `agy/history.py:parse_agy_session_id`。
  - `CodexHistoryConverter` 公开签名不变，内部拆离 `_convert_live` 与 `_convert_rollout` 并共用 3 个无分支投影辅助；`history_redaction.py` 统一 `redact_history_item` 与 `tool_summary` 供 Codex 读时再脱敏和 SQLite 升级共用；Codex SQLite 分页迁入 `codex/history.py`，`initial_model_settings` 迁至 `CodexRollouts`，移除 `CodexAgent._history`。
  - `history_links.py` 的 `_spans` 专注文本目标解析（在 `_prepare` 中合并内联媒体），消除不可达 `InlineMedia` 分支；`link_record` 在空 `spans` 时直接短路返回 `_prepare` 产物。
- **关键边界与失败场景保持一致**：
  - Amp 首行初始化分多块到达后遭遇取消或非持久失败时，仅对新建 `T-` 线程补归档一次，续跑绝不归档；无尾随换行符的完整末行在流结束（以及取消前尚未看到换行但首行已完整）时仍被正确解析；初始化后的畸形 JSON/深嵌套或流协议错误不提前中断 `run_cli_process` 且仅保留脱敏后的简短错误文案（及时释放畸形原始行）；持久线程在有效初始化后遇到缺少 `shell_command`、未知事件等协议拒绝错误时仍继续将后续合法 JSON 历史事件送入 `Capture.event(event)` 以保留捕获期脱敏快照（`protected`），仅在真正 JSON 损坏或未初始化时中止捕获；若同时发生 `timed_out` 或 `overflow` 仍优先返回原有精确超时/超限文案（匹配 `_PUBLIC_DETAILS`），仅初始化前失败且存在 stderr 时追加 stderr 诊断；`Capture.event` 内部异常完全隔离，不影响执行主结果且置位不完整标记以触发后续导出修复。
  - Amp 导出修复遇到缺失工具配对、歧义文本子序列、重复 `call_id`、损坏文件、符号链接、FIFO 等非普通文件、并发活跃写入或超过 64 MiB 上限时，仍按原有 `history_unreadable` / `query_busy` / `history_limit` / `cursor_invalid` / `not_found` 映射，并完整保留 `protected` 已脱敏快照与原子替换。
  - `HistoryRecovery.recover` 在写事务等待期间收到取消时，通过 `shield_join(..., on_cancel=abort.set)` 立即置位线程中止事件，阻止已取消的恢复提交 SQLite 事务。
  - #416 只读 `run_ask` 与无工具推理模式在 `CliCodingAgent._run` 中于 `cli_prompt` 之前计算 `execution_access`，Codex 继续使用 `sandbox="read-only"`，Amp 与 Agy 继续写入受限 `settings.json`；`CliCodingAgent._run` 在脱敏前先校验原始 `last_message` 不超过 `max_output_bytes`（防止脱敏缩短绕过上限），随后 `CodingAgent._execute` 复核脱敏后的最终字节上限；`AgyAgent` 缺失可执行文件由 `CodingAgent._execute` 的 `except OSError` 统一映射为 `failure_kind="configuration"`（`"agy execution unavailable"`）；`CodexAgent` 进程管道溢出仍返回 `"Codex execution output exceeded byte limit"`。
  - Codex 实时块白名单（`text`/`inputText`/`localImage`/`inputImage`/`inputAudio`/`image`/`audio`）绝不泄漏到 rollout 回放路径；非法 `call_id` 经 `redact_history_item` 替换为 `tool_summary` 时同时清空 `_anonymous_id` 与 `_attachments`；非字符串工具名或工具输出在转换阶段仍触发 `TypeError` 并降级为 `masked_message`。
  - `link_record` 空 span 短路仍保留超长消息校验（实时替换为 `[history_limit]` 且 `truncated=True`，恢复抛 `ConversationFailure("history_limit")`）及 `FILE_URL` 等宽星号掩码。
  - [`tests/test_boundaries.py`](../../tests/test_boundaries.py) 全部测试通过。

### 跨模块接口与行为

核心内部模块契约调整如下（不改变任何跨进程协议字段、SQLite v11 表结构、历史 wire 格式或控制端接口）：

```python
# app/worker/async_utils.py  (leaf module; still zero app.* imports)
async def shield_join[T](
    task: Joinable[T], *, on_cancel: Callable[[], object] | None = None,
) -> tuple[T | None, bool]: ...

# app/worker/agents/cli_process.py  (observe_stdout parameter removed)
async def run_cli_process(
    command: list[str], *, cwd: Path | None, env: dict[str, str],
    input_data: str | bytes | None = None, timeout: float | None = None,
    max_stdout: int = 8 * 1024 * 1024, max_stderr: int | None = None,
    timeout_kind: Literal["total", "idle"] = "total",
    grace: float | None = None, start_new_session: bool = True,
    open_stdin: Callable[[asyncio.StreamWriter], None] | None = None,
    stream_stdout: Callable[[bytes], Awaitable[None] | None] | None = None,
    discard_stderr: bool = False,
) -> ProcessResult: ...

# app/worker/history_redaction.py  (single owner of HistoryItem redaction & tool_summary)
def tool_summary(
    item_id: str, timestamp: str | None, *, result: bool, truncated: bool = False,
) -> HistoryItem: ...
def redact_history_item(item: HistoryItem, secrets: tuple[str, ...] | None = None) -> HistoryItem: ...

# app/worker/agents/base.py  (shared CLI execution envelope on CliCodingAgent)
@dataclass(frozen=True, slots=True)
class CliRunContext:
    access: ExecutionAccess
    mcp_url: str | None
    mcp_token: str | None
    run_dir: Path
    environment: dict[str, str]
    secrets: tuple[str, ...]
    max_output_bytes: int

class CliCodingAgent(CodingAgent):
    display_name: Literal["Codex", "Amp", "Agy"]
    trusted_host_requirement: str
    trusted_host: bool
    extra_env: Mapping[str, str] | None = None
    include_mcp_token: bool = True

    @classmethod
    def _environment(
        cls, source: Mapping[str, str] | None = None,
        context: CodingExecutionContext | None = None,
    ) -> dict[str, str]: ...
    def _validate_session_id(self, session_id: str) -> CodingExecutionResult | None: ...
    async def _run(...) -> CodingExecutionResult: ...       # template method
    async def _run_cli(
        self, prompt: str, cwd: Path, *, session_id: str | None,
        output_schema: Path | None, context: CodingExecutionContext | None,
        model: str | None, effort: str | None, run: CliRunContext,
    ) -> CodingExecutionResult: ...

# app/worker/agents/agy/history.py  (canonical agy-<uuid> parser shared by driver, history & usage)
def parse_agy_session_id(session_id: str) -> str | None: ...

# app/worker/agents/codex/history.py  (zero HistoryStore dependency; consumes caller-supplied row stream)
class CodexRollouts:
    def initial_model_settings(self, session_id: str) -> AgentModelSettings | None: ...
def page_codex_history(
    query: HistoryQuery,
    rows: Generator[tuple[HistoryItem, bool]],
) -> HistoryPage: ...

# app/worker/agents/codex/app_server.py  (retains max_output_bytes for disconnect classification; redaction owned by CliCodingAgent)
async def run_app_server(
    args: list[str], *, cwd: Path, environment: dict[str, str], secrets: Iterable[str],
    session_id: str | None, thread: dict, turn: dict, model: str | None, timeout: float,
    max_output_bytes: int, on_session_started: Callable[[str], None] | None,
    history: HistoryStore | None = None,
) -> CodingExecutionResult: ...

# app/worker/agents/amp/history.py  (Capture consumes parsed events; AmpHistory.load/page use self.root)
class Capture:
    def event(self, event: dict[str, Any]) -> None: ...
    def fail(self) -> None: ...
    def close(self, success: bool) -> None: ...
```

#### 1. Amp 单遍增量流解析、`observe_stdout` 移除与复用 `shield_join`

涉及 [`app/worker/agents/amp/__init__.py`](../../app/worker/agents/amp/__init__.py)、[`app/worker/agents/amp/history.py`](../../app/worker/agents/amp/history.py)、[`app/worker/agents/cli_process.py`](../../app/worker/agents/cli_process.py)、[`app/worker/agents/history_store.py`](../../app/worker/agents/history_store.py) 与 [`app/worker/async_utils.py`](../../app/worker/async_utils.py)：

- **单遍流解析 `_AmpStream`**：在 `amp/__init__.py` 引入 `_AmpStream(expected, require_shell=..., capture=...)` 并以 `stream_stdout=stream.feed` 接入 `AmpCodingAgent.run_process`（与 `codex/app_server.py:_Turn.receive` 模式对齐）。
  - `feed(chunk: bytes)` 仅增量缓冲当前未闭合行，按 `\n` 切分，对每条非空行仅调用一次 `json.loads`。首条有效事件即完成初始化校验（`type=="system"`、`subtype=="init"`、严格 `SessionId`、`T-` 前缀、匹配 `expected`、`tools` 列表及 `require_shell` 校验），记录 `initialized_thread`（新线程 `T-` 标识，供取消和非持久失败补归档复用，不再保留 `init = bytearray()`、`observe()` 与 `_archive_initialized()`），并在捕获开启时将已解析字典转交 `Capture.event(event)`。
  - 解析或协议校验失败时在 `_AmpStream` 内仅保存脱敏后的简短错误文案并清空缓冲行（不保留异常对象与原始大行，也不从 `stream_stdout` 抛出，避免提前打断 `run_cli_process` 对 `timed_out`/`overflow`/`exit_code`/`stderr` 的完整收口）；持久线程在有效初始化后遇到缺 `shell_command`、未知事件等协议拒绝错误时仍继续将后续合法 JSON 事件送入 `Capture.event(event)` 以保留捕获期脱敏快照（`protected`），仅在真正 JSON 损坏、非对象行或未初始化时才通知 `capture.fail()` 并停止解析。
  - 进程返回后调用 `stream.finish()` 冲刷无尾随 `\n` 的末行，再由 `stream.outcome(process, self.timeout)` 构造与原 `_outcome()` 完全一致的 `CodingExecutionResult`（保持 `timed_out` > `overflow` > 流错误/退出码的优先级，以及仅未初始化时拼接 `stderr` 的诊断规则）；若发生 `CancelledError` 且为新会话，在尚未收到换行时先尝试完成首行缓冲解析，若 `stream.initialized_thread` 存在则执行 `archive_thread` 后继续传播取消。
- **移除 `observe_stdout` 与重复缓冲/解析**：删除 `cli_process.py:run_cli_process` 和 `AmpCodingAgent.run_process` 的 `observe_stdout` 参数及对应分支；删除 `amp/history.py:Capture` 中的 `pending`、`feed()` 及重复的初始化格式/正则/`expected` 校验（保留 `Capture.event()` 内的异常隔离、并发活跃线程检测与写入/关闭逻辑）。
- **统一复用 `shield_join`**：为 `app/worker/async_utils.py:shield_join` 增加可选仅关键字参数 `on_cancel: Callable[[], object] | None = None`（每次捕获 `CancelledError` 时立即触发，保持零 `app.*` 导入）。`cli_process.py:run_cli_process` 的 `finally` 清理等待与 `history_store.py:_settle`（透传 `on_cancel=abort.set if abort is not None else None`）统一改用 `shield_join`，彻底消除两处手写 `while not ... asyncio.shield` 循环。

#### 2. 拆解 `amp/history.py` 修复引擎、统一块投影与安全打开

涉及 [`app/worker/agents/amp/history.py`](../../app/worker/agents/amp/history.py)：

- **拆平 `_page_or_repair`**：将 `AmpHistory._page_or_repair` 中的三层嵌套闭包（`save_item`、`flush`、`message`）提取为模块内显式辅助类 `_RepairBuilder`，封装修复状态（`replacement`、`ids`、`known_tools`、`seen_tools`、`position`、`byte_count`、`segment`、一次收集的环境凭据）与 `consume_message()` / `flush()` / `_save_item()` 方法，`_page_or_repair` 仅负责快路径判断、临时文件与并发锁/原子替换协调，完整保留对齐、工具去重、`protected` 快照恢复与 64 MiB 双重上限语义。
- **统一块投影与记录写入**：提取共享 `_project_block(...)` 与 `_append_record(file, item, state, *, anchor_key)` 供实时 `Capture` 与导出修复共用：
  - 导出消息投影显式返回 `(item, native_id)` 二元组（缺失 `protocolMessageID` 时 `native_id=None`），彻底消除 `item.id == sid` 哨兵约定；
  - `Capture` 在初始化时合并一次 `credential_values(os.environ)`，写入时直接按块调用 `_project_block` 并经 `_append_record` 落盘，消除伪造的 `"protocolMessageID": "stream"` 字典。
- **统一安全打开**：将 `AmpHistory.load` 与 `AmpHistory.page` 改为实例方法，所有对检查点 `.json` 与记录 `.jsonl` 的打开均改用 [`history_file.open_history_file(self.root, path)`](../../app/worker/agents/history_file.py)（基于 `open_directory` + `O_NOFOLLOW | O_NONBLOCK` + `S_ISREG`），消除直接 `Path.open`/`read_bytes` 路径。

#### 3. `CliCodingAgent` 共享 CLI 执行信封与各后端冗余清理

涉及 [`app/worker/agents/base.py`](../../app/worker/agents/base.py)、[`app/worker/agents/codex/__init__.py`](../../app/worker/agents/codex/__init__.py)、[`app/worker/agents/codex/app_server.py`](../../app/worker/agents/codex/app_server.py)、[`app/worker/agents/amp/__init__.py`](../../app/worker/agents/amp/__init__.py)、[`app/worker/agents/agy/__init__.py`](../../app/worker/agents/agy/__init__.py)、[`app/worker/agents/agy/history.py`](../../app/worker/agents/agy/history.py)、[`app/worker/agents/agy/usage.py`](../../app/worker/agents/agy/usage.py) 与 [`app/worker/agents/bub/__init__.py`](../../app/worker/agents/bub/__init__.py)：

- **模板 `_run` 与共享 `_environment`**：在 `CliCodingAgent` 上提供类属性 `extra_env`（Amp 设为 `{"AMP_SKIP_UPDATE_CHECK": "1"}`）、`include_mcp_token`（Agy 设为 `False`，其余默认 `True`）、`@classmethod _environment(cls, source=None, context=None)` 与可选钩子 `_validate_session_id(self, session_id)`。
  - `CliCodingAgent._run()` 按固定顺序执行：`self._require_trusted_host()` → 当 `session_id is not None` 调用 `self._validate_session_id(session_id)` → 基于原始 `AgentPrompt` 计算 `access = execution_access(prompt, context)` → `mcp_url, mcp_token = mcp_endpoint(context)` → 构建 `environment = self._environment(context=context)` → 创建 `TemporaryDirectory(prefix=f"agentflow-{self.backend}-")` → 调用 `self._prepare_environment(environment, context, run_dir, mcp_token=mcp_token)`（确保即便 `include_mcp_token=False`，`mcp_token` 也始终纳入脱敏集合）→ 调用子类 `_run_cli(cli_prompt(prompt), ..., run=CliRunContext(...))` → 先按原始 `len(result.last_message.encode()) > max_output_bytes` 校验上限（防止脱敏缩短绕过上限），再无条件返回 `redact_execution_result(result, secrets)`（`CodingAgent._execute` 仍对脱敏后文本做最终复核）。
  - `amp_environment` 直接委托 `AmpCodingAgent._environment`，保持 `AmpAttachment.read` 与既有导出调用单一真源。
- **逐后端冗余与隐患清理**：
  - **Codex**：删除 `_codex_environment` 透传包装（`discover_models` 与 `_run` 改用 `self._environment`；保留 `_app_server_args(context)` 供驱动与测试调用）；删除 `codex/app_server.py:run_app_server` 中两处重复的 `redact_execution_result`（交由 `CliCodingAgent._run` 统一执行；`secrets` 参数继续用于构造 `CodexHistoryConverter`，`max_output_bytes` 参数继续保留以在断连/非零退出前维持已收到超限答案的 `output_limit` 分类）。
  - **Agy**：删除 `agy/__init__.py` 中冗余的 `except FileNotFoundError:`（由 `CodingAgent._execute` 统一的 `except OSError:` 映射为 `"agy execution unavailable"`）；`agy/usage.py:_windows` 改为 `discard_stderr=True` 移除无用的 16 KiB stderr 缓冲；在 `agy/history.py` 新增唯一规范解析函数 `parse_agy_session_id(session_id: str) -> str | None`（严格校验 `agy-` 前缀与规范小写 UUID，捕尽 `ValueError` 返回 `None`），供 `agy/__init__.py`、`agy/history.py`（`read_agy_history`、`agy_working_directory`）与 `agy/usage.py:_session` 共用，一并修复 `agy/usage.py` 对非法 UUID 未捕获 `ValueError` 的隐患并移除 `agy/__init__.py` 中的局部 `_conversation_id`。
  - **Bub**：删除 `bub/__init__.py` 中因未传 `timeout` 给 `run_cli_process` 而不可达的 `if process.timed_out:` 分支，完整保留 `BubCodingAgent` 直接继承 `CodingAgent` 的无工具隔离架构与 `python -I -m app.worker.agents.bub` 边界。

#### 4. 拆离 `codex/converter.py` 实时与回放转换、统一条目脱敏并对齐 `codex/history.py`

涉及 [`app/worker/agents/codex/converter.py`](../../app/worker/agents/codex/converter.py)、[`app/worker/history_redaction.py`](../../app/worker/history_redaction.py)、[`app/worker/state/history.py`](../../app/worker/state/history.py)、[`app/worker/agents/codex/history.py`](../../app/worker/agents/codex/history.py) 与 [`app/worker/agents/codex/__init__.py`](../../app/worker/agents/codex/__init__.py)：

- **实时与回放解耦**：保持 `CodexHistoryConverter.convert(session_id, source, *, offset=None)` 公开签名不变，入口校验 `HistoryQuery` 与收集 `secrets` 后分派至 `_convert_live(...)` 与 `_convert_rollout(...)`。
  - 各自拥有独立事件分派（`_convert_live_item` / `_convert_rollout_item`）并严格隔离块类型白名单（`_rollout_block` 仅处理回放允许的公共块，`_live_block` 仅处理 App Server 专用块并将公共块委托给 `_rollout_block`），消除 13+ 处交织的 `if live` / `offset is None` 条件分支；
  - 共用 3 个无分支投影辅助函数：`_message_item(...)`、`_tool_call_item(...)` 与 `_tool_result_item(...)`，并在非字符串工具名或输出进入脱敏前显式做 `isinstance(..., str)` 校验以保持异常降级为 `masked_message` 的原有行为。
- **共享条目脱敏归口**：将 `tool_summary` 从 `codex/converter.py` 迁入 [`app/worker/history_redaction.py`](../../app/worker/history_redaction.py) 并在同模块提供 `redact_history_item(item, secrets=None) -> HistoryItem`（按当前规则统一脱敏 `timestamp`、`call_id`、`content.name`/`arguments`/`text` 并过滤失效或名称含凭据的 `_attachments`，遇到 `unsafe_call_id` 直接替换为 `tool_summary` 清空 `_anonymous_id` 与 `_attachments`）。
  - Codex 读时再脱敏与 [`app/worker/state/history.py`](../../app/worker/state/history.py)`:_upgrade_record` 共用 `redact_history_item`（保持 `worker/state` 仅单向导入 `worker/history_redaction`、不反向依赖 `worker/agents`）；
  - 删除 `codex/converter.py` 中 3 个薄封装 `redact_text`、`redact_timestamp`、`redact_tool_name`。
- **对齐 `codex/history.py` 与瘦身 `CodexAgent`**：
  - 将原 `CodexAgent.read_history` 的游标校验、脱敏裁剪与分页逻辑迁入 `codex/history.py:page_codex_history(query, rows)`，由 `CodexAgent.read_history` 直接创建 `self._history_store.read_items(...)` 惰性生成器并按值传入，`page_codex_history` 在首次消费前统一校验游标并在退出时关闭该生成器、不发起任何存储读取；`codex/history.py` 对 `HistoryStore` 零静态与运行时依赖，保持 `codex/__init__.py` → `history_store.py` → `codex/history.py` 严格单向无耦合；
  - 将 `initial_model_settings(session_id)` 从 `CodexHistory` 迁至 `CodexRollouts`；`CodexAgent` 移除多余的 `self._history` 成员，仅保留 `self._history_store` 与 `self._rollouts`（`CodexHistory` 专注服务 `HistoryRecovery.recover` 的 rollout 文件导入）。

#### 5. 精简 `history_links.py` 并短路 `link_record` 空 span 路径

涉及 [`app/worker/agents/history_links.py`](../../app/worker/agents/history_links.py)：

- **收窄 `_spans` 职责并在 `_prepare` 合并内联媒体**：将 `_Destination` 泛化为 `_Destination[S]`，让 `_spans(item, *, bare: bool = False)` 专注文本目标解析（始终返回 `Path | AmpAttachmentURL`），在唯一消费方 `_prepare` 中直接合并 `LocalFileItem` 的 `InlineMedia` 区间；`link_history` 调用 `_spans(item)` 在静态类型层面天然不含 `InlineMedia`，直接消除不可达分支且无需冗余布尔开关与函数重载。
- **短路空 span 路径**：`link_record` 在 `row, spans, remaining = await asyncio.to_thread(_prepare, item, live)` 返回空 `spans` 时直接 `return row`，保留 `_prepare` 内的 `MAX_HISTORY_CONTENT` 校验与 `FILE_URL` 等宽掩码，省去纯文本记录多余的 `_resolve`（`Semaphore` + `timeout_at` + `TaskGroup`）与二次 `asyncio.to_thread(_finalize, ...)` 线程切换开销。

#### 兼容、迁移与文档同步边界

- **测试接缝同步**：因移除 `observe_stdout` 与 `_codex_environment`，实施阶段同步更新既有单测桩点：[`tests/test_amp_driver.py`](../../tests/test_amp_driver.py) 中打桩 `AmpCodingAgent.run_process` 的辅助统一改为向 `kwargs["stream_stdout"]` 喂入输出，[`tests/test_stop_protocol.py`](../../tests/test_stop_protocol.py) 中 `run_cli_process` 调用改用 `stream_stdout`，[`tests/test_codex_driver.py`](../../tests/test_codex_driver.py) 与 [`tests/test_config.py`](../../tests/test_config.py) 改用 `CodexAgent._environment`（或 `agent_environment(..., backend="codex")`）；不再保留废弃参数或透传包装。
- **严格保留兼容**：跨进程协议、历史 wire 格式、游标/分页语义、`HistoryRecovery`、`HistoryStore.export_jsonl`、SQLite v11 表结构、`_PUBLIC_DETAILS` 文案、`permissions=FULL_ACCESS`、#416 只读隔离与 Bub 独立子进程边界全部维持不变。
- **架构与变更文档**：实施阶段同步更新[组件边界](../architecture/components.md)、[模块依赖方向](../architecture/import-direction-audit.md)、[Worker 存储](../architecture/worker-storage.md)（反映 Amp 单遍流解析、`CliCodingAgent` 执行信封、`history_redaction.redact_history_item` 及 Codex 分页归属）与 [`CHANGELOG.md`](../../CHANGELOG.md)。

### 否决方案与取舍

- **在 `run_cli_process` 或 `AmpCodingAgent.run_process` 保留 `observe_stdout` 兼容参数以省去修改测试桩**：会永久保留 8 MiB stdout 全量缓冲与流式回调并存的双轨状态，且违背移除无真实多调用方差异的冗余参数的原则。直接统一到 `stream_stdout` 并同步少量单测桩，代价是修改若干测试辅助，换取单遍解析与清晰子进程接口。
- **直接用现有无参 `shield_join` 替换 `history_store.py:_settle` 而不加 `on_cancel`**：`HistoryRecovery.recover` 依赖取消时立即触发 `abort.set()` 以在写线程提交 SQLite 事务前中止恢复；若不带 `on_cancel` 仅在等待结束后再感知取消，会放行已取消的覆盖写事务。为 `shield_join` 增加默认 `None` 的可选 `on_cancel` 参数，保持零内部依赖且向后兼容前两单元全部调用方。
- **把 `redact_history_item` / `tool_summary` 放在 `app/worker/agents/` 下供 `state/history.py` 调用**：会形成 `worker/state → worker/agents` 的反向依赖，直接触犯 [`tests/test_boundaries.py`](../../tests/test_boundaries.py)。归口到已处于共享层的 [`app/worker/history_redaction.py`](../../app/worker/history_redaction.py)，保持 `state` 与 `agents` 均单向依赖共享脱敏模块。
- **让 `BubCodingAgent` 也继承 `CliCodingAgent` 共享 `_run` 信封**：Bub 是无状态、无工具、无 MCP/GitHub 凭据的隔离进程（`trusted_host = None`，固定最小环境变量，且将 `max_output_bytes` 传入子进程 `Completion` 载荷），强行并入 `CliCodingAgent` 只会引入条件分支并模糊隔离边界。保持 `BubCodingAgent` 直接实现 `CodingAgent`，仅清理其不可达的 `if process.timed_out:` 分支。
- **在 `codex/converter.py` 继续保留单函数 + 标志位（`live: bool`），或把实时与回放合并为同一张块白名单**：前者难以维护且持续滋生条件交错，后者会将 App Server 实时专用块类型（如 `localImage`/`inputText`）误暴露到不可信/历史 rollout 回放路径。拆为独立 `_convert_live`/`_convert_rollout` 并共享 3 个无分支投影辅助，在消除条件分支的同时保住白名单隔离。
- **同步重写 `history_links.py:_destinations` 或调整 `HistoryRecovery` / `export_jsonl` / `permissions.py`**：上述模块均承载严格安全或离线恢复契约，不属于无功能变更前提下的低风险精简范围，明确保持原样不动。
