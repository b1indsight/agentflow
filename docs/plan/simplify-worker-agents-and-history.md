# 简化 Worker 的 Agent 驱动与历史子系统

**目标**

单元 C（Flow #289）承接[单元 B 的工作区与传输边界](simplify-worker-workspace-and-transfer.md)和[单元 A 的执行与状态主链路](worker-execution-state-and-sqlite-v10.md)。让传输层独占归档消息，CLI 共用进程清理，各后端独立解释会话和历史。以 #414 合入的 SQLite v11 为基线，不迁移数据。保留对外功能、协议、历史格式及包依赖方向。

## 方案

### 验收示例

在全新 Python 进程中单独加载 Codex。今天共享存储和链接解析都会导入 Amp，Codex 也会提前加载大记录解析器。预期以下断言通过，识别附件无需启动 Amp。

```python
import sys
from app.worker.agents.codex import CodexAgent
from app.worker.agents.history_file import AmpAttachmentURL

url = "https://ampcode.com/user-content/attachments/" + "a" * 64 + "-report.pdf"
assert AmpAttachmentURL(url=url + "#page=2").url == url
assert {"app.worker.agents.amp", "app.worker.agents.amp.history", "ijson"}.isdisjoint(sys.modules)

from app.worker.agents.amp import AmpAttachment

assert AmpAttachment(url=url).name == "report.pdf"
assert callable(AmpAttachment(url=url).read)
```

在已启用执行的 Worker 中，给尝试 7 预置一条含上述 Markdown 附件的 Codex 助手消息，文件服务可用。分别读取公开视图和普通页面。

```python
from app.contracts.conversation import HistoryQuery

sid = "12345678-1234-1234-1234-123456789abc"
query = HistoryQuery(session_id=sid, attempt_id=7)
public = await runtime.read_history(query.model_copy(update={"read_only": True}))
page = await runtime.read_history(query)
assert public.items[0].id == page.items[0].id
assert await runtime.archive_session("T-" + sid)  # Amp CLI succeeds
```

预期只读查询不注册或发布文件，即使注入的读取器返回原始内容，也隐藏工具载荷、私有句柄和文件链接。普通页按原格式发布已登记的 Amp 附件。用相同输入及固定发布地址对比改造前后的页面、下一页游标和 JSONL 导出。通过连接发送同一线程的 `worker.flow_archived`，成功时收到关联原请求的成功回执。模拟归档失败后应收到失败回执，连接仍可处理下一次查询。

补充验收覆盖以下边界。

- 同一读取门控的两个名额已占用时，第三次受限读取立即得到 `query_busy`。读取异常退出后可重试。其他后端不受影响。
- 模型目录命令写出大量 stderr 和合法 stdout，仍能返回模型。模拟超时、超限、非零退出及取消，核对原有错误映射和子进程组清理。强杀后的最终等待超时只记录警告，保留原始取消或失败。
- Amp 首行初始化事件分块到达后取消执行，新线程只归档一次。续跑不归档。分别覆盖新建持久和临时线程的普通失败，核对下述差异和历史完整性标记。

### 跨模块接口与行为

**归档消息。** 删除 `agents/amp/archive.py` 及独立回调的挂载。由 `WorkerBusinessCallbacks` 注册路由、检查注册完成状态并构造回执。缺失或不匹配 `AMP_THREAD_PATTERN` 的会话直接回成功，避免占用任务名额。有效线程沿用 `session.watch`，按原消息 ID 和连接 epoch 回复。容量不足、返回失败或操作异常均回报 `worker could not archive session`，无需工作区。传输层只调用 Runtime，Runtime 转交现有 Amp 归档操作，不依赖当前默认执行后端。Agent 不导入通信层或协议封包，保留用量数据类型和工具契约。

**历史查询。** Runtime 保留执行开关、已构造的 Agent 集合、运行中及已轮换的推送凭据、文件服务和连接生命周期。将会话选择与输出策略集中在共享历史入口。沿用 `T-`、`agy-` 和无前缀的映射，历史读取独立于当前执行授权。接口示意如下，省略未变参数。

```python
# WorkerRuntime
async def archive_session(self, session_id: str) -> bool: ...

# agents/history_links.py
async def read_history(
    query: HistoryQuery, agents: Mapping[str, CodingAgent], *,
    push_tokens: set[SecretStr], deadline: float,
    register: Callable[[Path | str, str], Awaitable[str]],
    publish: Callable[[str], Awaitable[str]],
) -> HistoryPage: ...

# agents/cli_process.py, additional keyword-only option
async def run_cli_process(command: list[str], *, cwd: Path | None, env: dict[str, str], discard_stderr: bool = False) -> ProcessResult: ...
```

- 共享入口用同一截止时间在线程中调用同步读取器并完成发布，读取超时映射为 `query_timeout`。仅 Codex 在读期间设置凭据脱敏上下文，退出时恢复。只读投影在返回边界再次执行，不能委托给可替换的读取器。普通 Codex 页发布已有句柄，两种视图都重新验证结构、清除内部元数据并检查链接后字节上限。Amp 和 Agy 走原链接登记流程，Runtime 提供绑定本次会话的登记操作，保留相对路径的授权检查。
- `history_file.AmpAttachmentURL` 只持有不可变的规范 URL 和派生文件名。共享链接和存储都使用它，保留两种路径、片段剥离、长度、编码和危险文件名检查。保存的来源仍是原 URL 对象，所有者仍为 Amp。`agents.amp.AmpAttachment` 继承该模型并保留 `.read(worker_root)`。Codex 仅在解析大 rollout 记录时加载自身所需的 `ijson`，保留跳过私有子树和孤立代理码处理。
- 共用非阻塞读取门控，保留各自的 `BoundedSemaphore(2)` 作用域和原受限操作。名额随同步读取结束释放，避免外层超时提前释放。Codex 普通分页仍读 SQLite，保留字节偏移、现有游标校验与失效规则和尝试隔离。
- Amp 的捕获、导出、JSON 脱敏和分页由 `amp/history.py` 的 `AmpHistory` 统一拥有。驱动通过历史对象开启捕获，不访问内部 store。移除 `AmpTranscript` 和投影回调。仅原生导出命令由驱动提供，历史模块按需消费导出流，保留检查点、恢复和消息 ID 对齐。Agy 的 transcript 读取并入自身历史模块，保留锚点及分段游标。
- Codex 的 rollout 定位和用量读取并入 `codex/history.py`。恢复、初始模型设置和用量共用安全打开与会话元数据核验上下文，保留各入口的路径限制、扫描上限及缺失处理。保留 `HistoryRecovery` 和 `HistoryStore.export_jsonl`。转换器分开提取实时事件与 rollout 字段，共用输出投影，接收原 `history_file.tool_summary`。当前 `unsafe_call_id` 和 `redact_history_field` 位于 `worker/history_redaction.py`，`state/history.py` 也在调用。两者留在共享层，保证落库和读取使用同一规则，避免 state 反向导入 agents。

**驱动和子进程。** 保留 `CodingAgent` Protocol，默认 `discover_models` 返回空列表，`read_usage` 返回 None，`read_history` 返回原会话的 unsupported 页。保留 Bub 两个入口的子进程隔离，以及 `permissions.py` 和 `permissions=FULL_ACCESS`。由 `CliCodingAgent` 共用环境与凭据组装、超时与输出超限结果构造，保留各端 MCP、GitHub 和模型参数差异。按原退出码、失败类型和精确文案验证 `turn_content.py` 允许展示的诊断。

- 目录查询复用 `run_cli_process`，丢弃 stderr 时直连 DEVNULL，不创建读取任务。保留空 stdin、15 秒总时限、4 MiB stdout 上限和原目录错误语义。移除 agents 内的 anyio 及重复清理，成功退出也清理启动器遗留进程。保留独立进程组与单进程的信号差异，统一最终有界等待，补齐宽限期后强杀分支的 TimeoutError 处理。
- `AmpCodingAgent._run` 已知会话来源和持久性，通过现有 stdout 观察接口同时保留首行线程标识和历史捕获。子进程清理后，新建线程遭取消时即使要求持久化也尝试归档，再传播取消。普通超时、溢出或非零退出仅补归档新建的非持久线程。无有效初始化标识或续跑时不补归档。删除命令行参数推断和通用 `on_cancel` 钩子。

**文档与验证。** 实现时同步[组件边界](../architecture/components.md)、[依赖审计](../architecture/import-direction-audit.md)、[Worker 存储](../architecture/worker-storage.md)和[会话演练](../feature-walkthroughs/conversation.md)，更新恢复示例和行为测试链接，与 A、B 方案互链。对照现有会话、驱动、清理和恢复测试验证上述示例，保持 `tests/test_boundaries.py` 的依赖方向。

### 未采用的方案

- 让传输回调直接调用 Amp 会违反 transport 到 agents 的依赖限制。为每个 Agent 增加归档方法也会让无归档行为的后端承担额外契约。选择 Runtime 上一个窄入口。
- 只把 Amp 导入移进链接解析函数，首次遇到附件时仍会加载整个后端。拆出纯模型可以让存储独立校验来源，代价是下载能力只在 Amp 子类提供。
- 将三个读取器合为一个全局并发池会改变拥塞时的可用性。仅共享门控行为，保留各自容量。将脱敏规则复制进 Codex 则会让历史迁移和实时转换各维护一份规则。
