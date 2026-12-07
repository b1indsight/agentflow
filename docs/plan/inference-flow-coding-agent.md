# 推理任务与 Skill 选择跟随 Flow 的 Coding Agent 及工具模型

**目标：** 任何 Agent Worker（含同时执行编码的 Worker 和仅执行推理的 `execute=False` 原生 Agent Worker）在处理推理任务时，优先使用该 Flow 当前 Attempt 的 `coding_agent`；仅当任务不关联 Flow、Attempt 未固定 `coding_agent`，或该 Worker 未授权该 `coding_agent` 时，才回退到 Worker 排序第一的后端。推理调用的 `model` 与 `effort` 始终读取实际执行后端的「工具模型」设置（`utility_model` / `utility_effort`）。首次编码前的 Skill 选择同样使用本轮 Flow 的 `coding_agent` 及其「工具模型」设置，不再沿用编码模型设置。控制端托管的本地 Bub（`__local_bub__`）行为、设置页持久化结构和现有编码会话恢复语义保持不变。

## 1. 初始方案

### 验收示例（拟议，尚未执行）

假设设置页保存了如下全局模型配置：

```python
models = {
    "agy": AgentModelSettings(model="gemini-4-neon", effort="high", utility_model="gemini-flash", utility_effort=None),
    "codex": AgentModelSettings(model="gpt-6.1-sol", effort="high", utility_model="gpt-6-luna", utility_effort="low"),
}
```

1. **多后端执行 Worker 跟随 Flow 的 `coding_agent`：** 一台 `execute=True`、授权 `["agy", "codex"]` 的 Worker（按字母序第一的启动后端为 `agy`）在线。Flow #1 的 Attempt 固定为 `codex`（无论是新建显式选择，还是首次领取时由 Worker 默认设置固定）。
   - **当前行为：** Flow #1 的分支命名推理与 PR 评审推理仍由该 Worker 的启动后端 `agy` 执行，查询 `models["agy"]` 的工具模型，忽略 Flow 的 `codex` 与 Codex 工具模型。
   - **预期行为：** 控制端派发 `InferenceRequest(coding_agent="codex", model="gpt-6-luna", effort="low")`，Worker 以 `CodexAgent.start(..., model="gpt-6-luna", effort="low")` 执行，返回 `adapter_version="codex/v1"`、`model="gpt-6-luna"` 并通过结果校验。
2. **缺失对应后端时回退到排名第一的后端：** 仅有一台授权 `["agy", "amp"]`（未授权 `codex`）的 Worker 在线，处理上述 `codex` Flow 的推理任务，或处理不关联 Flow / 未固定 `coding_agent` 的推理任务。
   - **预期行为：** 控制端解析该 Worker 排名第一的后端 `agy`，派发 `InferenceRequest(coding_agent="agy", model="gemini-flash", effort=None)`，Worker 以 `AgyAgent` 执行并返回 `adapter_version="agy/v1"`。若同时有一台授权 `["agy", "amp"]` 和一台授权 `["agy", "codex"]` 的空闲 Worker，调度优先把 `codex` Flow 的推理交给后者。
3. **仅推理的原生 Agent Worker（`execute=False`）：** 一台 `execute=False`、授权 `["agy", "codex"]` 且开启 `trusted_host_execution=True` 的 Worker 注册上线。
   - **当前行为：** 注册时 `coding_agent=None`，服务端跳过工具模型查询，始终下发 `model=None, effort=None` 且只能跑启动后端 `agy`。
   - **预期行为：** 注册上报 `coding_agent="agy"` 与 `allowed_coding_agents=["agy", "codex"]`（仍保持 `execute=False`，不领取编码任务、不参与编码 Worker 设置或目录查询）；承接 `codex` Flow 的推理任务时使用 `CodexAgent` 与 `("gpt-6-luna", "low")`。本地 Bub（`__local_bub__`）仍上报 `coding_agent=None`、使用 `AGENTFLOW_JUDGE_MODEL`，优先策略不变。
4. **首次编码前的 Skill 选择使用工具模型：** 为 Flow #1（`attempt.coding_agent == "codex"`）配置共享 Skill 仓库（含可选项）并派发首次编码任务。
   - **当前行为：** `link_skills` 收到编码模型 `("gpt-6.1-sol", "high")`。
   - **预期行为：** 编码任务同时携带 `model="gpt-6.1-sol", effort="high"` 与 `utility_model="gpt-6-luna", utility_effort="low"`；Skill 选择调用 `CodexAgent.start(..., model="gpt-6-luna", effort="low")`，随后的编码主回合仍调用 `CodexAgent.start(..., model="gpt-6.1-sol", effort="high")`。若该后端未配置工具模型（均为空），Skill 选择传入 `(None, None)` 沿用原生默认，不回退到编码模型。

相关现有流程见[首次交付](../feature-walkthroughs/first-delivery.md)与[工作区 Skill 选择](../feature-walkthroughs/workspace-skills.md)。

### 跨模块接口与行为

协议由 `PROTOCOL_VERSION = 45` 升级至 `46`（控制端与 Worker 协调升级，无需数据库迁移）：

```python
# app/domain/inference_policy.py
def resolve_inference_backend(
    worker_coding_agent: CodingBackend | None,
    allowed_coding_agents: Sequence[CodingBackend] | None,
    flow_coding_agent: CodingBackend | None,
) -> CodingBackend | None: ...

def choose_inference_worker(
    call: InferenceJob, task: InferenceTask, available: Sequence[WorkerRecord],
    *, preferred_agent: CodingBackend | None = None,
) -> WorkerRecord | None: ...

# app/domain/inference_models.py
class InferenceJob(InferenceModel):
    ...
    coding_agent: CodingBackend | None = None  # Stored in existing jobs.inference JSONB.

# app/contracts/protocol.py (wire v46)
class InferenceRequest(ToolCall):
    ...
    coding_agent: CodingBackend | None = None
    model: str | None = None
    effort: str | None = None

class AssignmentArguments(ExecutionIdentity):
    ...
    model: str | None = None
    effort: str | None = None
    utility_model: str | None = None
    utility_effort: str | None = None

# app/inference/transport.py
class WorkerInference(Protocol):
    async def infer(
        self, task: InferenceTask, *, coding_agent: CodingBackend | None = None,
        model: str | None = None, effort: str | None = None,
    ) -> InferenceOutput: ...
```

- **领域与调度（[app/domain/inference_policy.py](../../app/domain/inference_policy.py)、[app/persistence/assignments.py](../../app/persistence/assignments.py)）：**
  - `AssignmentStore._assign_inference` 在锁定事务内读取 `job.attempt_id` 对应 Attempt 的 `coding_agent`（若无 Flow 或未固定则为 `None`），作为 `preferred_agent` 传入 `choose_inference_worker`。
  - `choose_inference_worker` 保留 `(in avoid_workers, worker_id != LOCAL_BUB_WORKER_ID)` 优先级，并在其后增加第三级偏好：优先选择授权列表中包含 `preferred_agent` 的空闲 Worker，不排除其他 Worker。
  - `AssignmentStore._claim_job` 调用 `resolve_inference_backend` 确定本次派发的 `coding_agent`，并同步记录 `InferenceJob.coding_agent` 与匹配的 `InferenceJob.backend`（选中默认后端或 `None` 时沿用 `worker.inference.adapter_version`，切换至其他已授权后端时为 `f"{coding_agent}/v1"`），确保重试换机时重新解析，且 [InferenceStore.complete_inference_result](../../app/persistence/inference.py) 对 `adapter_version` 的严格核验继续生效。
- **控制端派发与 Worker 注册/执行（[app/controler/workers/inference.py](../../app/controler/workers/inference.py)、[app/worker/transport/state.py](../../app/worker/transport/state.py)、[app/worker/runtime.py](../../app/worker/runtime.py)）：**
  - `Register` 允许 `execute=False` 的原生 Agent Worker 上报 `coding_agent` 与 `allowed_coding_agents`（仍要求非空 `allowed_coding_agents` 必须搭配且包含 `coding_agent`，`execute=False` 仍禁止携带编码 `recoveries`）；非原生编码后端（如 `BubCodingAgent`）继续上报 `coding_agent=None`、`allowed_coding_agents=None`。所有编码能力边界仍由 `execute` 显式门控。
  - `WorkerInferenceSlot.try_dispatch` 直接按 `job.inference.coding_agent` 读取 `SettingsStore.get().models.get(coding_agent)` 的 `(utility_model, utility_effort)` 并随 `InferenceRequest` 下发。
  - `WorkerRuntime.infer` 按 `coding_agent` 在本机已授权适配器中选取执行实例（未授权时直接返回 `configuration` 错误，不静默换后端），检查 `trusted_host`，以 `(model, effort)` 启动并以该适配器的 `adapter_version` 返回结果。
- **首次编码前 Skill 选择（[app/controler/workflow/preparation.py](../../app/controler/workflow/preparation.py)、[app/controler/workflow/coordinator.py](../../app/controler/workflow/coordinator.py)、[app/controler/workers/callbacks.py](../../app/controler/workers/callbacks.py)、[app/worker/execution/executor.py](../../app/worker/execution/executor.py)）：**
  - `JobCoordinator.initialize_execution` 读取 `attempt.coding_agent` 的设置时，除 `model` / `effort` 外一并取出 `utility_model` / `utility_effort`，经 `ExecutionInputs` 与 `ExecuteRequest.from_job` 放入 `AssignmentArguments`。
  - `WorkerExecutor._code` 首次编码前调用 `self.workspaces.skills.install(...)` 时传入 `assignment.utility_model`、`assignment.utility_effort`（以及本轮已选定的 `agent`），不再复用编码 `model` / `effort`。
- 实施时同步更新[组件说明](../architecture/components.md)、[工作区 Skill 选择](../feature-walkthroughs/workspace-skills.md)、[部署说明](../deployment/README.md)与 [CHANGELOG](../../CHANGELOG.md)。

### 不采用的方案与原因

1. **按控制台「Worker 默认编码 Agent」路由推理，而非跟随 Flow 的 `coding_agent`：** 不满足同一台多后端 Worker 上为不同 Flow 使用各自所选 Agent（及其对应工具模型）的要求，也与明确需求不符。
2. **仅当存在匹配 Flow `coding_agent` 的 Worker 时才派发推理（无匹配则阻塞等待）：** 违背「不存在这种 `coding_agent` 时回退到排名第一后端」的要求，会导致异构集群下单个后端离线即卡死命名或评审。采用偏好排序 + 回退排名第一后端兼顾了匹配优先与可用性。
3. **把首次编码前的 Skill 选择拆成控制端调度的独立 `JobKind.INFERENCE` 作业：** 共享 Skill 仓库快照与项目 `.agents/skills/` 冲突检查均归 Worker 本地持有（见[工作区 Skill 选择](../feature-walkthroughs/workspace-skills.md)），拆回控制端需新增跨端目录扫描协议或让控制端克隆仓库，复杂度远超收益。在现有 `AssignmentArguments` 携带 `utility_model` / `utility_effort` 可保持工作区所有权不变，并让 Skill 选择与同 Flow 的 Agent Worker 推理使用完全一致的后端与工具模型。

## 2. 方案变更记录

### [001] 按批准方案实施（协议 v46）

- 已完成 `resolve_inference_backend`、`choose_inference_worker(..., preferred_agent=...)`、`InferenceJob.coding_agent`、`InferenceRequest.coding_agent`、`AssignmentArguments.utility_model/utility_effort`、原生 `execute=False` Agent Worker 的 `Register` 后端上报与 `WorkerRuntime.infer` 授权路由，以及 `WorkerExecutor._code` 首次编码前 Skill 选择改用工具模型设置。
- 实施细节：`WorkerRuntime.registered_coding_agent` 在 `execute=True` 时直接返回 `settings.coding_agent`，保证测试替身覆盖单个后端适配器时不会改变 Worker 的启动默认身份；`execute=False` 时仅原生编码后端（`codex`/`amp`/`agy`）上报 `coding_agent` 与 `allowed_coding_agents`，`BubCodingAgent` 仍上报 `None`。
- 已同步更新[组件说明](../architecture/components.md)、[工作区 Skill 选择](../feature-walkthroughs/workspace-skills.md)、[部署说明](../deployment/README.md)与 [CHANGELOG](../../CHANGELOG.md)。验证、对照实验与限制记录在 PR 证据中。
