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
- **控制端派发与 Worker 注册/执行（[app/controler/workers/assignment_dispatch.py](../../app/controler/workers/assignment_dispatch.py)、[app/worker/transport/state.py](../../app/worker/transport/state.py)、[app/worker/runtime.py](../../app/worker/runtime.py)）：**
  - `Register` 允许 `execute=False` 的原生 Agent Worker 上报 `coding_agent` 与 `allowed_coding_agents`（仍要求非空 `allowed_coding_agents` 必须搭配且包含 `coding_agent`，`execute=False` 仍禁止携带编码 `recoveries`）；非原生编码后端（如 `BubCodingAgent`）继续上报 `coding_agent=None`、`allowed_coding_agents=None`。所有编码能力边界仍由 `execute` 显式门控。
  - `AssignmentDispatch._inference_request` 直接按 `job.inference.coding_agent` 读取 `SettingsStore.get().for_backend(coding_agent)` 的 `(utility_model, utility_effort)` 并随 `InferenceRequest` 下发。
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

### [002] 拟议修订（待批准）：拆分 Skill 选择为外置推理并与分支命名合并

**变更原因与取代范围：** 复盘真实运行日志与架构边界后，确认在 `AssignmentArguments` 上新增 `utility_model` / `utility_effort` 并在 Worker 编码前本地拉起一次独立 Agent 会话存在三类问题：（1）编码协议混入工具模型参数，无法复用控制端推理路由（包括 `__local_bub__` 直连模型与 `execute=False` 推理节点）、自动重试及 `jobs.inference` 审计；（2）单次经编码 CLI 做分类输入开销大且偶发漏选；（3）选择器运行在隔离 `inference` 目录、对目标仓库已有 Skill 与 VCS 上下文完全不可见（导致项目依赖的 `jj-review-gate` 持续漏选）。本修订**取代**初始方案中[不采用的方案 #3](#不采用的方案与原因)以及 `[001]` 中 `AssignmentArguments.utility_model` / `utility_effort` 与 Worker 侧模型选 Skill 的做法；推理路由与原生 `execute=False` Worker 能力保持 `[001]` 不变。

#### 验收示例（拟议，尚未执行）

1. **新 Flow 合并命名与 Skill 选择：** 共享 Skill 仓库包含常驻项 `style`（`always_on: true`）和可选项 `database`、`ui`；目标 `jj` 仓库的 `.agents/skills/` 已存在 `plan-first-workflow`。Flow #1（`attempt.coding_agent == "codex"`）提交改表任务。
   - **当前行为（`[001]`）：** `INITIAL` 仅返回空结果；`flow_naming` 单独跑一次推理；随后 `CODING` 通过 `AssignmentArguments.utility_model/utility_effort` 在 Worker 本地再调用一次模型选 Skill，且选择器看不到仓库已有 Skill 与 VCS。
   - **预期行为：** `INITIAL` 检出工作区后返回 `WorkspaceInitResult(skills=WorkspaceSkillCatalog(snapshot_sha=<sha>, candidates=[database, ui], existing_skills=["plan-first-workflow"], vcs="jj"))`，并在 Worker SQLite 固定该工作区槽位对 `<sha>` 的引用；控制端将命名与选 Skill **合并为一次 `flow_naming` 推理作业**（`output_schema` 同时要求 `title`、`branch_slug` 及限定于候选 `enum` 的 `skills`；若为 Issue 任务则拉取完整标题与正文供命名与选 Skill 共用）；推理走统一推理路由并返回 `{"title": ..., "branch_slug": ..., "skills": ["database"]}`；控制端核验后将 `SkillSelection(snapshot_sha=<sha>, skills=["database"])` 写入 `CodingTask`；Worker 在首次编码前按该清单**纯本地建软链**（链接常驻 `style` + 选中 `database`，不调用任何模型），随后仅以编码模型启动编码主回合；`AssignmentArguments` 移除 `utility_model` / `utility_effort`。
2. **无可选 Skill 时的退化路径：** 未配置 Skill 仓库，或快照中全为常驻项 / 均与工作区已有同名项冲突（`candidates=[]`）。
   - **预期行为：** `flow_naming` 仍只要求输出 `{"title", "branch_slug"}`；若 `snapshot_sha` 非空，完成后向 `CodingTask` 传入 `SkillSelection(snapshot_sha=<sha>, skills=[])` 以纯本地链接常驻项；未配置仓库时 `WorkspaceInitResult.skills=None` 且 `CodingTask.skill_selection=None`。
3. **已有分支的新 Attempt（跳过 `naming`）：** 如归档 Flow 重开（`resume_flow`）或首次编码失败后重建工作区重试，此时 `delivery` 已存在。
   - **预期行为：** 若 `WorkspaceInitResult.skills` 含非空 `candidates`，控制端排入一次独立的 `skill_selection` 推理作业（仅输出 `{"skills": [...]}`，不改写 `flow.title` / `flow.title_job_id`），失败时将 Flow 转入 `BLOCKED` 且用户重试直接重跑该推理而不必重做 `INITIAL`，完成后带 `CodingTask.skill_selection` 入队 `CODING`；若无可选候选则直接入队 `CODING`。
4. **安全与快照保活边界：**
   - 推理输出包含候选集外名称或非法 JSON 时，控制端按 `invalid_response` 拒收并走标准推理重试/失败，绝不写入 `CodingTask`；
   - `INITIAL → INFERENCE → CODING` 跨 RPC 期间（含 Worker 重启或 `CODING` 失败重试）若 Skill 仓库推送新版触发 `_prune`，槽位在 SQLite 登记的 `snapshot_sha` 固定引用保护该快照不被删除，直至该槽位被重新 `claim` 或 `release`；
   - 续跑编码（`resume_session_id` 非空）仍跳过 Skill 安装，沿用已有链接；控制器切换重连期间，正在执行的 `CODING` 直接按 `CodingTask.skill_selection.snapshot_sha` 使用本地快照，不依赖新连接完成 `sync_skills`。

#### 跨模块接口与行为

所有协议变更仍在当前未合并 PR 的 `PROTOCOL_VERSION = 46` 内收敛，无需数据库迁移：

```python
# app/contracts/protocol.py (wire v46)
class SkillCandidate(ProtocolModel):
    name: SkillName = Field(max_length=64)
    description: str = Field(min_length=1, max_length=1024)
    allowed_tools: str = Field(default="", max_length=512, exclude_if=lambda value: not value)

class WorkspaceSkillCatalog(ProtocolModel):
    snapshot_sha: str = Field(pattern=r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
    candidates: list[SkillCandidate] = Field(default_factory=list, max_length=128)
    existing_skills: list[str] = Field(default_factory=list, max_length=128, exclude_if=lambda value: not value)
    vcs: VcsKind | None = Field(default=None, exclude_if=lambda value: value is None)

class SkillSelection(ProtocolModel):
    snapshot_sha: str = Field(pattern=r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
    skills: list[SkillName] = Field(default_factory=list, max_length=128)

class WorkspaceInitResult(ProtocolModel):
    kind: Literal["workspace_init"] = "workspace_init"
    skills: WorkspaceSkillCatalog | None = Field(default=None, exclude_if=lambda value: value is None)

class CodingTask(ProtocolModel):
    ...
    skill_selection: SkillSelection | None = Field(default=None, exclude_if=lambda value: value is None)

class AssignmentArguments(ExecutionIdentity):
    # Remove utility_model / utility_effort added in [001]; retain only coding model / effort.
    ...
    model: str | None = None
    effort: str | None = None

# app/domain/inference_models.py
class SkillSelectionScope(InferenceModel):
    snapshot_sha: str = Field(pattern=r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
    candidates: tuple[str, ...] = Field(default=(), max_length=128)

class InferenceJob(InferenceModel):
    ...
    validation: Literal["text", "review", "flow_naming", "skill_selection"] = "text"
    skill_selection_scope: SkillSelectionScope | None = None  # Stored in existing jobs.inference JSONB.
```

- **Worker 侧（[app/worker/execution/skill.py](../../app/worker/execution/skill.py)、[app/worker/execution/workspaces.py](../../app/worker/execution/workspaces.py)、[app/worker/execution/executor.py](../../app/worker/execution/executor.py)）：**
  - `WorkerExecutor._initialize_workspace` 在 `claim` 之后调用 Skill 目录发现：若当前连接配置了来源则获取并校验本地快照、扫描 `SKILL.md`、剔除常驻项与工作区已有同名项、收集工作区已有 Skill 名与 VCS 类型，将该工作区槽位对 `snapshot_sha` 的固定引用持久化到 Worker SQLite（由 `_prune` 保护，并在下次 `claim` 或 `release` 时解除），通过 `WorkspaceInitResult.skills` 上报控制端。
  - `WorkerExecutor._code` 首次编码前仅根据 `CodingTask.skill_selection` 从对应 `snapshot_sha` 纯本地链接常驻项与选中项（继续校验 `.gitignore` 归属、防 symlink 逃逸与候选存在性），彻底移除 Worker 侧选 Skill 的模型调用与 `utility_model` / `utility_effort` 透传。
- **控制端工作流与推理（[app/controler/workflow/attempts.py](../../app/controler/workflow/attempts.py)、[app/controler/workflow/results.py](../../app/controler/workflow/results.py)、[app/controler/workflow/service.py](../../app/controler/workflow/service.py)、[app/persistence/inference.py](../../app/persistence/inference.py)、[app/controler/workflow/coordinator.py](../../app/controler/workflow/coordinator.py)）：**
  - `AttemptService.read_initialized_workspace_inputs` 在 `WorkspaceInitResult.skills` 含非空候选且为 Issue 任务时读取完整 `task_content`（无候选且已有 `issue_title` 时保持原快速路径）。
  - `AttemptService.on_workspace_initialized` 按「是否需要命名 × 是否有可选 Skill」决定入队：需要命名时入队单次 `flow_naming` 推理（有候选则合并 `skills` 输出字段与 `SkillSelectionScope`）；无需命名但有候选时入队独立 `skill_selection` 推理；无需命名且无候选时直接入队 `CODING`。
  - `ResultApplication._apply_inference` 核验 `flow_naming`（含合并时的 `skills` 子集校验）与 `skill_selection` 的结构化输出，通过后将 `SkillSelection` 写入 `CodingTask` 并入队 `CODING`。
  - `InferenceStore.settle_inference` 与重试入口对 `skill_selection` 失败按与 `flow_naming` 一致的语义触发 `RESULT_FAILED` 并支持跳过 `INITIAL` 直接重试推理。
  - `JobCoordinator`、`ExecutionInputs`、`ExecuteRequest.from_job` 移除 `utility_model` / `utility_effort`。
- 批准并实施后，同步更新[组件说明](../architecture/components.md)、[工作区 Skill 选择](../feature-walkthroughs/workspace-skills.md)与 [CHANGELOG](../../CHANGELOG.md)。

#### 不采用的方案与原因

1. **维持 `[001]` 的 `AssignmentArguments.utility_*` + Worker 本地模型选 Skill（已取代）：** 在编码协议中耦合工具模型字段，脱离控制端推理路由、重试与审计体系，且盲选模式缺乏仓库上下文。
2. **由控制端直接经 GitHub API 拉取 Skill 仓库与目标仓库目录：** 增加控制端 GitHub 读配额消耗，且难以与 Worker 本地快照版本和项目工作区实际文件状态保持强一致；改由 `WorkspaceInitTask` 就地扫描并固定 `snapshot_sha` 边界更清晰。
3. **新 Flow 将 `naming` 与 `skill_selection` 拆成两个并行推理并引入双任务汇合 barrier：** 既多一次模型调用又显著增加状态机与重试复杂度；需要命名时合并为单次结构化推理、跳过命名时退化为独立 `skill_selection` 推理，兼顾延迟与状态机简洁性。

### [003] 拟议修订（待批准）：统一命名与选 Skill 路径、全量获取 Issue 正文并前置链接常驻 Skill（修订 `[002]`）

**变更原因与取代范围：** 按评审意见进一步收敛 `[002]` 的分支与职责：（1）已有分支不再跳过启动推理，也不再引入独立的 `skill_selection` 校验类型，所有 `INITIAL` 统一进入单条 `flow_naming` 路径，仅在已有 `delivery` 时不采纳命名结果；（2）凡是关联 GitHub Issue 的任务，在 `INITIAL` 完成后一律读取完整 `task_content`（标题+正文）并直接注入启动推理与后续编码，避免仅凭标题做命名/选 Skill 以及重复读取；（3）Worker 在 `INITIAL` 检出目标仓库后直接链接所有不冲突的 `always_on` Skill，Prompt 候选集彻底排除常驻项与项目已有项。本修订取代 `[002]` 中关于独立 `skill_selection` 校验类型、Issue 标题快速路径及延迟到 `CODING` 链接常驻项的约定；其余协议字段与路由规则沿用 `[002]`。

#### 验收示例（拟议，尚未执行）

1. **前置链接常驻 Skill，Prompt 仅含可选项：** 共享 Skill 仓库含常驻项 `style` 与可选项 `database`、`ui`；目标 `jj` 仓库 `.agents/skills/` 已有 `plan-first-workflow`。
   - **预期行为：** `INITIAL`（`WorkspaceInitTask`）完成后，工作区 `.agents/skills/style` 已直接建好软链并记入本地收据与 `.gitignore`；`WorkspaceInitResult.skills` 仅上报可选候选 `[database, ui]`、`installed_skills=["plan-first-workflow", "style"]`、`vcs="jj"` 与 `snapshot_sha`；启动推理 Prompt 中不包含 `style` 也不包含 `plan-first-workflow`。若后续无可选候选（`candidates=[]`），`flow_naming` 仅输出 `{"title", "branch_slug"}`，`CodingTask.skill_selection` 为 `None`，`CODING` 直接沿用 `INITIAL` 已建好的常驻软链。
2. **已有分支走统一 `flow_naming` 路径但不接受命名结果：** 归档 Flow 重开（`resume_flow`，新 Attempt 已绑定 `delivery.branch="feat/x-attempt-2"`）或首次编码失败后重建工作区重试。
   - **预期行为：** `INITIAL` 完成后仍统一入队 `flow_naming`（挂到 `flow.title_job_id`；若存在可选候选则合并输出 `skills`）；推理失败时复用既有 `flow_naming` 失败转 `BLOCKED` 与 `retry_failed_naming` 重试机制；推理成功时，因当前 Attempt 已有 `delivery`，控制端**忽略**推理返回的 `title` 与 `branch_slug`（不覆盖原有 `flow.title`、不校验或改写 `delivery.branch`），仅采纳校验后的 `skills` 入队 `CODING`。
3. **Issue 任务统一获取完整 `task_content`：** 对关联 `issue_number` 的 Flow，无论是否为新 Flow 或是否存在可选 Skill，`INITIAL` 完成后控制端通过 `PreparationReads.task_content` 获取完整 Issue 标题与正文，将其用于 `flow_naming` 推理输入并随该推理作业传递至后续 `CODING`（无需在 `_apply_inference` 再次拉取 Issue 正文，重试 `flow_naming` 时沿用同一正文）。

#### 跨模块接口与行为

相比 `[002]` 进一步精简（仍在 `PROTOCOL_VERSION = 46`，无需数据库迁移）：

```python
# app/contracts/protocol.py (wire v46)
class WorkspaceSkillCatalog(ProtocolModel):
    snapshot_sha: str = Field(pattern=r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
    candidates: list[SkillCandidate] = Field(default_factory=list, max_length=128)
    installed_skills: list[str] = Field(default_factory=list, max_length=128, exclude_if=lambda value: not value)
    vcs: VcsKind | None = Field(default=None, exclude_if=lambda value: value is None)

# app/domain/inference_models.py
class InferenceJob(InferenceModel):
    # Keep validation unchanged: Literal["text", "review", "flow_naming"] (no separate "skill_selection" kind).
    ...
    validation: Literal["text", "review", "flow_naming"] = "text"
    skill_selection_scope: SkillSelectionScope | None = None
```

- **Worker 侧（[app/worker/execution/skill.py](../../app/worker/execution/skill.py)、[app/worker/execution/executor.py](../../app/worker/execution/executor.py)）：**
  - `WorkerExecutor._initialize_workspace` 检出工作区后，完成快照获取、SQLite 槽位 `snapshot_sha` 固定、**立即链接全部不与项目冲突的 `always_on` Skill**（写收据与 `.gitignore`），并返回剔除了常驻项与项目已有项的 `candidates` 及 `installed_skills`、`vcs`。
  - `WorkerExecutor._code` 首次编码前仅当 `CodingTask.skill_selection` 含待装可选 Skill 时，按 `snapshot_sha` 幂等追加链接这些可选 Skill 并更新收据与 `.gitignore`（保留 `INITIAL` 已建好的常驻软链）；重试同一次 `CODING` 不破坏已有常驻链与可选链；续跑（`resume_session_id`）仍跳过安装。
- **控制端侧（[app/controler/workflow/attempts.py](../../app/controler/workflow/attempts.py)、[app/controler/workflow/results.py](../../app/controler/workflow/results.py)）：**
  - `AttemptService.read_initialized_workspace_inputs` 对任意 `flow.issue_number is not None` 均拉取完整 `task_content`。
  - `AttemptService.on_workspace_initialized` 移除 `if delivery is None` 分叉，统一调用 `enqueue_naming(flow, content, skills=...)`（并在 Issue Flow 时将该完整 `content` 随作业保存供后续 `enqueue_coding` 直接复用）。
  - `ResultApplication._apply_inference` 统一处理 `flow_naming`：核验 `title`、`branch_slug` 及（有候选时的）`skills`；仅当 `delivery is None` 时校验远端分支、写入 `flow.title` 并采用 `branch_slug`，当 `delivery is not None` 时不采纳命名结果，保留既有标题与 `delivery.branch`，仅透传选出的 `SkillSelection` 入队 `CODING`。

#### 不采用的方案与原因

1. **在 `[002]` 中为已有分支单独新增 `validation="skill_selection"` 类型与分支重试路径（已取代）：** 统一经由 `flow_naming` 并在已有 `delivery` 时忽略命名结果，彻底消除了第二套推理校验模式、`on_workspace_initialized` 分叉以及额外重试分支。
2. **延迟到 `CODING` 再链接 `always_on` Skill（已取代）：** 在 `INITIAL` 检出工作区后立即链接常驻项，既让无可选 Skill 时的 `CODING` 无需再触碰快照，也能在 `INITIAL` 阶段提前暴露 `.gitignore` 归属冲突或无效 `SKILL.md` 头部。

### [004] 按批准修订 `[002] + [003]` 实施完成（含已有分支无可选 Skill 短路）

- 已完成 `[002]` 与 `[003]` 批准范围内的全部改造，并落地确认后的短路规则：当当前 Attempt 已有 `delivery` 且 `WorkspaceInitResult.skills` 无可选候选时，跳过 `flow_naming` 直接入队 `CODING`；存在可选候选时走统一 `flow_naming` 路径并在结果应用时保留原有 `flow.title` 与 `delivery.branch`，仅采纳校验通过的 `SkillSelection`。
- 协议收敛在同一未合并 PR 的 `PROTOCOL_VERSION = 46` 内：移除 `AssignmentArguments.utility_model` / `utility_effort` 与 `ExecutionInputs` 对应字段；新增 `WorkspaceInitResult.skills`（`WorkspaceSkillCatalog`）与 `CodingTask.skill_selection`（`SkillSelection`），无数据库迁移。
- Worker 侧在 `INITIAL` 阶段完成 `always_on`（沿用 `metadata.always_on: "true"` 及顶层 `always_on: true`）前置链接、SQLite 槽位快照固定引用（`skill/pin/<slot>`）与可选候选/上下文上报；`CODING` 首次编码前仅按清单纯本地幂等追加建链，不再调用任何模型。
- 已同步更新[组件说明](../architecture/components.md)、[工作区 Skill 选择](../feature-walkthroughs/workspace-skills.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[部署说明](../deployment/README.md)与 [CHANGELOG](../../CHANGELOG.md)。验证、对照实验与限制记录在 PR 证据中。

### [005] 批准并实施：将启动命名与可选 Skill 选择迁入工作区只读 Ask 作业（`JobKind.ASK`，取代 `[002]–[004]` 的外部 `flow_naming` 选 Skill 方案）

**变更原因与取代范围：** 在审视 `[002]–[004]` 的跨网络往返（Worker 在 `INITIAL` 扫描并经协议上报 `WorkspaceSkillCatalog` 给控制端，再由控制端把 `SkillSelection` 传回 `CodingTask`）后，确认凡是能初始化工作区的机器本就具备原地推理能力，且若前置准备继续演进为读取仓库上下文的工作，放到工作区原地以只读 **Ask 模式**执行更自然、通信更轻、契约更纯粹。本轮按批准决策将启动准备改型为独立的 `JobKind.ASK`（`AskTask` → `AskResult`），取代 `[002]–[004]` 中经 `JobKind.INFERENCE` / `WorkspaceInitResult.skills` / `CodingTask.skill_selection` 传递 Skill 清单的做法，同时保留既有 `[001]` 推理路由与 `[003]–[004]` 的流程不变量（`INITIAL` 前置链接 `always_on` 与槽位固定引用、Issue 全量读取、工具模型执行、已有分支忽略命名且无候选短路）。

#### 跨模块接口与行为（维持在同一未合并 PR 的 `PROTOCOL_VERSION = 46`，无数据库迁移）

```python
# app/domain/jobs.py
class JobKind(StrEnum):
    INITIAL = "initial"
    ASK = "ask"
    CODING = "coding"
    ARCHIVE = "archive"
    INFERENCE = "inference"
    SESSION_ARCHIVE = "session_archive"

# app/contracts/protocol.py (wire v46)
class WorkspaceInitResult(ProtocolModel):
    pass  # Pure workspace initialization receipt; no Skill catalog on wire.

class AskTask(ProtocolModel):
    flow_id: int
    attempt_id: int
    repo: str
    issue_number: int | None = None
    task_content: str
    images: list[str] = Field(default_factory=list)
    coding_agent: CodingBackend = "codex"
    need_naming: bool = True

class AskResult(ProtocolModel):
    title: str | None = None
    branch_slug: str | None = None
    session_id: str | None = None
```

- **Worker 侧（[app/worker/execution/skill.py](../../app/worker/execution/skill.py)、[app/worker/execution/executor.py](../../app/worker/execution/executor.py)、[app/worker/amp/\_\_init\_\_.py](../../app/worker/amp/__init__.py)）：**
  - `WorkerExecutor._initialize_workspace` 检出仓库后调用 `SkillSnapshots.install_always_on`，在 SQLite 固定该槽位的快照 SHA（`skill/pin/<slot>`）并立即链接全部不与项目冲突的 `always_on` Skill，返回纯净的 `WorkspaceInitResult()`。
  - `WorkerExecutor._ask` 在已绑定的工作区目录原地运行只读 Ask 回合：从固定快照本地读取可选 Skill 候选（排除 `always_on` 与项目已有同名项）；当 `not task.need_naming and not candidates` 时**零模型调用直接短路**返回 `AskResult()`；否则将结构化 JSON Schema 写入工作区外的临时目录（避免污染 Git/jj 工作区），传入 `CodingExecutionContext(images=..., skill_dirs=..., keep_session=False)`（无 GitHub 推送凭据、无 `WorkerMCP`，且在 Amp 上不加 `--no-archive-after-execute` 以便一次性线程自动归档）并以 `assignment.model` / `assignment.effort`（工具模型）启动 `agent.start`；返回后核验 `require_idle_repository(workspace)` 且 Git `HEAD` / jj `@` 未移动，严格校验 JSON 输出（`need_naming` 时校验 `title`/`branch_slug`，有候选时校验 `skills ⊆ candidates`），按 `replace_optional=True` 幂等更新本工作区的可选 Skill 软链（保留 `always_on`），最后仅向控制端返回 `AskResult(title, branch_slug, session_id)`。
  - `WorkerExecutor._code` 不再执行任何 Skill 安装，仅读取已链接的 `skill_link_dirs`。
- **控制端侧（[app/controler/workflow/attempts.py](../../app/controler/workflow/attempts.py)、[app/controler/workflow/coordinator.py](../../app/controler/workflow/coordinator.py)、[app/controler/workflow/results.py](../../app/controler/workflow/results.py)、[app/controler/workflow/service.py](../../app/controler/workflow/service.py)、[app/persistence/console.py](../../app/persistence/console.py)）：**
  - `INITIAL` 完成后，对 Issue 任务统一经 `PreparationReads.task_content` 读取一次完整标题与正文，并由 `AttemptService.on_workspace_initialized` 无条件入队 `JobKind.ASK`（`need_naming = delivery is None`，保存冻结 `AskTask` 与 `issue_content`；`need_naming=True` 时关联 `flow.title_job_id`）。
  - `JobCoordinator.initialize_execution` 为 `AskTask` 下发 `(defaults.utility_model, defaults.utility_effort)` 到 `AssignmentArguments.model` / `effort`（协议不增加 `utility_*` 字段），`_assignment_secret` 对 `AskTask` 返回 `None`（不签发推送令牌）。
  - `ResultApplication._apply` 处理 `JobKind.ASK`：`delivery is None` 时校验 `title` / `branch_slug` 与远端分支可用性（可重试 GitHub 错误经 `verify_next_at` 退避），原子写入 `flow.title` 并入队 `CODING`；`delivery is not None` 时忽略 `AskResult` 中的任何命名字段，保留原有 `flow.title` 与 `delivery.branch` 并直接入队 `CODING`（沿用保存的 `issue_content`）。
  - `JobKind.ASK` 失败将 Flow 转入 `BLOCKED`；显式 `retry()` 优先经 `AttemptService.retry_ask` 直接复用已初始化的工作区重试 `JobKind.ASK`（仅当工作区绑定丢失/释放时回退重跑 `INITIAL`）。
  - 移除协议中的 `WorkspaceSkillCatalog`、`SkillCandidate`、`SkillSelection`、`InstalledSkillName` 与领域层的 `SkillSelectionScope`、未使用的 `AttemptService.enqueue_naming` / `retry_failed_naming`、只写不读的 `issue_title` 传参链及 `_apply_inference` / `settle_inference` 中的旧 `flow_naming` 活跃分支（仅在 `InferenceJob.validation` 的 `Literal` 中保留 `"flow_naming"` 以反序列化历史数据库行）；将 `BRANCH_SLUG_SHAPE` / `BRANCH_SLUG_PATTERN` / `is_valid_flow_title` / `is_valid_branch_slug` / `reopened_branch` 收敛到 [app/domain/branches.py](../../app/domain/branches.py) 作为控制端与 Worker 的单一契约所有者。

#### 不采用的方案与原因

1. **复用 `CodingPurpose = "answer"` 承担工作区准备：** `"answer"` 与已有 PR 评论回复强耦合（`CodingTask._answer_requires_pr` 要求 `pr_number`，并绑定 `resume_session_id`、编码模型、`CodingOutput` 与 `revisions.py`/`thread_effects.py`），强行复用会破坏现有契约并产生大量 `if pr_number is None` 分叉。
2. **新增 `CodingPurpose = "prepare"` 塞进 `CodingTask` / `CodingResult`：** 需要放宽 `CodingTask.branch` 非空校验，并在 `WorkerExecutor._code`、`tools.py`、`initial.py`、`results.py`、`service.py` 多处拆分支判断；独立为 `JobKind.ASK`（`AskTask` → `AskResult`）与现有 `INITIAL` / `CODING` / `ARCHIVE` 平行，类型边界清晰且与原生 CLI Ask 模式概念一致。
3. **继续沿用 `[002]–[004]` 的外部 `flow_naming` 推理传递 Skill 列表（已取代）：** 需要跨协议往返传输 Skill 目录与选择结果，且推理进程不在目标工作区目录中，无法原地读取仓库上下文或承载后续更重的只读准备工作。
