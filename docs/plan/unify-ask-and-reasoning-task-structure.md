# 统一工作区 Ask 与独立推理的任务和回执

控制端和 Worker 之间统一使用带类型的任务输入和成功回执。命名、分支名校验和技能选择归工作区准备业务。保留既有调度、租约、取消、模型选择和用户可见结果。升级时假定旧工作区 Ask 均已结清，新版本内的重试行为保持不变。

## 方案

### 验收示例

在已初始化的工作区中，只有一个可选技能 `review`。以下示例展示拟议的派发边界，两个输入分别交给现有工作区执行通道和独立推理通道。

```python
ask = AskTask(
    flow_id=7, attempt_id=9, repo="org/repo",
    input=PreparationInput(issue_number=None, task_content="检查改动", need_naming=False),
)
infer = InferenceDispatch(
    input=InferenceTask(messages=[AskMessage(role="user", content="概括改动")]),
)
assert ask.kind == "ask" and infer.kind == "inference"
```

- 现在只有工作区任务把准备字段平铺在任务上，推理直接发送模型输入。改后两者序列化都通过 `kind` 和 `input` 传入业务参数，通过 `kind` 和 `output` 返回成功结果。两种任务的顶层都没有命名或技能字段。
- 工作区模型返回 `{"skills":["review"]}` 时，只在本地链接该技能。控制端从 `result.output` 取得会话标识，标题和分支名为空。候选为空且无需命名时跳过模型，仍返回成功回执。返回未知技能时准备失败，不建链、不启动编码，重试保留原工作区和冻结输入。
- 向 v70 任务或回执解析入口传入旧版平铺格式时，校验失败。用 v70 的冻结输入重试时复用原工作区，重放 v70 成功回执时只排队一次编码。
- 打开命名后，准备业务在同一轮请求标题、分支名和技能。控制端仍检查远端分支并原子写入标题、排队编码。独立推理返回普通文本时无需任何命名字段，按原请求 ID 和摘要验证，摘要不符仍报 `invalid_response`。

### 跨模块接口和职责

在协议层定义共享结构，具体类型限定载荷。以下为字段示意，现有 RPC 外层继续负责作业身份和失败传递。

```text
Task[T]     = {kind, input: T}
Receipt[R]  = {kind, output: R}

AskTask           = Task[PreparationInput] + flow_id, attempt_id, repo, coding_agent
AskResult         = Receipt[PreparationOutput]
InferenceDispatch = Task[InferenceTask]
InferenceReceipt  = Receipt[InferenceOutput]

PreparationInput  = {issue_number, task_content, images, need_naming}
PreparationOutput = {title, branch_slug, session_id}
```

- [工作区派发](../../app/controler/workflow/attempts.py)冻结准备输入。绑定信息留在工作区任务上供调度和执行校验。[准备业务](../../app/worker/execution/preparation.py)负责本地候选、是否跳过、提示词、Schema、结果校验和链接。[执行器](../../app/worker/execution/executor.py)负责只读保护和调用记录，仓库状态检查通过后才应用业务结果。[控制端](../../app/controler/workflow/results.py)消费准备回执。通用结构无需了解标题或技能。
- [推理派发](../../app/controler/workers/assignment_dispatch.py)把原任务包装进 `InferenceRequest.arguments`，请求标识检查读取 `arguments.input.request_id`。[Worker](../../app/worker/transport/inference.py)解包后调用现有推理接口，成功时将回执放入 `InferenceResult.output`，控制端解包后再验证和持久化。失败保持原有互斥分支。两条路径继续复用[单轮执行](../../app/worker/execution/ask.py)，独立推理仍有有限超时且不接触工作区。
- 控制端与 Worker 配套升级到[协议 v70](../../app/contracts/protocol/common.py)。升级前的工作区 Ask 均已结清，没有待派发、待重试、待应用或待确认的旧任务与回执。删除旧版冻结输入转换和旧版成功回执兼容类型，派发、重试与重放只接受新结构。控制端保留已结清的记录。Worker 启动前自动将本地已确认的旧 Ask 成功回执转存到 `acknowledged_terminal`，保留摘要和任务身份，避免按新协议解析旧回执。
- 这一前提仅适用于工作区 Ask。独立推理的领域接口、持久化 v1 内容与摘要不变，包装仅用于传输。
- 实施时同步更新[模块职责](../architecture/components.md)和[工作区技能演练](../feature-walkthroughs/workspace-skills.md)。用协议往返、拒绝旧版平铺格式、v70 任务重试与回执重放、准备成功与失败、独立推理派发覆盖上述示例。

### 取舍

仅复用单轮调用仍会让任务协议直接依赖命名规则。把工作区准备改成由控制端生成完整模型请求，则需跨端传递本地技能快照，还会让控制端参与本地选择。采用类型化载荷增加一次推理传输包装和协议升级成本，保留现有工作区权限边界及独立推理调度方式。
