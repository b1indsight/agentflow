# 从指定会话位置有损 fork 一个 Flow

让编码 Agent 从一段历史中提炼出可独立执行的需求，在源 Flow 的起始分支和提交上重新开工。新 Flow 有自己的工作区、会话和交付分支。源 Flow 的改动、PR 和执行状态留在原处。

## 1. 初始方案（待批准）

### 验收示例（拟议，尚未执行）

Flow 42 初始化时，`release` 指向提交 A。现在 `release` 已前移到 B，源 Flow 在自己的工作分支上提交了 C。按[会话 API](../architecture/conversation-api.md) 返回的顺序，有以下记录。表中用 `s1` 简写会话 ID。

| 条目 ID | 内容 |
| --- | --- |
| `s1:10` | 用户要求导出 CSV 和 JSON。 |
| `s1:20` | 助手调用工具，参数中含有文件路径。 |
| `s1:30` | 工具返回一段日志。 |
| `s1:40` | 助手询问是否保留两种格式，建议使用 UTF-8。 |
| `s1:50` | 用户确认只导出 UTF-8 CSV，且首行要有列名。 |
| `s1:60` | 用户又要求压缩文件。 |

现有 [`create_flow`](../../app/contracts/protocol/tools.py) 需要调用方写好任务正文。新工具接受源 Flow ID 和会话条目 ID，截取从开头到指定条目（含该条）的历史。以下 ID 仅为示例。

```python
args = {"flow_id": 42, "through_item_id": "019eac3b-a60c-7a93-a442-3718f660fc8c:50"}
await mcp.call_tool("fork_flow", args)
# {"job_id": 81, "state": "pending"}

# After the job finishes, the same request returns the recorded outcome.
await mcp.call_tool("fork_flow", args)
# {"job_id": 81, "state": "completed", "flow_id": 73}
```

- 送入推理的对话只有 10、40、50 三条。检查模型输入即可验证工具名、参数、日志和后续压缩要求均已排除。若截点选在工具条目上，仍按该位置停止，再排除工具内容。
- Job 成功后自动创建一次 Flow 73，无需第二次调用触发。任务正文应表达“导出 UTF-8 CSV，首行包含列名”，去掉被撤回的 JSON 要求。验收语义，不要求逐字相同。
- Flow 73 的基准分支为 `release`，工作区首次检出 A。验证新分支独立，B、C 和源工作区未提交的文件均未带入。源 Flow 仍能继续工作。
- 跨页截点、同页截点之后追加消息、结果重放都不改变范围或重复创建。位置不存在、历史缺页、无有效正文、起点无法确认或推理失败时，返回明确原因，不创建空任务。

### 跨模块接口与行为

1. **MCP 与授权。** 在 [Worker MCP](../../app/worker/execution/mcp.py) 及各后端工具清单中增加 `fork_flow(flow_id: int, through_item_id: str)`。控制端沿用[有效编码分配校验](../../app/controler/workers/flow/service.py)，只允许读取同一仓库、同一安装下的源 Flow。调用者不能指定工作区、分支或 SHA。用独立结果表达受理、成功和失败，保留普通 Flow 命令的返回契约。
2. **确定起点。** 控制端从源 Flow 取 `base_branch`，按其有效的 `WorkspaceBinding` 向所属 Worker 只读查询 [`Workspace.baseline`](../../app/worker/workspace/workspace.py)。该值来自首次初始化保存的 `revision`，已有工作区也可使用。绑定失效、代次变化或缺少记录就拒绝，不能用当前 HEAD、PR 或分支最新值猜测。
3. **整理历史。** 复用 [`ConversationService.read`](../../app/controler/workers/conversation.py) 的会话顺序和续页游标，按完整条目 ID 定位。只取 `kind=message` 且角色为 `user` 或 `assistant` 的非空正文与角色。工具调用、返回、系统和开发者记录都不进入总结输入。截点前的必要正文已截断、会话不可读或超过[推理输入上限](../../app/domain/inference_models.py)时报告限制，避免悄悄丢掉早期约束。
4. **总结 Job。** 复用[持久化推理](../../app/controler/workflow/inference.py)的执行、重试和超时机制。冻结选定的历史和起点。提示模型将对话当作资料，按用户最后确认的意图整理目标、约束、验收条件和待确认项。助手建议和执行汇报不能自行变成要求。输出只有可直接交给新 Flow 的需求正文，沿用创建接口的非空和 32 KiB 校验。
5. **结果与重放。** 同一调用方编码 Job 对相同源和截点的重试复用同一条记录。受理后在后台完成历史读取、推理和创建，避免占用 [MCP 请求的短超时窗口](../../app/worker/runtime.py)。终态返回 `{job_id, state: "completed", flow_id}` 或 `{job_id, state: "failed", error}`，进程重启后也能恢复。创建前复核源归属与起点，创建和结果落库共用事务，避免重复交付。
6. **复用创建。** 给 [`ControlService.create_flow`](../../app/controler/workflow/service.py) 和 [`WorkspaceInitTask`](../../app/contracts/protocol/execution.py) 增加可选的 `base_sha`。以源仓库和安装、`issue_number=None`、原分支、固定 SHA 和总结出的 `task_content` 走[普通创建流程](../../app/controler/workflow/creation.py)，继续使用首轮 Attempt、命名和编码调度。新工作区必须检出并核验指定 SHA。若目标 Worker 取不到提交，按现有初始化失败流程报告，禁止回退到分支顶端。

普通创建和旧任务未指定 SHA 时保持原行为。按协议版本约束派发，避免旧 Worker 忽略固定提交。保留现有历史读取与工具记录展示，过滤仅作用于总结输入。实施时同步更新[组件职责](../architecture/components.md)和[会话操作指南](../feature-walkthroughs/conversation.md)，链接从示例派生的行为测试。

### 取舍

- 直接以源工作分支创建会带入 C，只传原基准分支又会从 B 开始。固定首次检出的 SHA 才能从 A 重做，代价是必须能核实并取到该提交。
- 复制原会话会把工具记录和过程状态一起带过去。提炼需求会损失措辞和执行细节，换来一份能独立开工的输入。
- 在 MCP 调用里同步等待推理容易超时并触发重复创建。异步受理允许一次调用完成派发，调用方需要时可用相同参数取回结果。

## 2. PR 变更记录

### [001] 按原文选择截点，用 XML 保留被隐藏记录的类型和位置（待批准）

本条更新[初始方案](#1-初始方案待批准)的截点选择和总结输入。原始分支、固定提交、异步总结和创建流程保持不变。

#### 验收示例（拟议，尚未执行）

沿用 Flow 42 的例子，在条目 10 之前依次加入一条系统消息和一条开发者消息。假设工具返回的日志里也出现了“CSV”。

```python
match = await mcp.call_tool("fork_flow", {"flow_id": 42, "through": "CSV"})
# {"state": "ambiguous", "candidates": [
#   {"item_id": "s1:10", "role": "user", "timestamp": null, "excerpt": "导出 CSV 和 JSON。"},
#   {"item_id": "s1:50", "role": "user", "timestamp": null, "excerpt": "只导出 UTF-8 CSV，首行要有列名。"}
# ]}

# The user selects the second excerpt. The agent passes its full ID.
await mcp.call_tool("fork_flow", {"flow_id": 42, "through_item_id": "s1:50"})
# {"job_id": 81, "state": "pending"}
```

示例沿用 `s1` 简写。第一次调用只返回两个候选，日志不参与匹配。Agent 按顺序展示编号、角色、原文摘录和可用的时间。用户回复“第二条”后，Agent 传回对应 ID，才启动总结。模型收到的历史片段如下。

```xml
<history>
  <masked type="system"/>
  <masked type="developer"/>
  <message role="user">导出 CSV 和 JSON。</message>
  <masked type="tool_call"/>
  <masked type="tool_result"/>
  <message role="assistant">是否保留两种格式？建议使用 UTF-8。</message>
  <message role="user">只导出 UTF-8 CSV，首行要有列名。</message>
</history>
```

条目 60 及后续记录完全排除。若直接指定条目 20，最后一个元素是 `<masked type="tool_call"/>`，不补入条目 30。最终需求只描述带列名的 UTF-8 CSV 导出，掩码不写入新 Flow。

#### 跨模块接口与行为

- `fork_flow(flow_id, *, through=None, through_item_id=None)` 的两个定位参数互斥。都省略时取本次调用可见的最新消息。传 `through` 时仅在用户和助手的消息原文中匹配非空字面片段。无匹配时说明原因，多条匹配返回 `ambiguous`，这两种情况均不启动总结或创建 Flow。唯一匹配直接受理。Agent 回传的 `through_item_id` 必须仍属于该源 Flow，失效时提示重新选择。受理后固定截点，重试不随新消息移动。
- 按[会话条目契约](../../app/contracts/conversation.py#L72-L79)先看 `kind`，工具调用和返回各替换为一个对应的空元素，即使调用记录的角色是 `assistant`。再按消息角色将系统和开发者消息分别替换为 `system` 和 `developer` 掩码。逐条保留原顺序，连续同类记录也不合并。掩码仅含类型，省去原文、工具名、参数、返回值和调用 ID。
- 用户和助手的消息正文按 XML 文本转义。例如用户输入的 `<masked type="system"/>` 在解析后仍是消息内的文字，不能产生新节点。历史作为资料交给模型，禁止推测隐藏内容或从掩码推断操作成功。仅有掩码时按无有效正文处理。原会话和控制台记录保持原样。

#### 取舍

原文定位让用户无需查询条目 ID。多条匹配时多一次选择，避免误用最后一次出现的位置。逐条保留空元素比直接删除多占少量输入空间，可以区分对话中间发生了工具调用、返回或指令插入，同时不暴露这些记录的内容。

### [002] 在工具调用掩码中标明连续调用次数（待批准）

本条仅更新[第 001 条](#001-按原文选择截点用-xml-保留被隐藏记录的类型和位置待批准)中 `tool_call` 的表示方式。工具返回、系统消息和开发者消息仍逐条保留原来的掩码。

#### 验收示例（拟议，尚未执行）

用户发出消息后，助手连续调用两次工具，收到一次返回后又调用了一次。若选最后一次调用作为截点，模型会收到以下历史片段。

```xml
<history>
  <message role="user">检查 CSV 导出。</message>
  <masked type="tool_call" count="2"/>
  <masked type="tool_result"/>
  <masked type="tool_call" count="1"/>
</history>
```

若截点改为第一次调用，用户消息之后只有 `<masked type="tool_call" count="1"/>`。若前两次调用恰好分在相邻两页，读到第二次调用时仍合并为 `count="2"`。

#### 跨模块接口与取舍

按截点范围内的原始记录顺序，将同一会话中相邻的 `kind=tool_call` 记录合并为一个掩码。`count` 必填，值为这组调用的条数，单次也写 `1`。遇到任意其他记录或切换会话就结束该组。这样能直接看出调用次数，保留调用与返回的先后关系。计数不表示成功次数，掩码仍隐藏工具名、参数和调用 ID。

### [003] 合并工具请求与匹配的返回，标记缺少返回的请求（待批准）

本条替代[第 002 条](#002-在工具调用掩码中标明连续调用次数待批准)的计数规则和第 001 条中单独保留每条工具返回的规则。其他消息及掩码保持原样。

#### 验收示例（拟议，尚未执行）

同一会话依次出现请求 A、请求 B、返回 B、返回 A、请求 C。截点选在请求 C，模型看到的工具记录如下。

```xml
<history>
  <masked type="tool_call" count="2"/>
  <masked type="tool_call" count="1" status="not_complete"/>
</history>
```

第一条表示两次请求各有一条匹配的返回。第二条表示一次请求尚未找到匹配的返回。即使 C 在截点后收到返回，也保留 `not_complete`。

若将截点提前到返回 B，只有 B 配对完整。按请求顺序输出以下两条掩码。

```xml
<history>
  <masked type="tool_call" count="1" status="not_complete"/>
  <masked type="tool_call" count="1"/>
</history>
```

#### 跨模块接口与取舍

- 只在截点以内，按[同一会话的调用 ID](../architecture/conversation-api.md#L47)将每个请求与后续返回一对一匹配。允许跨页和乱序返回。缺少 ID 时不按相邻位置猜测。找不到匹配请求的返回沿用 `<masked type="tool_result"/>`，不增加请求计数。
- 在请求位置保留掩码，已配对的返回不再单列。配对完整时省略 `status`，缺少匹配返回时写 `status="not_complete"`。即使工具返回错误，也算配对完整。掩码不透露执行结果。
- 移除已配对的返回后，只合并同一会话内相邻且配对状态相同的请求，`count` 为请求数。因此“请求 A、返回 A、请求 B、返回 B”也只产生一条 `count="2"` 的完整掩码。遇到正文、其他掩码或会话边界就分开计数，避免丢失对话位置。

### [004] 已实施有损 fork、候选选择和配对掩码

- **验收行为。** 实施初始方案及第 001 至 003 条修订，工具计数以第 003 条为准。[行为测试](../../tests/test_lossy_flow_fork.py)覆盖多处匹配、乱序配对、截点、分支前移、失败和重放。
- **接口与职责。** [协议 v54](../operations/upgrade.md)增加 MCP 命令、只读基线查询和固定提交。控制端通过[既有创建与结果事务](../architecture/components.md#有损-fork-怎样复用推理和创建流程)生成独立 Flow。[操作指南](../feature-walkthroughs/conversation.md#四从已有会话创建独立-flow)说明调用及失败处理。
- **执行时机。** 为在首次调用时消除歧义并冻结截点，控制端受理前完成历史读取和基线确认。后台只执行推理和创建。这样一次慢查询可能在受理前超时，但不会留下需要重新定位的半成品。重试可查已受理的同一请求。

### [005] 让会话和工作区使用同一次开工的起点

- **触发原因。** 恢复 Flow 后，历史列表可包含旧 Attempt，当前工作区只能证明本次的起始提交。[回归测试](../../tests/test_lossy_flow_fork.py)复现了旧请求出现在新候选中的问题。
- **实际行为。** [会话读取](../../app/controler/workers/conversation.py)支持指定源 Flow 的当前 Attempt。fork 的默认截点、原文、条目 ID 和总结输入都限定在这一会话。旧记录仍可浏览，当前会话尚未保存时不能从旧会话代选。首轮编码期间无法自 fork 的限制暂时保留。
- **精简。** [请求处理](../../app/controler/workers/flow/service.py)共用一次校验与重试查找逻辑，提交与结算只锁相关记录。推理结果复用已校验的正文，由[创建服务](../../app/controler/workflow/creation.py)在结算事务内复核来源并创建独立 Flow。保留原参数重放与同一截点去重，避免会话更新或切换定位方式后重复创建。

### [006] 在一次 MCP 调用内完成总结和创建

- **变更原因。** 用户选择直接等待创建结果，取代初始方案及第 004、005 条中的受理、轮询与重放约定。多处匹配仍先返回候选。选定后调用一次 `fork_flow`，成功得到 `{"flow_id": 73}`，失败收到工具错误。
- **实现。** [调用处理](../../app/controler/workers/flow/service.py)保留源工作区起点，等待[已有推理 Job](../../app/controler/workflow/inference.py)结算，重新校验后调用 [FlowService.create_flow](../../app/controler/workflow/creation.py)。移除专用持久化、查询别名和推理结算中的创建分支。控制端、Worker、Codex 工具等待上限分别为 110、115、120 秒。详见[协议升级](../operations/upgrade.md)和[组件职责](../architecture/components.md#有损-fork-怎样复用推理和创建流程)。
- **取舍与验证。** 每个等待中的请求占用一个 PostgreSQL 监听连接。推理 Job 自身保留原有重试机制，重复调用 MCP 会发起新请求。[端到端测试](../../tests/test_lossy_flow_fork.py)覆盖候选、直接返回 ID、原提交检出、推理失败以及等待期间源 Flow 被归档。

### [007] 直接复制源 Attempt 的工作起点

- **需求与验收。** 用户希望 fork 直接复用开工时的初始状态。沿用初始示例，`release` 从 A 前移到 B，源工作区又提交了 C。只要源会话可读、绑定仍有效，即使无法重新打开源工作区，新 Flow 也能从 A 初始化。新任务有独立的 Flow ID、Attempt ID、工作区、会话和交付记录。[端到端测试](../../tests/test_lossy_flow_fork.py)核对初始化参数和检出提交。
- **接口与兼容。** [协议 v56](../operations/upgrade.md)让 Worker 在成功初始化时返回实际检出的 SHA，随既有初始化 Job 保存。fork 直接使用 [Flow 的起始分支和当前 Attempt 的初始化提交](../architecture/components.md#有损-fork-怎样复用推理和创建流程)。旧记录只有在回执和初始化参数都缺少 SHA 时才需要原工作区查询。无法确认时拒绝 fork，避免使用已前移的分支或工作区 HEAD。

### [008] 允许从仅记录分支的 Attempt 创建 Flow

- **需求与验收。** 用户确认工作流禁止起始分支前移。旧 Attempt 如果只记录 `release`，新 Flow 直接按 `release` 初始化。若已记录提交 A，仍固定到 A，取不到 A 时初始化失败。[端到端测试](../../tests/test_lossy_flow_fork.py)覆盖两种起点。
- **接口与取舍。** 取代第 007 条的旧记录回查逻辑。[协议 v57](../operations/upgrade.md)移除 Worker 基线查询。[控制端](../../app/controler/workers/flow/service.py)直接传递可选的 `base_sha`。没有 SHA 时，起点一致性依赖分支不前移，控制端不再额外验证。

### [009] 复用会话、命令、创建和通知机制

- 用户要求移除审查发现的重复实现。[协议 v58](../operations/upgrade.md)统一 Flow 命令结果。候选复用历史条目，跨页读取归会话服务，MCP 对外格式不变。[创建事务](../../app/controler/workers/flow/service.py)复用现有分配校验、工作区绑定和初始化 Job 查询。保留读取历史前后与创建时的校验，只在创建时读取起始提交。
- 取代第 006 条的独立监听连接。推理完成通知复用[控制端监听器](../architecture/components.md#有损-fork-怎样复用推理和创建流程)。运行 `uv run pytest --no-testmon tests/test_worker_inference.py -k shared_listener`，两个调用等待期间有一个 Job 在建立监听前结束。临时去掉订阅后的唤醒时，测试在 5 秒后超时。保留唤醒时能取到已提交的结果，另一个等待者可独立取消。该测试模拟首次订阅前漏收通知，未模拟网络中断。

### [010] 缩小 fork 对公共流程的改动

- 按用户要求撤回对通用 Job 读取、Ask 回执解析和控制台跨会话分页的改动。[会话服务](../../app/controler/workers/conversation.py)直接读取当前 Attempt 的会话，整理历史时完成工具配对。总结后用原调用身份构造普通创建请求，提交时仅查询[成功初始化的 SHA](../../app/persistence/flows.py)。
- 运行 `uv run pytest --no-testmon tests/test_lossy_flow_fork.py tests/test_flow_search.py` 验证截点和权限。另与 `586f99da` 对照 200 组各 24 条的混合历史，每组覆盖默认、三种原文及所有条目截点，5,600 次选择结果一致。临时改为收到工具返回就标记完成时，掩码测试显示截点后的返回会改变历史计数，因此仅在推进截点时确认配对。对照只验证历史整理，未模拟网络和并发故障。

### [011] 统一提交校验

- 按用户要求，初始化协议、工作区、技能快照和迁移脚本共用 [VCS 提交类型](../../app/domain/vcs.py)。克隆、抓取和复用工作区时都通过 [VCS 检出校验](../../app/worker/workspace/vcs.py)核对固定提交。协议格式保持不变。
- 修正第 010 条直接读取 SHA 的做法。[回归测试](../../tests/test_lossy_flow_fork.py)把回执中的 SHA 换成另一个真实提交，保留原摘要。运行 `uv run pytest --no-testmon tests/test_lossy_flow_fork.py -k pinned`，原实现仍会创建 Flow。复用已有回执校验后返回 `invalid_fork_baseline`，未创建新 Flow。旧回执缺少 SHA 时仍按第 008 条处理。

### [012] 仅从已校验的回执继承起始提交

用户确认移除初始化参数回退。回执摘要不覆盖任务参数，回执没有 SHA 时按原分支初始化。[回归测试](../../tests/test_lossy_flow_fork.py)在任务参数中写入另一分支的真实提交。运行 `uv run pytest --no-testmon tests/test_lossy_flow_fork.py -k branch-only`，修改前新 Flow 收到了该提交，修改后按原分支检出。

### [013] 保留 Flow 命令的 flow_id 字段

按用户要求，协议 v59 恢复 `flow_id`，仅在 fork 匹配多条消息时返回可选的 `candidates`。`flow_id`、`candidates` 和 `error` 互斥。运行 `uv run pytest --no-testmon tests/test_protocol.py -k 'preserves_flow_id or ambiguous_fork'`，v58 拒绝原有回包和独立的候选字段，修改后 4 个用例均通过。对照三种命令的成功和失败回包，去掉空值省略规则时，6 个回包均多出 `candidates: null`。保留规则后普通命令回包与原格式一致。

### [014] 合并主线并统一协议版本

主线使用 v53。按用户要求将本次协议变更从预览版 v59 降为 v54，保留第 013 条的字段约定。[升级说明](../operations/upgrade.md#协议与数据库版本)记录了旧预览版同号但格式不同的限制。合并后沿用主线的协议测试入口。主线的测试仓库只有一次提交，[工作区复用测试](../../tests/test_worker_workspaces.py)自行推进分支，继续验证固定提交不匹配时拒绝复用。

### [015] 隔离工作区的版本库检测

排查 CI 第 2 分片时，将 `PYTEST_DEBUG_TEMPROOT` 指向 jj 仓库内的目录，`test_relocated_worker_recovers_unacknowledged_result` 在恢复时超时。内层 Git 工作区读到了外层 jj 的远端。现在仅探测当前工作区拥有的版本库。[回归测试](../../tests/test_vcs.py)用两个独立远端重现问题。运行 `uv run pytest --no-testmon tests/test_vcs.py -k git_resume_ignores_enclosing`，修改前报远端不一致，修改后通过。相同目录下的恢复用例连续通过三次。远端任务仅公开了退出码，无法确认原始失败用例。
