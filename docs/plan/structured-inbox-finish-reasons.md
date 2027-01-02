# Inbox 按本轮结束原因区分谁需要行动

现在，编码暂停后，[控制台](../../app/persistence/console.py)统一提示“不要求回复”。用户需要打开原文确认自己是否该行动。计划让 Inbox 和详情直接显示本轮是在等用户、等 Flow，还是已经给出结果。只有明确等用户的当前轮次进入“需你回复”待办。保留原消息、会话和继续入口，沿用现有投递、调度、审核与归档规则。

## 验收演示

在四个可见、无 PR、没有排队输入的 Flow 上分别结束一次编码。以下示例模拟编码后端返回的最终 JSON。前三次只改变原因，最后一次模拟旧 Worker 省略字段。

```python
import json

def final_answer(reason=None):
    finish = {"message": "采用方案 A？", "notify": [], "wait_for": None}
    if reason is not None:
        finish["reason"] = reason
    return json.dumps({
        "summary": "已列出两个方案的成本。",
        "addressed": [], "deferred": [], "input_request": None, "finish": finish,
    }, ensure_ascii=False)

for reason in ("needs_input", "waiting_flow", "delivered", None):
    print(final_answer(reason))
```

| `finish.reason` | Inbox 和详情 | `is:needs-input` 筛选 |
| --- | --- | --- |
| `needs_input` | 需你回复 | 显示 |
| `waiting_flow` | 等待 Flow | 不显示 |
| `delivered` | 已交付，无需回复 | 不显示 |
| 缺失或 `null` | 编码已暂停 | 不显示 |

四条活动都保留“采用方案 A？”和原摘要，都不发送通知，也不登记等待。把消息换成没有问号的陈述句，结果相同。再用默认收件人、指定用户或 Flow、合法的直接子 Flow 等待清单复验。投递对象和等待诊断只随原字段变化。旧格式仍可继续编码和归档。

从“需你回复”分别验证以下情形，每次都检查列表、待办筛选、已打开的详情和刷新后的页面。

- 用户回复，或子 Flow 的结果成功进入本轮输入队列，即使尚未开始执行，旧待办也立即消失。输入先于暂停结果提交时，旧待办从未出现。失败投递和重复请求不会清除新问题。
- 下一轮以其他原因或旧格式结束，只显示新轮次的状态。重放旧回执、迟到的旧结果或乱序返回的旧页面都无法恢复原待办，也不能替换新问题。
- 归档后仅保留历史记录。重开同一 Flow 产生新 Attempt，旧 Attempt 的结果或通知不能改变它。已有 PR 的修订暂停也遵循相同展示规则，原审核和归档条件保持不变。

## 跨模块约定与数据流

### 编码后端共用一个可选字段

```python
FinishReason = Literal["needs_input", "waiting_flow", "delivered"]

class TurnFinish(BaseModel):
    # Existing message, notify and wait_for fields are unchanged.
    reason: FinishReason | None = Field(default=None, exclude_if=lambda value: value is None)

class ResultPlan(FrozenModel):
    finish_reason: FinishReason | None = None

class FlowSummary(ConsoleModel):  # Also inherited by FlowDetail.
    finish_reason: FinishReason | None = None
    finish_preview: str | None = None
```

[TurnFinish](../../app/domain/models.py)定义枚举和校验。[Worker](../../app/worker/execution/executor.py)的首次、继续和修订编码共用输出模式与[提示](../../app/worker/execution/prompts.py)，覆盖[已注册的编码后端](../../app/domain/attempts.py) Codex、Amp 和 agy。严格输出模式列出可空的 `reason`，信息不足填 `null`。旧 Worker 可以省略，空值序列化时省去，保持[旧回执摘要](../../app/contracts/protocol/execution.py)和重放兼容。无效枚举按现有输出校验处理。保留 `finish` 与 PR 交付互斥、顶层 `input_request=null` 及 Worker 用原消息生成暂停回执的约定。

### 工作流保存历史，控制台只展示有效的当前原因

- [结果处理](../../app/controler/workflow/results.py)将原因随原消息和摘要冻结到 [ResultPlan](../../app/contracts/result_models.py)。成功应用时在结果活动元数据中记录原因和来源 Job，保留原正文与[结清依据](../../app/persistence/completion.py)。旧计划缺字段按空值读取。失败、已被取代或仅收到而未提交的结果不能发布当前原因。
- 工作流在当前 Attempt 上保存可空的结束来源 Job 引用，指向已提交的结果计划。用当前 Attempt、有效执行轮次和交付版本校验来源，在结果事务中替换引用，旧轮次不得写回。无原因的新结束清空旧引用。已有排队输入时不发布引用。[接受新输入](../../app/controler/workflow/service.py)的同一事务使引用失效，覆盖用户回复和[子 Flow 投递](../../app/controler/events/notifications.py)，保留请求去重与原激活时机。新增引用对旧库和快照默认为空，无需从历史文本回填。
- [控制台投影](../../app/persistence/console_schema.py)仅在当前 Attempt 仍暂停、没有后续输入或新执行且未进入收尾、归档或只读历史时，按该引用读取原因。引用失效要发布新的 `state_version`，即使阶段没变。保留原 `phase`、`action` 和 `awaiting_input` 语义。缺少有效依据时，暂停记录只显示中性文案，去掉统一的“不要求回复”提示。
- [列表和详情](../../app/contracts/console.py)共享可空原因及从原消息截取的短纯文本预览，沿用访问范围与展示限制。详情保留原文入口，下一步提示与原因一致。[Inbox](../../app/controler/web/App.tsx)在原行显示标签，保持阶段排序和分页。通过现有搜索入口提供“需你回复”筛选 `is:needs-input`，服务端在计数、分页前按当前原因筛选，客户端同步匹配。列表、详情与实时更新按 Attempt 和 `state_version` 接受新状态，明确清除旧值。

`waiting_flow` 只说明发送方预期由 Flow 触发下一轮，不保证已经登记等待。`delivered` 只说明结果已给出，不代表通知送达、PR 合并或允许自动归档。沿用 [通知与唤醒](result-notifications-and-flow-wakeup.md) 的 `notify` 规则和 [WaitStore](../../app/persistence/scheduling.py) 的 `wait_for` 诊断，不新增订阅、阻塞或唤醒。

实施时同步更新[组件职责](../architecture/components.md)、[继续执行与归档演示](../feature-walkthroughs/continuation.md)和[控制台说明](../../app/controler/web/README.md)。用后端契约和回执重放测试、工作流与控制台集成测试、浏览器交互测试覆盖上述示例及翻页、实时清除和乱序响应。

## 取舍

- 统一暂停提示无法区分三种意图。按问号、措辞、接收人或等待清单推断会让相同消息产生误报。显式标注的代价是旧结果保持中性。
- 按更新时间挑最近一条活动，可能让补写的历史结果覆盖当前轮次。保存来源引用需要兼容旧库和快照，但能区分历史事实与当前待办，也避免列表逐条扫描会话。
- 把原因做成新生命周期阶段，或复用调度用的暂停标记来决定谁应回复，会影响审核和继续执行。独立展示字段和筛选可以保留既有流程。
