# F04 统一用户与 Flow 的通信身份

每轮任务只记录一个发起方。目标 Agent 能识别谁发起了这一轮，并能直接用该身份作为回复对象。接收方列表可同时包含用户和 Flow。F04 只传递和保存这些信息。通知、唤醒留给 F05，PR 自动投递、验收机制、命名空间和 UUID 迁移另行处理。保留 reviewers、权限、依赖、队列顺序和调度条件。

## 验收示例（拟议，尚未执行）

同仓库的 A（42）和 C（123）各有有效编码分配，C 当前 Attempt 为 17。以下工具调用使用各自 Worker 的执行上下文。测试固定 C 的消息 ID 为 `11111111111141118111111111111111`。

```python
# A
b = create_flow(base_branch="main", task_content="导出 CSV")["flow_id"]  # 88
# C
send_coding_command(flow_id=b, instruction="增加表头",
                    notify=["flow:123", "user:alice"])
```

在 C 的指令执行前，使用已登录、通过同源校验且 Access sub 为 alice 的控制台会话追加一条指令。

```js
await fetch("/api/flows/88/agent-tasks", {
  method: "POST",
  headers: {"Content-Type": "application/json"},
  body: JSON.stringify({
    request_id: "22222222-2222-4222-8222-222222222222",
    instruction: "改用 UTF-8"
  })
})
```

B 始终在 A 的子 Flow 列表中。首轮来源为 `flow:42`。按现有条件依次激活两条追加任务，检查 B 每次收到的结构化上下文及对应活动。即使入队后重启 Controller、C 已进入 Attempt 18，第一条仍应为

```json
{
  "source": "flow:123",
  "source_attempt_id": 17,
  "request_id": "11111111-1111-4111-8111-111111111111",
  "notify": ["flow:123", "user:alice"]
}
```

第二条为 `{"source":"user:alice","request_id":"22222222-2222-4222-8222-222222222222","notify":[]}`。活动依次显示 Flow 123 和用户。可用 `[turn.source]` 表达回复对象，保留原 Attempt 和请求关联供 F05 判断是否过期。此处不发送消息。

## 跨模块契约与行为

### 身份由 Controller 确认

- 共享契约 `IdentityRef` 接受 `user:<非空用户标识>` 或 `flow:<现有正整数 Flow ID>`，按第一个冒号分隔，保留用户标识大小写。拒绝空白标识、控制字符、未知类型、非规范或越界的 Flow 编号。引用不证明对象存在，也不授权读取、委派或推送。
- [Access](../../app/controler/access.py) 已校验单一 issuer、audience、有效期、sub 和配置的 owner 邮箱。[HTTP 层](../../app/controler/http/api.py) 将验证后的 sub 随过期时间保存在请求上下文，控制台创建和追加映射为 `user:<sub>`。alice 仅代表示例 sub。邮箱仍用于准入，不传给 Agent。保留同源和 SSE 过期检查。CLI、Issue webhook 和系统任务缺乏同一可信主体时留空，不能借用 owner、Issue 作者或上轮身份。
- [Worker 工具服务](../../app/controler/workers/flow/service.py) 在写事务内使用 `_require_source` 返回的 caller 和 job，取 caller.id、job.attempt_id 和外层消息 ID。继续检查 worker、连接代次、分配令牌、任务用途、当前 Attempt 及停止状态。创建用锁后复核结果。fork 查询候选时无新任务，真正创建时保留原调用的消息 ID 和 notify，避免摘要转成 CreateFlowCall 时重新生成 ID。历史所属 Flow 只提供内容和基线。摘要、正文和 Agent 均无权指定来源。
- 控制台 CreateFlowRequest、AppendAgentTaskRequest 和工具 CreateFlow、ForkFlow、SendCodingCommand 只新增可省略的 `notify: list[IdentityRef]`，默认空，保持顺序，不隐式加入 source。拒绝外传的 source、source_attempt_id 或嵌套来源上下文。沿用原有请求 ID 入参和返回结构。

### 每条输入独立保存

```python
# Proposed internal boundary
class TurnContext:
    source: IdentityRef | None
    source_attempt_id: int | None
    request_id: str | None
    notify: list[IdentityRef]

FlowService.create_flow(..., *, turn: TurnContext | None = None)
ControlService.append_agent_task(..., *, turn: TurnContext | None = None)
CodingTask.turn: TurnContext | None
```

- 新 Flow 来源必须同时带调用方 Attempt 和请求 ID，用户来源无 Attempt。Worker 的 32 位消息 ID 沿用追加路径的 UUID 规范格式。控制台追加复用请求 UUID，创建无客户端请求号时由 Controller 分配关联号。来源 Attempt 与目标 Job 的 attempt_id 分开。关联号不改变创建接口的重放语义。
- 创建事务保存不可变的首轮上下文和创建活动，保留已有 child_flow_ids 归属。即使依赖等待时还没有 Job，也能从创建输入恢复。沿 [INITIAL → ASK → CODING](../../app/controler/workflow/attempts.py) 传递该快照。仅重放同一输入时复用，不把创建者当作以后各轮的默认来源。
- [追加事务](../../app/controler/workflow/service.py) 将同一快照写入活动和各自 awaiting_turn Job 的 payload。保留目标 Flow 与请求号组成的幂等键、图片引用和归档检查顺序。同键同内容和上下文只成功一次，正文、来源、来源 Attempt 或 notify 不同返回原冲突错误，不覆盖旧记录。旧活动及 agent_task_request_id、console_request_id 回退记录按原指令比较，重放不补写未知来源。
- 激活、无 PR 直启、已有 PR 的[修订准备](../../app/controler/workflow/revisions.py)、失败重试和恢复都从对应输入构造或复用冻结的 CodingTask。重建任务时保留 turn，不查询发送方最新 Attempt。Worker 在新会话和续接时都把 turn 作为单独的结构化元数据块交给编码 Agent，与自由文本分隔。正文中的同名 JSON 仅为文本。后端适配与会话恢复不得沿用上一轮值。
- [活动账本](../../app/persistence/activity.py) 保留原 source 渠道和去重键，新增独立 turn 数据，按已验证来源投影 author 和标识，避免 Flow 消息一律显示为 user。保留旧作者展示，旧 user 标签无法证明具体身份。新增持久字段可空，旧 payload、活动及冻结任务缺字段读作来源未知、notify 为空，无可用回复地址。序列化时省略缺失的新字段，保持旧摘要稳定。严格协议的收发两端同步升级后再写新字段。
- 实现时同步更新[组件边界](../architecture/components.md)、[活动账本](../architecture/flow-ledger.md)、[首轮交付](../feature-walkthroughs/first-delivery.md)和[续接流程](../feature-walkthroughs/continuation.md)，链接上述示例对应的行为测试。

## 测试计划

| 场景 | 验证点 |
| --- | --- |
| 身份与入口 | 已验证用户直接创建、追加，A 创建 B，C fork A 的历史。断言 fork 来源和原消息号属于 C，候选查询无副作用。覆盖混合、缺省和非法 notify。 |
| 伪造与失效 | 篡改请求字段、正文或摘要，伪造邮箱头，使用过期分配、旧 Attempt 或错误连接。非法调用无写入，合法正文不能改变来源，notify 不扩大访问权。 |
| 排队与恢复 | 运行示例并交错另一 Flow 的追加，覆盖依赖延迟、重启、重领、失败重试、有无 PR、会话续接。核对每轮 Agent 输入、活动、请求号和来源 Attempt，验证调度顺序及 reviewers 不变。 |
| 重放与兼容 | 并发及完成后重放同一请求，只有一条活动和一个 Job。变更来源、接收方、图片或正文触发冲突。加载旧数据库、旧任务和旧活动，验证回退去重、恢复及未知来源。 |

## 取舍

只保存父子关系或在 Flow 上维护最近一次发送者，都会在多人排队时丢失来源。解析正文允许伪造。仅保存 Flow ID 又无法区分重启前后的 Attempt。选择按输入保存快照，需要在创建、排队和任务重建处传递同一份数据，换取可复核的逐轮归属与回复依据。
