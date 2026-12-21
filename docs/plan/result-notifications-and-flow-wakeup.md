# F05 结果通知与 Flow 唤醒

Agent 用 `finish_turn` 交付本轮结果，指定谁能收到后续任务或用户提示。Controller 保存结果后负责投递。发送方结束本轮，保留会话和工作区。范围限于主动交付，不新增 `complete` 或独立收件箱。PR 自动通知归 F06，文件传输沿用 [F07](cross-worker-file-delivery.md)，非代码验收和归档归 F08。

## 验收示例与预期结果（拟议）

同仓 A（42）创建 B（88），随后 C（123，Attempt 17）委派 B。alice 是有权查看 B 的已验证控制台用户。先在同一 Worker 运行，再把 B 和 C 分配到不同 Worker 重复。

```python
# C
flow.send_coding_command(flow_id=88, instruction="核对导出行数",
                         notify=["user:alice"])
flow.finish_turn(message="等待核对结果", notify=[])

# B, with the Controller metadata for this instruction
# turn.source == "flow:123", turn.source_attempt_id == 17
# turn.notify == ["user:alice"]
report = flow.register_file(path="out/count.csv")
flow.finish_turn(message=f"请核对报告 {report['file_ref']} 后决定是否发布",
                 notify=[turn.source, "user:alice"])
# Final coding output
{"summary": "导出 7 行，与源表一致", "addressed": [], "deferred": [], "input_request": None}
```

这里的 `turn` 代表本轮元数据，实际工具传入字符串列表。现有 `request_user_input` 只接受 message。更名后，成功返回仍表示已记录结束本轮的意图，Agent 仍须返回最终结果。此前 C 不会收到任务。结果提交后：

- alice 在 B 的现有活动中看到消息、摘要、文件引用和投递状态。C 的 Attempt 17 收到一条要求核对并决定是否发布的指令，附同一摘要和引用，可按原权限调用 `read_file`。新任务来源为 B 和 B 的本轮 Attempt，关联原请求，有独立 request_id，notify 为空。A 没有新任务。
- C 正在执行时排到队尾，进入等待后按序执行一次。若 C 先已归档或换到 Attempt 18，B 显示 C 未送达及原因，alice 的结果仍可见。C 不重开，18 不收到旧指令。
- B 有已排队指令时继续下一轮，否则等待。C 的普通进展和随后未指定接收方的结果均不触发往返唤醒。

### 在相同输入下替换 B 的结束调用

| 调用 | 预期主动投递 |
| --- | --- |
| `flow.finish_turn(message="已核对")` | 继承该任务的 alice，旧任务无元数据时无人 |
| `flow.finish_turn(message="已核对", notify=[])` | 清空本轮投递，仍保存结果并展示原有活动 |
| `flow.finish_turn(message="请复核", notify=["flow:123"])` | 仅 C，仍绑定 17 |
| `flow.finish_turn(message="已核对", notify=["user:alice", "user:alice"])` | alice 一次 |

## 跨模块契约

### Worker 与结果协议

沿用 [F04](unify-user-and-flow-identities.md) 的 [IdentityRef 和 TurnContext](../../app/contracts/turn.py)。任务入口省略 notify 已归一为空列表。结束工具的显式列表按首次出现顺序去重并覆盖任务默认值，只影响这一轮。缺省从 Controller 保存的本轮输入取值。回复用户来源同样传 `[turn.source]`。无来源时不能推断创建者、父 Flow 或上一轮发起方。无论继承还是显式指定，匹配 Flow 来源都使用原 source_attempt_id。

```python
# MCP caller
def finish_turn(*, message: str, notify: list[IdentityRef] = ...): ...  # omitted != []
# CodingTaskResult wire extension, only for a recorded pause
notify: list[IdentityRef] | None = None  # omit absent field on serialization
```

- `finish_turn` 表示结束当前轮，后续可以等待用户、等待 Flow 或直接消费队列。工具列表将 `request_user_input` 标为兼容别名，旧调用 `flow.request_user_input(message="已核对")` 与表中第一行等效。两个名称共用参数校验、结束状态和投递路径。新任务与恢复提示统一使用 `finish_turn`，结果字段仍为 `input_request`。
- [MCP](../../app/worker/execution/mcp.py) 保留去空白后 1–4000 字符、与 open_pr 互斥、单次成功约束。拒绝 null、错误身份、伪造来源及未知字段，允许改正后重试。引用随消息传递，不增加上传或授权参数。
- [Executor](../../app/worker/execution/executor.py) 只从成功的工具调用取 input_request 和覆盖列表。摘要取既有 CodingOutput.summary，历史结果缺摘要时只用消息。最终 JSON、进展、普通 PR 结果不能单独触发通知。
- [协议](../../app/contracts/protocol/execution.py) 保留旧调用和旧回执摘要，缺字段按省略处理，显式空列表须跨重连保真。严格协议先升级 Controller 读端，再启用 Worker 写端，遵守现有版本握手，禁止向旧读端发送未知字段。历史已完成结果不回填投递。

### Controller 提交与投递

1. 在现有结果接收边界复用 Worker、连接代次、分配令牌、Job 用途、当前 Attempt 和停止校验。只接受可信编码任务的成功暂停。把发送方、原请求、接收方和绑定的目标 Attempt 固化，非来源 Flow 以结果被接受时的当前 Attempt 为准。来源引用、消息和文件引用均不授予权限。
2. 在[结果提交](../../app/controler/workflow/results.py)事务内随最终标记、会话和原 workflow_result 活动持久化逐接收方投递记录。以发送 Job 和规范接收方为唯一键，保存稳定 UUID、结果关联、目标 Attempt、状态、重试次数和最近原因。失败、已被替代、回滚或重复回执不生成新投递。提交后由 Controller 消费待投递记录，重启可续跑。此时分配已结束，凭已验证的结果记录投递，不能重用过期令牌冒充在线调用。
3. 用户投递在原活动上标示指定用户的结果，沿用控制台 Access、可见性与实时刷新。仅匹配经验证且有访问权的 sub 才显示定向提示，无法确认的用户标未送达。状态表示已发布，不表示已读。无通知仍保留原活动。发送方能查看每个目标的状态与失败原因。
4. Flow 投递复用 [append_agent_task](../../app/controler/workflow/service.py) 和 Controller 调度。按现有跨 Worker 锁顺序复查目标可写性、权限与 Attempt，使用稳定 UUID 作队列 request_id，以可信发送方构造新 TurnContext。指令含发送方、请求关联、消息和摘要，明确区分结果数据和系统指令。队列写入和标记已入队同事务，重放复用原记录。已入队表示接受任务，不保证执行成功。
5. 激活时再次检查绑定，归档、只读、换 Attempt 或失权时终止旧投递并在原活动提示，不能迁移至新 Attempt。暂时故障按接收方退避重试，耗尽后标未送达，其他接收方独立推进。通知重试不重新运行发送任务。

### 等待与异常

沿用 awaiting_input、DELIVERY_APPLIED 和已有 PR 状态，释放运行分配和并发额度，保留 FlowExecution 绑定、工作区、Attempt、会话与未归档配额。入队时尝试激活，上一轮落定后由 dispatch_pending_inputs 补扫，按 FIFO 消费，忙碌时不抢占。系统错误仍走 BLOCKED 和用户告警，即使 notify 为空。当前激活逻辑允许部分 BLOCKED 编码任务恢复，须在即时激活和补扫两处禁止 Agent 指令触发这种恢复，含阻塞前已排队的指令。保留用户显式恢复路径，不能让队首通知替用户执行恢复。历史来源未知时不视作用户授权。

实施时同步更新[模块职责](../architecture/components.md)、[账本](../architecture/flow-ledger.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[续轮](../feature-walkthroughs/continuation.md)和[恢复](../feature-walkthroughs/recovery.md)，链接验收用例。

## 测试计划

- 工具和协议测试覆盖表格四种调用、用户来源、任务默认含 Flow、无上下文旧调用、旧回执摘要、非法参数、互斥和重连。检查工具发现与恢复提示，验证新旧名称调用结果一致，交替调用只能成功一次。伪造来源、失效分配、仅返回 JSON 或发送进展均产生零投递。
- PostgreSQL 集成测试在结果提交前回滚、提交后重启、入队后重复消费、并发重放。断言每个目标只有一条记录和至多一条队列指令。混合成功、永久失败和暂时失败时只重试失败项，核对活动原因。
- 调度测试交换入队与等待提交顺序，覆盖忙碌、已有队列、离线恢复、初轮与 PR 续轮。分别在结果前、入队前和激活前归档或切换 Attempt。断言旧结果保留、新 Attempt 无任务、资源释放且会话可续。注入系统异常，验证 Agent 无法解阻，用户可恢复。
- 同机与跨 Worker 端到端重复 A/B/C 示例，检查实际执行次数、来源、控制台用户提示和访问隔离。文件读取失败不扩大权限或引发重复通知。

## 备选方案与取舍

默认回父 Flow 会把 C 的结果错发给 A。先调用 send_coding_command 再暂停会在结果回滚时留下孤立任务，重试也可能重复执行。直接由 Worker 唤醒会绕过队列和目标状态检查。选择持久化逐目标状态，代价是增加存储和异步投递延迟，换取可恢复的部分失败和可核对的投递结果。
