# F08 非代码任务由发起方验收并确认完成

A 创建 B 后，可以复核 B 的无 PR 结论、要求修改，通过一次确认累计结清已送达 A 的结果。B 交付后保留会话，用户仍可手工结束。归档、释放资源和下游首次启动沿用 Controller 现有流程。范围不含自动判断结论是否正确、永久保存文件或更改 PR 合并条件。

## 验收示例与预期结果

以下为拟议调用。A（42）与 B（88，Attempt 17）在同仓不同 Worker。D（89）只依赖 B，main 可用。A 创建两项任务后可以结束本轮。

```python
b = flow.create_flow(task_content="核对导出行数并附报告", base_branch="main",
                     notify=["flow:42"])["flow_id"]
d = flow.create_flow(task_content="发布核对结论", base_branch="main",
                     depends_on=[b])["flow_id"]
```

B 调用 `flow.register_file(path="out/count.csv")`，将返回的引用放进最终 JSON。

```json
{"summary":"共 7 行，含表头","addressed":[],"deferred":[],"input_request":null,
 "finish":{"message":"请核对 0123456789abcdef0123456789abcdef","notify":null}}
```

按 [F05](result-notifications-and-flow-wakeup.md)，B 继承任务接收人，Controller 给 A 排入一条来源为 B 的指令。B 空闲等待，D 尚无 INITIAL。当前 A 只能请求修改或请用户结束。拟议流程中，通知进入 A 的执行轮次后变为 `active`。A 核对报告，发现口径有误，直接发修改指令，第一份结果仍未结清。

```python
report = flow.read_file(file_ref="0123456789abcdef0123456789abcdef")
flow.send_coding_command(flow_id=b, instruction="排除表头，重新交付明细",
                         notify=["flow:42"])
```

B 延续会话，重新注册修订文件，以相同 JSON 结构交付新引用和摘要「共 6 行数据，已排除表头」。第二条通知也进入 A 的执行轮次后，A 核对新文件并确认。

```python
report = flow.read_file(file_ref="fedcba9876543210fedcba9876543210")
receipt = flow.confirm_completion(flow_id=b)
assert receipt == {"flow_id": 88, "status": "archived", "remaining": 0}
```

两份结果一起结清。B 以第二版摘要成功归档，重复确认返回相同结果。正常回收后 B 的执行绑定已释放。反复运行调度器，D 只入队一次 INITIAL。纯文字结论省略文件操作，结果相同。

### 改变确认时机

| A 调用同一工具时的情况 | 预期结果 |
| --- | --- |
| 第一份已 active，第二份刚入 A 的队列 | 返回 `{"flow_id":88,"status":"waiting","remaining":1}`。只结清第一份，B 保留会话，D 继续等待。 |
| 第二份随后 active | 不自动结清。A 再次主动确认才结清第二份并归档。 |
| 第一份已 active，修改指令还在 B 排队，第二份尚未产生 | 可结清第一份，返回 waiting、remaining 为 0。修改指令照常执行，后续 finish 仍须重新确认。 |
| C 委派 B，B 仅通知 C，或 B 显式给出空接收列表 | C 无权确认。A 的确认留下该条未结清，后续新通知不能代替这一次送达。用户仍可手工结束。 |

## 跨模块契约与行为

### 交付、送达与结清

- [结果提交](../../app/controler/workflow/results.py)继续校验最终 JSON。当前无 PR 任务每次成功提交显式 `finish` 时，在同一事务通过 `workflow_result:{job.id}` 活动记录 Flow、Attempt、来源 Job、提交后的交付版本和摘要。即使消息用于等待答复、没有接收者或已有排队工作，也从未结清开始。重放同一 Job 不新增记录，同文新交付独立计算。进展、失败或没有 finish 的输入请求不计入。
- [F05 通知](../../app/controler/events/notifications.py)保持原协议。Controller 用 `coding_result`、来源 Job ID 和接收者 `flow:A` 关联到每份结果，核对通知负载中的 B 和当前 Attempt，要求 target_attempt 为 A 当前 Attempt 且状态为 `active`。该状态在[激活执行轮次](../../app/controler/workflow/service.py)时写入，表示已进入轮次输入，不能证明实际阅读。批次逐项判断。pending、processing、queued、failed、用户的 published、其他人的 active 或缺少通知均不算送达 A。
- 每次确认只为符合条件的未结清结果追加唯一结清证据，关联 B 的 Attempt、Job、版本及确认方 Flow、Attempt、调用标识。保留原通知状态。按条匹配，禁止用最大版本推断更早的结果已送达。已结清的记录不因 A 重开而撤销。未结清且仅送达 A 旧 Attempt 的结果由用户手工处理。
- 不扩展 `get_flow_info`，查询和文件读取不产生送达或验收记录。沿用 [F07](cross-worker-file-delivery.md) 的授权与内容校验，引用留在文本中。文件不可读时先要求重新交付，需要留存的内容在确认前取回。归档后不承诺原工作区可读。

### 谁可以确认

新增 MCP 调用 `confirm_completion(flow_id: int)`，只接受正整数目标 ID。回执包含 flow_id、status（waiting 或 archived）和 remaining（当前 Attempt 未结清数）。只有 archived 表示成功归档。Worker 通过现有执行通道附带调用身份，不允许模型指定验收人、结论、归档原因或强制选项。B 无需调用 complete。

1. [Flow 工具服务](../../app/controler/workers/flow/service.py)在写事务内按现有锁序锁定调用方与目标，复验当前编码工作区、Attempt、Job、Worker 连接代次、令牌、租约、执行代次和停止状态。只允许有效可写编码任务。失效调用返回 stale_assignment，不能凭旧回执再次执行。
2. 复用 [F03](flow-start-dependencies.md) 的直接 child_flow_ids 和 [F04](unify-user-and-flow-identities.md) 的不可变创建活动。要求 A 与 B 不同、同仓同安装、非历史只读，A 登记 B 且 B 的 created.turn.source 为 A。持久层提供读取创建来源的接口，不能套用仅在 INITIAL 前有效的 first_turn。创建归属随 Flow 保留，A 重开后须有新的有效执行身份。fork 归实际创建调用方。默认自链、依赖边、祖先、fork 素材来源、本轮委派者、notify 或文件授权都不能单独授权。缺失或矛盾的创建证据一律拒绝，统一返回授权错误，不泄露目标内容。
3. 工具层调用工作流服务的事务内确认操作。工作流服务负责校验归属、结清范围和归档条件。持久层负责带锁读写活动、交付和队列，Worker 不直接改变状态。

### 竞争、归档与恢复

| 在 B 的工作流锁下观察到的事实 | 处理 |
| --- | --- |
| 没有当前 Attempt 的 finish，或仅有旧 Attempt 的证据 | 拒绝。B 重开后重新计算，旧通知不能结清新结果。 |
| 有未送达结果，或有排队、执行中任务、待应用结果 | 只结清已送达部分，返回 waiting。保留用户输入、Flow 指令、通知批次及未派发任务。 |
| 新工作先提交，或交付时已有后续工作 | 入队和确认共用工作流锁。记录后续工作使当时的结论失去归档资格，直到新工作产生新的有效 finish。队列撤销也不自动恢复旧结论。重复输入不算新工作。 |
| 尚待首次放行、受阻、停止中、结束中或存在未决 PR 效果 | 拒绝，不修改结清记录。 |
| 归档先提交 | 新指令按现有不可用错误明确拒绝，尚未入队的 F05 通知按原协议记未送达。已承诺的出站结果仍按冻结快照投递。 |
| 用户结束、取消或另一确认竞争 | 先提交的结束决定生效。只有匹配当前目标 Attempt 的创建者验收归档可重复返回 archived。用户结束后迟到的确认返回冲突，不改写结论。 |
| 有 PR 编号，或处于 opening、open、closed、merged | 全部拒绝，交给原 PR 生命周期。无编号也不能跳过正在创建的 PR。 |

同一调用的传输重试按调用身份和请求标识复用原回执，禁止扩大结清范围或跨 Attempt 执行。新的主动调用才重新检查送达状态。确认与通知激活按 A 的工作流锁串行化，与 B 结果提交按 B 的锁串行化。回执与结清记录在同一事务提交。

现有 [ControlService.finish](../../app/controler/workflow/service.py) 允许用户主动结束，[finalize_flow](../../app/controler/workflow/lifecycle.py) 会撤销排队工作。创建者路径仅在所有结果已结清、无新工作、最新有效 finish 版本与当前交付一致且摘要非空时调用共享的无 PR 成功收尾操作。按交付顺序取最新摘要，不按通知到达顺序取值。沿用 stop、try_archive 和归档活动。同事务记录唯一归档证据，归档失败整体回滚本次写入。仅获胜者在提交后发状态通知。waiting 路径不触发收尾或后台自动归档。

沿用现有执行释放、断线恢复和工作区清理，物理清理可晚于业务归档。由 [首次调度](../../app/domain/prerequisites.py) 按当前 Attempt 的成功归档、非空结论和无 PR 证据复查全部依赖及基线。确认不直接创建下游 Job，其他依赖未满足仍等待。取消继续走原级联规则。

保留控制台和 CLI 的手工 finish、取消、重开及原有权限和 PR 约束，不要求用户提供新版本参数。已有 finish 默认未结清。升级时仅依据可信结果和通知证据关联历史记录，无法证明完整性、归属或版本时保留手工结束路径，禁止跳过历史缺口自动归档。实现时同步更新[流程账本](../architecture/flow-ledger.md)、[首次交付](../feature-walkthroughs/first-delivery.md)和[续办](../feature-walkthroughs/continuation.md)，链接示例对应的行为测试。

## 测试计划

- 跨 Worker 跑通示例，检查首次和修订文件内容、会话延续、归档摘要、执行释放和 D 的 INITIAL 数。补测纯文本、空 notify、批量与延迟通知、文件变化和其他依赖未满足。逐项覆盖送达状态、乱序送达、部分结清、等待期间新增结果、已有 finish 和手工兜底。
- 协议和授权测试覆盖缺参、自验、伪造来源、仅接收通知的 C、间接子项、跨仓或安装、只读任务、过期租约、重连、旧 Attempt、缺失历史证据及 fork 创建者。断言拒绝没有归档、停止或队列副作用。
- 用独立数据库事务和同步屏障交换确认与入队、结果更新、手工结束、取消的提交顺序。覆盖排队后撤销、同文重交、回执丢失重试、归档事务回滚、重启后重放及双调度器竞争。核对无已接受输入丢失，每份 finish 只结清一次，每个 Attempt 只归档一次。
- 回归控制台与 CLI 手工成功、空摘要拒绝、取消级联、重开、PR 创建未决、未合并拒绝和真实合并后归档。验证旧数据仍可手工处理。

## 未采用的方案

- B 在 finish 时自行归档会剥夺修改机会，也会把等待答复当作成功。只保留用户手工结束则无法让 A 完成委派闭环。
- 显式传 Attempt 和版本需要额外查询，且单一版本无法表示乱序送达的多份结果。复用 active 可按条累计结清，代价是从未通知创建者的结果会阻止自动归档，需要用户手工结束。
- 直接复用外层手工结束入口会在检查与收尾之间留下竞争窗口，可能撤销刚入队的任务。共享事务内操作可保留用户主动结束的语义。
