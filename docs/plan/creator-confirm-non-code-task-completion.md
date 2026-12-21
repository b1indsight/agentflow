# F08 非代码任务由发起方验收并确认完成

A 创建 B 后，可以复核 B 的无 PR 结论、要求修改，最后明确接受自己读过的版本。B 交付后保留会话，用户仍可手工结束。归档、释放资源和下游首次启动沿用 Controller 现有流程。范围不含自动判断结论是否正确、永久保存文件或更改 PR 合并条件。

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

按 [F05](result-notifications-and-flow-wakeup.md)，B 继承任务接收人，Controller 给 A 排入一条来源为 B 的指令。B 空闲等待，D 尚无 INITIAL。当前 A 只能请求修改或请用户结束。拟议流程中，A 从 Controller 读取完整快照，核对文件后发现口径有误。

```python
first = flow.get_flow_info(flow_id=b)["completion"]
assert (first["attempt_id"], first["delivery_version"]) == (17, 3)
report = flow.read_file(file_ref="0123456789abcdef0123456789abcdef")
flow.send_coding_command(flow_id=b, instruction="排除表头，重新交付明细",
                         notify=["flow:42"])
```

指令一经接受，确认 (88, 17, 3) 即失败，即使 B 尚未领取。B 延续会话，重新注册修订文件，以相同 JSON 结构交付新引用和摘要「共 6 行数据，已排除表头」。A 在下一轮重新查看快照并读取新文件。

```python
second = flow.get_flow_info(flow_id=b)["completion"]
assert second["summary"] == "共 6 行数据，已排除表头"
assert (second["attempt_id"], second["delivery_version"]) == (17, 4)
report = flow.read_file(file_ref=second["message"].split()[-1])  # Example message ends with the new reference.
receipt = flow.confirm_completion(flow_id=b, expected_attempt_id=17,
                                  expected_delivery_version=4)
```

预期回执为 `{"flow_id":88,"attempt_id":17,"delivery_version":4,"status":"archived"}`。B 以第二版摘要成功归档，旧版本请求仍失败。重试同一确认返回同一结果。等待正常回收后 B 的执行绑定已释放。反复运行调度器，D 只入队一次 INITIAL。只有文字时省略文件操作，结果相同。

另起一组，由 C 向 B 追加任务，B 仅通知 C。C 收到结论，A 不被唤醒。C 即使拿到完整参数也被拒绝。A 再次运行时仍可查询并确认。若改由用户在控制台以非空结论成功结束，B 同样归档，A 的迟到确认不能改写用户结论或声称自己已验收。

## 跨模块契约与行为

### 交付与读取

- [结果提交](../../app/controler/workflow/results.py)继续校验最终 JSON。只有当前可写编码轮成功提交显式 `finish`、有非空摘要和消息、无 PR 且交付状态为 `none` 才产生候选。沿用提交时递增的 `FlowDelivery.version`。在同一事务的 `workflow_result:{job.id}` 活动元数据中保存提交后的版本和分开的 summary、message，复用活动的 Flow、Attempt 和 job_id。通知状态活动、普通提问、进展和失败均不能生成候选。等待消息也可能使用 finish，是否足以结案由验收人决定。
- Worker MCP 和协议扩展 `get_flow_info(flow_id)`，可选字段 `completion = {attempt_id, delivery_version, summary, message} | null`。Controller 在无 PR 分支从同一快照返回仅创建者可见的当前可验收版本。忙碌、无权或证据缺失时不返回结论，原查询权限和合并字段不变。保留已读版本发起确认，冲突后重新审阅，禁止自动套用最新版本。
- [F05 通知](../../app/controler/events/notifications.py)继续按原规则处理继承、空列表、显式接收者、批次与重试。通知仅提示有结果，reference、通知 request_id 和正文均不能证明版本。无接收者也能查询。沿用 [F07](cross-worker-file-delivery.md) 的授权与内容校验，引用留在文本中。文件不可读时先要求重新交付，需要留存的内容在确认前取回。归档后不承诺原工作区可读。

### 谁可以确认

新增有副作用的 MCP 调用 `confirm_completion(flow_id: int, expected_attempt_id: int, expected_delivery_version: int)`，三项均为正整数。回执字段见示例。Worker 通过现有执行通道附带调用身份，不允许模型指定验收人、结论、归档原因或强制选项。B 无需调用 complete。

1. [Flow 工具服务](../../app/controler/workers/flow/service.py)在写事务内按现有锁序锁定调用方与目标，复验当前编码工作区、Attempt、Job、Worker 连接代次、令牌、租约、执行代次和停止状态。只允许有效可写编码任务。失效调用返回 stale_assignment，不能凭旧回执再次执行。
2. 复用 [F03](flow-start-dependencies.md) 的直接 child_flow_ids 和 [F04](unify-user-and-flow-identities.md) 的不可变创建活动。要求 A 与 B 不同、同仓同安装、非历史只读，A 登记 B 且 B 的 created.turn.source 为 A。持久层提供读取创建来源的接口，不能套用仅在 INITIAL 前有效的 first_turn。创建归属随 Flow 保留，A 重开后须有新的有效执行身份。fork 归实际创建调用方。默认自链、依赖边、祖先、fork 素材来源、本轮委派者、notify 或文件授权都不能单独授权。缺失或矛盾的创建证据一律拒绝，统一返回授权错误，不泄露目标内容。
3. 工具层调用工作流服务的事务内确认操作。由工作流服务复用同一套归属和候选判断供查询与写入使用，写入必须重新检查。持久层负责带锁读写活动、交付和队列，Worker 不直接改变状态。

### 竞争、归档与恢复

| 在 B 的工作流锁下观察到的事实 | 处理 |
| --- | --- |
| 当前 Attempt 不符、交付版本变化或找不到匹配快照 | 返回冲突，旧通知、同文重交和重开后碰巧相同的版本都不能确认。 |
| 新指令先提交，或交付时已有后续工作 | 在接受新输入或排入新工作时使旧候选失效。提交结果时若仍有后续工作则不发布可验收候选。在同一事务追加按 Attempt 和版本去重的失效活动，即使排队后撤销也不恢复旧候选，只有新的成功交付可恢复资格。重复入队请求命中已有记录不产生失效。 |
| 尚待首次放行、受阻、停止中、有排队或执行中任务、待应用结果或未决 PR 效果 | 拒绝确认并保留工作。覆盖用户输入、Flow 指令、通知批次及未派发任务。所有入队入口与确认串行化，不能先查空闲再另开事务结束。 |
| 确认先提交 | 新指令按现有不可用错误明确拒绝，尚未入队的 F05 通知按原协议记未送达。已承诺的出站结果仍按冻结快照投递。 |
| 用户结束、取消或另一确认竞争 | 先提交的结束决定生效。仅当同一创建者、目标 Attempt 和版本有匹配的已提交确认记录时幂等返回，其他终态或结束中返回冲突。重开后先拒绝旧 Attempt。 |
| 有 PR 编号，或处于 opening、open、closed、merged | 全部拒绝，交给原 PR 生命周期。无编号也不能跳过正在创建的 PR。 |

现有 [ControlService.finish](../../app/controler/workflow/service.py) 允许用户主动结束，[finalize_flow](../../app/controler/workflow/lifecycle.py) 会撤销排队工作。因此在工作流内部共享无 PR 成功校验与收尾操作，创建者路径先完成上述更严格的检查。以存储的 summary 请求 succeeded，沿用 stop、try_archive 和归档活动。同事务追加按目标 Attempt 唯一的确认活动，记录确认者 Flow、调用 Attempt、目标 Attempt 和版本作为幂等证据。未得到成功归档则整体回滚，不能留下确认记录或提前返回成功。提交后只由获胜者发状态通知。

沿用现有执行释放、断线恢复和工作区清理，物理清理可晚于业务归档。由 [首次调度](../../app/domain/prerequisites.py) 按当前 Attempt 的成功归档、非空结论和无 PR 证据复查全部依赖及基线。确认不直接创建下游 Job，其他依赖未满足仍等待。取消继续走原级联规则。

保留控制台和 CLI 的手工 finish、取消、重开及原有权限和 PR 约束，不要求用户提供新版本参数。旧活动不反推版本，不回填授权，缺少候选时可重新交付或由用户结束。实现时同步更新[流程账本](../architecture/flow-ledger.md)、[首次交付](../feature-walkthroughs/first-delivery.md)和[续办](../feature-walkthroughs/continuation.md)，链接示例对应的行为测试。

## 测试计划

- 跨 Worker 跑通示例，检查首次和修订文件内容、会话延续、归档摘要、执行释放和 D 的 INITIAL 数。补测纯文本、空 notify、批量与延迟通知、文件变化和其他依赖未满足。
- 协议和授权测试覆盖缺参、自验、伪造来源、仅接收通知的 C、间接子项、跨仓或安装、只读任务、过期租约、重连、旧 Attempt、缺失历史证据及 fork 创建者。断言拒绝没有归档、停止或队列副作用。
- 用独立数据库事务和同步屏障交换确认与入队、结果更新、手工结束、取消的提交顺序。覆盖排队后撤销、同文重交、回执丢失重试、归档事务回滚、重启后重放及双调度器竞争。核对无已接受输入丢失，确认与归档证据各至多一份。
- 回归控制台与 CLI 手工成功、空摘要拒绝、取消级联、重开、PR 创建未决、未合并拒绝和真实合并后归档。验证旧数据仍可手工处理。

## 未采用的方案

- B 在 finish 时自行归档会剥夺修改机会，也会把等待答复当作成功。只保留用户手工结束则无法让 A 完成委派闭环。
- 按通知授权或仅凭 Flow ID 确认最新结果，无法区分 C 和 A，也会误收未读修订。选择多一次快照查询，换取明确可核对的版本，并保持通知协议兼容。
- 直接复用外层手工结束入口会在检查与收尾之间留下竞争窗口，可能撤销刚入队的任务。共享事务内操作可保留用户主动结束的语义。
