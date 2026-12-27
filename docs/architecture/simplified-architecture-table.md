# 哪些架构逻辑可以合并？

最容易误判的重复是「好几个地方都检查任务是否有效」。领取时要决定谁可以开始，结果返回时要决定哪些事实必须保存，写回时还要决定能否触发外部操作。合并判断前，先用一条迟到的结果检查这三个答案是否相同。

[从作业追到消息](#从-job-到-message谁负责哪一步) · [核对工作区竞争](#谁为-job-42-选择-worker) · [查看简化候选](#五个候选改动各自要证明什么)

## 一个 Flow 从创建到归档

以 CSV 导出为例。实线表示工作流可能采取的下一步，虚线表示原工作区的释放。图中省略了每一步对当前 Attempt 和分配的复核。下文用 Job 42 展开这部分。

```mermaid
flowchart TD
    issue["Issue 标签事件"] --> create["FlowService 创建或识别已有任务"]
    web["控制台或 CLI"] --> create
    create -->|新建| first["同一事务写入 Flow、Attempt、INITIAL"]
    first --> init["Worker 初始化仓库与技能"]
    init --> ask["ASK 只读准备分支名与技能"]
    ask --> code["排入 CODING"]
    code --> claim["领取工作区、准备输入、复核派发授权"]
    claim --> run["worker.execute 在原目录编码或答疑"]
    run --> result["持久接收结果，再由 ResultApplication 核验"]
    result -->|需要澄清| wait["Attempt 等待输入"]
    wait -->|用户补充| code
    result -->|PR 已确认| review["核对当前提交与评审反馈"]
    review --> batch["冻结本批反馈版本"]
    batch -->|答复或修订| code
    batch -->|等待新证据| review
    result -->|无法继续| blocked["记录阻塞原因"]
    blocked -->|核对失败阶段后重试| code
    review -->|关闭或合并| endturn["核对交付，撤销过期工作并收尾"]
    wait -->|手动结束| endturn
    endturn --> archive["记录归档事实"]
    endturn -.-> release["确认旧执行已停止后释放工作区"]
    archive -->|重新开工| next["原 Flow 创建新 Attempt 和 INITIAL"]
    next --> init
```

图中的重试箭头只表示编码需要重做的路径。若已收到终态，先从结果核验或远端操作恢复。控制端能在一笔事务内完成收尾时，页面未必显示中间的 `finalizing`。

| 读图时要区分的对象 | 谁写入，下一步怎样使用 |
|---|---|
| `Flow`、`Attempt`、`Job` | `Flow` 标识整项任务，`current_attempt_id` 选中本次开工。一个 Attempt 可以先后运行多个 Job；等待输入后继续首轮、按意见修订都沿用本轮。创建事务提交后，控制端才唤醒派工。[创建入口](../../app/controler/http/console.py) · [Issue 入口](../../app/controler/github_sync/triggers.py) · [创建事务](../../app/controler/workflow/creation.py) |
| `FlowExecution`、`ExecuteRequest` | `FlowExecution` 保存 Flow 占用的 worker、工作区和代次。`ExecuteRequest` 是发给 worker 的一次作业分配；控制端按作业及分配凭据接收终态，再交给 `ResultApplication`。[绑定对象](../../app/domain/models.py#L179) · [准备派工](../../app/controler/workflow/coordinator.py) · [接收分配](../../app/worker/transport/state.py#L366) · [接收终态](../../app/controler/workers/callbacks.py#L436) |
| `Attempt.delivery`、`ReviewBatch` | [Attempt](../../app/domain/attempts.py) 的可选属性 `delivery` 保存本轮分支、提交和 PR。[AttemptStore](../../app/persistence/flows.py) 在同一条 Attempt 记录上读写这些字段。首轮调用 `FlowToolService` 可先得到已准备的回执；结果处理再确认交付。等待输入时补充指令会排入 CODING；已有 PR 时，用户指令、符合条件的 CI 失败也能触发用途为修订的 `CODING` 作业。评审分支按批次记录判定。[首轮交付](../../app/controler/workflow/initial.py) · [工具回执](../../app/controler/workers/flow/service.py) · [补充指令](../../app/controler/workflow/service.py) · [评审判定](../../app/controler/review/triage.py) · [CI 修订](../../app/controler/github_sync/ci.py) |
| 归档事实、执行绑定 | 手动归档可以在本轮尚未交付 PR 时发起。未确认的建 PR 操作可能使 Flow 暂留 `finalizing`；已核实的合并则可在同一事务中直接走完收尾并归档。归档事实保存 Attempt、原因和已知的 PR 证据。原 worker 的停止或结果回执另行驱动工作区释放，查看 `FlowExecution.released_at` 可确认释放时间。[手动归档](../../app/controler/workflow/service.py) · [未合并关闭](../../app/controler/workflow/lifecycle.py) · [合并归档](../../app/controler/workflow/lifecycle.py) · [归档与释放条件](../../app/persistence/flows.py) |

### 从 Job 到 Message，谁负责哪一步？

以一次续跑为例：用户先提交「导出订单」，首轮编码问「用什么格式？」，用户回复「用 CSV」。假设控制端为这次续跑生成 Job 42。**留言是输入，Job 42 是要执行的工作，`worker.execute` 是对指定 worker 的调用，Message 是装载调用的协议数据。** 下面的编号是示例，方法名和字段来自实现。

1. **找到已有工作区。** 首轮完成 `INITIAL`、`ASK` 和编码后，代理请求补充输入。此时 `Attempt.awaiting_input` 为真，交付可以还没有 PR。续聊沿用这一轮的目录与会话。[首轮准备](../../app/controler/workflow/attempts.py)
2. **把「用 CSV」记到当前 Attempt。** [append_agent_task](../../app/controler/workflow/service.py#L250) 在 Flow 锁内检查请求 ID。同一请求携带相同正文时直接返回，内容不同则拒绝。输入记录与带有 `awaiting_turn=true` 的 CODING Job 42 一起写入。此时即使 Worker 离线，要求也不会消失。
3. **激活等待中的 Job。** [激活逻辑](../../app/controler/workflow/service.py#L285)检查已有作业、停止请求、交付和绑定。轮到这次请求才移除等待标记。尚无 PR 时按原会话准备编码任务。若接续的是暂停的评审，还要关联原反馈和已冻结的上下文。消息已记录与执行已授权之间可能隔着整个上一轮。
4. **空通知唤醒控制端，控制端为连接选 Job。** 入队事务提交后，PostgreSQL 发出空载荷的 dispatch 通知，监听方唤醒 worker 会话。连接就绪且支持执行时，`before_wait` 通过 `_claim_jobs` 调用 JobCoordinator。协调器生成分配 token，再调用 `assign_job(worker_id, token, epoch)`。即便被唤醒，只有上报了本 Flow 绑定目录、代次相同且该槽空闲的 worker 才能领取 Job 42；没有合格槽位就继续排队。周期轮询也会走同一入口。[通知触发器](../../app/persistence/schema.py) · [唤醒会话](../../app/controler/runtime.py) · [轮询领取](../../app/controler/workers/callbacks.py) · [工作区选择](../../app/persistence/assignments.py)
5. **领取和允许发送分两次落库。** 领取事务把 Job 42 改为 `running`，写入 worker、token、目录、代次和租约；此时 `dispatch_authorized_at`、`started_at` 都为空。协调器加载任务快照，核对 Flow、Attempt 和工作区，加入本次模型设置和临时凭据，将 Job 和本次运行所需的参数排入 DispatchQueue。准备可能耗时，期间 Flow 可能已取消；发送前 `authorize_dispatch` 再检查当前 Attempt、交付和分配归属，成功才写 `dispatch_authorized_at`。这个时间表示从此必须考虑“可能已执行”：授权前租约到期且没有待处理停止请求可以重新排队，授权后缺少 Started 需要对账，直接重跑有重复执行风险。[领取写入](../../app/persistence/assignments.py) · [准备参数](../../app/controler/workflow/coordinator.py) · [发送授权](../../app/persistence/assignments.py) · [恢复判定](../../app/domain/recovery_policy.py)
6. **把一次分配装进一条消息。** ServerCallbacks 选出队首 Job，[AssignmentDispatch](../../app/controler/workers/assignment_dispatch.py) 在授权成功后轮转该 Flow，构造 ExecuteRequest 并标记等待启动。ServerCallbacks 登记预期回复，再交给 Session 封装成 ServerMessage 发出。下图只列与派发有关的字段。内层调用编号由 Job 和 token 推导，因此同一次分配跨连接仍可关联；外层编号在新建信封时生成，标识这次传输。[ExecuteRequest.from_job](../../app/contracts/protocol/execution.py#L294) · [封装发送](../../app/controler/workers/callbacks.py) · [调用编号](../../app/contracts/protocol/execution.py) · [信封编号](../../app/contracts/protocol/common.py)

   ```text
   ServerMessage   message_id=M，connection_epoch=本次连接
   └─ payload[0]   ExecuteRequest，method=worker.execute，message_id=E
      └─ arguments
         ├─ flow_id，job_id=42，assignment_token=T       E = execution_call_id(42, T)
         ├─ workspace，generation               这次可以使用哪个目录及其代次
         ├─ task                                任务正文、分支、要恢复的 session 等
         └─ secret，model，effort                本次的可选执行参数
   ```

7. **worker 记录接单，再启动执行。** `on_execute` 用 42 和 T 核对 E，`runtime.receive` 再查本机目录、代次和已有执行记录。首次接单先在本机记录 `received`，成功发出 `server.execution_started(42, T)` 后记录 `started` 并调用执行器。控制端收到 Started，核对分配仍有效才更新 Job 的 `started_at`。普通执行消息 M 不触发控制消息 ACK。看到 Job 42 的 `started_at` 才知道控制端已处理 worker 的启动通知。重复收到已启动的同一次调用，worker 识别已有进度，不再启动第二个编码进程。[worker 接单](../../app/worker/transport/state.py) · [目录与重复调用检查](../../app/worker/runtime.py) · [本机持久化和启动顺序](../../app/worker/execution/lifecycle.py) · [控制端处理 Started](../../app/controler/workers/assignment_dispatch.py)

**职责判断。** 数据库决定“Job 42 现在归谁，可以派发吗”；调用 E 决定“这次分配要执行什么，结果回给哪次调用”；外层消息 M 标识本次写入。[Session 协议](../plan/session-event-architecture.md)说明哪些控制消息另有 ACK。两端都检查工作区也各有依据：控制端检查数据库里的授权，worker 检查即将写入的本地目录。能合并的是第 2 步中同一事务对同一批留言的重复领取。[分配归属](../../app/persistence/stops.py) · [执行回复关联](../../app/controler/workers/callbacks.py) · [协议收件语义](../../app/contracts/protocol/messages.py)

### 谁为 Job 42 选择 worker？

假设 Job 42 是上例的 `CODING` 续跑。数据库里，Flow 已绑定到 worker A 的目录 X、代次 3。A 和 B 都在线，都能访问这个仓库，B 甚至有空目录。**结果只可能是 A 的 X 或继续等待。** 每条连接带着自己的 worker ID 到数据库找可领取的工作；已绑定的任务沿用原位置，未绑定的首次任务按资源匹配度排名。首次 `INITIAL` 才能建立新绑定。推理 Job 另走 `_assign_inference`，有自己的候选 worker 比较规则。[两个领取分支](../../app/controler/workflow/job_scheduling.py) · [已有绑定与首次绑定条件](../../app/persistence/assignments.py)

| 在哪一步 | 项目内参与的类 | 输入、判断与输出 |
|---|---|---|
| 建立候选库存 | `WorkerRegistration`、`ServerCallbacks`、`WorkerStore`、`WorkerRecord`；协议类 `Register`、`Inventory` 共用 `InventoryPage`，条目为 `WorkspaceInventory` | 注册时保存 worker 身份、连接代次和执行能力；逐个登记仓库、目录及其代次。后面 SQL 中的 `owner` 是 worker 的主记录，`slot` 是同一张 workers 表中该机的仓库目录记录。[注册与库存处理](../../app/controler/workers/registration.py) · [协议字段](../../app/contracts/protocol/messages.py) |
| 接到入队通知 | `ServerRuntime`、`ControllerListener`、`Gateway`、`Registration`、`Session` | Runtime 把 listener 的派工通知接到 Gateway。数据库通知载荷为空；Gateway 遍历仍有效的 Registration，调用每个 Session 的 wake，使控制端连接循环提前醒来。定时轮询也能触发选取。[通知接线](../../app/controler/runtime.py) · [监听](../../app/persistence/database.py) · [唤醒](../../app/communication/gateway.py) |
| 发起一次领取 | `Gateway`、`Dispatcher`、`ServerCallbacks` | Gateway 在 poll 前执行 before_wait。注册已完成且支持 execute 时，ServerCallbacks 触发 JobCoordinator.claim_executions，由协调器为每次领取生成 token。领到一个 Job 后可继续领其他目录的工作；返回 None 就结束本轮执行槽领取。[连接循环](../../app/communication/gateway.py) · [注册回调](../../app/controler/workers/callbacks.py#L253) · [领取循环](../../app/controler/workflow/coordinator.py#L93) |
| 查询与锁定 | `AssignmentStore`、`Database`、`Flow`、`Job` | AssignmentStore 拥有匹配 SQL。Database 提供事务及行锁。查询直接联结 workers、jobs、flows、attempts、flow_executions 并检查 execution_stops；这里直接读取 Attempt 字段。先锁 worker 记录，再锁候选 Flow、复查条件、锁 Job。详细筛选条件见下文。[事务入口](../../app/persistence/assignments.py) · [加锁顺序](../../app/persistence/database.py) · [候选复查](../../app/persistence/assignments.py) |
| 提交归属 | `AssignmentStore`、`FlowStore`、`Job`、`Flow`、`FlowEvent`、`FlowState`、`ActivityStore` | `_assign_coding` 与 `_assign_inference` 各自在锁内传入已锁定的 `Job`、已锁定的 `Flow` 及已核验的目录/代次（或已准备的推理任务），`claim_job` 直接写 Job 和槽位，由 `FlowStore` 应用 `JOB_CLAIMED`；若触发状态写入，由 `ActivityStore` 记入 Flow 活动。返回的 Job 已含目录、代次及 token。上述存储类共用持久层基类 `Repository`。[落库](../../app/persistence/assignments.py) · [状态规则](../../app/domain/flow_policy.py) · [活动记录](../../app/persistence/flows.py) |
| 首次需要增配目录时 | `ServerCallbacks`、`AssignmentStore`、`RepositoryDemand`、`ProvisionResult`、`WorkerStateCallbacks`、`WorkerRuntime`、`RepositoryWorkspaces`、`Inventory` | 普通执行派发后检查是否存在可为未绑定 INITIAL 增配目录的仓库需求。worker 收到 worker.provision 后准备目录、上报库存再回执。请求只指定仓库，未占用任何 Job；新目录仍需通过正常领取事务。已有绑定的 Job 42 继续等 X。[容量需求](../../app/persistence/assignments.py) · [WorkspaceProvisioning.poll](../../app/controler/workers/provisioning.py) · [上报顺序](../../app/worker/transport/state.py) |

**Job 42 怎样通过 SQL 筛选？**

1. B 的连接先醒。查询限定 `owner.worker_id=B` 和当前连接 epoch；owner 须允许执行且状态为 online 或 busy，slot 须属于任务仓库、库存来自当前连接、`current_job_id` 为空。即使这些都满足，绑定中的 A/X/3 仍与 B 不符。B 可以领自己的其他 Job。
2. A 的连接醒来。只有 X 仍上报代次 3 且空闲才匹配。Job 自身须为 queued，属于 Flow 的当前 Attempt，准备退避时间已到。普通编码还要求 Flow 可写、处于 queued/running/review、没有归档原因，所选编码后端受 A 支持，交付未关闭或合并，没有未确认的停止请求，也没有同 Flow 的其他资源作业仍在运行、占槽或等待应用结果。若是首次 INITIAL，可选未占用的目录，且要求 worker 未排空、该仓库绑定数低于上限。[共同条件](../../app/persistence/assignments.py) · [槽位条件](../../app/persistence/assignments.py)
3. A 若有多个可领组合，按 Job 创建时间、Job ID、目录标识排序。事务按 worker ID、目录顺序锁定 workers 表中的行；对候选 Flow 使用 SKIP LOCKED，再以同一 Job 和目录重查。取得 Job 行锁后，首次 INITIAL 在此建立绑定；已有绑定的续跑沿用 A/X/3。需要时还把选定的编码后端写入 Attempt。[锁序](../../app/persistence/database.py) · [排序、复查和绑定](../../app/persistence/assignments.py)
4. 事务将 Job 42 改为 running，写 A、token、X、3，更新租约并增加领取次数，同时写入槽位的 `current_job_id=42`。若无法恰好占用一个对应代次的空槽，事务报错回滚。成功返回后，JobCoordinator 才启动准备任务；此刻尚未发送 worker.execute，执行类 Job 的 `dispatch_authorized_at` 和 `started_at` 仍为空。[提交归属](../../app/persistence/assignments.py) · [领取后准备](../../app/controler/workers/callbacks.py)

**哪里有重复？** 唤醒会话、核对候选资格、提交占槽分别解决等待、匹配和并发归属。`_assign_coding` 与 `_assign_inference` 在 `worker -> Flow -> job` 锁序下只锁一次目标 `Job`，并将已锁定的 `Job`、`Flow` 以及已核验的工作区代次或推理任务 直接交给 `claim_job`，同一事务内不再二次 `get_job`、`lock_job` 或重读绑定与 `workers` 行。Flow 加锁后的候选复查仍有必要，它会重新核对连接、目录、Flow 和 Job 的联合条件。进入下一阶段的 `JobCoordinator` 使用已选定的 worker 和目录准备执行参数。[编码锁 Job](../../app/persistence/assignments.py#L404) · [共享领取方法](../../app/persistence/assignments.py#L425) · [准备参数](../../app/controler/workflow/coordinator.py)

### 一条 worker 连接上的 ServerCallbacks.poll 怎样跑一轮？

`Gateway.serve` 驱动每条连接。每轮先执行 `routes.prepare()`，再经 Dispatcher 调用这条连接的 `ServerCallbacks.poll()`。poll 返回事件循环时钟上的绝对时间，Gateway 将它传给 `Session.next_event(until=…)`；收到消息、本地唤醒或到达期限都可以推进循环。[连接循环](../../app/communication/gateway.py) · [事件等待](../../app/communication/session.py)

| 源码顺序 | 条件与动作 |
|---|---|
| 1. 等待本次连接完成库存和恢复信息上报 | poll 通过只读属性 `registered` 检查 WorkerRegistration.ready。还有分页时，poll 返回，Session 在连接接收期限内等待下一页。[入口](../../app/controler/workers/callbacks.py) |
| 2. 发送当前连接的待发消息 | 连接就绪后，按入队顺序发出准备好的消息，再继续派工。以 skills 为例，连接建立、控制台设置更新和仓库推送都会触发刷新。WorkerSkillSync 在自己的 before_wait 回调中读取配置、获取凭据并将成品消息放入连接的发件队列。[消息入队和发送](../../app/controler/workers/callbacks.py) · [skills 消息](../../app/controler/workers/skills.py) |
| 3. 处理停止 | 枚举该 worker 的待停止 Job。仍在等待 Started 的本轮跳过；其余交给 `_begin_stop`，已在停止中的直接返回。新停止请求会取消同一 Flow 的后台准备、尝试重新排队，并发出 `worker.stop`。会话归档 Job 和其他 Job 一起在下一步按 Flow 取队首。[停止处理](../../app/controler/workers/callbacks.py#L257) · [本轮顺序](../../app/controler/workers/callbacks.py#L276) |
| 4. 发送一个就绪执行 | 逐个查看 Flow 队首，跳过已发且仍在等回执的执行。对可发送的队首核验授权，登记启动状态与预期回复，发送后唤醒下一轮。[队首调度](../../app/controler/workers/callbacks.py#L342) |
| 5. 推进工作区增配 | 支持执行时调用 WorkspaceProvisioning.poll。ServerCallbacks 的 before_wait 回调已触发 JobCoordinator 领取并初始化 Job。[准备来源](../../app/controler/workflow/coordinator.py) |
| 6. 决定下次最晚何时检查 | 取下一次轮询与会话归档回执期限中的较早者。派发前续租由协调器单独计时。推理槽被占用或有已发出的执行时，Session 还要检查接收期限。 |

[派发选择](../../app/controler/workers/callbacks.py#L342)每轮至多发出一个新的执行。推理和工作区 Job 共用 [Flow 队列](../../app/controler/workers/dispatch_queue.py)，两类队首轮流优先，同一 Flow 内保持先后顺序。两类任务都以 `Execution` 入队，由 [AssignmentDispatch](../../app/controler/workers/assignment_dispatch.py) 在队首调用 [AssignmentStore.authorize_dispatch](../../app/persistence/assignments.py)，核验 Worker、连接、分配令牌和槽位归属，再用授权事务返回的 Job 组装请求。工作区任务复核 Attempt 和租约，等待 Started。推理无需准备仓库，[授权时](../../app/persistence/inference.py)复核取消状态和截止时间，从推理预算中扣除排队时间。获准发送才计入推理尝试次数。发送前断线会重新排队，已取消或过期的推理直接释放槽位。

[Worker](../../app/worker/transport/state.py) 为两类 Job 统一生成心跳。控制端按 Job ID 和分配令牌查找[当前执行](../../app/controler/workers/dispatch_queue.py)，再核验连接和槽位。工作区执行要先报告 Started，推理心跳只更新活跃时间，不延长截止时间，也不授予工作区访问权限。

[WorkerCompletion.receive_result](../../app/controler/workers/completion.py) 校验回执身份，先保存结果，再应用业务变更。推理回执还要匹配本次请求 ID，持久化后可释放推理槽。工作区执行保留队列位置，直到控制端发出结果确认，方便 Worker 在断线后重放本地日志。

以 Job 42 为例，协调器在 `before_wait` 阶段领取并启动准备。准备完成后，在后续一轮交给 42 所属的 Flow 队列。旧执行仍在等待回执时，42 保留在它后面，其他 Flow 可独立派发。

**连接注册和 hook 由谁负责？** worker 首包 `Register` 携带身份和第一页库存。入口核对身份，Runtime 创建 ServerCallbacks，并以 worker ID 作为 `peer_id` 调用 `Gateway.serve`。从这里开始，连接注册和 hook 的调用顺序都由 `app/communication` 管理。[首包校验](../../app/controler/workers/transport.py) · [接入 Gateway](../../app/controler/runtime.py)

1. **绑定 hook。** Gateway 创建 Dispatcher，依次调用传入对象的 `bind(routes)`。ServerCallbacks 通过 `routes.configure` 提供 `published`、`opened`、`poll` 等实现。Gateway 随后冻结路由；此时 hook 已装好，连接尚待发布。[绑定顺序](../../app/communication/gateway.py) · [业务 hook](../../app/controler/workers/callbacks.py)
2. **发布连接。** `Gateway.register` 为 peer ID 保存本次 Session 和 Dispatcher，替换连接时先等待旧连接关闭，再设 `Registration._published=True`。从此 `Gateway.get(worker_id)` 可以返回本次连接及其路由。它的判断条件是网关开放、登记存在、已发布且 Session 未关闭。[发布](../../app/communication/gateway.py) · [get 的完整条件](../../app/communication/gateway.py)
3. **驱动业务 hook。** 发布成功后，Gateway 调用 `published`，等待 `opened`，再进入 `prepare → poll → next_event` 循环。ServerCallbacks 将发布和库存事件交给 WorkerRegistration，并用 Session 发出分页回复。Gateway 此时已能路由后续库存消息，所以连接可以处于“可路由、待完成库存核对”的状态。[调用顺序](../../app/communication/gateway.py) · [两个 hook 的实现](../../app/controler/workers/callbacks.py)

如果第一页就是最后一页，控制端核对默认工作区及已有 Job 的恢复记录，调用 `worker_ready` 并设置 `registration.ready=True`，回复 `Registered(ready=True)`。第一次 poll 就能继续调度。如果还有下一页，控制端先回复 `Registered(ready=False)`；此时对象和 worker 记录都已存在，poll 暂缓派发，让连接循环继续收取 `Inventory`。最后一页通过检查后，同一个对象即可派发工作。这样重连时，尚在后续页里的执行记录有机会先被核对。[分页与就绪条件](../../app/controler/workers/registration.py) · [worker 构造分页](../../app/worker/transport/state.py)

### ServerCallbacks 维护哪一份状态？

**只有 worker ID 时怎样发送消息？** 调用 `peer = runtime.gateway.get(worker_id)` 取得当前已发布的 Registration。若返回 None，当前没有可路由的连接。发送单个控制端业务调用或回复时用 `await peer.session.send_payload(item)`。例如传入 ExecuteRequest 后，Session 使用自己的 epoch 创建 ServerMessage，再通过发送锁写出。已有完整协议消息时可调用 `await peer.session.send(message)`。需要等待业务回复时，用 `request_reply(peer, call, reply_type, message, timeout=…)`，它在同一个 peer 上先登记回复再发送。控制台查询工作区差异就走这条路径。[路由查找](../../app/communication/gateway.py) · [发送](../../app/communication/session.py) · [实际查询](../../app/controler/http/console.py)

**谁持有 Session？** 沿着以下四个对象，可以找到同一个 Session 在连接登记、派工、文件和工具调用中的用途。

| 持有对象 | 引用从哪里来、怎样使用 |
|---|---|
| `Registration` | `Gateway.register` 创建，保存 Session 和 Dispatcher，供调用方按 worker ID 找到连接。[登记连接](../../app/communication/gateway.py#L103) |
| `ServerCallbacks` | Runtime 构造时传入。用于派工、停止、握手回复和唤醒等操作。[构造](../../app/controler/runtime.py) · [发送封装](../../app/controler/workers/callbacks.py) |
| `ServerFileCallbacks` | 文件登记、读取和分享共用 4 个名额。成功读取在写前复核文件权限、分配和停止状态，失效时只发 `file_not_found`。[构造](../../app/controler/runtime.py) · [发送](../../app/controler/workers/files.py) |
| `ServerFlowCallbacks` | Runtime 为每条连接创建，传入 Session 和当前分配的校验方法。它负责 Flow 搜索和工具调用，并托管[凭据续签](../../app/controler/workers/credentials.py)。续签按 Job 去重，上限为 `MAX_PAYLOAD_ITEMS`。写前复核分配、停止状态和签名范围，失效时只发 `inactive coding assignment`。[Runtime 接线](../../app/controler/runtime.py) · [Flow 路由](../../app/controler/workers/flow/routes.py) |

Gateway 将各处理器挂到同一个 Dispatcher。worker 调用 `flow.open_pr` 时，ServerFlowCallbacks 通过注入的 `validate_active` 和 `is_stopping` 核对当前分配，执行工具后在原 Session 回复；写出前再次检查停止状态。[挂载顺序](../../app/communication/gateway.py) · [工具处理](../../app/controler/workers/flow/routes.py)

**为什么不能只查 `flow.state`？** 它描述整项工作的阶段。判断一次工具调用还有效，需要回答两个更具体的问题：

- **发起调用的连接仍有权代表这个 Job 吗？** 重连测试里，worker A 用新 epoch 恢复同一个 Job，连 assignment token 都沿用原值。旧连接上尚未完成的 `flow.open_pr` 随后返回 `STALE_ASSIGNMENT`，交付记录保持原值。只查同一条 Flow 记录无法区分两次连接。本机回调先按 Job 和 token 检查当前连接所知的分配，服务层再用 worker、token 和 epoch 核对数据库。[连接内检查](../../app/controler/workers/callbacks.py) · [重连时序与断言](../../tests/test_flow_tools.py)
- **这次执行的停止请求进展到哪里了？** `StopStore.request(flow_id)` 从工作区绑定找到具体 Job，将 Job、worker、目录代次和 token 写入 `execution_stops`。搜索测试先成功读取，再仅登记停止请求；同一调用随后被拒绝。服务层在读快照里同时检查 Flow 是否允许编码、分配是否有效和是否已有待处理停止请求。连接上匹配条目的 stop 字段则在开始处理该停止请求时记录，用于阻止仍在途的工具回复写出。[停止记录](../../app/persistence/stops.py) · [服务层判断](../../app/controler/workers/flow/service.py) · [前后两次搜索](../../tests/test_flow_search.py) · [发送前复查](../../app/controler/workers/flow/routes.py)

这些业务回调通过同一条连接发送消息，实际写入共用该 Session 的发送锁。只统计 Runtime 的直接构造参数会漏掉 Flow 子回调。另有 `ConversationBroker` 和 `FileService` 在有请求时临时用 Session 作为计数键，请求结束后移除；这种引用的数量随请求变化。[发送锁](../../app/communication/session.py) · [会话查询计数](../../app/controler/workers/conversation.py) · [文件查询计数](../../app/controler/workers/files.py)

**后台请求怎样交付和回收？** 控制端文件和续签回调各持有一个 [ConnectionTaskPool](../../app/communication/tasks.py)。[WorkerBusinessCallbacks](../../app/worker/transport/business.py) 也为每条连接分配两个独立的池。历史、目录和差异查询共用 2 个名额，回复沿用请求的 epoch。文件读取另有 4 个名额，发送时使用 Session 的 epoch。

池满时端点立即回复。后台任务完成后唤醒原 Session，直到驱动在 `before_wait` 取出结果才释放名额和去重键。端点负责封包；敏感回复由 `send_guarded` 把端点的复核函数交给 Session 在发送锁内执行。断连时各回调取消并等待本连接剩余任务，重连后使用新池。

每条 worker 连接有一个 ServerCallbacks 实例。它保存这条连接上业务协议走到了哪一步，并据此调用存储层和工作流服务。判断状态归谁，可以看它需要存活多久，以及谁有权更新它。

| 需要回答的问题 | 状态归属与更新方式 |
|---|---|
| 现在该向哪条连接发消息？ | Gateway 按 worker ID 选当前已发布的 Session，Session 负责收发。ServerCallbacks 使用传入的 Session。[连接路由](../../app/communication/gateway.py) |
| 这条连接下一步可以接受什么消息？ | WorkerRegistration 维护握手进度；ServerCallbacks 读取其就绪标志，按 Flow 选择队首。AssignmentDispatch 和 WorkerCompletion 通过同一条 Execution 维护启动和停止状态。重连会创建新实例，再按 worker 上报的执行记录与数据库核对。[实例字段](../../app/controler/workers/callbacks.py) · [重连核对](../../app/controler/workers/callbacks.py) |
| 控制端记录的 worker 和 Job 状态是什么？ | WorkerRegistration 在发布、库存更新和断开时调用 WorkerStore，后者持久化连接代次、库存、能力与断开状态。Job 的归属、启动和结果由 AssignmentStore 按分配凭据写入数据库。[worker 登记](../../app/controler/workers/registration.py) · [库存与断开](../../app/persistence/workers.py) · [启动与结果](../../app/controler/workers/callbacks.py) |

例如收到 `Started`，ServerCallbacks 将 Job ID 和 token 交给 AssignmentDispatch。它先查本连接执行条目的启动、停止状态和 token，确认当前确实在等这个通知；再调用 `AssignmentStore.start_assignment` 核对数据库中的 Job、worker、连接代次和工作区绑定。成功后通知 JobCoordinator，清除条目的等待启动标记，再更新 WorkerRecovery。[回调](../../app/controler/workers/callbacks.py) · [事务检查](../../app/persistence/assignments.py)

因此通信与业务的分工可以定位到具体调用点。ServerCallbacks 内部的职责较宽：除维护连接状态外，它还安排领取与准备、推进推理槽、协调停止与恢复，并将结果交给 WorkerCompletion 处理。运行时也保留一组业务回调对象，用于通知 skill 设置变更；查询模型目录要同时检查回调的业务就绪状态和 Gateway 的当前 Session，以排除已被替换的连接。这是调用方需要同时了解两层状态的一处边界。[轮询](../../app/controler/workers/callbacks.py#L276) · [结果处理](../../app/controler/workers/completion.py) · [运行时通知](../../app/controler/runtime.py) · [目录查询](../../app/controler/workers/catalog.py)

### 放大创建这一步：哪一层拿锁，哪一层开工？

控制台和 CLI 直接调用 `FlowService.create_flow`，Issue 事件通过 `ControlService` 委托给同一方法。**Flow、首个 Attempt 和 INITIAL 一起提交**。下面按一次新 Issue 创建成功时的调用顺序展开。

| 顺序 | 调用方 | 在本次事务里做什么 |
|---|---|---|
| 1 | [FlowService.create_flow](../../app/controler/workflow/creation.py#L18) | FlowService 打开事务，按 `(repo, issue_number)` 加锁并查重。已有活跃 Flow 时返回 `None`。 |
| 2 | FlowService → [AttemptService.create_attempt](../../app/controler/workflow/attempts.py#L31) | FlowService 保存 Flow 的基线分支（未指定时为 `main`）和随任务提交的图片，再把新 Flow 交给同一事务中的 AttemptService。 |
| 3 | AttemptService → [AttemptStore.create](../../app/persistence/flows.py#L64) → [FlowStore.select_attempt](../../app/persistence/flows.py#L225) | AttemptStore 插入本轮记录，并负责轮次查询、交付信息、编码会话和修订信息。FlowStore 写入 `Flow.current_attempt_id`、创建事实和 Issue 的展示归属。 |
| 4 | AttemptService → [JobStore.enqueue_job](../../app/persistence/jobs.py#L127) | 将工作区初始化任务随 INITIAL 一起入队。至此只创建了首个 Job。 |

提交之后，Worker 完成初始化。控制端读取 Issue 的正文或已保存的直接输入，排入 [ASK](../../app/controler/workflow/attempts.py#L64)。有分支时可以跳过命名，仍需选择技能。只读准备成功后才安排 CODING。

Issue 锁覆盖查重、创建 Flow、选定 Attempt 和首次入队。[存储测试](../../tests/test_store.py)核对重复创建，[事务测试](../../tests/test_workflow_transactions.py)检查提交失败后的记录。

首次入队失败，Flow、Attempt 和创建事实一起回滚。归档后重新开工也由 AttemptService 选定新 Attempt 并入队。等待输入时收到补充指令，则为已有 Attempt 排入 CODING，复用已初始化的工作区。[回滚测试](../../tests/test_workflow_transactions.py) · [重新开工](../../app/controler/workflow/service.py) · [补充输入](../../app/controler/workflow/service.py)

### AttemptStore 的方法按职责划分

| 职责 | 方法 | 使用时机 |
|---|---|---|
| 创建与定位轮次 | `create`、`get_attempt`、`get_current_attempt`、`list_attempts` | 已知 Attempt ID 时直接读取。持有 Flow 快照时按快照选中的 ID 读取，即使后来重新开工，也能定位原轮次。 |
| 编码会话 | `session_worker`、`update_attempt` | 查找会话所在的 worker，或更新会话与修订进度。写入范围限于会话字段和更新时间。 |
| 准备与更新交付 | `bind_delivery`、`update_delivery` | 重新开工可以先绑定工作分支，编码准备再补基线分支。后续 PR 状态和提交 SHA 通过 `update_delivery` 保存。 |
| 定位交付 | `get_delivery`、`get_delivery_by_pr` | 按 Flow ID 读取数据库当前选中的交付，或按仓库和 PR 号定位原轮次。已加载的轮次直接使用 `attempt.delivery`。 |

工具调用由 [ToolCallStore](../../app/persistence/results.py) 按调用 ID 登记（`reserve`）、保存回执（`complete`）和读取（`get`）。交付状态与工具回执在同一事务中提交。

## 哪些职责可以收拢

| 两处相似的代码 | 适合共用的部分 | 必须独立判断的部分 |
| --- | --- | --- |
| 普通评论和线程轮询 | 请求记录、按来源和游标取页、模拟读失败 | 线程有内外两层游标，未完整读取前不能确认完成 |
| 历史、文件和模型查询 | 请求关联、写入失败、取消与断开清理 | 页大小、文件权限、模型可用性分别由对应业务验证 |
| 推送和凭据续签 | 限定仓库的签发与响应核对 | 原任务是否仍有授权、租约是否有效 |
| 任务准备和结果恢复 | 当前轮次与交付是否已取代旧意图 | 准备失败是否允许重新入队、已执行的结果是否需要继续对账 |
| 用户归档与执行终止 | 保存同一轮的结束事实 | 释放可写目录还需确认旧写入者退出 |

## 如何检查一次改动

以「停止旧任务后新任务复用同一目录」为例，先人为延迟旧写入，再发起新代次领取。旧执行器仍能写入时必须拒绝交接。停止已经生效、只缺业务确认时，要区分重放回执和再次清理目录。若简化后两种状态总给出相同答案，就丢掉了一条必要条件。[交接测试](../../tests/test_workspace_inventory.py#L581)

### 五个候选改动各自要证明什么

下面是[最初评估](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/simplified-architecture-table.md#哪些职责可以收拢)提出的方向。判断是否仍值得做时，先沿当前入口复查。表中的实验没有随本文实施。

| 候选范围 | 为什么考虑共用 | 保留哪些差异，怎样验证 |
| --- | --- | --- |
| [控制端文件登记](../../app/controler/workers/files.py)与[工作端查询](../../app/worker/transport/business.py) | 两端都需要登记后台任务和回收连接资源 | 中断一个大文件读取后重连。检查旧回复不会送入新连接，另一条查询仍能完成。文件权限继续在业务端判断。 |
| [编码代理](../../app/worker/agents)的子进程 I/O | 不同后端都要读输出和识别空闲 | 让进程持续输出再停顿，分别检查空闲计时、取消和进程组退出。共用读管道之前要保留各后端的终止策略。 |
| [GitHub 资源](../../app/github) | 多个模型要保存局部响应 | 对照未查询的字段和显式空值。旧回执可以恢复，但不能凭缺失字段判断 PR 已合并。 |
| [创建任务](../../app/controler/web/CreateFlow.tsx) | 仓库分页同时更新列表、游标与加载状态 | 更换仓库筛选条件后让旧请求迟到，确认旧页不会追加到新列表。 |
| [通用 API](../../app/controler/web/api.ts) 与[文件预览](../../app/controler/web/files.ts) | 都需要从失败响应提取错误说明 | 分别返回 JSON、空响应和网关 HTML。保留状态码、局部重试能力以及成功时的不同正文格式。 |

## 全库检查范围

从[代码归属](components.md)找决策点，用[账本](flow-ledger.md)核对持久事实，再看[依赖方向](import-direction-audit.md)。上表是评估共享逻辑的依据。涉及查询并发或子进程退出的进一步改动，仍需证明各自的取消和资源回收行为。

| 实现范围 | 职责与边界 | 本轮判断 |
|---|---|---|
| [CLI、发布信息与冒烟入口](../../app/cli.py)、[插件](../../app/plugins)、[遥测](../../app/telemetry) | 启动服务和管理命令、注册扩展、输出日志与指标。 | 启动接线与业务操作有不同调用方。 |
| [控制端](../../app/controler)的 API、runtime、console、events、workflow、workers、review、reconciliation | 接收用户与 GitHub 事件，协调作业、外部效果及后台核对，把确认结果写回数据库。 | 文件登记任务可与工作端共用。作业回执和 GitHub 操作回执分别参与恢复。[结果应用](../../app/controler/workflow/results.py) |
| [协议](../../app/contracts)、[领域策略](../../app/domain)、[通信](../../app/communication)、[推理](../../app/inference) | 协议校验入站数据，领域策略判断状态转换，会话负责消息与请求关联，推理适配器执行推理请求。 | 通信层管理连接级后台任务，端点决定准入、封包和授权。 |
| [数据库及具体仓储](../../app/persistence) | 保存 Flow、开工轮次、作业、租约、交付与控制台投影。 | 拒收分配和准备失败都需核对当前轮次，但拒收还要证明已授权派发，准备失败涉及重试预算；两者已有共用的锁定步骤。[分配事务](../../app/persistence/assignments.py) |
| [GitHub 资源与 API](../../app/github) | 绑定安装与仓库身份，区分部分读取和完整读取，处理外部请求。 | 五类资源的未观测字段判断可收拢。 |
| [工作端](../../app/worker)的 runtime、state、transport、execution 和 Codex、Amp、Agy、Bub 后端 | 维护本机工作区、会话和作业记录，启动编码器，回传结果。 | 文件任务与进程 I/O 见上表。各后端的会话标识和历史格式决定了各自的解析路径。 |
| [Web 控制台](../../app/controler/web) | 将服务端投影、会话历史和文件预览呈现给用户，管理请求、滚动与焦点。 | 优先收拢目标分页状态和失败响应解码。文件字节上限与 JSON 响应的解码契约各自保留。 |
| [构建、迁移、更新和冒烟脚本](../../scripts)、[部署配置](../../deploy)、[CI](../../.github/workflows)、[镜像](../../Dockerfile)及[本地 Compose](../../compose.yaml) | 构建制品、升级与恢复数据库，部署服务并验证目标环境。 | 本轮未找到调用方和运行约束均相同、值得跨部署环境合并的实现。 |

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_boundaries.py tests/test_workspace_inventory.py tests/test_stop_protocol.py
```

对照失败情形和重放情形。第二次确认不能释放新任务的绑定，同一条连接上的其他工作区仍能处理任务。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/simplified-architecture-table.md)
