# AgentFlow 架构简化评估

基线为 [48c63109](https://github.com/b1indsight/agentflow/tree/48c63109)。优先考虑两处涉及资源释放的实现：文件 RPC 在控制端和工作端各维护一套后台任务，原生编码器在两条进程执行路径中各自处理输出和取消。前者的约束已经一致，适合先做；后者的终止策略有差异，适合分步处理。

## 一个 Flow 从创建到归档

沿实线读一次任务的主流程。节点中的类名标出谁执行这一步，对象名标出下一步要读取什么。首轮与修订共用派工和结果处理路径。

```mermaid
flowchart TD
    source["控制台或 CLI 创建任务"]
    issue["EventRouter 接收 Issue 标签事件"]
    control["ControlService.create_flow"]
    create["FlowService.create_flow<br/>查重并写入 Flow"]
    attempt["AttemptService.create_attempt<br/>创建并选定本轮 Attempt"]
    initial["JobStore.enqueue_job<br/>为当前 Attempt 写入 INITIAL"]
    bootstrap["WorkerExecutor 准备工作区并返回结果"]
    coding["初始化成功时按需排入分支命名推理<br/>分支就绪后组装 CodingTask 并创建 CODING"]
    dispatch["ServerCallbacks 通过 AssignmentStore 领取 Job<br/>JobCoordinator 调用对应的准备逻辑<br/>控制端读取已保存的编码任务并发送 Assignment"]
    run["WorkerStateCallbacks 接收分配<br/>WorkerExecutor 在绑定工作区调用 CodingAgent"]
    apply["控制端保存 Job 终态<br/>ResultApplication.apply 核验并应用结果"]
    waiting["Flow 进入 review<br/>FlowDelivery 为 waiting，等待用户输入"]
    review["Flow 进入 review<br/>FlowDelivery 为 open，关联 GitHub PR"]
    feedback["ReviewBatch 汇集评审意见<br/>triage_review 和 ReviewJudge 决定答复、修订或等待"]
    blocked["Flow 进入 blocked<br/>ControlService.retry 检查能否重试"]
    finish["ControlService.finish 接受手动归档<br/>无 PR 且有结论可成功，也可选择放弃"]
    closing["当前 PR 已关闭且未合并<br/>close_delivery 请求放弃本轮"]
    merge["当前 PR 已确认合并<br/>record_merge 记录合并事实，请求成功归档"]
    settle["Flow 进入 finalizing<br/>请求停止执行，撤回排队作业，核实交付结论"]
    archived["FlowStore.archive_attempt<br/>ActivityStore 追加本轮归档事实，Flow 进入 archived"]
    released["FlowStore.release_flow_execution<br/>释放原 worker 的工作区绑定"]

    issue --> control --> create
    source --> create --> attempt --> initial --> bootstrap --> coding --> dispatch --> run --> apply
    apply -->|首轮请求输入| waiting
    waiting -->|用户补充指令，排入 CODING| dispatch
    apply -->|首轮确认 PR 或修订成功返回评审| review
    review -->|收到评审意见| feedback
    feedback -->|答复或修订，排入 REVISION| dispatch
    feedback -->|等待或忽略，本次不派工| review
    apply -->|执行失败| blocked
    blocked -->|普通编码重试获准| dispatch
    review -->|GitHub 合并| merge
    review -->|GitHub 关闭| closing
    finish --> settle
    closing --> settle
    merge --> settle
    settle -->|归档条件满足| archived
    archived -.->|若仍占用工作区，待停止或结果回执满足释放条件| released
```

| 读图时要区分的对象 | 谁写入，下一步怎样使用 |
|---|---|
| `Flow`、`Attempt`、`Job` | `Flow` 标识整项任务，`current_attempt_id` 选中本次开工。一个 Attempt 可以先后运行多个 Job；等待输入后继续首轮、按意见修订都沿用本轮。创建事务提交后，控制端才唤醒派工。[创建入口](../../app/controler/console/api.py#L288) · [Issue 入口](../../app/controler/events/router.py#L90) · [创建事务](../../app/controler/workflow/creation.py#L27) |
| `FlowExecution`、`Assignment` | `FlowExecution` 保存 Flow 占用的 worker、工作区和代次。`Assignment` 是发给 worker 的一次作业分配；控制端按作业及分配凭据接收终态，再交给 `ResultApplication`。[绑定对象](../../app/domain/models.py#L178) · [准备派工](../../app/controler/workflow/coordinator.py#L136) · [接收分配](../../app/worker/transport/state.py#L339) · [接收终态](../../app/controler/workers/callbacks.py#L626) |
| `Attempt.delivery`、`ReviewBatch` | [Attempt](../../app/domain/attempts.py) 的可选属性 `delivery` 保存本轮分支、提交和 PR。[AttemptStore](../../app/persistence/attempts.py) 在同一条 Attempt 记录上读写这些字段。首轮调用 `FlowToolService` 可先得到已准备的回执；结果处理再确认交付。等待输入时补充指令会排入 CODING；已有 PR 时，用户指令、符合条件的 CI 失败也能触发 REVISION。评审分支按批次记录判定。[首轮交付](../../app/controler/workflow/initial.py#L42) · [工具回执](../../app/controler/workflow/tools.py#L257) · [补充指令](../../app/controler/workflow/service.py#L350) · [评审判定](../../app/controler/review/triage.py#L19) · [CI 修订](../../app/controler/reconciliation/ci.py#L10) |
| 归档事实、执行绑定 | 手动归档可以在本轮尚未交付 PR 时发起。未确认的建 PR 操作可能使 Flow 暂留 `finalizing`；已核实的合并则可在同一事务中直接走完收尾并归档。归档事实保存 Attempt、原因和已知的 PR 证据。原 worker 的停止或结果回执另行驱动工作区释放，查看 `FlowExecution.released_at` 可确认释放时间。[手动归档](../../app/controler/workflow/service.py#L144) · [未合并关闭](../../app/controler/workflow/lifecycle.py#L159) · [合并归档](../../app/controler/workflow/lifecycle.py#L270) · [归档与释放条件](../../app/persistence/flows.py#L347) |

### 从 Job 到 Message，谁负责哪一步？

以一次续跑为例：用户先提交「导出订单」，首轮编码问「用什么格式？」，用户回复「用 CSV」。假设控制端为这次续跑生成 Job 42。**留言是输入，Job 42 是要执行的工作，`worker.execute` 是对指定 worker 的调用，Message 是装载调用的协议数据。** 下面的编号是示例，方法名和字段来自实现。

1. **先有 Flow 和工作区。** 首次提交时，控制端在一个事务内创建 Flow、选定 Attempt 并排入 `INITIAL` Job。worker 完成工作区初始化后，控制端应用结果；分支已知就排入首个 `CODING`，需要命名则先排推理 Job。首轮编码请求用户输入后，该 Attempt 的交付进入 `waiting`。接下来的回复沿用已经绑定的目录和编码会话。[创建事务](../../app/controler/workflow/creation.py#L25) · [初始化后的分流](../../app/controler/workflow/attempts.py#L83) · [续跑端到端测试](../../tests/test_remote_e2e.py#L386)
2. **控制端把「用 CSV」收为输入。** `append_agent_task` 锁住 Flow，用请求 ID 去重，把正文记入活动记录并标记 `awaiting_agent`。若仍有活跃 Job，留言留待后台扫描。可以续跑时，`_queue_agent_inputs` 在同一把锁内取走本 Attempt 的待办留言，按活动版本排序并清除标记。此处就是本 PR 消除的重复：以前组装任务时又执行一次领取，第二次只会取到空集；现在把第一次领到的列表直接交给组装方。[登记与分流](../../app/controler/workflow/service.py#L288) · [领取 SQL](../../app/persistence/agent_inputs.py#L75)
3. **把输入变成可恢复的 Job 42。** `enqueue_coding` 将原任务正文和「用 CSV」合成 `CodingTask.task_content`，带上仓库、分支、已有 session 和上次提交 SHA，把任务快照写入 `payload.coding`。`JobStore.enqueue_job` 为当前 Flow 和 Attempt 插入 `kind=coding, state=queued`。领取留言和写 Job 一起提交或回滚。此刻 worker 即使离线，数据库也已保存它将来要做的工作。[冻结执行输入](../../app/controler/workflow/attempts.py#L114) · [插入 Job](../../app/persistence/jobs.py#L112)
4. **空通知唤醒控制端，控制端为连接选 Job。** 入队事务提交后，PostgreSQL 发出空载荷的 dispatch 通知，监听方唤醒 worker 会话。每个可执行会话的控制端 `poll` 生成本次分配 token，再调用 `assign_job(worker_id, token, epoch)`。即便被唤醒，只有上报了本 Flow 绑定目录、代次相同且该槽空闲的 worker 才能领取 Job 42；没有合格槽位就继续排队。周期轮询也会走同一入口。[通知触发器](../../app/persistence/schema.py#L379) · [唤醒会话](../../app/controler/runtime.py#L186) · [轮询领取](../../app/controler/workers/callbacks.py#L335) · [工作区选择](../../app/persistence/assignments.py#L167)
5. **领取和允许发送分两次落库。** 领取事务把 Job 42 改为 `running`，写入 worker、token、目录、代次和租约；此时 `dispatch_authorized_at`、`started_at` 都为空。协调器加载任务快照，核对 Flow、Attempt 和工作区，加入本次模型设置和临时凭据，构造完整的 `Assignment(method="worker.execute", arguments=…)`。准备可能耗时，期间 Flow 可能已取消；发送前 `authorize_dispatch` 再检查当前 Attempt、交付和分配归属，成功才写 `dispatch_authorized_at`。这个时间表示从此必须考虑“可能已执行”：授权前租约到期且没有待处理停止请求可以重新排队，授权后缺少 Started 需要对账，直接重跑有重复执行风险。[领取写入](../../app/persistence/assignments.py#L257) · [准备参数](../../app/controler/workflow/coordinator.py#L84) · [发送授权](../../app/persistence/stops.py#L74) · [恢复判定](../../app/domain/recovery_policy.py#L70)
6. **把一次分配装进一条消息。** 连接处理器为准备好的 Assignment 登记预期回复，再交给 Session 封装成 ServerMessage 发出。下图只列与派发有关的字段。内层调用编号由 Job 和 token 推导，因此同一次分配跨连接仍可关联；外层编号在新建信封时生成，供传输层确认收件。[创建调用](../../app/controler/workflow/coordinator.py#L158) · [封装发送](../../app/controler/workers/callbacks.py#L875) · [调用编号](../../app/contracts/protocol.py#L1028) · [信封编号](../../app/contracts/protocol.py#L1083)

   ```text
   ServerMessage   message_id=M，connection_epoch=本次连接
   └─ payload[0]   Assignment，method=worker.execute，message_id=E
      └─ arguments
         ├─ job_id=42，assignment_token=T       E = execution_call_id(42, T)
         ├─ workspace，generation               这次可以使用哪个目录及其代次
         ├─ task                                任务正文、分支、要恢复的 session 等
         └─ secret，model，effort                本次的可选执行参数
   ```

7. **worker 记录接单，再启动执行。** `on_execute` 用 42 和 T 核对 E，`runtime.receive` 再查本机目录、代次和已有执行记录。首次接单先在本机记录 `received`，成功发出 `server.execution_started(42, T)` 后记录 `started` 并调用执行器。控制端收到 Started，核对分配仍有效才更新 Job 的 `started_at`。因此，看到 M 的 ACK 只能确认传输收件；看到 Job 42 的 `started_at` 才知道控制端已处理 worker 的启动通知。重复收到已启动的同一次调用，worker 识别已有进度，不再启动第二个编码进程。[worker 接单](../../app/worker/transport/state.py#L345) · [目录与重复调用检查](../../app/worker/runtime.py#L305) · [本机持久化和启动顺序](../../app/worker/execution/lifecycle.py#L92) · [控制端处理 Started](../../app/controler/workers/callbacks.py#L597)

**职责判断。** 数据库决定“Job 42 现在归谁，可以派发吗”；调用 E 决定“这次分配要执行什么，结果回给哪次调用”；信封 M 决定“这条连接收到了哪条消息”。三者分别支撑排队恢复、执行关联和传输确认。两端都检查工作区也各有依据：控制端检查数据库里的授权，worker 检查即将写入的本地目录。能合并的是第 2 步中同一事务对同一批留言的重复领取。[分配归属](../../app/persistence/stops.py#L74) · [执行回复关联](../../app/controler/workers/callbacks.py#L612) · [协议收件语义](../../app/contracts/protocol.py#L851)

### 谁为 Job 42 选择 worker？

假设 Job 42 是上例的 `CODING` 续跑。数据库里，Flow 已绑定到 worker A 的目录 X、代次 3。A 和 B 都在线，都能访问这个仓库，B 甚至有空目录。**结果只可能是 A 的 X 或继续等待。** 每条连接带着自己的 worker ID 到数据库找可领取的工作；这条路径没有跨 worker 的负载排名。首次 `INITIAL` 才能建立新绑定。推理 Job 另走 `_assign_inference`，有自己的候选 worker 比较规则。[两个领取分支](../../app/persistence/assignments.py#L115) · [已有绑定与首次绑定条件](../../app/persistence/assignments.py#L167)

| 在哪一步 | 项目内参与的类 | 输入、判断与输出 |
|---|---|---|
| 建立候选库存 | `ServerCallbacks`、`WorkerStore`、`WorkerRecord`；协议类 `Register`、`Inventory` 共用 `InventoryPage`，条目为 `WorkspaceInventory` | 注册时保存 worker 身份、连接代次和执行能力；逐个登记仓库、目录及其代次。后面 SQL 中的 `owner` 是 worker 的主记录，`slot` 是同一张 workers 表中该机的仓库目录记录。[注册与库存处理](../../app/controler/workers/callbacks.py#L212) · [协议字段](../../app/contracts/protocol.py#L903) |
| 接到入队通知 | `ServerRuntime`、`ControllerListener`、`Gateway`、`Registration`、`Session` | Runtime 把 listener 的派工通知接到 Gateway。数据库通知载荷为空；Gateway 遍历仍有效的 Registration，调用每个 Session 的 wake，使控制端连接循环提前醒来。定时轮询也能触发选取。[通知接线](../../app/controler/runtime.py#L179) · [监听](../../app/persistence/controller_listener.py#L18) · [唤醒](../../app/communication/gateway.py#L90) |
| 发起一次领取 | `Gateway`、`Dispatcher`、`ServerCallbacks` | Gateway 的连接循环调用 Dispatcher 上登记的 poll，即这条连接的 ServerCallbacks.poll。注册已完成且支持 execute 时，它为每次尝试新建 token，传入本连接的 worker ID 和 epoch。领到一个 Job 后可继续领其他目录的工作；返回 None 就结束本轮执行槽领取。[连接循环](../../app/communication/gateway.py#L64) · [注册回调](../../app/controler/workers/callbacks.py#L176) · [领取循环](../../app/controler/workers/callbacks.py#L335) |
| 查询与锁定 | `AssignmentStore`、`Database`、`Flow`、`Job` | AssignmentStore 拥有匹配 SQL。Database 提供事务及行锁。查询直接联结 workers、jobs、flows、attempts、flow_executions 并检查 execution_stops；这里直接读取 Attempt 字段。先锁 worker 记录，再锁候选 Flow、复查条件、锁 Job。详细筛选条件见下文。[事务入口](../../app/persistence/assignments.py#L115) · [加锁顺序](../../app/persistence/database.py#L292) · [候选复查](../../app/persistence/assignments.py#L193) |
| 提交归属 | `AssignmentStore`、`JobStore`、`FlowStore`、`FlowExecution`、`Job`、`Flow`、`FlowEvent`、`FlowState`、`ActivityStore` | JobStore 读取 Job，FlowStore 读取 FlowExecution。AssignmentStore 同时写 Job 和槽位，FlowStore 应用 JOB_CLAIMED；若触发状态写入，由 ActivityStore 记入 Flow 活动。返回的 Job 已含目录、代次及 token。上述存储类共用持久层基类 `Repository`。[落库](../../app/persistence/assignments.py#L228) · [状态规则](../../app/domain/flow_policy.py#L54) · [活动记录](../../app/persistence/flows.py#L195) |
| 首次需要增配目录时 | `ServerCallbacks`、`AssignmentStore`、`RepositoryDemand`、`ProvisionResult`、`WorkerStateCallbacks`、`WorkerRuntime`、`RepositoryWorkspaces`、`Inventory` | 领取循环前先查是否存在可为未绑定 INITIAL 增配目录的仓库需求。worker 收到 worker.provision 后准备目录、上报库存再回执。请求只指定仓库，未占用任何 Job；新目录仍需通过正常领取事务。已有绑定的 Job 42 继续等 X。[容量需求](../../app/persistence/assignments.py#L102) · [请求](../../app/controler/workers/callbacks.py#L355) · [上报顺序](../../app/worker/transport/state.py#L505) |

**Job 42 怎样通过 SQL 筛选？**

1. B 的连接先醒。查询限定 `owner.worker_id=B` 和当前连接 epoch；owner 须允许执行且状态为 online 或 busy，slot 须属于任务仓库、库存来自当前连接、`current_job_id` 为空。即使这些都满足，绑定中的 A/X/3 仍与 B 不符。B 可以领自己的其他 Job。
2. A 的连接醒来。只有 X 仍上报代次 3 且空闲才匹配。Job 自身须为 queued，属于 Flow 的当前 Attempt，准备退避时间已到。普通编码还要求 Flow 可写、处于 queued/running/review、没有归档原因，所选编码后端受 A 支持，交付未关闭或合并，没有未确认的停止请求，也没有同 Flow 的其他资源作业仍在运行、占槽或等待应用结果。若是首次 INITIAL，可选未占用的目录，且要求 worker 未排空、该仓库绑定数低于上限。[共同条件](../../app/persistence/assignments.py#L65) · [槽位条件](../../app/persistence/assignments.py#L170)
3. A 若有多个可领组合，按 Job 创建时间、Job ID、目录标识排序。事务按 worker ID、目录顺序锁定 workers 表中的行；对候选 Flow 使用 SKIP LOCKED，再以同一 Job 和目录重查。取得 Job 行锁后，首次 INITIAL 在此建立绑定；已有绑定的续跑沿用 A/X/3。需要时还把选定的编码后端写入 Attempt。[锁序](../../app/persistence/database.py#L292) · [排序、复查和绑定](../../app/persistence/assignments.py#L193)
4. 事务将 Job 42 改为 running，写 A、token、X、3，更新租约并增加领取次数，同时写入槽位的 `current_job_id=42`。若无法恰好占用一个对应代次的空槽，事务报错回滚。成功返回后，ServerCallbacks 才启动准备任务；此刻尚未发送 worker.execute，执行类 Job 的 `dispatch_authorized_at` 和 `started_at` 仍为空。[提交归属](../../app/persistence/assignments.py#L257) · [领取后准备](../../app/controler/workers/callbacks.py#L339)

**哪里有重复？** 唤醒会话、核对候选资格、提交占槽分别解决等待、匹配和并发归属。值得单独检查的是执行分支对同一 Job 行的读取：`_assign_coding` 已调用 `Database.lock_job`，随后 `_claim_job` 又经 `JobStore.get_job` 读取一次，并再次调用 `Database.lock_job`。这些调用都在同一事务内。Flow 加锁后的候选复查另有作用，它会重新核对连接、目录、Flow 和 Job 的联合条件。进入下一阶段的 `JobCoordinator` 使用已选定的 worker 和目录准备执行参数。[首次锁 Job](../../app/persistence/assignments.py#L205) · [共享领取方法](../../app/persistence/assignments.py#L228) · [准备参数](../../app/controler/workflow/coordinator.py#L84)

### 一条 worker 连接上的 ServerCallbacks.poll 怎样跑一轮？

`Gateway.serve` 驱动每条连接。每轮先执行 `routes.prepare()`，再经 Dispatcher 调用这条连接的 `ServerCallbacks.poll()`。poll 返回事件循环时钟上的绝对时间，Gateway 将它传给 `Session.next_event(until=…)`；收到消息、本地唤醒或到达期限都可以推进循环。[连接循环](../../app/communication/gateway.py#L64) · [事件等待](../../app/communication/session.py#L269)

| 源码顺序 | 条件与动作 |
|---|---|
| 1. 等待本次连接完成库存和恢复信息上报 | `assert self.worker is not None` 表示这条连接已有 worker 记录。`self.registered` 表示控制端已处理完这次握手的最后一页。还有分页时，poll 直接返回 `receive_deadline`，由 Gateway 继续接收消息。[入口](../../app/controler/workers/callbacks.py#L301) |
| 2. 发送当前连接的待发消息 | 连接就绪后，按入队顺序发出准备好的消息，再继续派工。以 skills 为例，连接建立、控制台设置更新和仓库推送都会触发刷新。WorkerSkillSync 在自己的 before_wait 回调中读取配置、获取凭据并将成品消息放入连接的发件队列。[消息入队和发送](../../app/controler/workers/callbacks.py#L314) · [skills 消息](../../app/controler/workers/skills.py) |
| 3. 处理停止和会话归档 | 枚举该 worker 的待停止 Job。处于 `starting` 的本轮跳过；其余交给 `_begin_stop`，已在停止中的直接返回。新停止请求会取消同一 Flow 的后台准备、尝试重新排队，并发出 `worker.stop`。随后最多取一条待归档的 Amp thread 并发出归档调用。[停止处理](../../app/controler/workers/callbacks.py#L280) · [本轮顺序](../../app/controler/workers/callbacks.py#L323) |
| 4. 处理之前领取的执行 Job | 扫描本连接的 `preparing`。准备任务已完成，且同一 Flow 在 `current` 和 `stopping` 中都没有记录，才取出结果并调用 `_on_prepared`。结果为 JobState 时重新排队或结束这次分配；结果为 Assignment 时，复核派发授权与工作区代次，记入 `current` 和 `starting`，登记预期回复，再发 `worker.execute`。[准备结果检查](../../app/controler/workers/callbacks.py#L328) · [实际发送](../../app/controler/workers/callbacks.py#L901) |
| 5. 为本连接领取新的执行 Job | 支持 execute 时，先由 `_poll_provision` 处理过期的目录请求，按仓库需求和退避状态请求增配目录。然后循环生成 token，调用 `assign_job(worker_id, token, epoch)`。领不到便退出领取循环；领到则创建后台 `_prepare_assignment` 任务并存入 `preparing`。准备期间续租，完成回调唤醒 Session。一轮最多领取 32 个，领满会主动唤醒，以便下一轮继续。[领取循环](../../app/controler/workers/callbacks.py#L335) · [容量处理](../../app/controler/workers/callbacks.py#L355) · [准备时续租](../../app/controler/workers/callbacks.py#L926) · [上限](../../app/contracts/protocol.py#L52) |
| 6. 推进独立的推理槽 | 正常走到这里都会调用 `_poll_inference`，包括仅支持推理的连接。先清理已结束的推理或发送取消；槽位空闲且 worker 声明推理能力时，用 `slot="infer"` 领取，登记预期回复并在本轮发送 `worker.infer`。[推理分支](../../app/controler/workers/callbacks.py#L416) |
| 7. 决定下次最晚何时检查 | 若 `current` 为空、`inference_current` 为空且 `stopping` 为空，返回 `now + poll_interval`。仅有后台准备任务时也走此分支，任务完成可提前唤醒。否则，已到接收期限就抛出心跳超时；尚未到期则返回接收期限和下次轮询时间中较早者。[返回条件](../../app/controler/workers/callbacks.py#L347) |

以 Job 42 为例，**领取发生在第 5 步，发送发生在后续某一轮的第 4 步**。第 5 步运行时，本轮对 `preparing` 的扫描已经结束。即使准备立刻完成，也要等连接循环再次检查；若同一 Flow 仍有执行回执或停止操作待处理，还要等它们清掉。这样准备较慢的编码 Job 期间，同一连接仍能处理推理。[慢准备与推理并行的测试](../../tests/test_worker_inference.py#L439)

**连接注册和 hook 由谁负责？** worker 首包 `Register` 携带身份和第一页库存。入口核对身份，Runtime 创建 ServerCallbacks，并以 worker ID 作为 `peer_id` 调用 `Gateway.serve`。从这里开始，连接注册和 hook 的调用顺序都由 `app/communication` 管理。[首包校验](../../app/controler/workers/transport.py#L97) · [接入 Gateway](../../app/controler/runtime.py#L141)

1. **绑定 hook。** Gateway 创建 Dispatcher，依次调用传入对象的 `bind(routes)`。ServerCallbacks 通过 `routes.configure` 提供 `published`、`opened`、`poll` 等实现。Gateway 随后冻结路由；此时 hook 已装好，连接尚待发布。[绑定顺序](../../app/communication/gateway.py#L49) · [业务 hook](../../app/controler/workers/callbacks.py#L176)
2. **发布连接。** `Gateway.register` 为 peer ID 保存本次 Session 和 Dispatcher，替换连接时先等待旧连接关闭，再设 `Registration._published=True`。从此 `Gateway.get(worker_id)` 可以返回本次连接及其路由。它的判断条件是网关开放、登记存在、已发布且 Session 未关闭。[发布](../../app/communication/gateway.py#L95) · [get 的完整条件](../../app/communication/gateway.py#L133)
3. **驱动业务 hook。** 发布成功后，Gateway 调用 `published`，等待 `opened`，再进入 `prepare → poll → next_event` 循环。ServerCallbacks 在 `on_published` 写入 worker 连接记录，在 `on_opened` 处理第一页库存。Gateway 此时已能路由后续库存消息，所以连接可以处于“可路由、待完成库存核对”的状态。[调用顺序](../../app/communication/gateway.py#L57) · [两个 hook 的实现](../../app/controler/workers/callbacks.py#L211)

如果第一页就是最后一页，控制端核对默认工作区及已有 Job 的恢复记录，置 `registered=True`、调用 `worker_ready`，回复 `Registered(ready=True)`。第一次 poll 就能继续调度。如果还有下一页，控制端先回复 `Registered(ready=False)`；此时对象和 worker 记录都已存在，poll 暂缓派发，让连接循环继续收取 `Inventory`。最后一页通过检查后，同一个对象即可派发工作。这样重连时，尚在后续页里的执行记录有机会先被核对。[分页与就绪条件](../../app/controler/workers/callbacks.py#L219) · [worker 构造分页](../../app/worker/transport/state.py#L200)

### ServerCallbacks 维护哪一份状态？

**只有 worker ID 时怎样发送消息？** 调用 `peer = runtime.gateway.get(worker_id)` 取得当前已发布的 Registration。若返回 None，当前没有可路由的连接。发送单个控制端业务调用或回复时用 `await peer.session.send_payload(item)`。例如传入 Assignment 后，Session 使用自己的 epoch 创建 ServerMessage，再通过发送锁写出。已有完整协议消息时可调用 `await peer.session.send(message)`。需要等待业务回复时，用 `request_reply(peer, call, reply_type, message, timeout=…)`，它在同一个 peer 上先登记回复再发送。控制台查询工作区差异就走这条路径。[路由查找](../../app/communication/gateway.py#L133) · [发送](../../app/communication/session.py#L333) · [实际查询](../../app/controler/console/api.py#L180)

**谁持有 Session？** 每条已发布的控制端 worker 连接有 **4 个对象**把同一个 Session 直接保存为字段。

| 持有对象 | 引用从哪里来、怎样使用 |
|---|---|
| `Registration` | `Gateway.register` 创建，保存 Session 和 Dispatcher，供调用方按 worker ID 找到连接。[登记连接](../../app/communication/gateway.py#L116) |
| `ServerCallbacks` | Runtime 构造时传入。用于派工、停止、握手回复和唤醒等操作。[构造](../../app/controler/runtime.py#L149) · [发送封装](../../app/controler/workers/callbacks.py#L875) |
| `ServerFileCallbacks` | Runtime 同时传入。文件回调可以唤醒 Session，也可直接发送回复。[构造](../../app/controler/runtime.py#L163) · [发送](../../app/controler/workers/files.py#L121) |
| `ServerFlowCallbacks` | ServerCallbacks 创建子回调时继续传入。子回调直接用 Session 回复 Flow 搜索、工具调用和未匹配的请求。[传入](../../app/controler/workers/callbacks.py#L152) · [保存和发送](../../app/controler/workers/flow.py#L39) |

**为什么由 ServerCallbacks 创建 Flow 回调？** worker 执行 Job 期间可能反向调用控制端，例如请求 `flow.open_pr`。处理这类请求要知道该 Job 是否仍属于当前分配、是否正在停止。ServerCallbacks 持有本连接的 `current` 和 `stopping`，构造子对象时传入 `validate_active` 和 `is_stopping` 两个可调用对象，供它在请求到达时读取最新状态。每条连接建一次，供该连接上的多个 Job 使用。[注入依赖](../../app/controler/workers/callbacks.py#L152) · [分配凭据核验](../../app/controler/workers/callbacks.py#L268)

这两个函数引用在构造时绑定一次。以同一连接上的 Job 42 为例，`is_stopping(42)` 每次调用都计算 `42 in self.stopping`。父对象最初创建空字典；`_on_prepared` 在派发前写入 `current[42]`，`_begin_stop` 在发送停止请求前写入 `stopping[42]`，此时同一个函数的返回值就从 False 变成 True。正常停止的最终回复成功写出后，`on_accept_stop` 清除停止条目和匹配的当前分配。正常完成的 Job 则由 `on_accept_result` 清除匹配的分配。连接的 epoch 在整个过程中保持不变。[绑定时传入的表达式](../../app/controler/workers/callbacks.py#L157) · [记录分配](../../app/controler/workers/callbacks.py#L915) · [开始停止](../../app/controler/workers/callbacks.py#L283) · [停止清理](../../app/controler/workers/callbacks.py#L746) · [正常完成清理](../../app/controler/workers/callbacks.py#L682)

挂载时，父对象让子对象把 `flow.open_pr` 和 `server.search_flows` 注册到同一个 Dispatcher，并将 `on_unrouted` 设为兜底。消息到达后 Dispatcher 直接调用子对象的方法。以 `flow.open_pr` 为例，子对象核对分配凭据及 Job 所属 Flow，检查停止状态，调用 FlowToolService，随后在原连接上回复；写出回复前还会复查停止状态。这解释了当前的构造位置：父对象能提供实时分配状态，通信层只要求回调绑定到 Dispatcher，对谁创建处理器没有要求。[挂载](../../app/controler/workers/callbacks.py#L168) · [路由选择](../../app/communication/dispatch.py#L236) · [工具处理](../../app/controler/workers/flow.py#L62)

**为什么不能只查 `flow.state`？** 它描述整项工作的阶段。判断一次工具调用还有效，需要回答两个更具体的问题：

- **发起调用的连接仍有权代表这个 Job 吗？** 重连测试里，worker A 用新 epoch 恢复同一个 Job，连 assignment token 都沿用原值。旧连接上尚未完成的 `flow.open_pr` 随后返回 `STALE_ASSIGNMENT`，交付记录保持原值。只查同一条 Flow 记录无法区分两次连接。本机回调先按 Job 和 token 检查当前连接所知的分配，服务层再用 worker、token 和 epoch 核对数据库。[连接内检查](../../app/controler/workers/callbacks.py#L268) · [重连时序与断言](../../tests/test_flow_tools.py#L266)
- **这次执行的停止请求进展到哪里了？** `StopStore.request(flow_id)` 从工作区绑定找到具体 Job，将 Job、worker、目录代次和 token 写入 `execution_stops`。搜索测试先成功读取，再仅登记停止请求；同一调用随后被拒绝。服务层在读快照里同时检查 Flow 是否允许编码、分配是否有效和是否已有待处理停止请求。连接上的 `stopping[job_id]` 则在开始处理该停止请求时记录，用于阻止仍在途的工具回复写出。[停止记录](../../app/persistence/stops.py#L48) · [服务层判断](../../app/controler/workflow/tools.py#L57) · [前后两次搜索](../../tests/test_flow_search.py#L90) · [发送前复查](../../app/controler/workers/flow.py#L69)

其中 3 个业务回调都能调用底层 `Session.send`，实际写入共用该 Session 的发送锁。只统计 Runtime 的直接构造参数会漏掉 Flow 子回调。另有 `ConversationBroker` 和 `FileService` 在有请求时临时用 Session 作为计数键，请求结束后移除；这种引用的数量随请求变化。[发送锁](../../app/communication/session.py#L335) · [会话查询计数](../../app/controler/workers/conversation.py#L65) · [文件查询计数](../../app/controler/workers/files.py#L54)

每条 worker 连接有一个 ServerCallbacks 实例。它保存这条连接上业务协议走到了哪一步，并据此调用存储层和工作流服务。判断状态归谁，可以看它需要存活多久，以及谁有权更新它。

| 需要回答的问题 | 状态归属与更新方式 |
|---|---|
| 现在该向哪条连接发消息？ | Gateway 按 worker ID 选当前已发布的 Session，Session 负责收发。ServerCallbacks 使用传入的 Session。[连接路由](../../app/communication/gateway.py#L133) |
| 这条连接下一步可以接受什么消息？ | ServerCallbacks 自己维护握手进度 `registered`、后台准备任务 `preparing`、已派发待启动通知的 `starting`、当前执行 `current` 和停止中的 `stopping` 等。重连会创建新实例，再按 worker 上报的执行记录与数据库核对。[实例字段](../../app/controler/workers/callbacks.py#L132) · [重连核对](../../app/controler/workers/callbacks.py#L1008) |
| 控制端记录的 worker 和 Job 状态是什么？ | ServerCallbacks 在发布、库存更新和断开时调用 WorkerStore，后者持久化连接代次、库存、能力与断开状态。实例上的 `self.worker` 保存连接时返回的记录，类内随后只断言它存在。Job 的归属、启动和结果由 AssignmentStore 按分配凭据写入数据库。[worker 登记](../../app/controler/workers/callbacks.py#L211) · [库存与断开](../../app/persistence/workers.py#L94) · [启动与结果](../../app/controler/workers/callbacks.py#L597) |

例如收到 `Started`，ServerCallbacks 先查本连接的 `starting/current/stopping` 和 token，确认当前确实在等这个通知；再调用 `AssignmentStore.start_assignment` 核对数据库中的 Job、worker、连接代次和工作区绑定。成功后通知 JobCoordinator，并从 `starting` 移除 Job。前者检查消息顺序，后者确保这次分配仍然有效。[回调](../../app/controler/workers/callbacks.py#L597) · [事务检查](../../app/persistence/assignments.py#L290)

因此通信与业务的分工可以定位到具体调用点。ServerCallbacks 内部的职责较宽：除维护连接状态外，它还安排领取与准备、推进推理槽、协调停止与恢复，并在收到结果后触发 ResultApplication。运行时也保留一组业务回调对象，用于通知 skill 设置变更；查询模型目录要同时检查回调的业务就绪状态和 Gateway 的当前 Session，以排除已被替换的连接。这是调用方需要同时了解两层状态的一处边界。[轮询](../../app/controler/workers/callbacks.py#L301) · [结果处理](../../app/controler/workers/callbacks.py#L611) · [运行时通知](../../app/controler/runtime.py#L136) · [目录查询](../../app/controler/workers/catalog.py#L33)

### 放大创建这一步：哪一层拿锁，哪一层开工？

控制台和 CLI 直接调用 `FlowService.create_flow`，Issue 事件通过 `ControlService` 委托给同一方法。**Flow、首个 Attempt 和 INITIAL 一起提交**。下面按一次新 Issue 创建成功时的调用顺序展开。

| 顺序 | 调用方 | 在本次事务里做什么 |
|---|---|---|
| 1 | [FlowService.create_flow](../../app/controler/workflow/creation.py#L21) | FlowService 打开事务，按 `(repo, issue_number)` 加锁并查重。已有活跃 Flow 时返回 `None`。 |
| 2 | FlowService → [AttemptService.create_attempt](../../app/controler/workflow/attempts.py#L62) | FlowService 保存 Flow 的基线分支（未指定时为 `main`）和随任务提交的图片，再把新 Flow 交给同一事务中的 AttemptService。 |
| 3 | AttemptService → [AttemptStore.create](../../app/persistence/attempts.py#L30) → [FlowStore.select_attempt](../../app/persistence/flows.py#L93) | AttemptStore 插入本轮记录，并负责轮次查询、交付信息、编码会话和修订信息。FlowStore 写入 `Flow.current_attempt_id`、创建事实和 Issue 的展示归属。 |
| 4 | AttemptService → [JobStore.enqueue_job](../../app/persistence/jobs.py#L112) | AttemptService 从 Flow 读取基线，把工作区初始化任务随 INITIAL 一起入队。派发时控制端核对 worker 和工作区绑定。初始化完成且分支就绪后，控制端读取 Issue 的最新正文或已保存的直接输入，AttemptService 在同一事务内领取指令、组装 CodingTask 并创建 CODING，首次编码的 source_job_id 指向 INITIAL。JobStore 核对当前 Attempt 并写入作业。Job 入队、重新入队或创建停止请求时，PostgreSQL 在事务提交后通知监听同一 schema 的控制端，由控制端唤醒 worker 会话。 |

在服务入口，Issue 锁覆盖查重、创建 Flow、选定 Attempt 和首次入队。直接调用 [FlowStore.create_flow](../../app/persistence/flows.py#L64) 的测试夹具自行取得同一把锁，只创建 Flow 和首个 Attempt。[恢复演练](../../scripts/smoke/recovery.py#L149)需要可领取的作业，也通过 FlowService 创建。服务入口遇到重复 Issue 返回 `None`，仓储直接插入重复活跃 Flow 会触发唯一约束。[重复创建测试](../../tests/test_store.py#L197) · [创建与重新开工并发测试](../../tests/test_workflow_transactions.py#L242)

部署在没有活跃 Flow 时进行，控制端和 worker 一起升级。历史回执保留原有格式。

首次入队失败，Flow、Attempt 和创建事实一起回滚。归档后重新开工也由 AttemptService 选定新 Attempt 并入队。等待输入时收到补充指令，则为已有 Attempt 排入 CODING，复用已初始化的工作区。[回滚测试](../../tests/test_workflow_transactions.py#L85) · [重新开工](../../app/controler/workflow/service.py#L177) · [补充输入](../../app/controler/workflow/service.py#L328)

### AttemptStore 的方法按职责划分

| 职责 | 方法 | 使用时机 |
|---|---|---|
| 创建与定位轮次 | `create`、`get_attempt`、`get_current_attempt`、`list_attempts` | 已知 Attempt ID 时直接读取。持有 Flow 快照时按快照选中的 ID 读取，即使后来重新开工，也能定位原轮次。 |
| 编码会话 | `session_worker`、`update_attempt` | 查找会话所在的 worker，或更新会话与修订进度。写入范围限于会话字段和更新时间。 |
| 准备与更新交付 | `bind_delivery`、`update_delivery` | 重新开工可以先绑定工作分支，编码准备再补基线分支。后续 PR 状态和提交 SHA 通过 `update_delivery` 保存。 |
| 定位交付 | `get_delivery`、`get_delivery_by_pr` | 按 Flow ID 读取数据库当前选中的交付，或按仓库和 PR 号定位原轮次。已加载的轮次直接使用 `attempt.delivery`。 |

工具调用由 [ToolCallStore](../../app/persistence/tool_calls.py) 按调用 ID 登记（`reserve`）、保存回执（`complete`）和读取（`get`）。交付状态与工具回执在同一事务中提交。


## 哪些职责可以收拢

按预计维护收益排序。“验证”列列出实施该项修改时应对照的行为。依据是当前实现和调用方，未对提案做原型或性能测量。[Workflow 的简化标准](https://github.com/b1indsight/skills/blob/3995b729c6761152997c20f6655fd5347bdb9a27/plan-first-workflow/references/review-gate.md#deslopify-the-outgoing-change)

| 范围与调用路径 | 当前维护成本 | 建议及兼容条件 | 怎样验证 |
|---|---|---|---|
| **文件 RPC · 跨端内部设计**。[控制端会话](../../app/controler/runtime.py#L165)绑定[文件登记](../../app/controler/workers/files.py#L83)，[工作端会话](../../app/worker/runtime.py#L571)绑定[文件读取](../../app/worker/transport/files.py#L25)。 | 两端各维护一个任务集合。第四个任务占满容量，后续请求返回 `query_busy`。任务完成会唤醒会话，由串行驱动发送结果；断线还要取消并等待全部任务。改动其中一个时，需要在另一端逐项核对。 | 将任务集合、唤醒、取出已完成结果和关闭操作交给通信层的同一个对象，每个会话独立持有实例。登记鉴权、读取文件、消息封装和错误码仍由各端负责。继续在驱动中发回复，保留容量限制和会话关闭时的清理顺序。 | 对两端分别挂起四项操作，验证第五项被拒、完成后容量恢复。关闭连接时验证旧结果不能发到新连接，慢文件操作期间作业仍能推进。[慢 I/O 与断连](../../tests/test_file_links.py#L151) · [代理背压](../../tests/test_file_proxy.py#L119) |
| **原生编码器 · 分步收拢进程 I/O**。[Codex 执行](../../app/worker/codex/__init__.py#L223)自行读管道；[Amp](../../app/worker/amp/__init__.py#L257) 和 [Agy](../../app/worker/agy/__init__.py#L207) 使用[共用执行器](../../app/worker/execution/cli_process.py#L44)。 | 双管道并发读取、空闲计时、输出超限后的排空，以及取消期间等待清理，在两条路径上分别维护。Codex 立即发 KILL；共用执行器先给进程 TERM 宽限期。直接替换会改变取消时序。 | 先共用有界读取和排空操作，再分别验证两种终止顺序。Codex 继续从已捕获的 stdout 恢复线程 ID，从最后消息文件读取答案；Amp 可流式消费 stdout。进程组和临时凭据的生命周期应覆盖清理完成的时刻。 | 分别让 stdout、stderr 超限，核对已有会话 ID 和失败类型；取消后检查子进程已结束，再检查凭据目录被删除。对 Amp 再测流式输出与超时。[Codex 回归](../../tests/test_codex_driver.py#L231) · [Amp 管道测试](../../tests/test_amp_driver.py#L381) |
| **GitHub 资源 · 模型内部约束**。[首轮准备](../../app/controler/workflow/attempts.py#L99)读取仓库，[修订准备](../../app/controler/workflow/revisions.py#L83)读取评审线程。 | [Repository](../../app/github/repositories.py#L67)、[Issue](../../app/github/issues.py#L168)、[PullRequest](../../app/github/pull_requests.py#L114)、[ProjectItem](../../app/github/projects.py#L213) 和 [ReviewThread](../../app/github/review_threads.py#L94) 各自检查 Pydantic 的已赋值字段集合，防止把未加载的远端事实当成默认值。 | 在已有的[未观测字段定义](../../app/github/_fields.py)旁集中属性访问判断。保持各资源的错误提示、绑定对象与校验规则，尤其要区分显式读到的 `null` 和未返回的字段。 | 同一字段分别用缺省、显式空值和实际值构造，核对读取结果与异常，再比对持久化 JSON 的字段顺序。[部分 PR 与序列化回归](../../tests/test_github_client.py#L368) |
| **新建 Flow · 局部界面状态**。[创建对话框](../../app/controler/web/CreateFlow.tsx#L54)通过 [getFlowTargets](../../app/controler/web/api.ts#L248)读取目标仓库。 | 每次成功读取后，组件分别更新 `next`、`more`、`loaded`。[服务端](../../app/controler/console/api.py#L111)从同一个后续游标生成 `next_cursor` 和 `has_more`。数量为零的中间页也可能有下一页。 | 用一个可区分“尚未加载／已加载到末页／有后续游标”的分页值驱动按钮与提示。保留在途请求和错误状态，使重新加载失败时仍能显示旧清单、保留选择并用原方式重试。HTTP 响应字段可保持兼容。 | 走过空首页、空中间页和空末页，检查发出的游标、重试按钮和已选仓库。现有[浏览器用例](../../app/controler/web/e2e/console.spec.ts#L6731)已构造这些路径。 |
| **控制台 HTTP 错误 · 局部实现**。[通用 JSON 请求](../../app/controler/web/api.ts#L29)与[文件预览读取](../../app/controler/web/files.ts#L86)都向调用方抛出 `ApiError`。 | 两处分别解析失败响应的 `detail`，代理返回空响应或非 JSON 时用 HTTP 状态回退。错误格式变动要同步两处。 | 共用失败响应到 `ApiError` 的转换。成功分支各自保留 JSON 解码或文件字节流读取；文件分支先处理 ETag 命中的 304，再进入通用失败处理。 | 两条路径分别返回带 `detail` 的错误和无正文的 503，核对提示与状态码；文件路径另测 304、取消与 512 KiB 上限。[文件读取测试](../../app/controler/web/files.test.tsx#L41) · [API 测试](../../app/controler/web/api.test.tsx) |

## 全库检查范围

以基线的受版本控制文件为清单，扫描 Python 定义、前端模块、脚本入口及部署配置，再沿候选项检查调用方和测试。`app/` 包含 176 个 Python 文件、45 个 TS/TSX 文件、2 个 CSS 和 2 个 HTML 文件，上述计数包括包入口、前端测试与构建配置。另查阅了 9 个脚本、22 个部署文件和 4 个 CI 工作流。测试与夹具用于核对行为，锁文件、字体、忽略目录中的生成物不计作实现。

| 实现范围 | 职责与边界 | 本轮判断 |
|---|---|---|
| [CLI、发布信息与冒烟入口](../../app/cli.py)、[插件](../../app/plugins)、[遥测](../../app/telemetry) | 启动服务和管理命令、注册扩展、输出日志与指标。 | 启动接线与业务操作有不同调用方。 |
| [控制端](../../app/controler)的 API、runtime、console、events、workflow、workers、review、reconciliation | 接收用户与 GitHub 事件，协调作业、外部效果及后台核对，把确认结果写回数据库。 | 文件登记任务可与工作端共用。作业回执和 GitHub 操作回执分别参与恢复。[结果应用](../../app/controler/workflow/results.py) |
| [协议](../../app/contracts)、[领域策略](../../app/domain)、[通信](../../app/communication)、[推理](../../app/inference) | 协议校验入站数据，领域策略判断状态转换，会话负责消息与请求关联，推理适配器执行推理请求。 | 文件任务生命周期适合放在通信层，文件语义留给端点。 |
| [数据库及具体仓储](../../app/persistence) | 保存 Flow、开工轮次、作业、租约、交付与控制台投影。 | 拒收分配和准备失败都需核对当前轮次，但拒收还要证明已授权派发，准备失败涉及重试预算；两者已有共用的锁定步骤。[分配事务](../../app/persistence/assignments.py#L575) |
| [GitHub 资源与 API](../../app/github) | 绑定安装与仓库身份，区分部分读取和完整读取，处理外部请求。 | 五类资源的未观测字段判断可收拢。 |
| [工作端](../../app/worker)的 runtime、state、transport、execution 和 Codex、Amp、Agy、Bub 后端 | 维护本机工作区、会话和作业记录，启动编码器，回传结果。 | 文件任务与进程 I/O 见上表。各后端的会话标识和历史格式决定了各自的解析路径。 |
| [Web 控制台](../../app/controler/web) | 将服务端投影、会话历史和文件预览呈现给用户，管理请求、滚动与焦点。 | 优先收拢目标分页状态和失败响应解码。文件字节上限与 JSON 响应的解码契约各自保留。 |
| [构建、迁移、更新和冒烟脚本](../../scripts)、[部署配置](../../deploy)、[CI](../../.github/workflows)、[镜像](../../Dockerfile)及[本地 Compose](../../compose.yaml) | 构建制品、升级与恢复数据库，部署服务并验证目标环境。 | 本轮未找到调用方和运行约束均相同、值得跨部署环境合并的实现。 |
