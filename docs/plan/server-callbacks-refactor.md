# ServerCallbacks 重构讨论：先明确对外交互

本文记录当前实现，供讨论职责。观察单位是**控制端的一条 worker 连接**。worker ID 可以跨重连沿用，每次连接都有自己的 Session、epoch 和 ServerCallbacks 实例。

## 谁会调用它？

| 调用方 | 入口 | 这次交互做什么 |
|---|---|---|
| ServerRuntime | 构造、aclose() | 为连接注入身份、Session、数据库和业务服务，把回调交给 Gateway。连接结束时移出集合并回收后台准备和凭据续签任务。[Runtime](../../app/controler/runtime.py#L136) · [任务清理](../../app/controler/workers/callbacks.py#L346) |
| WorkerSkillSync | enqueue_message() | 在连接就绪后准备 skills 配置，把成品消息交给 ServerCallbacks 排队发送。[消息入队](../../app/controler/workers/skills.py#L36) |
| Gateway / Dispatcher | bind()，以及绑定的 published、opened、poll、closed、failed 等 hook | Gateway 管连接发布、替换和事件循环。ServerCallbacks 在这些时点登记 worker、处理首包、推进派工，并用通信层提供的断开原因登记离线。poll 返回下次检查的期限。Dispatcher 还在处理消息时调用 message_scope、before_item，并把校验失败和未匹配回复交给对应回调。[挂载入口](../../app/controler/workers/callbacks.py#L153) · [驱动顺序](../../app/communication/gateway.py#L49) |
| worker，经 Dispatcher | 控制消息、具名调用、对先前请求的回复 | 工作区上报、心跳、Started、结果和停止回执分别走不同入口。回复通过先前登记的调用编号关联到 handler。[控制消息](../../app/controler/workers/callbacks.py#L404) · [Started 与执行结果](../../app/controler/workers/callbacks.py#L442) |
| ServerFlowCallbacks | 注入的 validate_active(job_id, token)、is_stopping(job_id) | Flow 工具在请求到达时读取父对象当前分配和停止状态。Flow 子回调自己处理 flow.open_pr、server.search_flows 及未注册 Flow 工具的回复。[父对象注入](../../app/controler/workers/callbacks.py#L152) · [子对象调用](../../app/controler/workers/flow.py#L50) |
| 模型目录查询 | 直接读取 worker_id、register、registered、session | 调用方同时向 Gateway 查当前连接，确认它和已就绪的回调属于同一个 Session，再查询模型目录。这是对对象字段的外部依赖。[read_catalog](../../app/controler/workers/catalog.py#L33) |

## 每条连接由谁维护哪些状态？

| 持有者 | 状态和职责 | 与 ServerCallbacks 的交接 |
|---|---|---|
| WorkerRegistration | 登记连接、库存分页、末页核对、就绪状态和离线登记。 | 按页交出旧执行记录；末页将缺少日志的 Job ID 交给回调核对。[注册与库存](../../app/controler/workers/registration.py) |
| ServerCallbacks | 旧 Job 的恢复决定，按 Flow 排队的就绪执行、启动与停止回执；每条连接的 [CriticalReplies](../../app/controler/workers/replies.py) 保存并重放关键回复。 | 驱动 poll 顺序，发送已授权的执行调用，接收启动、心跳、结果和停止确认。归档事务为原 worker 写入会话归档 Job，按 Flow 队首派发。[连接驱动](../../app/controler/workers/callbacks.py#L307) |
| Session | 接收期限和连接等待。 | ServerCallbacks 根据在途工作启停计时，并在接受有效消息后报告活动。 |
| AssignmentSource | 已领取且正在准备的执行 Job、续租、准备结果和派发授权。 | 在 before_wait 中把准备好的 Job 和 ExecuteRequest 交给对应 Flow 的队列，发送时复核授权。[领取与授权](../../app/controler/workers/assignment_source.py#L31) |
| WorkspaceProvisioning | 查询目录需求，维护各仓库的在途请求、超时和重试时间，处理增配回复。 | poll 在每轮普通执行派发后检查增配。worker 上报实际库存时仍由注册和库存入口处理。[工作区增配](../../app/controler/workers/provisioning.py) |
| WorkerInferenceSlot | 独立推理槽的当前 Job、取消状态、请求和结果。 | 推理槽在 before_wait 检查结果和取消。轮到派发时只领取 Flow 可运行的请求，登记队首后立即发送。[推理槽](../../app/controler/workers/inference.py) |
| PushCredentialRenewals | 正在签发的凭据请求、签发结果，以及写出凭据时的归属复核。 | 自行绑定请求和 before_wait；读取本连接当前分配与停止状态。断开时取消并等待签发任务。[凭据续签](../../app/controler/workers/credentials.py) |

Flow 工具请求由 ServerFlowCallbacks 处理，文件请求由 ServerFileCallbacks 处理，skills 配置由 WorkerSkillSync 准备后排入连接队列。上述处理器都使用当前连接的身份；需要跨重连保留的分配、结果和停止记录由存储层维护。[连接组装](../../app/controler/runtime.py#L149)

## current 和 _outbox 怎样统一管理？

每条连接的 DispatchQueue 用 flow_id 定位 deque。同一个执行条目还可以按 (job_id, token) 查找，供入站消息核对。带 Flow 的推理也排入对应队列，无 Flow 的推理使用 None 键。连接级 SyncSkills 排在 None 队列开头，poll 发完配置继续扫描。每轮最多新发一个普通执行或推理，发出后唤醒连接继续扫描。[队列结构](../../app/controler/workers/dispatch_queue.py) · [派发](../../app/controler/workers/callbacks.py#L317)

| 事件 | 队列动作 |
|---|---|
| 准备完成 | 来源按同 Flow 的领取顺序交付成品；一个 Flow 的准备耗时不会挡住其他 Flow。 |
| 队首尚未发送 | 复核派发授权；在写入连接前清除待发请求，标记等待 Started 并登记结果回调。 |
| 等待 Started、执行中或等待最终回执 | 保留该条目，下一轮跳过此 Flow。心跳只更新对应 Job 的租约。 |
| 结果或停止确认成功 | 移除对应领取的条目，使同 Flow 下一项成为队首。停止回执与请求保存在同一条目；没有本地执行记录时也可以恢复停止流程。 |
| 重连 | 从数据库和 worker 日志重建已发送条目，继续等待执行或确认。 |

## 用一次编码 Job 串起这些接口

1. **连接就绪。** Runtime 创建实例；Gateway 发布连接并调用 opened。WorkerRegistration 登记库存，ServerCallbacks 核对旧执行，最后一页核对完成后回复 Registered(ready=True)。[握手](../../app/controler/workers/registration.py)
2. **领取并发出。** 每条连接有一个 AssignmentSource，负责领取执行 Job、在 JobCoordinator 准备期间续租，以及处理重排和结束。准备完成后入队。poll 只在队首实际发送时核验授权，登记等待启动状态和结果回调。后续心跳只更新该心跳的 Job ID 和领取 token 所对应的记录。[领取与授权](../../app/controler/workers/assignment_source.py#L31) · [派发](../../app/controler/workers/callbacks.py#L320)
3. **接收执行进度。** worker 发 server.execution_started，回调核对 Job 和 token，调用 AssignmentStore 写启动记录，清除等待启动标记。心跳走续租路径。执行中的 Flow 工具请求由 Dispatcher 直接交给 Flow 子回调；文件登记由 Runtime 同时挂载的 ServerFileCallbacks 处理。[启动](../../app/controler/workers/callbacks.py#L442) · [心跳](../../app/controler/workers/callbacks.py#L404) · [同连接的文件回调](../../app/controler/runtime.py#L163)
4. **保存结果并确认。** worker.execute 的终态回复进入 on_result，先持久化，再调用 ResultApplication.apply。worker 随后的 server.accept_result 进入 on_accept_result；接受完成后移除匹配的执行条目并唤醒调度。业务回执和 Session 的传输 ACK 各自有独立的处理点。[终态处理](../../app/controler/workers/callbacks.py#L456) · [结果确认](../../app/controler/workers/callbacks.py#L484)

另外几条路径与普通执行共享同一连接：停止通过 worker.stop、StopResult、server.accept_stop 完成；重连按数据库和 worker journal 决定恢复、重放或拒绝；WorkerInferenceSlot 收发 worker.infer 和取消消息。poll 还负责发送连接队列里的消息、调用 WorkspaceProvisioning 检查容量需求。Flow 可在 worker 离线时归档；归档事务将目标 worker、Flow、Attempt 和会话 ID 存成 session_archive Job；迟到的会话 ID 也走同一入队入口。Job 到达该 Flow 的队首后发出 worker.flow_archived，收到回执后写入 done 或 failed。worker 自行识别会话类型，只有 Amp 会话才由 [Amp 后端](../../app/worker/amp/archive.py) 在后台隐藏 thread，Flow 归档无需等待 CLI 结果。skills 消息的生成归 [WorkerSkillSync](../../app/controler/workers/skills.py) 管理。这些都是讨论职责范围时需要算入的实际交互。[停止](../../app/controler/workers/callbacks.py#L291) · [重连](../../app/controler/workers/callbacks.py#L771) · [推理](../../app/controler/workers/inference.py) · [连接维护](../../app/controler/workers/callbacks.py#L307)

## 派发顺序、心跳和错误入口

普通执行按 Flow 保持 FIFO。各 Flow 的队首独立推进；同一 Flow 的旧执行还在等确认时，该 Flow 的后继继续等待并续租。停止请求保持优先，归档 Job 使用同一轮的派发额度，推理槽继续独立核验心跳和取消回执。

以普通编码 Job 42 为例，数据库中的同一行 Job 贯穿以下阶段。派发时构造的 ExecuteRequest 只携带这次调用的参数。

| 阶段 | 派发进度 | 谁更新 Job 42 的租约 |
|---|---|---|
| 领取 | 领取事务写入 worker、工作区和 token，Job 进入 running。 | 控制端建立初始租约，默认 60 秒。[领取事务](../../app/persistence/assignments.py#L257) |
| 后台准备 | 协调器加载任务、取得凭据，再由 ExecuteRequest.from_job 组装调用。 | AssignmentSource.prepare 在等待准备结果期间定期续租。[准备循环](../../app/controler/workers/assignment_source.py#L108) |
| 已准备，等待发送 | 同一 Flow 的前序 Job 或 的旧回执可能挡住发送。 | AssignmentSource.supply 在准备回调中为被挡住的就绪 Job 续租。因此这时看到 heartbeat_at 更新，只能证明控制端仍持有这份工作。[队列检查](../../app/controler/workers/assignment_source.py#L69) |
| 已授权，等待 Started | 控制端写 dispatch_authorized_at，将队首标记为已发送、等待启动，登记结果回调并发送请求。 | 授权只写授权时间。Job 离开准备队列后，控制端停止代续租，沿用已有到期时间。收到 Started 后才写 started_at 并重新计算租约。[授权](../../app/persistence/stops.py#L74) · [发送](../../app/controler/workers/callbacks.py#L323) · [启动确认](../../app/persistence/assignments.py#L321) |
| 正常执行 | worker 默认每 15 秒上报在执行的 Job。 | 控制端凭心跳中的 Job ID 和 token，结合 worker、连接代次及工作区核对归属，再更新对应 Job 的 heartbeat_at 和 lease_expires_at。推理心跳更新推理 Job 的 heartbeat_at，其绝对执行期限固定。[心跳产生](../../app/worker/transport/state.py#L327) · [租约更新](../../app/persistence/assignments.py#L346) |

扫描发现租约到期时，若确认普通编码 Job 尚未获准发送、也没有待确认的停止请求或已收到的结果，可以重新入队。已获准发送的 Job 可能已经修改工作区，即使缺少 Started 也保留归属。断连后的恢复期限届满、执行情况仍不确定时，恢复策略可将 Flow 标记为阻塞。[恢复判定](../../app/domain/recovery_policy.py#L61)

每条 Session 维护自己的接收期限（默认 45 秒）。握手期间或有在途执行、推理、停止操作时启用，已就绪且空闲时关闭。ServerCallbacks 在进入消息处理时核对分配并判断该包能否续期。Dispatcher 在整包处理和业务校验都成功后通知 Session 刷新期限。编码和推理同时运行时，任一方的有效心跳都能刷新连接期限，但只更新该心跳所指 Job 的持久记录。已完成分配的迟到心跳、纯 ACK 和单独的凭据续签均不刷新期限。Session 等待下一事件时同时检查业务轮询时间和接收期限。连接仍在线时，已授权执行的普通 Job 即使租约到期，也可能继续占用工作区。同一 Flow 会等待它收尾，避免重复执行。

连接读取或写入失败、连接自身的等待超时、缓冲区溢出进入 Gateway 的连接异常分支。通信层的 ServerProtocol 记录原因，溢出时回复协议错误；Gateway 按连接策略关闭。on_error 专门接收 worker 发回的 ValidationErrorResult，靠 reply_to 找原调用。普通执行失败走 ExecuteResult；本地异常没有对端调用身份，例如结果落库等待重试时抛出 ResultPending，由 ServerProtocol 对注册的可重试异常选择关闭码 1013。未分类的异常继续抛出。[连接收尾](../../app/communication/gateway.py#L76) · [错误消息路由](../../app/communication/dispatch.py#L243) · [本地异常](../../app/communication/server_protocol.py)

## 第一步展开：worker 在注册时上报什么？

每次连接打开，worker 的 `WorkerStateCallbacks.on_opened()` 从本机组装两份列表，随后构造第一条 `Register`。控制端的 `WorkerRegistration.handle_page()` 消费这两份列表。[发送入口](../../app/worker/transport/state.py#L181) · [接收入口](../../app/controler/workers/registration.py)

| 列表 | 来源 | 一条记录表示什么 |
|---|---|---|
| `inventory` | 支持执行的 worker 调用 `RepositoryWorkspaces.inventory()`，从 worker 根目录下的 `worker.sqlite3` 的 `kv` 表加载已登记的工作区清单。仅支持推理的 worker 则构造一个固定默认槽位。 | 每项含槽位 ID、仓库、代次、绑定的 Flow ID。默认推理槽位的仓库为空；仓库槽位若尚无已登记的目录身份且没有绑定，则此次略过。[清单读取](../../app/worker/execution/workspaces.py#L96) · [库存生成](../../app/worker/execution/workspaces.py#L188) |
| `recoveries` | worker 启动时从本机 SQLite 的 `executions` 表重建按 Flow 管理的执行对象；同一进程重连沿用现有对象。握手先核对确认状态，再从仍有记录且尚未确认的执行中提取 `RecoveryDescriptor`。 | 每项带 Job ID、分配 token 和本机记录的执行阶段，还可带结果摘要、停止请求 ID 等。对于 started 状态，另结合本机执行器是否仍活跃。已完成但结果尚未确认的 Job 也可能上报。[启动时恢复](../../app/worker/runtime.py#L241) · [执行记录与摘要](../../app/worker/state/execution.py#L55) · [执行器状态](../../app/worker/execution/lifecycle.py#L179) |

**为什么分页？** 协议规定每页的 `inventory` 和 `recoveries` 各自最多 32 项。工作区数和待核对执行数独立增长，分页让单条注册消息的条目数有界。worker 先按 32 项拆库存，在最后一个库存页附上第一批恢复记录，再为剩余恢复记录单独分页。控制端也在每页内先处理库存，再处理恢复记录，所以作出恢复决定前已有全部上报的工作区身份。[每个列表的上限](../../app/contracts/protocol.py#L903) · [分页顺序](../../app/worker/transport/state.py#L200)

例如，含默认槽位在内共有 33 个工作区、2 条恢复记录。首包 `Register` 带 32 个工作区、0 条恢复记录，末页标记为假。控制端回 `Registered(ready=False)`，worker 随即发一条 `Inventory`，带剩余 1 个工作区和 2 条恢复记录，标记 `inventory_complete=True`。控制端处理完这一页，才用全程累计的 Job ID 检查是否有已占槽却未上报执行日志的 Job，并在核对完成后回复 `Registered(ready=True)`。如果两份列表各自都能放进第一页，这次握手只需一来一回。[下一页触发条件](../../app/worker/transport/state.py#L274) · [末页核对](../../app/controler/workers/registration.py)

### 库存页处理的三个边界问题

**1. 握手后的库存有什么用？** 首包由 `on_opened` 交给 `_handle_inventory_page`，后续所有 `Inventory` 经 `on_message` 进入同一方法。已就绪的 worker 收到 `worker.provision` 后，会先上报最新库存（可能只成功增配了一部分），再返回 `ProvisionResult`。控制端靠 `report_workspace` 将新目录登记到当前连接代次，领取事务才有对应的槽位可选。增配回复本身不登记槽位。[运行中上报](../../app/worker/transport/state.py#L505) · [接收入口](../../app/controler/workers/callbacks.py#L404) · [库存写入](../../app/persistence/workers.py#L94)

方法在入口按连接是否就绪分流。运行中的更新先拒绝夹带恢复记录的消息，再逐项登记库存并返回。注册页按槽位 ID 跨页查重，遇到重复条目即拒绝握手；通过检查的条目与运行中库存共用同一项归属校验。随后由 `_reconcile_reported_executions` 核对本页执行记录，末页再由 `WorkerRegistration._finish` 核对缺失记录并标记连接就绪。[阶段分支](../../app/controler/workers/registration.py)

**2. 库存处理何时唤醒调度？** 登记库存和标记握手就绪都不会无条件广播。如果本页的执行恢复导致作业重新入队，恢复路径仍可调用 `notify_jobs()`。Gateway 在打开连接后进入轮询，增配回复的处理会唤醒本连接，定时轮询也会重新检查可领取的工作。其他会话发现变化的时间取决于它们下次被唤醒或轮询的时间。[连接循环](../../app/communication/gateway.py#L64) · [调度与增配](../../app/controler/workers/callbacks.py#L329)

**3. receipt_request 查的是什么？** 它按 worker ID 和停止请求 ID 从 `execution_stops` 读取原始 `StopIntent`，返回一条记录或 None；查询本身不写状态。`_reconcile_reported_executions` 先按 Job ID 查这个 worker 未确认的停止请求，未命中且恢复记录带有 `stop_request_id` 时才做第二次查询。第二次查询没有状态过滤，所以能取回已确认的请求。例如控制端已确认停止，但断线时 worker 还留有未获最终确认的停止回执；重连可以沿用原请求和凭据，经 `_begin_stop` 对账。两次都没找到则走普通的 `_recover`。[两个查询的 SQL](../../app/persistence/stops.py#L103-L117) · [调用分支](../../app/controler/workers/callbacks.py#L228-L235) · [回执丢失的重连场景](../../tests/test_stop_protocol.py#L591)

## 讨论的起点

当前实例同时掌握两件事：**这条连接下一条业务消息是否有效**，以及**何时调用存储和工作流服务推进 Job**。例如收到 Started 时，前者要看本条目的等待启动标记和 token，后者要核对数据库中的分配后写 started_at。梳理重构边界时可以逐条问：谁需要读这份状态，谁有权写它，断线后由谁恢复？这比先按方法名拆类更容易发现真正重复的判断。[连接内检查与持久化调用](../../app/controler/workers/callbacks.py#L442)
