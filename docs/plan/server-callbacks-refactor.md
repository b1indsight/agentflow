# ServerCallbacks 重构讨论：先明确对外交互

本文记录当前实现，供讨论职责。观察单位是**控制端的一条 worker 连接**。worker ID 可以跨重连沿用，每次连接都有自己的 Session、epoch 和 ServerCallbacks 实例。

## 谁会调用它？

| 调用方 | 入口 | 这次交互做什么 |
|---|---|---|
| ServerRuntime | 构造、aclose() | 为连接注入身份、Session、数据库和业务服务，把回调交给 Gateway。连接结束时移出集合并回收后台准备和凭据续签任务。[Runtime](../../app/controler/runtime.py#L136) · [任务清理](../../app/controler/workers/callbacks.py) |
| WorkerSkillSync | enqueue_message() | 在连接就绪后准备 skills 配置，把成品消息交给 ServerCallbacks 排队发送。[消息入队](../../app/controler/workers/skills.py#L36) |
| Gateway / Dispatcher | bind()，以及绑定的 published、opened、poll、closed、failed 等 hook | Gateway 管连接发布、替换和事件循环。ServerCallbacks 在这些时点登记 worker、处理首包、推进派工，并用通信层提供的断开原因登记离线。poll 返回下次检查的期限。Dispatcher 还在处理消息时调用 message_scope、before_item，并把校验失败和未匹配回复交给对应回调。[挂载入口](../../app/controler/workers/callbacks.py) · [驱动顺序](../../app/communication/gateway.py#L49) |
| worker，经 Dispatcher | 控制消息、具名调用、对先前请求的回复 | 工作区上报、心跳、Started、结果和停止回执分别走不同入口。回复通过先前登记的调用编号关联到 handler。[控制消息](../../app/controler/workers/callbacks.py) · [Started 与执行结果](../../app/controler/workers/callbacks.py) |
| ServerFlowCallbacks | 注入的 validate_active(job_id, token)、is_stopping(job_id) | Flow 工具在请求到达时读取本连接当前分配和停止状态。Flow 子回调自己处理 flow.open_pr、server.search_flows 及未注册 Flow 工具的回复。[Runtime 创建并接线](../../app/controler/runtime.py#L169) · [子对象调用](../../app/controler/workers/flow.py#L50) |
| 模型目录查询 | 直接读取 worker_id、register、registered、session | 调用方同时向 Gateway 查当前连接，确认它和已就绪的回调属于同一个 Session，再查询模型目录。这是对对象字段的外部依赖。[read_catalog](../../app/controler/workers/catalog.py#L33) |

## 每条连接由谁维护哪些状态？

| 持有者 | 状态和职责 | 与 ServerCallbacks 的交接 |
|---|---|---|
| WorkerRegistration | 登记连接与库存，重建分配占位，决定未启动任务和归档如何恢复，管理待确认回执。 | 按页核对未启动任务和中断归档，记录哪些 Flow 仍可能有写入进程。末页验证默认工作区和连接代次。[注册与库存](../../app/controler/workers/registration.py) |
| ServerCallbacks | 按 Flow 排队的就绪执行、启动与停止回执。每条连接的 [CriticalReplies](../../app/controler/workers/replies.py) 保存并重放关键回复。 | 驱动 poll 顺序，发送已授权的执行调用，接收启动、心跳、结果和停止确认。归档事务为原 worker 写入会话归档 Job，按 Flow 队首派发。[连接驱动](../../app/controler/workers/callbacks.py) |
| Session | 接收期限和连接等待。 | ServerCallbacks 根据在途工作启停计时，并在接受有效消息后报告活动。 |
| JobCoordinator | 按 worker 和连接代次管理已领取的普通 Job，初始化正文、配置和凭据，并为未发分配续租。 | 初始化成功后把 Job 和执行参数放进该 Flow 的 DispatchQueue。[_initialize_and_enqueue](../../app/controler/workflow/coordinator.py) |
| WorkspaceProvisioning | 查询目录需求，维护各仓库的在途请求、超时和重试时间，处理增配回复。 | poll 在每轮普通执行派发后检查增配。worker 上报实际库存时仍由注册和库存入口处理。[工作区增配](../../app/controler/workers/provisioning.py) |
| WorkerInferenceSlot | 独立推理槽的当前 Job、取消状态、请求和结果。 | 推理槽在 before_wait 检查结果和取消。轮到派发时只领取 Flow 可运行的请求，登记队首后立即发送。[推理槽](../../app/controler/workers/inference.py) |
| PushCredentialRenewals | 正在签发的凭据请求、签发结果，以及写出凭据时的归属复核。 | 由 ServerFlowCallbacks 持有，随 Flow 路由绑定请求和 before_wait；读取本连接当前分配与停止状态。断开时取消并等待签发任务。[凭据续签](../../app/controler/workers/credentials.py) |

Flow 工具请求由 ServerFlowCallbacks 处理，文件请求由 ServerFileCallbacks 处理，skills 配置由 WorkerSkillSync 准备后排入连接队列。上述处理器都使用当前连接的身份；需要跨重连保留的分配、结果和停止记录由存储层维护。[连接组装](../../app/controler/runtime.py#L149)

## DispatchQueue 如何管理待发和在途 Job？

每条连接的 DispatchQueue 用 flow_id 定位 deque。同一个执行条目还可以按 (job_id, token) 查找，供入站消息核对。带 Flow 的推理也排入对应队列，无 Flow 的推理使用 None 键。连接级 SyncSkills 排在 None 队列开头，poll 发完配置继续扫描。每轮最多新发一个普通执行或推理，发出后唤醒连接继续扫描。[队列结构](../../app/controler/workers/dispatch_queue.py) · [派发](../../app/controler/workers/callbacks.py)

| 事件 | 队列动作 |
|---|---|
| 准备完成 | 数据库一次只允许同一 Flow 有一个有效的普通执行分配。初始化完成后交付队列，已撤销分配的清理可以与新分配并行。 |
| 队首尚未发送 | 复核派发授权；在写入连接前构造 ExecuteRequest 并释放队列中的执行参数，标记等待 Started 并登记结果回调。 |
| 等待 Started、执行中或等待最终回执 | 保留该条目，下一轮跳过此 Flow。心跳只更新对应 Job 的租约。 |
| 结果或停止确认成功 | 移除对应领取的条目，使同 Flow 下一项成为队首。停止回执与请求保存在同一条目；没有本地执行记录时也可以恢复停止流程。 |
| 重连 | 根据数据库中的当前分配给各 Flow 保留队首。收到匹配的业务消息后才恢复该条目的执行权。 |

## 用一次编码 Job 串起这些接口

1. **连接就绪。** Runtime 创建实例；Gateway 发布连接并调用 opened。WorkerRegistration 登记库存、核对旧执行，ServerCallbacks 在最后一页核对完成后回复 Registered(ready=True)。[握手](../../app/controler/workers/registration.py)
2. **领取并发出。** JobCoordinator 在领取后初始化执行输入并交给对应 Flow 的队列。轮到队首时，poll 核验授权，调用 ExecuteRequest.from_job，登记等待启动状态和结果回调并发送。凭据只保存在内存中。[领取和初始化](../../app/controler/workflow/coordinator.py) · [派发](../../app/controler/workers/callbacks.py)
3. **接收执行进度。** worker 发 server.execution_started，回调核对 Job 和 token，调用 AssignmentStore 写启动记录，清除等待启动标记。心跳走续租路径。执行中的 Flow 工具请求由 Dispatcher 直接交给 Flow 子回调；文件登记由 Runtime 同时挂载的 ServerFileCallbacks 处理。[启动](../../app/controler/workers/callbacks.py) · [心跳](../../app/controler/workers/callbacks.py) · [同连接的文件回调](../../app/controler/runtime.py#L163)
4. **保存结果并确认。** worker.execute 的终态回复进入 on_result，先持久化，再调用 ResultApplication.apply。worker 随后的 server.accept_result 进入 on_accept_result；接受完成后移除匹配的执行条目并唤醒调度。业务回执和 Session 的传输 ACK 各自有独立的处理点。[终态处理](../../app/controler/workers/callbacks.py) · [结果确认](../../app/controler/workers/callbacks.py)

另外几条路径与普通执行共享同一连接：停止通过 worker.stop、StopResult、server.accept_stop 完成；重连时控制端按 Flow 核对分配，worker 主动补发尚未确认的回执；WorkerInferenceSlot 收发 worker.infer 和取消消息。poll 还负责发送连接队列里的消息、调用 WorkspaceProvisioning 检查容量需求。Flow 可在 worker 离线时归档；归档事务将目标 worker、Flow、Attempt 和会话 ID 存成 session_archive Job；迟到的会话 ID 也走同一入队入口。Job 到达该 Flow 的队首后发出 worker.flow_archived，收到回执后写入 done 或 failed。worker 自行识别会话类型，只有 Amp 会话才由 [Amp 后端](../../app/worker/amp/archive.py) 在后台隐藏 thread，Flow 归档无需等待 CLI 结果。skills 消息的生成归 [WorkerSkillSync](../../app/controler/workers/skills.py) 管理。这些都是讨论职责范围时需要算入的实际交互。[停止](../../app/controler/workers/callbacks.py) · [重连](../../app/controler/workers/callbacks.py) · [推理](../../app/controler/workers/inference.py) · [连接维护](../../app/controler/workers/callbacks.py)

## 派发顺序、心跳和错误入口

普通执行按 Flow 保持 FIFO。各 Flow 的队首独立推进；同一 Flow 的旧执行还在等确认时，该 Flow 的后继继续等待并续租。停止请求保持优先，归档 Job 使用同一轮的派发额度，推理槽继续独立核验心跳和取消回执。

以普通编码 Job 42 为例，数据库中的同一行 Job 贯穿以下阶段。派发时构造的 ExecuteRequest 只携带这次调用的参数。

| 阶段 | 派发进度 | 谁更新 Job 42 的租约 |
|---|---|---|
| 领取 | 领取事务写入 worker、工作区和 token，Job 进入 running。 | 控制端建立初始租约，默认 60 秒。[领取事务](../../app/persistence/assignments.py#L257) |
| 入队前初始化 | 协调器加载任务、选择配置并取得凭据。 | 协调器为当前连接已领取的 Job 续租。[初始化](../../app/controler/workflow/coordinator.py) |
| 已初始化，等待发送 | 同一 Flow 前一项工作可能仍在等待回执。 | 协调器为等待派发的分配续租。 |
| 已授权，等待 Started | 控制端写 dispatch_authorized_at，将队首标记为已发送、等待启动，登记结果回调并发送请求。 | 首次授权同时更新派发后的租期。收到 Started 后写入 started_at 并再次更新租期。[授权](../../app/persistence/stops.py#L74) · [发送](../../app/controler/workers/callbacks.py) · [启动确认](../../app/persistence/assignments.py#L321) |
| 正常执行 | worker 默认每 15 秒上报在执行的 Job。 | 控制端凭心跳中的 Job ID 和 token，结合 worker、连接代次及工作区核对归属，再更新对应 Job 的 heartbeat_at 和 lease_expires_at。推理心跳更新推理 Job 的 heartbeat_at，其绝对执行期限固定。[心跳产生](../../app/worker/transport/state.py#L327) · [租约更新](../../app/persistence/assignments.py#L346) |

扫描发现租约到期时，若确认普通编码 Job 尚未获准发送、也没有待确认的停止请求或已收到的结果，可以重新入队。已获准发送的 Job 可能已经修改工作区，即使缺少 Started 也保留归属。断连后的恢复期限届满、执行情况仍不确定时，恢复策略可将 Flow 标记为阻塞。[恢复判定](../../app/domain/recovery_policy.py#L61)

每条 Session 维护自己的接收期限（默认 45 秒）。握手期间或有在途执行、推理、停止操作时启用，已就绪且空闲时关闭。ServerCallbacks 在进入消息处理时核对分配并判断该包能否续期。Dispatcher 在整包处理和业务校验都成功后通知 Session 刷新期限。编码和推理同时运行时，任一方的有效心跳都能刷新连接期限，但只更新该心跳所指 Job 的持久记录。已完成分配的迟到心跳、纯 ACK 和单独的凭据续签均不刷新期限。Session 等待下一事件时同时检查业务轮询时间和接收期限。连接仍在线时，已授权执行的普通 Job 即使租约到期，也可能继续占用工作区。同一 Flow 会等待它收尾，避免重复执行。

连接读取或写入失败、连接自身的等待超时、缓冲区溢出进入 Gateway 的连接异常分支。通信层的 ServerProtocol 记录原因，溢出时回复协议错误；Gateway 按连接策略关闭。on_error 专门接收 worker 发回的 ValidationErrorResult，靠 reply_to 找原调用。普通执行失败走 ExecuteResult；本地异常没有对端调用身份，例如结果落库等待重试时抛出 ResultPending，由 ServerProtocol 对注册的可重试异常选择关闭码 1013。未分类的异常继续抛出。[连接收尾](../../app/communication/gateway.py#L76) · [错误消息路由](../../app/communication/dispatch.py#L243) · [本地异常](../../app/communication/server_protocol.py)

## 第一步展开：worker 在注册时上报什么？

每次连接打开，worker 的 `WorkerStateCallbacks.on_opened()` 从本机组装三份列表，随后构造第一条 `Register`。控制端的 `WorkerRegistration.record_page()` 消费这三份列表。[发送入口](../../app/worker/transport/state.py#L181) · [接收入口](../../app/controler/workers/registration.py)

| 列表 | 来源 | 一条记录表示什么 |
|---|---|---|
| `inventory` | 支持执行的 worker 调用 `RepositoryWorkspaces.inventory()`，从 worker 根目录下的 `worker.sqlite3` 的 `kv` 表加载已登记的工作区清单。仅支持推理的 worker 则构造一个固定默认槽位。 | 每项含槽位 ID、仓库、代次、绑定的 Flow ID。默认推理槽位的仓库为空；仓库槽位若尚无已登记的目录身份且没有绑定，则此次略过。[清单读取](../../app/worker/execution/workspaces.py#L96) · [库存生成](../../app/worker/execution/workspaces.py#L188) |
| `recoveries` | worker 从本机执行日志提取需要控制端做决定的中断任务。 | 每项包含 Job ID、分配 token 和状态（`received`、`started` 或 `archive`）。仍在运行、有结果或已有停止回执的任务都省略。[执行记录](../../app/worker/state/execution.py#L67) · [执行器状态](../../app/worker/execution/lifecycle.py#L179) |
| `receipts` | worker 从各 Flow 当前的持久化日志读取结果或停止回执。 | 每项包含 Flow ID、Job ID、分配 token 和本地是否已确认。完整结果和停止回执仍走正常业务消息。 |

**为什么分页？** 协议规定每页的 `inventory`、`recoveries` 和 `receipts` 各自最多 32 项。工作区数和待核对执行数独立增长，分页让单条注册消息的条目数有界。worker 先按 32 项拆库存，在最后一个库存页附上第一批恢复记录和回执摘要，再为剩余记录分页。控制端也在每页内先处理库存，再处理恢复记录，所以作出恢复决定前已有全部上报的工作区身份。[每个列表的上限](../../app/contracts/protocol.py#L903) · [分页顺序](../../app/worker/transport/state.py#L200)

例如，含默认槽位在内共有 33 个工作区、2 条恢复记录。首包 `Register` 带 32 个工作区、0 条恢复记录，末页标记为假。控制端回 `Registered(ready=False)`，worker 随即发一条 `Inventory`，带剩余 1 个工作区和 2 条恢复记录，标记 `inventory_complete=True`。控制端验证最后一页的库存和连接归属后回复 `Registered(ready=True)`。如果三份列表各自都能放进第一页，这次握手只需一来一回。[下一页触发条件](../../app/worker/transport/state.py#L274) · [末页核对](../../app/controler/workers/registration.py)

### 库存页处理的三个边界问题

**1. 握手后的库存有什么用？** 首包由 `on_opened` 交给 `_handle_inventory_page`，后续所有 `Inventory` 经 `message_scope` 进入同一方法。已就绪的 worker 收到 `worker.provision` 后，会先上报最新库存（可能只成功增配了一部分），再返回 `ProvisionResult`。控制端靠 `report_workspace` 将新目录登记到当前连接代次，领取事务才有对应的槽位可选。增配回复本身不登记槽位。[运行中上报](../../app/worker/transport/state.py#L505) · [接收入口](../../app/controler/workers/callbacks.py) · [库存写入](../../app/persistence/workers.py#L94)

方法在入口按连接是否就绪分流。运行中的更新先拒绝夹带恢复记录的消息，再逐项登记库存并返回。注册页按槽位 ID 跨页查重，遇到重复条目即拒绝握手；通过检查的条目与运行中库存共用同一项归属校验。控制端跳过有停止请求的任务，将其余任务的恢复决定放入本页的 `Registered`。末页由 `WorkerRegistration.finish` 检查默认工作区和连接归属，发完回复后才允许当前连接派发任务。[阶段分支](../../app/controler/workers/registration.py)

**2. 库存处理何时唤醒调度？** 登记库存和标记握手就绪都不会无条件广播。Gateway 在打开连接后进入轮询，增配回复的处理会唤醒本连接，定时轮询也会重新检查可领取的工作。其他会话发现变化的时间取决于它们下次被唤醒或轮询的时间。[连接循环](../../app/communication/gateway.py#L64) · [调度与增配](../../app/controler/workers/callbacks.py)

**3. 停止回执如何补发？** 控制端在发出就绪回复之前先发送尚待处理的停止请求。若 worker 已上报原执行器丢失，控制端保留该 Flow 的占用，等待可靠的退出证据。worker 已持有停止回执时，直接补发 `StopResult` 和 `AcceptStop`。控制端在收到历史回执时才按原请求 ID 查找已确认的停止记录，核验凭据和回执摘要，不清理已经复用的工作区。[停止确认](../../app/persistence/stops.py) · [回执丢失的重连场景](../../tests/test_stop_protocol.py#L607)

## 协议 v48 如何按 Flow 续接执行？

1. 支持执行的连接在 `on_opened` 时由控制端用 [reconnect_claims](../../app/persistence/assignments.py) 查询这个 worker 在当前工作区和代次下仍持有的 Job。确认从未发送且允许重新排队的任务立即归还。其余任务按 `(job_id, token)` 在 [DispatchQueue](../../app/controler/workers/dispatch_queue.py) 保留各自的 Flow 队首，暂不续租，也不计入活跃执行的心跳超时。
2. worker 只为无法自行继续的执行请求恢复。回复必须匹配当前页的 Job ID 和分配 token。`resume` 只允许重启已冻结的归档任务，`reject` 只允许清理尚未启动的记录。没有决定时保留执行现场。注册完成后，存活的执行器直接发心跳和工具调用，已完成的任务直接补发结果和确认请求。没有上报某个 Job 并不能证明它的日志丢失。[发送逻辑](../../app/worker/transport/state.py)
3. [ServerCallbacks](../../app/controler/workers/callbacks.py) 收到匹配的业务消息后，按新连接代次、当前分配和工作区归属核对并续租。一个 Flow 的消息不会更新其他 Flow 的租约。已应用的结果可按持久化摘要重复确认。同一 Flow 有未确认回执时，控制端等待 ACK 写出后才派发后继任务。[并行恢复测试](../../tests/test_worker_handler.py#L467) · [后继任务测试](../../tests/test_worker_client.py#L152)

### 2026-12-13 连续断线后补发同一 Flow 的后继任务

A 的结果提交后，控制端可以领取 B。过去 worker 在等待 A 的 ACK 时把 B 暂存在连接里，二次断线会丢掉 B。v48 将补发责任移到控制端，移除了 worker 的暂存队列。升级时两端需要同时更新。

| worker 日志 | 控制端动作 |
|---|---|
| A 的结果或停止回执未确认 | 校验补发的业务消息并写出 ACK，再处理 B。未收到回执的其他 Flow 不影响本 Flow。 |
| A 的回执已确认 | 直接检查 B，无需重放 A。 |
| B 为 `received` | 校验 B 自身的分配身份，重新准备输入。worker 复核本地工作区后才发 Started。 |
| B 为 `started` 或没有可靠证据 | 不补发普通任务，继续按原规则处理活跃消息和冻结归档。 |

worker 在启动 B 前会先以 B 的记录覆盖 A 的日志。控制端只接受同一 worker、Flow、工作区和代次下的前序回执，并排除中间已授权派发的任务。无论哪种证据，B 都必须仍被当前连接持有、已授权派发、尚无 Started 和结果，且 Flow 没有待处理的停止请求。[数据库校验](../../app/persistence/assignments.py) 通过后，控制端保留 B 原来的 job ID 和 token，按正常准备流程重新生成输入和凭据。单凭缺少 Started 无法推断 B 未启动。

[连续丢失 ACK 和后继任务的测试](../../tests/test_worker_handler.py) · [进程重启后恢复输入的测试](../../tests/test_worker_client.py)

### 2026-12-13 按首次授权时间识别前序任务

用户提前提交的指令可能比后来创建的任务更晚派发。控制端按 `dispatch_authorized_at` 判断同一 Flow 的派发顺序。若两次授权时间相同，或中间还有其他执行任务，单靠前序回执不能补发。停止请求也优先选择最近授权的任务，旧记录缺少授权时间时使用 `started_at`。

补发保留首次授权时间和原 token。已授权的 PR 修订任务通过当前 PR 校验后复用冻结内容，临时读取失败时在原分配上按已有预算重试。

### 补发准备失败时如何清理 received 日志？

已授权但未启动的任务遇到 CI 提交变化、自动评审上下文失效、凭据签发失败或读取重试耗尽时，Server 在同一事务中写入失败结果和针对原 Job、assignment token 的停止请求。该请求立即阻止同一 Flow 的新派发，结果应用后才向 Worker 发送。其他 Flow 可继续通信。

Worker 持有日志时按原停止协议确认并清理，未收到任务时可返回 `MissingExecution`。再次断线会重放同一停止请求。停止确认保留原失败原因和 BLOCKED Flow 的工作区绑定。

## 讨论的起点

当前实例同时掌握两件事：**这条连接下一条业务消息是否有效**，以及**何时调用存储和工作流服务推进 Job**。例如收到 Started 时，前者要看本条目的等待启动标记和 token，后者要核对数据库中的分配后写 started_at。梳理重构边界时可以逐条问：谁需要读这份状态，谁有权写它，断线后由谁恢复？这比先按方法名拆类更容易发现真正重复的判断。[连接内检查与持久化调用](../../app/controler/workers/callbacks.py)

## 2026-12-13 提案：重连后按原分配补发，由 Worker 决定如何续接

**已采纳，实施记录见文末。** 本节替代[按首次授权时间识别前序任务](#2026-12-13-按首次授权时间识别前序任务)中的补发判断。上文记录 v48 的现行行为。

Server 负责回答「这次分配还需要执行吗？」。Worker 负责回答「收到同一份请求后，本机还需要做什么？」。**补发一次 `ExecuteRequest` 不等于再运行一次任务。** Worker 能直接发出的心跳、工具调用、结果和停止回执继续走正常业务通道，无需先请求恢复或等候补发。

### 验收示例：Started 丢失，执行器仍在运行

同一 Worker 上有两个 Flow。第一个 Flow 的 Job B 已在本机启动，Server 没有收到 `Started`。第二个 Flow 可正常收发消息。故意让补发先于 B 的第一条心跳到达。

```text
Server                                             Worker
ExecuteRequest(B, T1) ───────────────────────────► 写入 received
                      × ◄───────────────────────── Started(B, T1)
连接断开                                            写入 started，启动 B
重新注册，分配新 epoch                               原执行器继续运行
ExecuteRequest(B, T1) ───────────────────────────► 命中同一执行，不再启动
                      ◄────────────────────────── Heartbeat(B, T1)
                      ◄────────────────────────── ExecuteResult(B, T1) + AcceptResult
ACK(B) ──────────────────────────────────────────► 确认本地结果
```

预期 B 的执行器只启动一次，结果只应用一次。Server 允许这次心跳直接续接 B，不再等第二个 `Started`。另一个 Flow 的派发和心跳不受影响。若 B 在离线期间已完成，Worker 直接重放结果。结果先到时 Server 取消尚未发出的补发，已经在途的重复请求也不能重启 B。

### Server 如何决定下一条消息

注册时仍从数据库读取当前分配，按 Flow 保留队首。注册分页完成后，对每个 Flow 独立处理，补发准备期间保留占位。每次发送前复核连接 epoch、Worker、Flow、工作区及代次、Job 和 token。旧连接和已撤销的分配不能产生新派发。

| 当前情况 | Server 动作 |
|---|---|
| 已请求停止或业务上不再允许执行 | 对需要清理的原分配走持久化 stop 协议，禁止补发执行请求。已有停止确认的分配不再向前追停旧 Job。 |
| 已收到结果或停止回执 | 完成持久化处理并按原身份补 ACK。同一 Flow 先写出 A 的 ACK，再派发 B。 |
| 已收到当前分配的有效心跳或工具调用 | 续租并恢复该 Flow 的正常通信，取消多余的补发。 |
| Worker 明确报告执行器丢失 | 只保留该 Flow 的占用，按下表处理普通任务和归档。 |
| 当前分配仍需执行，尚无续接消息 | 在本次连接补发一次原 `ExecuteRequest`，无需先拿到前序回执或证明 B 没有启动。首次任务没有前序记录也适用。 |

补发沿用原 `job_id + assignment_token`、工作区、代次、冻结任务和内部请求 ID。外层消息使用新连接，临时凭据按需重新签发。保留首次 `dispatch_authorized_at`，不因断线换 token、换 Worker 或重新排队。准备期间若先收到业务消息、结果或 stop，丢弃过时的准备结果。补发准备失败本身不能证明本地执行已经结束，仍需核对当前分配并完成必要的停止确认。

### Worker 如何处理同一分配

[接收入口](../../app/worker/execution/lifecycle.py)先核对身份和工作区，再检查内存中的执行器和 [SQLite 日志](../../app/worker/state/execution.py)。同一分配的重复请求要在通用的 busy 检查之前识别。不同分配仍不能覆盖未确认的记录。

| 本地事实 | 收到相同身份的请求后 |
|---|---|
| 当前 Flow 没有记录，或只有已确认的前序记录 | 按正常新任务接收，先持久化 `received` 再启动。 |
| `received`，尚未启动 | 用补发参数补齐本地输入。与首次接收共用一次启动流程，避免两次请求并行启动。 |
| `started`，执行器存活 | 复用原执行器，发送心跳或已有业务消息。 |
| `started`，执行器已丢失 | 普通任务直接写入失败并通过结果通道上报。冻结归档仍须核对归档身份并获得 `resume` 才能继续清理。 |
| 已有未确认的停止回执或执行结果 | 优先重放停止回执，否则重放结果。已有确认请求在途时复用该请求。 |
| 同一分配已经确认结束 | 忽略迟到的重复请求，不覆盖日志。 |

**本阶段假设 Worker 的 SQLite 日志可靠。** 正常读到空记录时，允许按上表接收。若日志实际丢失，普通任务可能重复执行，现阶段接受这项代价。读取报错不能当成空记录。已知执行器丢失、停止、归档和工作区复用仍遵守各自的约束。暂不增加第二份执行历史或新的启动握手。

### 可以删除什么，仍需保留什么

- [注册与回执](../../app/controler/workers/registration.py)只用未确认的 `FlowReceipt` 表达 ACK 顺序。已确认历史回执不再作为补发凭据。A 的 ACK 已收到而 B 丢失时，直接按数据库中的 B 续接。A 的 ACK 再次丢失时，下次连接重复先确认 A、再发送 B 的顺序。Worker 不暂存 B。
- [分配校验](../../app/persistence/assignments.py)移除 `reopen_dispatch` 对前序 Job、授权时间区间和中间派发记录的推断。保留当前分配、结果、停止和租约校验。历史 `started_at` 不单独禁止重发消息。保留 `dispatch_authorized_at` 的写入时机和其他用途，不引入 `accepted_at`、派发序号或 `AcceptedResponse`。
- [连接回调](../../app/controler/workers/callbacks.py)接受首次续接消息直接完成对账。保留 `received` 对失效分配的清理和执行器丢失时的恢复决定。Worker 可以自行继续的任务无需新增注册字段。
- 先让 Worker 支持幂等接收，再启用 Server 主动补发。v48 的旧 Worker 可能因 busy 拒绝重复请求，旧 Server 也依赖已确认的前序回执。两端同步升级并用协议版本阻止新旧行为混用。沿用现有持久化数据。

### 还要验证的断点

| 故障注入 | 预期结果 |
|---|---|
| 首个任务在送达前断线，或写完 `received` 后重启进程 | 两条路径都能使用原 token 补齐参数并启动一次。 |
| A 的 ACK 和 B 在连续两次重连中分别丢失 | 每次都先处理未确认的 A，B 最终启动一次，无需从前序派发时间推断。 |
| A 已完成，B 已确认未送达，重试 C 又在送达前断线 | Worker 即使只保留 A，也能接收 C。 |
| 准备补发期间收到停止请求，或停止与凭据签发失败交错 | 不再发执行请求，原停止请求可用有效回执完成确认。结束 Flow 不追停已被替换的 A。 |
| 已完成的任务收到迟到请求，或旧连接向复用后的工作区发送消息 | 不再次执行，不改写新任务的日志或绑定。 |

实施时同步更新[组件职责](../architecture/components.md)与[恢复场景](../feature-walkthroughs/recovery.md)，在 [Server 连接测试](../../tests/test_worker_handler.py)和 [Worker 重连测试](../../tests/test_worker_client.py)中覆盖上述顺序。

### 2026-12-13 实施记录：协议 v49

两端同步升级。控制端对同一分配最多在一次注册续接中准备一次补发，保留原队首。注册只携带未确认的 `FlowReceipt`，不再用前序历史证明后继任务未启动。保留 `dispatch_authorized_at` 供超时和停止目标选择使用。未新增握手或数据库字段。

Worker 已报告 `received` 时，继续执行原有准备校验。若尚不清楚执行器是否存活，控制端只恢复冻结输入，避免普通准备逻辑提前结束可能正在执行的任务。此时若无法恢复输入或签发凭据，保留分配，等待业务消息或下次重连。已确认停止的补发失败任务仍代表最近派发，关闭 Flow 不再追停旧日志。取消先发生时也能用匹配的未送达回执确认未启动的控制端失败。

[组件分工](../architecture/components.md) · [重连验收](../feature-walkthroughs/recovery.md) · [停止与失败交错测试](../../tests/test_revision_recovery.py)

### 2026-12-14 派发授权后冻结任务内容

本次调整取代 v49 实施记录中按 `received` 选择准备路径的规则。首次授权前继续校验 PR、CI 和自动评审上下文。授权后，PR 内容变化不使任务失效。补发统一读取已持久化的任务，保留原分配身份、首次授权时间及评审快照。模型和推理强度仍取当前配置，临时凭据按需重新签发。

补发仍校验 Flow、工作区和分配身份，取消、关闭或合并 PR 仍走现有停止流程。若 Worker 上报匹配的 `received` 且控制端尚未记录启动，提前清除恢复期限，补发准备失败时可通过停止协议清理日志。若已记录启动或执行状态未知，准备失败时保留分配，等待业务消息或重连。

协议保持 v49，无需迁移数据库。验收见[修订恢复测试](../../tests/test_revision_recovery.py)。

## 2026-12-14 决策：每个 Job 的恢复与后续推进（按 v51 实施记录修订）

以下规则更新 v49 对未派发归档、普通执行器丢失和单个任务失联的处理。每个运行中的 Job 都应有负责推进的组件、下一步等待的事件和等不到事件时的处理方式。Job 的执行结果和 Flow 是否允许继续调度分别记录。

### 验收示例

同一 Worker 执行 Flow A 和 B。A 正常发送心跳，B 的租约到期。控制端只向 B 补发原分配，A 不中断。若 B 仍在运行，Worker 返回心跳，执行次数仍为一次。若 B 已完成，Worker 重放结果。

再模拟 B 的 Worker 进程退出，SQLite 仅留下 `started`。Worker 直接记录失败并上报，控制端校验分配后结算。应看到 **Job FAILED、Flow BLOCKED**，保留工作区和失败原因。即使 ACK 丢失、双方再次重启，也只重放失败结果。

### 状态与推进责任

| 状态或证据 | 下一步由谁推进 | 例外及兜底 |
|---|---|---|
| `QUEUED` | 调度器在资源、业务条件满足后领取 | 资源不足继续等待，意图失效按业务规则结束 |
| 已领取，尚未授权、未启动、无结果和待处理停止请求 | Coordinator 准备输入并授权发送 | 断线、服务重启或准备租约过期后安全回队。Archive 即使已冻结也适用，冻结只表示输入已保存 |
| 已授权，等待送达或正在执行 | Worker 发送心跳、工具调用或结果 | Worker 在线但该 Job 租约到期，只补发该 Job。仍无回应则按该 Job 的恢复期限处理，其他 Flow 的心跳不能代替它续租 |
| Worker 离线 | 控制端保留分配，等待原 Worker 恢复 | 恢复期限耗尽，Flow 进入 `BLOCKED`，保留工作区和原绑定，等待核查。离线本身不能证明执行器已退出，禁止自动换机 |
| 重连后准备补发 | Coordinator 读取冻结输入并按需签发临时凭据 | 临时签发失败在原分配上有限重试。耗尽后按下文的执行证据结算或恢复等待 |
| 原执行器已丢失，日志为 `started` | 普通任务直接写入并上报失败结果。已授权 Archive 仍按归档身份校验和 `resume` 规则继续清理 | 普通任务失败后阻塞 Flow。已有成功或失败结果时直接交付 |
| 有未确认的 stop | 控制端继续停止流程，Worker 返回或重放回执 | 禁止再启动或补发执行。缺少可靠回执时保留现场，超时不能代替停止确认 |
| 已持久化结果，尚未应用 | 结果处理器恢复应用，按退避策略重试 | 禁止补发执行。并存的停止请求仍需单独完成 |
| `DONE` 或 `FAILED` | 控制端校验重复回执并补 ACK | 终态不重新执行。同一 Flow 先确认前序回执，再派发后继任务 |

`SESSION_ARCHIVE` 仍在断线后幂等回队。`INFERENCE` 仍按单次调用、剩余预算和截止时间结算。两者不使用普通执行器重启次数。

### 跨组件约束与取舍

- [控制端](../../app/controler/workers/callbacks.py)在补发前复核当前连接、分配、工作区代次、停止意图和结果。复用原 token 和冻结任务，合并同一 Job 在途的补发。每个 Job 独立计时，重复补发不能无限延长恢复期限。凭据续期只验证权限，匹配的心跳、业务调用或结果才接管恢复。
- [Worker](../../app/worker/state/execution.py)只在确认普通执行器丢失后使用原分配提交失败，活跃执行器继续原任务。凭据重试和消息补发都不能触发重复启动。
- [准备与签发](../../app/controler/workflow/coordinator.py)使用有限的时间和次数预算。重试期间正常执行消息到达就撤销多余补发。耗尽后，若确认未启动，在同一事务校验分配并记录失败及停止请求。若可能仍在执行，保留分配和有效恢复期限。租约失效时也必须移交给恢复处理，禁止只移除准备任务。
- [恢复策略](../../app/domain/recovery_policy.py)和数据库的重新排队条件须同步移除冻结归档例外。已有启动、结果或停止证据仍优先。实现时需验证旧 SQLite 日志升级及新旧两端行为兼容性，更新[组件职责](../architecture/components.md)和[恢复场景](../feature-walkthroughs/recovery.md)。

### 其他验收断点

- Archive 冻结后、授权前断线或重启，任务重新排队。授权后断线则保留分配，不能重新领取。
- Worker 持续离线直到超时，原绑定仍在，其他 Worker 无法领取该分配。
- 签发先失败后成功、耗尽预算、重试中租约过期以及 stop 或结果抢先到达时，分别验证原 token 不变、无重复执行且有后续动作。
- 凭据续期先于心跳时，正常心跳能清除恢复期限。单个 Job 一直沉默时，即使其他 Flow 持续活跃，也能观察到针对该 Job 的补发和最终超时处理。


### 2026-12-14 实施记录：协议 v50

普通执行器丢失直接失败。原定的重启一次需要跨进程保存计数，已取消该方案。新增恢复决定 `fail`，复用 Worker 原有终态日志和结果 ACK。停止请求仍优先。两端同步升级，无数据库迁移。

未授权的冻结归档和普通任务共用回队规则。保留原有的离线超时阻塞和绑定保护。在线单任务失联时，补发使用原 token 和结果路由，保留恢复期限直到收到有效业务消息。签发遇到临时错误或限流时，每轮补发使用现有准备失败次数和时间窗口，预算保存在当前准备协程内。重连会重新开始一轮签发。确认未启动时，即使签发期间租约到期也可在核验分配后结算失败。

验收见[重连与单任务失联](../../tests/test_worker_handler.py)、[失败回放](../../tests/test_conversation_worker.py)、[签发失败](../../tests/test_revision_recovery.py)和[归档回队](../../tests/test_recovery_decisions.py)。旧实现无法完成上述场景。新测试分别检查终态、重放、派发身份与恢复期限。

### 2026-12-14 修订：失败确认与工作区交接分开判断

独立进程组可能在 Worker 退出后继续写入。执行器丢失仍直接结算失败，SQLite v5 同时保留主机启动标识。失败 ACK 不能解除工作区占用。可验证的主机重启能排除遗留写入，无法核实时保留占用。用例覆盖[同一 Flow 重试和跨 Flow 交接](../../tests/test_workspace_handoff.py)、[升级旧日志](../../tests/test_worker_sqlite.py)及[阻塞期间其他消息继续处理](../../tests/test_conversation_worker.py)。

控制端按持久化启动证据补记丢失的修订次数，重复注册只记一次。补发排队期间迟到的启动消息撤销补发，已启动任务的取消无需等下一次心跳。首次准备与补发共用退避计算，各自管理预算。新旧 PostgreSQL 库均在初始化时建立按 Worker 和租约到期时间查找运行任务的部分索引。通信协议仍为 v50。

对照验证使用修复前的相同断点。失败 ACK 后交接、重复注册计数、取消抢占补发和迟到启动四个用例都在旧逻辑下失败，修复后通过。单独阻止工作区交接仍会中断连接，因此传输层保留未确认请求并继续处理其他消息。主机重启通过替换启动标识模拟。

### 2026-12-14 实施记录（协议 v51）

原有分支混用了 Job 的失败确认和工作区的退出证据。失败 ACK 后若重试 B 未送达，取消 B 时可能绕过前一任务 A 的写入进程。现在 Worker 根据本地执行器和 SQLite 记录直接结算普通执行器丢失，移除注册中的 `started → fail` 往返。注册决定仅允许拒绝未启动的 `received` 或恢复已授权的 `archive`，整页校验通过后再应用。

Worker 独立上报 `unconfirmed_writers` 中的 Flow ID。控制端在本次连接保留这些 Flow 的占用和停止请求，暂停领取、补发和发送无法完成的停止命令。等待主机重启期间，连接超时仍由其他活跃任务决定。Worker 处理未收到的后继任务时也要核对同一 Flow 的写入证据。[停止和归档测试](../../tests/test_archive_recovery.py) · [跨任务取消测试](../../tests/test_conversation_worker.py)

旧 JSON 导入缺少主机启动标识时，在首次记录执行器丢失时补齐基准。无法取得可靠标识时仍保留占用。两端需要同步升级，沿用 SQLite v5。

### 2026-12-14 收拢注册恢复与终态确认

旧入口把结果和确认请求当作活跃执行续租。无交付分支的初始化任务到达恢复期限时，每次重放都可能触发连接关闭。现在 WorkerRegistration 负责注册时的分配占位和日志决定，ServerCallbacks 分别处理活跃消息和终态，确认结果无需续租。最后一次心跳携带终态时使用同一规则。缺失的启动记录和修订计数随首份有效结果一同提交。协议仍为 v51，数据库结构不变。

停止确认时清除原任务的取消标记。重试任务在启动前断线仍会报告 `received`。补充第 33 个未确认写入者单独占页的测试，验证控制端在末页之前不发送停止请求。

回归对照可运行 `uv run --frozen pytest tests/test_worker_handler.py tests/test_stop_protocol.py tests/test_conversation_worker.py -k "expired_receipt or reconnection_during_stop or acknowledged_writers_page or reconnect_confirms_each"`。旧实现无法确认过期分配的结果，停止后也漏报新任务。仅拆分结果入口时，心跳携带结果仍触发旧续租检查。上述场景现均通过，其他 Flow 仍可继续处理结果。

### 2026-12-14 按 Flow 验收超时结算和工作区交接

恢复扫描曾把已经阻塞的 Flow 再次标为执行状态未知。现在扫描保留已有阻塞，并在新建的 `execution_uncertain` 账本事件中记录 Job ID。结果处理器在读取远端输入前核对这项证据，提交时再次核对。只有同一 Attempt、同一 Job 的成功结果才能解除该超时阻塞。解除阻塞、创建后继任务和标记结果已应用在同一个事务内完成。旧账本缺少 Job ID 时保留阻塞，避免用错误文案推断归属。

结果写入和 ACK 查询共用 Job、Worker、token 和当前连接 epoch 条件。首次写入还须持有工作区，重放只核对原分配及结果摘要。活跃执行器可以在分支创建前凭当前绑定续租。中断归档即使已有启动记录，仍须核对派发授权、原工作区代次和冻结的交付版本。

| 验收断点 | 谁推进，等待什么 | 等不到时如何处理 |
|---|---|---|
| [INITIAL 或 ASK 超时后成功](../../tests/test_worker_handler.py) | 结果处理器核对账本并提交，控制端写出 ACK 后派发唯一后继 | 未收到结果时保留绑定。取消或其他阻塞仍然有效，见[阻塞保护](../../tests/test_result_recovery.py) |
| [连续断线，前序 ACK 或后继请求丢失](../../tests/test_worker_handler.py) | Worker 重放未确认回执，控制端按原 token 补发已授权后继 | 沉默时只探测该 Job，恢复期满后阻塞该 Flow |
| [停止确认后重试，发送 Started 时断线](../../tests/test_stop_protocol.py) | Worker 在下一次注册报告新任务的 received，等待控制端补齐输入后启动一次 | 未获补发时保留日志，不能沿用旧任务的停止回执 |
| [第 33 个占用跨页上报](../../tests/test_conversation_worker.py)和[多 Flow 隔离](../../tests/test_worker_handler.py) | 控制端等待末页，再按 Flow 处理停止和派发。其他 Flow 可独立交付 | 注册中断后重新上报，不能用缺页证明进程已退出 |
| [未收到后继任务时取消](../../tests/test_conversation_worker.py) | Worker 先核对前序写入者，控制端保留停止意图 | 失败 ACK 和超时均不解除占用，等待可验证的主机重启与重新注册 |
| [中断归档](../../tests/test_recovery_decisions.py) | 控制端校验冻结命令后才允许 Worker 恢复 | 证据变化时保留现场，不重新执行清理 |
