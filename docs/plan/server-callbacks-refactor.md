# ServerCallbacks 重构讨论：先明确对外交互

本文记录当前实现，供讨论职责。观察单位是**控制端的一条 worker 连接**。worker ID 可以跨重连沿用，每次连接都有自己的 Session、epoch 和 ServerCallbacks 实例。

## 谁会调用它？

| 调用方 | 入口 | 这次交互做什么 |
|---|---|---|
| ServerRuntime | 构造、request_skill_sync()、aclose() | 为连接注入身份、Session、数据库和业务服务，把回调交给 Gateway。设置变更时要求该连接在下轮同步 skill；连接结束时移出集合并回收后台准备和凭据续签任务。[Runtime](../../app/controler/runtime.py#L136) · [任务清理](../../app/controler/workers/callbacks.py#L408) |
| Gateway / Dispatcher | bind()，以及绑定的 published、opened、poll、closed、failed 等 hook | Gateway 管连接发布、替换和事件循环。ServerCallbacks 在这些时点登记 worker、处理首包、推进派工、记录断开原因。poll 返回下次检查的期限。Dispatcher 还在处理消息时调用 message_scope、before_item，并把校验失败和未匹配回复交给对应回调。[挂载入口](../../app/controler/workers/callbacks.py#L168) · [驱动顺序](../../app/communication/gateway.py#L49) |
| worker，经 Dispatcher | 控制消息、具名调用、对先前请求的回复 | 工作区上报、心跳、Started、结果和停止回执分别走不同入口。回复通过先前登记的调用编号关联到 handler。[控制消息](../../app/controler/workers/callbacks.py#L517) · [Started 与执行结果](../../app/controler/workers/callbacks.py#L597) |
| ServerFlowCallbacks | 注入的 validate_active(job_id, token)、is_stopping(job_id) | Flow 工具在请求到达时读取父对象当前分配和停止状态。Flow 子回调自己处理 flow.open_pr、server.search_flows 及未注册 Flow 工具的回复。[父对象注入](../../app/controler/workers/callbacks.py#L152) · [子对象调用](../../app/controler/workers/flow.py#L50) |
| 模型目录查询 | 直接读取 worker_id、register、registered、session | 调用方同时向 Gateway 查当前连接，确认它和已就绪的回调属于同一个 Session，再查询模型目录。这是对对象字段的外部依赖。[read_catalog](../../app/controler/workers/catalog.py#L33) |

## 它主动和谁交互？

| 对方 | ServerCallbacks 发起的操作 | 由对方负责的部分 |
|---|---|---|
| Session、Dispatcher、Gateway | 组装消息，调用 send，登记或清除预期回复；准备完成时 wake 当前 Session，库存或占用变化时经 notify_jobs 唤醒调度。 | Session 串行写入和收件确认；Dispatcher 关联回复；Runtime 将 notify_jobs 接到 Gateway.wake_all。[发送与派工](../../app/controler/workers/callbacks.py#L875) · [唤醒接线](../../app/controler/runtime.py#L149) |
| WorkerStore、JobStore、AssignmentStore、StopStore、InferenceStore、SettingsStore | 登记连接及库存，读取 Job，领取、续租、记录启动和结果，核对派发授权与停止回执，查询推理取消条件、读取设置。 | 对应存储类读写持久事实并实施事务检查。连接对象保存当前交流进度，数据库保留跨重连仍须成立的归属和回执。[库存](../../app/controler/workers/callbacks.py#L223) · [领取](../../app/controler/workers/callbacks.py#L335) · [停止确认](../../app/controler/workers/callbacks.py#L688) |
| JobCoordinator、ResultApplication | 后台准备执行参数、请求签发推送凭据、记录启动，持久化终态后触发结果应用。准备结束时还可能通过 coordinator.plugins 发出完成通知。 | Coordinator 准备工作内容与凭据，ResultApplication 推进结果对应的工作流变化。[准备](../../app/controler/workers/callbacks.py#L901) · [续签](../../app/controler/workers/callbacks.py#L555) · [结果应用](../../app/controler/workers/callbacks.py#L611) |

## 用一次编码 Job 串起这些接口

1. **连接就绪。** Runtime 创建实例；Gateway 发布连接并调用 opened。ServerCallbacks 处理 worker 的库存和恢复记录，最后一页核对完成后回复 Registered(ready=True)。[握手](../../app/controler/workers/callbacks.py#L211)
2. **领取并发出。** Gateway 调用 poll。ServerCallbacks 请 AssignmentStore 为本连接选 Job，领取后放入 preparing，由 JobCoordinator 异步准备。后续一轮 poll 取出结果，核对授权和工作区，写入 current、starting，登记预期回复，调用 Session.send 发出 worker.execute。[轮询](../../app/controler/workers/callbacks.py#L301) · [派发](../../app/controler/workers/callbacks.py#L901)
3. **接收执行进度。** worker 发 server.execution_started，回调核对 Job 和 token，调用 AssignmentStore 写启动记录，移除 starting。心跳走续租路径。执行中的 Flow 工具请求由 Dispatcher 直接交给 Flow 子回调；文件登记由 Runtime 同时挂载的 ServerFileCallbacks 处理。[启动](../../app/controler/workers/callbacks.py#L597) · [心跳](../../app/controler/workers/callbacks.py#L517) · [同连接的文件回调](../../app/controler/runtime.py#L163)
4. **保存结果并确认。** worker.execute 的终态回复进入 on_result，先持久化，再调用 ResultApplication.apply。worker 随后的 server.accept_result 进入 on_accept_result；接受完成后移除匹配的 current 条目并唤醒调度。业务回执和 Session 的传输 ACK 各自有独立的处理点。[终态处理](../../app/controler/workers/callbacks.py#L611) · [结果确认](../../app/controler/workers/callbacks.py#L671)

另外几条路径与普通执行共享同一连接：停止通过 worker.stop、StopResult、server.accept_stop 完成；重连按数据库和 worker journal 决定恢复、重放或拒绝；推理槽单独收发 worker.infer 和取消消息。poll 还负责协调工作区增配、skill 配置同步和 Amp thread 归档。这些都是讨论职责范围时需要算入的实际交互。[停止](../../app/controler/workers/callbacks.py#L280) · [重连](../../app/controler/workers/callbacks.py#L1008) · [推理](../../app/controler/workers/callbacks.py#L416) · [连接维护](../../app/controler/workers/callbacks.py#L301)

## 第一步展开：worker 在注册时上报什么？

每次连接打开，worker 的 `WorkerStateCallbacks.on_opened()` 从本机组装两份列表，随后构造第一条 `Register`。控制端的 `ServerCallbacks._inventory()` 消费这两份列表。[发送入口](../../app/worker/transport/state.py#L181) · [接收入口](../../app/controler/workers/callbacks.py#L219)

| 列表 | 来源 | 一条记录表示什么 |
|---|---|---|
| `inventory` | 支持执行的 worker 调用 `RepositoryWorkspaces.inventory()`，从 worker 根目录下的 `worker.sqlite3` 的 `kv` 表加载已登记的工作区清单。仅支持推理的 worker 则构造一个固定默认槽位。 | 每项含槽位 ID、仓库、代次、绑定的 Flow ID。默认推理槽位的仓库为空；仓库槽位若尚无已登记的目录身份且没有绑定，则此次略过。[清单读取](../../app/worker/execution/workspaces.py#L96) · [库存生成](../../app/worker/execution/workspaces.py#L188) |
| `recoveries` | worker 启动时从本机 SQLite 的 `executions` 表重建按 Flow 管理的执行对象；同一进程重连沿用现有对象。握手先核对确认状态，再从仍有记录且尚未确认的执行中提取 `RecoveryDescriptor`。 | 每项带 Job ID、分配 token 和本机记录的执行阶段，还可带结果摘要、停止请求 ID 等。对于 started 状态，另结合本机执行器是否仍活跃。已完成但结果尚未确认的 Job 也可能上报。[启动时恢复](../../app/worker/runtime.py#L241) · [执行记录与摘要](../../app/worker/state/execution.py#L55) · [执行器状态](../../app/worker/execution/lifecycle.py#L179) |

**为什么分页？** 协议规定每页的 `inventory` 和 `recoveries` 各自最多 32 项。工作区数和待核对执行数独立增长，分页让单条注册消息的条目数有界。worker 先按 32 项拆库存，在最后一个库存页附上第一批恢复记录，再为剩余恢复记录单独分页。控制端也在每页内先处理库存，再处理恢复记录，所以作出恢复决定前已有全部上报的工作区身份。[每个列表的上限](../../app/contracts/protocol.py#L903) · [分页顺序](../../app/worker/transport/state.py#L200)

例如，含默认槽位在内共有 33 个工作区、2 条恢复记录。首包 `Register` 带 32 个工作区、0 条恢复记录，末页标记为假。控制端回 `Registered(ready=False)`，worker 随即发一条 `Inventory`，带剩余 1 个工作区和 2 条恢复记录，标记 `inventory_complete=True`。控制端处理完这一页，才用全程累计的 Job ID 检查是否有已占槽却未上报执行日志的 Job，并在核对完成后回复 `Registered(ready=True)`。如果两份列表各自都能放进第一页，这次握手只需一来一回。[下一页触发条件](../../app/worker/transport/state.py#L274) · [末页核对](../../app/controler/workers/callbacks.py#L253)

### _inventory 的三个边界问题

**1. 握手后的库存有什么用？** 首包由 `on_opened` 交给 `_inventory`，后续所有 `Inventory` 经 `on_message` 进入同一方法。已就绪的 worker 收到 `worker.provision` 后，会先上报最新库存（可能只成功增配了一部分），再返回 `ProvisionResult`。控制端靠 `report_workspace` 将新目录登记到当前连接代次，领取事务才有对应的槽位可选。增配回复本身不登记槽位。[运行中上报](../../app/worker/transport/state.py#L505) · [接收入口](../../app/controler/workers/callbacks.py#L517) · [库存写入](../../app/persistence/workers.py#L94)

三个阶段判断分别保护不同动作：第 226 行拒绝运行中夹带恢复记录的消息，发生在任何库存写入之前；第 229 行只在握手期间跨页查重，运行中的全量上报允许已有目录再次出现；第 235 行在运行中库存写入后唤醒调度并返回，跳过恢复、末页核对和 Registered 回复。重构可以在入口区分“注册页”和“运行中库存更新”，共用逐项登记；两条路径的校验顺序仍须保留。[三个分支](../../app/controler/workers/callbacks.py#L223-L237)

**同一注册过程中，重复一项库存能否直接去重？** 目前按 `workspace`（槽位 ID）判重，同页和跨页都适用。只要 ID 再出现就拒绝握手，即使两个条目完全相同。从容量计算看，接受完全相同的条目是可行的：对同一个 worker 和槽位，存储层按 `(worker_id, workspace)` 更新已有行的 `inventory_epoch`，不会产生第二个可领取的目录。当前规则额外约束了 worker 发来的清单：同一次快照中一个槽位只能出现一次。[握手查重](../../app/controler/workers/callbacks.py#L228) · [存储层校验和写入](../../app/persistence/workers.py#L94)

讨论中的选择是允许相同条目重复，同时拒绝同一 ID 的矛盾描述。例如两个条目把槽位 X 分别归到仓库 A 和 B，若只凭 ID 跳过第二项，就会掩盖冲突。若要区分两种情况，可以在这次握手中按 ID 保存首项再比较完整条目。现有集合只保存 ID，同时承担末页核对默认槽位的用途。此建议仅针对库存条目；一页还可能携带独立的恢复记录和末页标记，应继续处理。[末页检查](../../app/controler/workers/callbacks.py#L238)

**2. 为什么调用 notify_jobs？** Runtime 将它绑定为本进程的 `Gateway.wake_all`。运行中每处理一页库存（第 236 行），以及握手末页置为就绪并发布推理能力后（第 262 行），都提醒当前已发布的会话提前轮询。前者可能新增可用目录，后者可能新增可用执行者；中间注册页不会触发这里的通知。周期轮询仍可发现这些变化，增配回复的处理也会唤醒本连接。这里广播的作用是降低发现延迟；现有代码没有比较库存是否实际改变。是否需要每页唤醒所有连接，是与库存写入正确性分开的调度问题。[接线](../../app/controler/runtime.py#L157) · [广播](../../app/communication/gateway.py#L90) · [定时轮询](../../app/controler/workers/callbacks.py#L347) · [增配完成](../../app/controler/workers/callbacks.py#L378)

**3. receipt_request 查的是什么？** 它按 worker ID 和停止请求 ID 从 `execution_stops` 读取原始 `StopIntent`，返回一条记录或 None；查询本身不写状态。`_inventory` 先按 Job ID 查这个 worker 未确认的停止请求，未命中且恢复记录带有 `stop_request_id` 时才做第二次查询。第二次查询没有状态过滤，所以能取回已确认的请求。例如控制端已确认停止，但断线时 worker 还留有未获最终确认的停止回执；重连可以沿用原请求和凭据，经 `_begin_stop` 对账。两次都没找到则走普通的 `_recover`。[两个查询的 SQL](../../app/persistence/stops.py#L103-L117) · [调用分支](../../app/controler/workers/callbacks.py#L239-L252) · [回执丢失的重连场景](../../tests/test_stop_protocol.py#L591)

## 讨论的起点

当前实例同时掌握两件事：**这条连接下一条业务消息是否有效**，以及**何时调用存储和工作流服务推进 Job**。例如收到 Started 时，前者要看本连接的 starting 和 token，后者要核对数据库中的分配后写 started_at。梳理重构边界时可以逐条问：谁需要读这份状态，谁有权写它，断线后由谁恢复？这比先按方法名拆类更容易发现真正重复的判断。[连接内检查与持久化调用](../../app/controler/workers/callbacks.py#L597)
