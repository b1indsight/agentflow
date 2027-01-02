# 从异常现象找到负责的模块

给 Issue 加了标签，却没看到 PR。先找到最后一个已经成功的动作，再沿下一行查下去。一次投递、一次任务分配和一次 GitHub 写入使用不同标识。

| 最后看到的证据 | 下一步查哪里 | 用什么关联 |
| --- | --- | --- |
| GitHub 返回投递结果 | [HTTP 入口](../../app/controler/http/api.py)与[收件箱](../operations/webhook-inbox.md) | 投递 ID、事件类型、仓库 |
| 收件记录已完成 | [事件映射与授权](../../app/controler/github_sync/triggers.py)与[创建事务](../../app/controler/workflow/creation.py) | 仓库、Issue、Flow ID |
| Flow 已排队 | [分配存储](../../app/persistence/assignments.py)与[协调器](../../app/controler/workflow/coordinator.py) | Attempt、Job、Worker、工作区代次 |
| Worker 仍在重试连接 | [连接客户端](../../app/worker/transport/client.py)判断升级阶段，[日志出口](../../app/telemetry/logging.py)过滤诊断字段 | [重连警告](../operations/observability.md#worker-重连警告)中的阶段、异常类别和错误码 |
| Worker 已接单 | [执行器](../../app/worker/execution/executor.py)与[本地记录](../../app/worker/state/execution.py) | Job 与本次分配身份 |
| 分支已经推送 | [Flow 工具](../../app/controler/workers/flow/service.py)与[结果应用](../../app/controler/workflow/results.py) | 远端 SHA、调用回执、交付版本 |
| GitHub 已有 PR | [交付生命周期](../../app/controler/workflow/lifecycle.py)与[评审循环](review-loop.md) | PR 号、当前提交、反馈版本 |

[AssignmentStore.scheduling_snapshot](../../app/persistence/assignments.py) 按一批 Flow ID 查询当前排队 Job、观测时间和各候选 Worker 的工作区容量。Controller 内部可用它区分目录不足、已有绑定、执行占用与后端不匹配。ConsoleStore 向详情和搜索返回 `scheduling.state` 和 `scheduling.reason`，有资源评估时还返回等级、降级标记和匿名候选分数。该查询不预留目录，领取时仍在锁内检查。

[WorkerRegistration](../../app/controler/workers/registration.py) 将注册消息中的 `execution_limit` 交给 WorkerStore 按连接更新。AssignmentStore 在同一领取事务内锁定 Worker，检查所有仓库的执行占用，再为新任务或续办占用目录。诊断用相同口径提供整机 `execution_used` 和 `execution_limit`，保留目标仓库的 `executing`。只有其他领取条件都满足时才报告 `worker_full`。有其他合格 Worker 可领时仍为 ready。

## 包依赖边界

[领域层 `domain`](../../app/domain)定义 Flow、Attempt、Job 的含义，以及给定一组事实后可以做什么决定。它不用连数据库，也不需要知道 GitHub 的网址。[契约层 `contracts`](../../app/contracts)约定两端能交换哪些任务、结果和会话数据；[通信层 `communication`](../../app/communication)负责把这些消息送到正确的连接，把回复配回原来的请求。传输成功只能说明消息送达，不能替代业务层的交付确认。

真正组合这些能力的是[控制端 `controler`](../../app/controler)。它一侧依赖[持久层](../../app/persistence)提交本地事务，另一侧依赖[GitHub 客户端](../../app/github)访问安装了 App 的仓库。[工作端 `worker`](../../app/worker)隔着连接接任务，不直接改业务表。这个分工也由[包依赖测试](../../tests/test_boundaries.py)约束。

哪些模块还不能按「高层导入底层」排列，见[反向导入清单](import-direction-audit.md)。

Worker 根据持久 journal 停止执行，或用 `not_received` 确认未接单。控制端接受 `not_received` 后不再为这笔分配派发 stop。详见[停止确认](../operations/cancel-drain.md#停止确认)。

编码 Agent 由 Attempt 持有。创建或重新开工时明确选择的 Agent 随 Attempt 保存；未指定时，控制端在首次领取编码作业的事务里固定该 Worker 的控制台默认值或启动默认值。控制端按这个值选编码模型与推理强度，Worker 根据自己的授权列表选择适配器。任一 Flow 的选择均不修改 Worker 的进程默认值；Agent Worker 承接推理任务（含合并了可选 Skill 选择的启动命名推理）时同样跟随该 Flow 当前 Attempt 的 `coding_agent` 及对应后端的工具模型，仅在缺少 Flow/Attempt 归属或该 Worker 未授权该后端时回退到 Worker 排名第一的后端。

### 取消与回收进度

[GitHub 事件处理](../../app/controler/github_sync/triggers.py)保留启动与讨论同步。主动取消由管理 CLI 或控制台提交，[工作流](../../app/controler/workflow/service.py)在锁内校验 Attempt，并将主动放弃与 PR 关闭分开记录。合并和结果对账仍由交付生命周期处理。

[Worker 心跳](../../app/worker/transport/state.py)携带停止诊断。[停止存储](../../app/persistence/stops.py)核对当前连接、分配和工作区代次，保存最近观测并通知详情刷新。诊断没有续租、确认或释放权限。[进度查询](../../app/persistence/cancellation.py)读取当前轮的业务结论、停止意图、结果、远端写入与绑定，分别供 CLI 和控制台展示。控制台只接收公开进度。只有[绑定释放事务](../../app/persistence/flows.py)能推进槽位代次。

### 运维命令读取 Flow

[`agentflow flows`](../../app/cli.py#L149) 调用 [FlowStore.list_flows](../../app/persistence/flows.py#L558)。持久层按 ID 降序和可选的未归档条件查询，从选中的 Attempt 取得修订次数和 PR 号，跳过正文。多读的一行只用于判断能否续读。`FlowListPage` 返回本页摘要和末条展示记录的 ID，末页游标为空。CLI 负责[打印结果和下一页命令](../feature-walkthroughs/first-delivery.md#按页查看-flow)。

[全量账本校验](flow-ledger.md#查看历史和校验当前行)通过 `FlowStore.iter_flow_ids` 升序分批读取 ID，独立于展示页的大小和筛选。

### 全局未归档 Flow 配额

[FlowStore](../../app/persistence/flows.py) 在插入前、[ControlService.resume](../../app/controler/workflow/service.py) 在重置轮次前执行相同检查。所有写入端在事务内锁定 `runtime_settings` 单行并读取上限 N。随后用独立的 READ COMMITTED 查询判断第 N 个未归档 Flow 是否存在，找到即拒绝。只有管理命令 `agentflow flow quota` 需要精确统计全部未归档任务。锁一直保留到外层提交，涵盖首个 Attempt、可选 INITIAL 及 Agent 父子关系。归档提交自然减少用量。Worker 分配、已有任务续办与重试不取这把锁。

行锁只能串行化准入。REPEATABLE READ 等事务级快照可能仍然看到前一个事务提交前的用量。在同一条语句里先检查当前事务的 `transaction_isolation` 再决定是否锁行，避免旧快照遇到调额时先触发序列化失败。fork 预检用一条只读查询检查隔离级别和是否已满。只有 `read committed` 允许新增占用。其他值返回 `flow_quota_requires_read_committed`，不修改调用方的隔离级别。只读查询、归档和已有任务的正常重试不受此检查影响。

[Agent fork](../../app/controler/workers/flow/service.py) 在唯一截点确定后先检查余量，避免满额时提交摘要 Ask。摘要期间没有预留名额，最终创建仍需竞争。如果此时已满，保留已完成的独立推理记录，拒绝创建子任务。

升级时停用旧版 Controller 和管理 CLI，使用新版本初始化数据库后再开放写入。v3 增量更新为现有库添加默认值 20。已超限时保留全部任务，不强制归档。详见[配额演练](../feature-walkthroughs/first-delivery.md#确认全局剩余名额)。

### 跟踪一张任务卡，应该记住哪些编号？

先记 **Flow ID**，再分清要查的是哪次开工、哪份作业或哪张 PR。Issue 编号帮助定位仓库里的输入；控制台也能直接用一段文字创建 Flow，此时没有 Issue 编号。[Flow 的输入检查](../../app/domain/models.py)要求 Issue 编号和直接任务正文恰好二选一。两种入口都可以产生后续交付，届时从交付记录读取 PR 编号即可。

| 手头的问题 | 查哪个对象 | 它能回答什么 |
| --- | --- | --- |
| 原任务归档后又开工了，当前在做哪一轮？ | `Flow.current_attempt_id` → `Attempt` | Flow 保持同一个任务身份。Attempt 保存本轮交付与修订进度，网络重连无需更换 Attempt。 |
| 编码已经完成，为什么详情页还有待处理的工作？ | `Job` | 每份 Job 有自己的类型、分配和结果；可以分开查看只读命名、首轮编码及后续修订。收到结果和应用结果各有一个时间戳。 |
| 可以到另一台 worker 的同名目录继续吗？ | `FlowExecution` | 绑定同时记录 worker、仓库身份、位置及代次。路径字符串本身不能证明这个目录仍归当前任务。 |
| 链接里展示的 PR 属于哪次开工？ | `FlowDelivery` | 顺着 Attempt 查分支、提交和 PR 编号；旧 Attempt 的交付资料不应该充当本轮交付。 |

这些字段可以直接对照[开工与交付](../../app/domain/attempts.py)、[工作区绑定](../../app/domain/models.py#L179)和[作业模型](../../app/domain/models.py#L207)。举个有意把编号错开的例子：仓库 `octo/repo` 的 Issue 7 第一次交付到 PR 17，随后任务归档。重新开工后，原 Flow ID 不变，但新 Attempt 的当前 PR 为空，旧归档仍记录 PR 17。若只按 Flow ID 找到第一张 PR 就拿去更新，会把新工作写到旧交付上。[归档后重新开工测试](../../tests/test_console_archive.py)

包边界还有一个可观察的作用：**工作机可以读取任务数据而不加载数据库驱动**。[独立解释器测试](../../tests/test_boundaries.py)分别导入通信网关、worker 启动模块和 CLI，并在另一个示例中从 JSON 恢复仓库、Issue、PR 等资源。测试检查实际加载的模块，预期没有 `psycopg`、`githubkit` 和持久层。如果改一个共享数据结构却导致启动 worker 时需要数据库配置，应该先检查它的导入依赖，再排查连接地址。通信消息即使带有仓库和 PR 信息，也不因此拥有访问 GitHub 的凭据。

## 从收到通知，到允许执行

[通信身份契约](../../app/contracts/turn.py)用 `user:<sub>` 和 `flow:<id>` 表示用户和 Flow。控制台由 [Access](../../app/controler/access.py) 校验所有者邮箱并取签名声明中的 sub。[Flow 工具](../../app/controler/workers/flow/service.py)复核编码作业和当前分配后，从调用方取得 Flow、Attempt 和消息号。fork 保留调用请求的身份和接收方。工具参数只能指定 `notify`，其中的引用不提供权限。

[首次启动](../../app/controler/workflow/attempts.py)与[追加指令](../../app/controler/workflow/service.py)分别从创建活动及当前排队作业获取来源。[Worker](../../app/worker/execution/executor.py) 把 CodingTask.turn 的 JSON 放在指导区，与用户正文分开。协议 60 需要两端同时升级，旧持久化任务缺少 turn 时仍可读取。

[事件入口](../../app/controler/events/webhooks.py)先保留原始通知，再由[投递处理模块](../../app/controler/github_sync/triggers.py)识别它的含义：Issue 标签可能触发创建，评论进入反馈缓冲，合并交给生命周期处理。同一个通知可以多次送达；重复投递不会因此变成多项新任务。浏览器则经过[控制台 API](../../app/controler/http/console.py)校验登录身份和写请求来源，直接提出创建、补充指令或重新开工等命令。

两条路都需要[工作流服务](../../app/controler/workflow/service.py)判断当前 Attempt 能不能接受操作。比如人在工作端正忙时补充一条要求，服务可以先保存输入，等能派发时一起交付。收到浏览器请求与编码进程读到新要求并非同一时刻。[任务协调器](../../app/controler/workflow/coordinator.py)为已领取的 Job 准备具体输入，包括仓库、交付分支和本次执行配置；只有分配仍有效，工作才可发出。

### 一张收据跨过了哪些事务？

以 Issue 标签通知为例。[HTTP 入口 `webhook`](../../app/controler/http/api.py)检查原始请求体的签名、投递编号、事件名和 JSON 格式，把这次投递的编号、类型、正文及内容摘要交给 [`ServerRuntime.receive_webhook`](../../app/controler/runtime.py)。它等待 `WebhookStore.receive` 提交收件记录，再唤醒消费者。相同编号和内容重复到达不会重新启动处理；同一编号配上不同内容会被拒绝。数据库无法接收时返回 503，不向 GitHub 假报 202。[收件契约](../../app/persistence/webhooks.py)

接下来是**另一笔事务**。[`WebhookConsumer.sweep`](../../app/controler/events/webhooks.py)领取一条待处理记录，由 [GitHub 适配器](../../app/github/webhooks.py) 生成类型化事件，由消费者按类型映射到[业务目标](../../app/controler/github_sync/triggers.py)，登记 Skill 回调和控制台观测。只有认出符合条件的触发动作，才会进入创建任务的路径；路由成功与标记收件已处理一起提交。异常会回滚业务写入，由收件箱记录失败。唤醒 worker 的通知在提交之后发送，即使这次通知没送到，已经排队的 Job 仍在。[事务回滚测试](../../tests/test_webhook_inbox.py)

创建本身还有一层约束。[`ControlService.create_flow`](../../app/controler/workflow/service.py)接收仓库、安装身份，以及 Issue 编号或任务正文。在同一个事务中，[`FlowStore.create_flow`](../../app/persistence/flows.py)创建 Flow、首次 Attempt 及创建事实，随后 `JobStore.enqueue_job` 放入首轮工作。函数返回 `Flow`，不是执行结果；若该 Issue 已经有活跃 Flow，服务返回 `None`。读者在浏览器里再创建同一 Issue 时，[控制台入口](../../app/controler/http/console.py)会把这个返回值变成冲突，而不是再新增一张卡片。

**没看到卡片时，沿着投递编号查到业务事务为止。** [消费失败后重试的用例](../../tests/test_webhook_inbox.py)让消费者照常创建 `owner/repo` 的 Issue 7 任务，随即在提交前抛出异常。第一次扫描后，按 Issue 查不到活跃 Flow，按投递编号也查不到“已处理”标记，但收件记录还在，并保存了异常类型。恢复正常处理逻辑、等到可重试时间，再扫同一张收据，就能同时查到处理标记和活跃 Flow。这能区分收件失败（入口不应答应接单）与业务失败（控制端已经负责稍后处理）；后一种情况下从控制台手动创建新任务，反而会让人难以判断原通知后来做了什么。

[收件箱](../../app/persistence/webhooks.py)决定**哪条通知可以先处理**。先按收件序号非空、完成时间为空定位未完成收件，再检查状态。每次领取在同一条 SQL 中汇总阻塞目标。更早的阻塞项只拦截同仓库、同 Issue 或 PR 编号的后续投递，其他编号仍可参与队首选择。每个仓库优先保留正在处理的投递，队首退避时不能越过它。其他仓库可以并行处理。租约过期后可以重新领取，旧令牌不能再标记完成。[并发领取与阻塞重放测试](../../tests/test_webhook_inbox.py)

[消费者](../../app/controler/events/webhooks.py)单独调度清理。收件箱按完成时间分批清空正文、移除收件字段，保留已登记的业务身份。[收件运维说明](../operations/webhook-inbox.md)列出了保留期限和升级检查。

## 工作端怎样选目录、工具和模型

[Worker 配置](../../app/worker/config.py)默认允许原生工具执行。[运行时](../../app/worker/runtime.py)在授权开启时检查控制端凭据，并将授权值传给各适配器。显式关闭后，Worker 不上报原生推理能力，编码工具也会拒绝执行。控制端[内嵌的 Bub](../../app/worker/local_inference.py)始终关闭原生执行，只提供无工具推理。

启动检查和编码工具的环境过滤共用[变量分类规则](../../app/worker/workspace/credentials.py)。分类时忽略大小写，逐个检查原始变量，避免大小写不同的同名空值掩盖凭据。编码工具只继承允许传入的变量，保留原名和原值，再按本轮任务注入专用凭据；任务输入图片在[编码 Agent 基础模块](../../app/worker/agents/base.py)中按调用落盘，与工作区凭据解耦。

工作端上报的是具体[工作区库存](../../app/worker/workspace/workspaces.py)。控制端在[领取事务](../../app/persistence/assignments.py)中保存 worker 身份、位置和该次绑定的代次。后续修订由原位置继续，另一项 Flow 则可以用同机其他位置。代次用于区分同一路径先后两位使用者：旧任务迟到的结果不能仅因目录名相同就被接纳。工作区底层 VCS 子进程与共享孤立裸仓归口至[VCS 命令层](../../app/worker/workspace/vcs_cmd.py)，种子刷新、清洁、对齐与检出归口至[检出模块](../../app/worker/workspace/checkout.py)，上下文快照、推送结果校验与本地合并冲突探测由[VCS 核验模块](../../app/worker/workspace/vcs.py)负责（共置 `jj + git` 仓库同远端分支在单次 `verify_pushed_outcome` 内只执行一次 `git ls-remote`）。

[执行器](../../app/worker/execution/executor.py)通过同一个[编码接口](../../app/worker/agents/base.py)启动或恢复 Codex、Amp、Agy。新会话使用本次任务指定的编码设置，恢复已有会话不会把后来的全局默认设置强加给它。

[WorkerRuntime](../../app/worker/runtime.py) 为三个驱动注入同一个[启动器工厂](../../app/worker/agents/cli_launcher.py)。每次开始或恢复调用时，`CliCodingAgent` 根据工作目录和调用模式绑定一个独立的 `CliLauncher`。三个驱动按 `CliRunContext.access` 设置原生工具权限，再通过本次调用的启动器运行命令。共享 Agent 不保存任务目录或本次授权。

启动器在每次启动前将最终命令、绑定目录和 [Worker 权限](../../app/worker/permissions.py) 交给[平台兼容层](../../app/worker/sandbox/__init__.py)，把返回的命令交给[进程执行模块](../../app/worker/agents/cli_process.py)。当前默认策略为 `FULL_ACCESS`，兼容层原样返回命令，不增加系统隔离。受限策略在清空旧进程记录前被拒绝。模型目录查询、用量查询、Amp 线程维护与附件下载、Bub 继续直接使用进程执行模块。

工作区准备和独立推理共用[单轮 Ask 输入输出](../../app/domain/ask.py)。输入包含消息、可选的输出 Schema、字节预算和超时。输出通过请求 ID 和摘要关联输入，`parse_for` 检查字节数并按需严格解析 JSON，字段语义由调用方校验。独立 Ask 的 `StandaloneAskInput` 要求有限超时，`StandaloneAskOutput` 检查输出是否匹配本次请求。[工作区准备](../../app/worker/execution/preparation.py)根据本地技能快照组装提示词，使用[带图片和会话标识的扩展协议](../../app/contracts/protocol/ask.py)。两条路径在 Agent Worker 中共用[单轮执行入口](../../app/worker/execution/ask.py)，统一传递模型设置、输出上限和超时，并关联请求与结果。独立推理保留消息角色，不传工作区上下文。工作区准备使用原始提示词、图片和技能目录，临时 Schema 文件写在仓库外。

协议 v72 中，工作区准备和独立推理都通过 [JobStore.enqueue_ask](../../app/persistence/jobs.py) 入队。原始输入冻结在 `jobs.payload.ask`，失败消费状态记录在 `jobs.failure_consumed`。详见[两类 Ask 的验收表](ask-acceptance.md)。调度器选择槽位后，控制端在派发队列中登记同一种执行记录。两类任务的调用 ID 都由 Job ID 和分配令牌生成。独立 Ask 在 `jobs.budget.invocation` 中记录请求 ID 和超时，结合冻结输入还原本次调用并校验回执。旧格式由[离线迁移脚本](../../scripts/migrate_ask.py)一次性转换。控制端通过 [worker.execute 和 worker.stop](../../app/contracts/protocol/execution.py) 派发和停止任务。

- [工作区准备](../../app/worker/execution/preparation.py) 需要 Flow、Attempt、仓库和工作区代次。Worker 写入执行日志并确认启动，停止时提供写入进程已退出的证据。控制端验证 `PreparationOutput` 后推进工作流。
- 独立推理占用默认槽位。两类 Ask 在领取时计次，启动和心跳续租。模型执行超时从调用开始计算。普通失败直接结算。停止时 Worker 等待清理完成后提供退出证明，双方确认回执。调用方可以等待结果，也可以在下一轮扫描中按原请求取回结果。

[Worker](../../app/worker/transport/state.py) 通过同一个执行登记表维护心跳和终态发送。[控制端](../../app/contracts/receipts.py) 将业务终态写入 `ResultInbox`，在应用前核对分配身份和摘要。结算与槽位释放在同一事务中完成。断线恢复遇到已收取、尚未应用的回执时，保留回执供结果恢复流程处理。

共享 skill 由工作端后台同步，使用来源仓库单独的只读授权。`INITIAL` 阶段取当前来源最近成功发布的本地快照，固定该槽位的快照引用并立即链接不冲突的常驻项；随后同一工作区执行只读 `ASK` 准备作业（使用当前后端的工具模型设置，无推送凭据与 MCP），在同一回合内原地完成分支命名与可选 skill 选择并在本地建软链（已有分支且无可选 skill 时零模型调用短路）；`CODING` 阶段直接沿用已建好的链接，不再安装 skill 或调用选 skill 模型。同步时依据工作区链接、槽位固定引用和正在进行的安装回收旧版，至少保留一份快照，见[安装与回收逻辑](../../app/worker/workspace/skill.py)。

独立 Ask 可判断 PR 评审评论是在提问还是要求修改，无需占用原 Flow 的代码目录。[调度器](../../app/controler/workflow/job_scheduling.py)先在全局排好首次绑定的 Flow，再把本机获选的初始化任务与已绑定工作、重新绑定和独立 Ask 按创建顺序匹配各自的槽位。符合条件时优先使用控制端托管的 bub 推理 worker，也可以由支持推理的 Agent Worker（含仅执行推理的原生 Worker）在独立会话中完成；Agent Worker 优先按该 Flow 当前 Attempt 的 `coding_agent` 选后端并读取对应工具模型设置，缺失或未授权时回退到 Worker 排名第一的后端。如何由判断变成下一轮编码，见[评审循环](review-loop.md)。

### Codex 如何更新会话里的任务清单？

[执行器](../../app/worker/execution/executor.py)为每次 Codex 编码分配授予更新[本地清单](../../app/domain/steps.py)的权限。清单按 Flow 和 Attempt 隔离。[App Server 驱动](../../app/worker/agents/codex/app_server.py)通过实验性的 `thread/start.dynamicTools` 注册 `update_steps`。恢复线程可沿用已保存的工具定义。每次调用核对线程、回合以及当前分配的能力，只有有效的完整输入才会替换清单。仅回答和推理任务不获得该能力，交付成功后停止更新。

同一 Attempt 续跑时，[驱动](../../app/worker/agents/codex/__init__.py)从 [Worker 本地历史](../../app/worker/agents/history_store.py)倒序查找最后一次已确认的更新，校验调用 ID、参数与返回计数。用同一份清单初始化工具并写入本轮输入的上下文，保留用户请求原文。纠错和凭据刷新沿用内存中的清单。空数组表示已撤销，历史读取失败时记录诊断并继续执行。

工具通过 stdio 直接回复 Codex。现有[历史转换器](../../app/worker/agents/codex/converter.py)把完成的动态调用转成调用和结果两条记录。[控制台](../../app/controler/web/taskSteps.ts)从已读历史还原最近一次确认的清单，不另设进度接口或推送通道。详见[会话展示](../feature-walkthroughs/conversation.md#查看-codex-任务清单)。

### 编码尚未退出时，其他 Flow 如何读取进度？

[Worker](../../app/worker/transport/state.py) 先发送 `server.execution_started` 再启动执行。驱动发现原生会话后，Worker 在[本机 SQLite](../../app/worker/state/sessions.py) 按 Attempt 固定绑定。重连与续跑直接复用这条绑定。

控制端按 Attempt 向原 Worker 请求历史。Worker [转换条目标识](../../app/worker/native_history.py)后才发回结果。控制端无需等到编码结束就能同步已录制的记录。

[Flow 工具服务](../../app/controler/workers/flow/service.py) 根据当前分配和[控制端规则](../../app/controler/config.py)确定调用方可读范围。`search_flows` 和 `read_flow_history` 共用 [FlowReadScope](../../app/persistence/flows.py)，仅允许同一安装内的同仓库 Flow 和明确授权的目标 ID。历史读取每次复核来源时都会重新检查权限。Fork 仍限同仓库。[会话服务](../../app/controler/workers/conversation.py) 管理跨 Attempt 的后台同步分页和短期 MCP 游标。MCP 和 Fork 共用[已发布的 Attempt 快照](../../app/persistence/history_archive.py)。仅同步服务向 Worker 请求历史。MCP 和 Fork 在归档未就绪时立即报告不可用。查询不派发编码或推理任务。见[使用示例](../feature-walkthroughs/conversation.md#五在另一个-flow-编码期间查看进度)。

### 有 ID 的任务为什么还没有初始化作业？

[创建服务](../../app/controler/workflow/creation.py)在同一事务里创建 Flow 和首个 Attempt。[FlowStore](../../app/persistence/flows.py#L223-L248)按整数 ID 批量核对目标，插入时按声明顺序将 ID 转成字符串写入 `flows.depends_on TEXT[]`。[Flow 模型](../../app/domain/models.py#L117-L164)读取时还原整数。[JobStore](../../app/persistence/jobs.py#L234-L239)检查该 Flow 历次 Attempt 是否已有 INITIAL。依赖非空且从未有 INITIAL 入队时，创建与重开跳过立即初始化。[FlowStore](../../app/persistence/flows.py#L598-L624)按同一判据筛选等待中的 Flow，批量读取前置的交付、归档和更正事实。[数据库监听器](../../app/persistence/database.py#L444-L512)将 Flow 提交和监听重连统一发布为变更信号。创建、重开和归档路径只提交业务状态。

[主动放弃命令](../../app/controler/workflow/service.py)通过 [FlowStore](../../app/persistence/flows.py) 查找仍等待首次启动的下游。[数据库](../../app/persistence/database.py)按仓库与安装协调事务。带依赖创建和重开先取共享锁，主动取消先取排他锁，再统一按 Worker、Flow 顺序加锁。FlowStore 锁后复查等待路径，命令在根首次接受放弃时对每个受影响的 Flow 调用[统一收尾流程](../../app/controler/workflow/lifecycle.py)。所有结束意图共同提交，随后通知状态变化。调度和查询无需重放取消。

[控制台归档清单](../../app/controler/web/ArchiveTree.tsx)通过[同源接口](../../app/controler/http/console.py)提交根和当前 Attempt。[工作流层](../../app/controler/workflow/archive_tree.py)用 FlowStore 的创建树选择主动目标，排除已有结束意图的项和已合并的放弃源，再用同一套首次启动等待条件计算连带影响。单项、批量和预览共用工作流内部的 `ArchiveScope`，显式记录根、主动目标、等待者、跳过项、交付和跨界依赖。工作流在只读快照中解析预览范围，确认时在加锁后重新解析。控制台从 ConsoleStore 批量读取标题，组装 `/archive/preview` 和批量结果的响应。展示标题不参与摘要。两种范围都提交到 `/archive`，由 `ControlService.finish` 统一加锁、复核、收尾和通知。默认只检查根和等待链，保留详情响应。显式指定 `include_descendants=true` 时，还要锁定创建树和跨界关联、复验 `scope` 摘要，返回逐项结果。摘要不能授予操作权限。

[ServerRuntime](../../app/controler/runtime.py) 启动一个 [TaskScheduler](../../app/controler/scheduler.py)。每个名称对应一个独立协程，在同一个 serve 进程中串行执行该任务。[ScheduleStore](../../app/persistence/schedules.py) 只保存名称和下次 UTC 到期时间，读取后释放连接。首次等待一个周期，重启保留原到期时间，过期只补一次。成功或异常都从结束时重新计时。读取失败时暂停该任务，写入失败时重试同一个到期时间。

分配回收通过 [database_work](../../app/controler/tasks.py) 在线程中执行，保留 AssignmentStore 的事务和锁顺序。停机时等待线程结束再关闭连接池。业务提交和调度进度分开写，崩溃可能导致重放，见[接入与恢复演练](../feature-walkthroughs/recovery.md#定时回收与重启)。

[启动恢复](../../app/persistence/workers.py)持有 Worker 锁时，为旧版已分配、尚未获准执行且没有结果的工作区 Job 补上缺失的租约到期时间。到期时间取本次启动时间，重复启动保留原值。是否重排仍由[扫描事务](../../app/persistence/assignments.py)根据[恢复策略](../../app/domain/recovery_policy.py)决定，清理旧槽位时保留新连接状态。见[重连与扫描并发测试](../../tests/test_recovery_decisions.py)。

[Flow 调度](../../app/controler/workflow/scheduler.py)、结果恢复和周期评审仍使用 [periodic](../../app/controler/tasks.py)，前两项立即运行，评审先等待一个周期。Flow 调度在读取快照前订阅变更，执行期间收到的通知会合并为下一轮。等待超时后也会重建依赖图，以补偿丢失的通知或远端变化。见[并发恢复测试](../../tests/test_recovery_concurrency.py#L219-L265)。

[FlowSchedulingService](../../app/controler/workflow/scheduler.py#L41-L73)从本轮快照构建依赖图，隔离异常环并按拓扑顺序选出直接前置都已成功的任务。仅对选中任务分批核验共同基线。没有可领取的 INITIAL 就不会触发工作区需求。

[ConsoleStore](../../app/persistence/console.py#L226-L264)直接为列表、详情和 MCP 搜索组装等待原因。它按页读取活跃前置，在同一快照中批量取得当前页需要的交付和归档证据。MCP 搜索在授权快照内限定结果、阶段计数和分页上界，过滤子任务、依赖和等待原因中的未授权 ID。游标绑定查询条件、安装、仓库和授权目标集合。控制台与活动记录共用[分页和来源状态读取](../../app/persistence/console_page.py)。

查询、调度选取和锁后复核都使用[领域层的前置判定](../../app/domain/prerequisites.py#L59-L129)。查询只沿当前页可达的依赖[识别异常环](../../app/domain/prerequisites.py#L15-L39)，无需拓扑排序或调度器实例。Controller 将[基线失败记录的只读视图](../../app/controler/workflow/scheduler.py#L35-L38)传给 ConsoleStore。只有核验输入匹配且未过期时才显示该记录。前置均已成功而没有有效提示时显示 `checking`。读取等待原因不访问 GitHub，也不派发作业。

已交付 PR 的上游须实际合并且成功归档。所有上游成功后，控制端在事务外验证目标分支的同一提交包含全部合并 SHA，再锁定相关 Flow 并复核当前轮次与证据。[取得锁后重新查询](../../app/persistence/flows.py#L625-L635)该 Flow 的 INITIAL 历史，确保能看到等锁期间其他实例提交的作业。确认尚未放行后，持锁将携带已核验 SHA 的 INITIAL 入队并提交。重启时由这条作业证明已放行。无 PR 的显式成功结论不提供 SHA。见[并发与回滚测试](../../tests/test_flow_starts.py)。

### 有损 fork 怎样复用推理和创建流程？

[协议工具定义](../../app/contracts/protocol/tools.py)提供名称、输入模型、描述和可见范围。[Worker MCP](../../app/worker/execution/mcp.py)用同一张分配级工具表列举和调用工具，初始化时将 `@tool` 标记的处理方法及其交付锁、完成检查策略一起绑定到可见工具。普通工具默认使用实时调用。重复绑定或交付模型与处理方法不匹配时拒绝启动。[执行生命周期](../../app/worker/execution/lifecycle.py)在实时调用前后核对分配并直接向[传输客户端](../../app/worker/transport/client.py)传入已校验执行实例与租约，文件传输复用该租约不再扫描历史日志；传输客户端用请求声明的响应类型匹配回包，由响应模型解包。只有交付请求通过原有等待队列跨连接重发。[控制端路由](../../app/controler/workers/flow/routes.py)共享信息查询与合并的超时和写出检查，历史页面写出前还要复核调用方权限与分配令牌。

新增普通工具只涉及两个生产文件。在 [tools.py](../../app/contracts/protocol/tools.py) 声明输入、请求、结果和工具元数据，将普通查询或命令纳入 `ServiceQuery` 或 `ServiceCommand`，同步补齐输入与结果联合。在 [service.py](../../app/controler/workers/flow/service.py) 用 `@flow_handler(请求类型)` 标记同步服务方法。方法接收 `request`、`worker_id` 和 `connection_epoch`，在业务事务内检查调用权限。每条连接在接收消息前核对标记与协议声明并自动绑定。未标记的方法不会暴露。需要后端发现、历史读取或交付等专用流程的工具保留独立路由。见[绑定检查与连接隔离测试](../../tests/test_flow_search.py)。

[Worker MCP](../../app/worker/execution/mcp.py) 将 `fork_flow` 作为普通 [Flow 命令](../../app/controler/workers/flow/routes.py)发送。[控制端](../../app/controler/workers/flow/service.py)校验调用方与来源属于同一仓库和安装，再用[会话服务](../../app/controler/workers/conversation.py)直接读取当前 Attempt 的单个会话，分页沿用 Worker 游标。多条消息命中时只返回裁剪后的 `HistoryItem`，MCP 将它们展示为[候选列表](../feature-walkthroughs/conversation.md#四从已有会话创建独立-flow)。

截点唯一时，[历史整理](../../app/controler/workers/flow/fork_history.py)将脱敏后的 XML 交给独立 Ask。[JobStore.wait_for_job](../../app/persistence/jobs.py) 先登记等待者，再读取 Job 状态。[控制端共享监听器](../../app/persistence/database.py)接收 `job_finished_<schema 摘要>` 通知，按 Job ID 唤醒等待者，建立或恢复连接时唤醒所有等待者，防止漏掉已提交的结果。正文只从 Job 回执读取。

fork 与普通创建共用[创建事务](../../app/controler/workers/flow/service.py#L174-L217)，都向调用方的 `child_flow_ids` 追加新 ID。[事务加锁](../../app/persistence/database.py#L286-L320)先锁调用方的 Worker，再按 ID 升序锁定调用方和分叉来源，避免相互 fork 时反向加锁。复核调用方、源 Attempt 和工作区绑定后，[Attempt 存储](../../app/persistence/flows.py)读取同一工作区代次的成功初始化记录，用[回执解码器](../../app/contracts/receipts.py)核对任务、分配令牌及摘要。[VCS 模块](../../app/domain/vcs.py)统一校验提交标识，Worker 检出和复用工作区时还会核对指定提交。新 Flow 沿用源分支，仅使用已校验回执中的 SHA 固定提交。回执没有 SHA 时直接按分支初始化。创建完成后，原 MCP 调用返回 `flow_id`。

### 追踪一次 Flow 的所有执行

[FlowStore](../../app/persistence/flows.py) 创建 Flow 时生成符合 [OpenTelemetry 格式](../../app/domain/tracing.py)的 `trace_id`。新一轮沿用原值。普通 Job 和独立归档任务在入队时保存这个 ID。无所属 Flow 的 Ask 单独生成。追踪字段不参与分配校验、工作区授权、终态摘要或指标标签。

[执行请求](../../app/contracts/protocol/execution.py)携带 Job 的 `trace_id`。Worker 从工作区任务取 `attempt_id`，有归属的推理槽请求另带 `trace_attempt_id`，归档沿用原轮次。控制端按已验证分配取回 Job。两端按单条调用绑定日志上下文，同一消息批次内的不同任务相互隔离。[日志输出](../../app/telemetry/logging.py)对 JSON、文本和标准日志统一校验字段。详见[检索示例](../feature-walkthroughs/first-delivery.md#按-flow-追踪执行)和[恢复流程](../feature-walkthroughs/recovery.md)。

### 分到一个位置，不等于已经启动进程

1. **领取。** 控制端轮询时调用 [`JobSchedulingService.assign_job(worker_id, token, connection_epoch, execute=…, blocked_flows=…)`](../../app/controler/workflow/job_scheduling.py)。三个身份参数分别表示哪台机器、哪次分配、哪条连接。调度器先计算[首次工作区选择](#首次工作区选择)，再领取本机可执行的工作。工作区沿用原 Flow 的绑定，默认槽位可执行无需仓库的 Ask。返回 `None` 表示本次没有领到匹配的工作；返回 `Job` 只意味着分配已记录。
2. **准备与授权。** [`JobCoordinator.initialize_execution`](../../app/controler/workflow/coordinator.py)用该 Job 和同一组身份准备任务、模型设置和临时授权：`ASK` 读取工具模型设置且不签发 GitHub 推送令牌，`CODING` 读取编码模型设置并签发推送令牌。成功返回 `ExecutionInputs`，与 Job 一起入队；也可能返回 `JobState`，此时连接处理器应重新排队或结束这次准备，不能把状态值发给编码器。即便准备成功，发送前仍须经过 [`AssignmentStore.authorize_dispatch` 的调用点](../../app/controler/workers/assignment_dispatch.py)：准备期间收到的取消，不能因为参数已经组装好就被忽略。
3. **执行。** [`WorkerStateCallbacks.on_execute`](../../app/worker/transport/state.py)核对连接已就绪、调用编号与分配凭据匹配，再交给本机执行对象。重复送达且已越过接收阶段的分配不会再启动编码器。只有 INITIAL 可以调用 [`RepositoryWorkspaces.prepare`](../../app/worker/workspace/workspaces.py)，按日志绑定对齐仓库并安装常驻 Skill。工作区 ASK、CODING 和差异查询用同步的 `get(binding)` 打开就绪目录。两者都返回 `WorkspaceCheckout`，每次访问复核归属与基线，差异查询和 Git 身份配置在取得仓库锁后复核。
4. **调用编码后端。** [`WorkerExecutor.execute`](../../app/worker/execution/executor.py)按任务类型三路分发（初始化、只读 Ask、编码），接收可选临时授权、分配级执行上下文和工具调用接口，返回对应的 `ExecutionResult`。[编码提示词](../../app/worker/execution/prompts.py)按首轮、续接、修订及纠错组装，后端与历史读取器共用[消息封包](../../app/contracts/turn_content.py)。独立 Ask 在临时目录运行。工作区 Ask 只读运行并核验仓库洁净与 HEAD 未移动。编码任务在单循环中统一处理首轮启动/续跑与纠错重试，并在退出凭据脱敏作用域后补充差异与用量。合并后由[停止回执](../../app/persistence/stops.py)和结果记录决定何时释放工作区。[业务回调](../../app/worker/transport/business.py)接收 `worker.flow_archived`，在独立有界 `ConnectionTaskPool` 中执行 `WorkerRuntime.archive_session` 并回复结果（不占用 `Session._watches` 槽位），并在事件循环 `prepare()` 中纯内存核对待发工具调用。只有有效的 Amp 线程交给驱动归档，无需占用工作区。[`CodingAgent.start` 和 `resume`](../../app/worker/agents/base.py)只在调用方指定的目录运行后端；后者还需要明确的会话 ID。它们返回编码进程的结果，解释最终 JSON 是否满足业务契约仍是执行器的责任。

[`AskJobs.ask(task)`](../../app/controler/workflow/ask.py) 查找或登记独立 Ask。调用方指定 `wait=True` 时等待任务完成。默认情况下，排队中或执行中的任务抛出带 Job ID 的 `JobPending`，让扫描器先处理其他批次。下次以同一请求回来可读取保存的 `StandaloneAskOutput`。已结算的失败会以 `AskError` 返回，重新扫描不会再次请求模型。

[CLI 驱动](../../app/worker/agents/base.py)在 `CliCodingAgent` 上统一提供模板 `_run` 与共享 `_environment`，按固定顺序完成可信主机校验、后端会话 ID 校验、只读/无工具访问判定、临时目录创建、GitHub/MCP 凭据汇总（含 `include_mcp_token=False` 的 Agy 令牌脱敏）以及结果脱敏；Agy 会话 ID 校验统一归口至 [`agy/history.py:parse_agy_session_id`](../../app/worker/agents/agy/history.py)。模型目录、用量查询与编码执行共用[子进程管理](../../app/worker/agents/cli_process.py)，其清理收尾与历史写入统一复用[异步收尾原语](../../app/worker/async_utils.py)（支持取消时立即触发 `on_cancel` 中止事件）。目录命令与 Agy 用量查询丢弃 stderr，目录 stdout 上限为 4 MiB，总时限为 15 秒；正常退出也会清理进程组。Amp 驱动通过单遍增量解析器 `_AmpStream` 接入 `stream_stdout`（每行仅解析一次 JSON，不保留 8 MiB 全量 stdout 缓存），首行即验证并记录 `initialized_thread` 供取消或非持久失败补归档复用，续跑始终保留原线程。

[WorkerRuntime](../../app/worker/runtime.py) 作为装配根与执行/能力注册表复用一个执行器，负责环境校验、根锁与回调装配，并单向委托[传输客户端](../../app/worker/transport/client.py)管理 `Gateway`、WebSocket 重连、单源连接就绪态（[transport/framing.py](../../app/worker/transport/framing.py)）与出站服务端 RPC；工作区供给、技能同步与按值传入活跃执行 ID 的资源上报由仅在 `execute=True` 时挂载的[工作区回调](../../app/worker/transport/workspace.py)负责，采样调度留在会话状态层。[WorkerExecution](../../app/worker/execution/lifecycle.py) 持有本 Flow 的活跃运行对象（含运行期取消栅栏）、合并停止状态、工具请求队列和 [ExecutionState](../../app/worker/state/execution.py)。每次新分配建立独立上下文，记录调用用量，断线重连继续使用。推送凭据的脱敏范围随异步任务进入和退出；运行时、执行器、文件系统线程与 VCS 进程组的不可中断停机清理共用[异步收尾原语](../../app/worker/async_utils.py)。自更新模块[self_update.py](../../app/worker/self_update.py) 复用[releases.py](../../app/releases.py) 的固定仓库标识与有界 2 MiB GitHub JSON 拉取辅助。

### 一次派发的耗时在哪里查？

[遥测模块](../../app/telemetry/tracing.py)由控制端 HTTP 生命周期和 Worker CLI 分别启动。默认关闭。两端设置 `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` 为完整 OTLP/HTTP 地址（含 `/v1/traces`）后，`AGENTFLOW_OTEL_SAMPLE_RATIO` 按 Trace ID 控制根 Span 的采样比例，默认 1，范围 0 到 1。子 Span 沿用父级采样决定。设 0 时只传播未采样上下文，`OTEL_SDK_DISABLED=true` 则关闭 SDK。已有部署可在两端的 `OTEL_RESOURCE_ATTRIBUTES` 中指定相同的 `deployment.id` 或 `deployment.environment.name`，仅接受字母、数字、点、下划线和连字符，最长 128 字符。未提供时省略。

按部署和 `agentflow.flow_id` 过滤，再按 `agentflow.attempt_id`、`agentflow.job_id` 及派发次数 `agentflow.dispatch_attempt` 核对。日志中的 `trace_id` 就是 OpenTelemetry Trace ID。同一 Flow 的每次派发都以新的根 Span 开始，控制端和 Worker 分别由 SDK 在本地生成 `span_id`。沿 `agentflow.dispatch → execute → result.send → result.receive → result.apply` 查看各阶段。确认请求的 `result.accept` 也来自本次回传。应用返回后才记录 `agentflow.result_state`，执行失败与应用失败可分别判断。[并发重连测试](../../tests/test_workspace_dispatch.py)核对相邻 Span 的父 ID。

同进程调用 `execution_span("固定操作名", job=job)` 继承同一 Trace 下的当前 Span。没有 Job 时从所属 Flow 或执行记录取 `trace_id`、`flow_id`、`attempt_id` 和 `job_id`。跨进程发送只取 `current_traceparent()`，接收为每项传 `parent=remote_parent(value)`，父级缺失、无效或属于其他 Trace 时，按持久化身份开始新的根 Span。异常退出标记 ERROR，省略异常正文和堆栈。日志仅在当前 Span 已采样且归属一致时补充 `span_id`。

[活动存储](../../app/persistence/activity.py)写入新事实时开启 `agentflow.transition`，在读取活动版本时同时取回 Flow 的 `trace_id`，即使当前没有父 Span 也能关联同一 Flow。[数据库事务](../../app/persistence/database.py)在保存点释放时把尚未结束的 Span 交给外层，最外层提交后才标记 `agentflow.committed=true`。回滚只结束相应范围的 Span。查看[账本回查](flow-ledger.md#按版本查看状态和触发来源)和[事务测试](../../tests/test_flow_replay.py)。

[控制端](../../app/controler/runtime.py)调度 Prometheus 指标轮询，等待正在进行的数据库读取结束后再停机。[指标采集器](../../app/telemetry/metrics.py)缓存最近一次成功结果，抓取时只访问内存。全系统快照由[诊断入口](../../app/persistence/diagnostics.py)独立读取，不使用指标缓存。

每个进程的后台队列最多保存 2048 个 Span，每批最多 128 个，调度间隔 1 秒，HTTP 超时和停机等待各 2 秒。留意 `trace_setup_failed`、`trace_queue_full` 和 `trace_export_failed`。丢弃或导出失败不触发业务重试。见[批量导出、日志隔离和队列拥塞测试](../../tests/test_observability.py)。

### Worker 重连后，谁决定如何接回执行？

每条连接按 Job 保存关联执行、上报令牌、授权、会话上报状态、停止任务和两种待确认请求，并在发送会话或终态前核对 `job_id` 避免同 Flow 换单错配。校验错误按连接 epoch、方法和消息 ID 匹配。结果先获确认时继续等待停止确认。Runtime 优先命中内存分配（重启恢复先校验固定根目录身份，再回退到单条标量 SQL `flow_for_job`），读取的[执行记录](worker-storage.md)仅供同一次同步确认使用，完成任务写入的终态也保留在这份记录上；跨异步等待后重新读取。


[ServerCallbacks](../../app/controler/workers/callbacks.py) 为同一连接分别装配 [WorkerRegistration](../../app/controler/workers/registration.py) 和 [WorkerRecovery](../../app/controler/workers/recovery.py)，两者共享同一个 `WorkerStore`。注册层负责库存分页、跨页查重、默认工作区校验和就绪发布。`ServerCallbacks` 在注册层记录每页库存后，将执行记录交给恢复组件。末页先验证默认工作区，再核对缺失日志，最后发布就绪并发送注册回复。注册回复的 `recoveries` 为空，逐项的 `RecoveryResult` 留在控制端。

[WorkerStateCallbacks](../../app/worker/transport/state.py) 收到注册成功回复后核对原分配令牌和当前日志，先发送各执行器的心跳和待确认结果，再开放凭据续期等业务请求。控制端在首条有效消息到达时调用 `WorkerRecovery.synchronize`，优先处理停止，按持久化证据接回原执行或核验已应用结果。[派发队列](../../app/controler/workers/dispatch_queue.py)为等待首条心跳或结果补传的 Flow 保留队列位置，阻止当前连接抢先接收同一 Flow 的推理，其他符合条件的 Worker 仍可接收该推理。保留位置不授予执行权限。两端需协调升级，旧 Worker 会等待逐项许可。

[Gateway 安装断线清理回调](../../app/communication/gateway.py#L60-L67)后，`ServerCallbacks.on_opened` 在首批上报前建账。每份账单对应一个 Worker 和连接 epoch，以 Job ID 和分配 token 区分每次分配。`ServerCallbacks` 通过 `RecoveryTransport` 提供停止握手、拒绝消息和结果路由。消息校验通过后直接调用 `update`，轮询时调用 `reconcile_due`。即使建账失败，`on_closed` 也会清空对账单并通知注册层按 epoch 处理断线。[AssignmentStore](../../app/persistence/assignments.py) 继续在事务中裁决重排和恢复，后台扫描负责超时处理。见[重连流程](../feature-walkthroughs/recovery.md)。

### 一个 Flow 为什么在首轮编码前先跑 `INITIAL` 和 `ASK`？

工作区初始化（`INITIAL`）负责检出目标分支与链接常驻 skill；随后的只读准备作业（`ASK`）在同一工作区目录中为首轮编码确定标题、分支名和可选 skill 链接。沿着[单次 Ask 命名与派发测试](../../tests/test_coordinator.py)看完整链路：`INITIAL` 完成后控制端优先复用首次调度时冻结的任务正文，无快照时读取正文，再入队 `JobKind.ASK`（需要命名时记入 `flow.title_job_id`），以该后端的工具模型设置且不附带推送凭据下发给同一工作区。Worker 在本地读取可选 skill 候选，必要时运行只读 Ask 回合产出标题、`branch_slug` 及选中的 `skills` 并在本地建链，随后仅把 `AskResult.output` 回传控制端。控制端校验远端分支可用性后原子写入标题并入队 `CODING`。若 `ASK` 失败，[失败重试测试](../../tests/test_coordinator.py)验证 Flow 转入 `blocked`，显式重试直接基于同一工作区重跑 `ASK` 而无需重建工作区。

## 从本地提交，到 GitHub 上的一张 PR

首轮编码可以通过[本地工具接口](../../app/worker/execution/mcp.py)申请开 PR，也可以请人补充输入。工作端核对 Git 或 jj 的实际提交和远端分支；[控制端工具服务](../../app/controler/workers/flow/service.py)记录意图，[结果处理](../../app/controler/workflow/results.py)结合最终结果决定哪些操作可以生效。GitHub 评论、开 PR 等写入由[远端操作模块](../../app/controler/workflow/effects.py)完成。这样既不用把 App 私钥放进编码环境，也能在响应丢失时回头查清发生过什么。

这一段有三个容易混用的返回值。**工具回复**来自 [`FlowToolService.execute(request, worker_id=…, connection_epoch=…)`](../../app/controler/workers/flow/service.py#L246)，回答这次 `flow.open_pr` 请求是否被接纳。

只读的 [`search`](../../app/controler/workers/flow/service.py) 则从活跃首轮分配推导允许搜索的 Flow，返回一页结果或错误。它不会完成交付。**执行终态**由 [`ExecutionState.complete`](../../app/worker/state/execution.py) 把编码结果或异常连同 Job ID 和分配凭据写入本地日志。**业务结果**由控制端依据已接收终态处理；若没有这最后一步，不能据工具回复或本机日志宣布 PR 已经出现。

细看最后一步：[`WorkerCompletion.receive_result`](../../app/controler/workers/completion.py)核对回复属于哪次执行，调用 [`AssignmentStore.record_assignment_result`](../../app/persistence/assignments.py#L610)。相同摘要重传得到 `pending` 或 `applied`，取决于是否已经处理；同一分配交回不同摘要得到 `conflict`，不覆盖旧结果。接下来 [`ResultApplication.apply(job_id)`](../../app/controler/workflow/results.py#L133)提交本地变化，或让未完成的远端操作留待恢复。已处理的 Job 返回保存的 `JobState`；仍须等待时抛出 `ResultPending`。恢复循环继续处理**这个 Job ID**，不会创建第二个编码任务。

[WorkerCompletion](../../app/controler/workers/completion.py) 与恢复和心跳路径共用 `WorkerRecovery.verify_stored_result`，核验持久化结果和分配身份。它负责准备结果与停止确认，并在发送成功后复核原记录，决定是否释放。执行被拒绝且失败结果已提交时，也由它复核原记录并决定是否保留并发登记的停止请求。消息收发、回复路由和 [CriticalReplies](../../app/controler/workers/replies.py) 的缓存重放由通信层负责。

[AssignmentDispatch](../../app/controler/workers/assignment_dispatch.py) 每条连接一个实例，与 WorkerRecovery、WorkerCompletion 共用同一条执行记录。ServerCallbacks 选择队首并负责公平调度、协议关联、路由、发送和唤醒。AssignmentDispatch 在授权后轮转队列并准备请求，收到 Started 后先提交启动记录，再通知 Workflow、更新执行状态和恢复记录。启动前拒绝若遇到取消，交回待停止请求，由 ServerCallbacks 发起停止。失败结果提交后，AssignmentDispatch 复核连接和任务身份，再交给 WorkerCompletion 释放原执行。

[DispatchQueue](../../app/controler/workers/dispatch_queue.py) 按 Flow 排队、轮转各队首，用 Job ID 和分配令牌索引同一条执行记录。只有原对象才能出队。单条 `Execution` 维护派发、启动、停止和回执状态。恢复占位可以先于 Job 或 Stop 建立，后续绑定保留原有顺序。

**准备开 PR 以后，有三种不同的现场。** 可先看编码结果，再看控制端还缺哪种 GitHub 回执：

1. 工具已经接纳开 PR 意图，编码器最终却以退出码 1 结束。[首轮失败用例](../../tests/test_coordinator.py)得到失败的 Job、仍为 `opening` 的交付记录和空的开 PR 调用列表。控制端再次应用结果仍然返回失败。维护者可在本地活动里用 Job ID 找到退出码，不必从交付状态推测模型是否成功。
2. PR 已经创建，请求评审人时 GitHub 明确拒绝请求并返回 429。[必要操作重试用例](../../tests/test_result_recovery.py)首次应用后仍为 `opening`，`result_applied_at` 仍为空。退避后控制端完成缺少的邀请，交付进入 `open`。此后重复应用，原始结果摘要、接收时间都不变，开 PR 总数仍是一张。遇到这种状态，查控制端的远端操作记录，比让 worker 再次推送分支更有用。
3. PR 已经创建，失败的只是展示用的状态标签。[标签失败用例](../../tests/test_result_recovery.py)让读取或写入标签出错，预期 Job 完成、Flow 进入评审，交付仍记 PR 17。具体错误留在标签操作上，状态为 `skipped`。若仅从仓库看不到预期标签就判定“没开 PR”，会漏掉数据库里已确认的交付。

## 本地合并检查

[编码执行器](../../app/worker/execution/executor.py)为每个任务创建一次性[合并检查](../../app/worker/execution/merge_check.py)。首次交付在 open_pr 固定提交前调用，已有 PR 在执行器核验推送后调用。检查状态和冲突提示只留在 Worker 内，控制端沿用原交付协议。

## 4.7 Store（PostgreSQL）

一笔本地事务可以同时写入 Flow、Attempt 和首个 Job。若入队失败，不能留下半个任务。远端创建 PR 无法随数据库一起回滚。控制端需要保存计划、核对远端效果，并区分「尚未发出」与「已发出但没有收到响应」。[事务测试](../../tests/test_workflow_transactions.py)和[故障恢复测试](../../tests/test_result_recovery.py)分别覆盖这两条边界。

### PostgreSQL 里保存的是哪一种历史？

[数据库模块](../../app/persistence/database.py)管理共享连接池和事务；服务按职责使用具体仓储。在同一事务里，可以把阶段变化写入 `flows` 并追加一条解释变化的[Flow 事实](flow-ledger.md)。Job 的结果、工作区的占用和 GitHub 写入回执另有记录，不靠解释一段活动文本来决定是否重试。管理命令和测试可通过聚合的 [Store](../../app/persistence/store.py)访问这些仓储。

控制台看板和「会话」页都能读数据库里已发布的记录。后台同步尚未采集的编码对话时，控制端才需要联系原 worker，因为原始会话保存在执行机器上。见[会话查询](conversation-api.md)。

**读取历史时，先按记录的用途选择入口。** 要解释“为什么从评审转入归档”，从 Flow 事实及对应 Attempt 查起；要解释“GitHub 已经有评论，为什么修订还没有完成”，应查 Job 和远端操作。比如[最终提交中断的用例](../../tests/test_result_recovery.py)让评论先成功，再在本地完成 Job 的事务中抛错。回滚后评审记录保持原样，Job 的应用时间为空，但评论操作已有成功回执。控制端再应用原结果，便能填上完成时间；GitHub 上还是一条评论，数据库也没多出一份修订 Job。若只看一张表，就无法区分“还要发评论”和“只要完成本地记账”。

要查编码者当时说了什么，先查 Attempt 和执行它的 Worker。[查询服务测试](../../tests/test_conversation_proxy.py)覆盖了工作区释放后的读取。控制端仍可向原 Worker 请求该 Attempt 的历史，已经发布的快照在 Worker 离线时也可读。

[Runtime](../../app/controler/runtime.py) 将 PR、CI 和讨论分别绑定到 PullRequestService、CIService 和 FeedbackService 的 `handle(target)`。Webhook 只提前登记指定目标，周期任务批量登记。两种触发共用 [GitHub 读取器](../../app/github/queries.py)。[同步状态](../../app/persistence/github_sync.py)用 pending 区分待办和已完成目标，空闲记录没有自己的周期。控制台的 Issue 描述补读与标签命令共用 IssueService。

[GitHub 执行器](../../app/controler/github_sync/dispatcher.py)接收收件提交后的来源通知和 TaskScheduler 的周期登记，按需调用[远端读取器](../../app/github/queries.py)核对已跟踪的 PR、CI 和讨论，同时登记 Issue 刷新。GitHub Projects 看板由独立任务维护，远端看板写入失败不会倒过来改变 Flow。类似地，[生命周期插件](../../app/plugins/hookspecs.py)可观察业务事件，插件执行成功不能充当 PR 已创建的证据。

要跟踪续聊时的执行顺序，从[一次分配怎样装进消息](simplified-architecture-table.md#从-job-到-message谁负责哪一步)继续。只想知道另一项任务的进度时，优先使用[只读历史查询](conversation-api.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_boundaries.py tests/test_workflow_transactions.py tests/test_lossy_flow_fork.py
```

创建事务失败时没有孤立任务。成功派生时，目标 Flow 可以独立推进，原任务的工作区与评审归属保持不变。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/components.md)

## Agent 文件读取

[WorkerFileService](../../app/worker/transfer.py) 在 SQLite 的 `file_links` 表中登记文件来源、生成句柄、去重和查询。建表、迁移和事务由[数据库模块](../../app/worker/state/database.py)负责。文件服务可在没有 Runtime 和网络连接的情况下执行本地文件操作。

| 服务方法 | 输入和职责 |
| --- | --- |
| `register` | 按后端和会话登记控制台文件，或按当前任务的工作区绑定登记相对路径。返回本地句柄。 |
| `read` | 按句柄查找原始记录并读取内容。工作区文件须匹配绑定，控制台文件不接受工作区绑定。 |
| `receive` | 校验内容大小，在工作区锁内复核任务和绑定，写入接收件并返回路径和大小。 |
| `share` | 确认任务仍有效，通过调用方提供的授权函数让 Controller 裁定授予或撤销。 |

[Runtime](../../app/worker/runtime.py) 解析任务身份，分发 MCP 请求，组装协议消息，并将本地句柄发布为控制台链接或 Agent 引用。控制台登记和 Agent 登记共用连接、超时和最多四个并发登记的限制。历史链接复用控制台登记流程。

[CodingAgent.register_file](../../app/worker/agents/base.py) 和 `read_file` 默认使用文件服务模块的本地文件实现。Codex 和 Agy 重写登记方法，解析历史会话相对路径后调用父类。Amp 重写登记和读取方法，负责验证附件 URL 和按需下载，普通文件交给父类。文件服务按句柄校验作用域后，由 Runtime 将控制台读取请求分发给登记时的后端。工作区引用不经过 Agent 后端。

[控制端文件服务](../../app/controler/workers/files.py)通过 `register` 登记路由、`read` 校验权限并转发读取、`share` 授予或撤销跨仓权限。服务管理事务，复用 `FlowToolService.require_coding_workspace` 校验当前任务，通过持久层的 `FileLinkStore` 访问路由和授权记录。连接回调从已认证会话取得 Worker 身份和连接代次，负责协议转换、并发调度和响应发送。发送文件内容前，回调在会话写锁内调用服务复核读取权限，并检查任务是否仍有效。

Agent 登记和共享都从当前编码分配推导同一份 `worker_file_links.owner` 归属信息。控制台链接和旧记录此列为空，仅供控制台下载。

协议 v61 下，同一 GitHub App 安装内的同仓读取沿用原规则。跨仓读取还需同时满足 [Controller 的单向配置](../../app/controler/config.py)和目标当前轮次的授权。仅原 Flow 的当前编码任务能调用 `flow.share_file`。控制端在事务内锁定源和目标 Flow，核实文件归属，以引用和目标 Flow 为键在 `worker_file_grants` 中记录目标仓库和 Attempt。撤销只删除该目标的授权。升级时创建空表，原有文件不会自动开放跨仓权限。

`flow.read_file` 不要求源任务正在执行。控制端在请求前和发送回复前检查调用分配、源 Attempt 和工作区代次。它通过原连接的 `worker.file_read` 取回当前字节，不写入持久层。同机请求也在 Session 串行回调之外等待源 Worker。源端比对本地登记和工作区库存，接收端在自己的工作区创建新文件。见[操作演练](../feature-walkthroughs/README.md#把一份报告交给另一台-worker)。

## 编码结果如何唤醒 Flow

协议 v63 的 [Worker](../../app/worker/execution/executor.py) 从最终 JSON 读取 finish，和 open_pr 互斥。[分配存储](../../app/persistence/assignments.py) 在接收有效回执时按冻结的任务来源解析接收方，固定目标 Attempt。[结果处理](../../app/controler/workflow/results.py) 在提交成功结果的事务里写入[逐目标投递记录](../../app/persistence/notifications.py)。[通知消费者](../../app/controler/events/notifications.py) 与 Webhook 共用[领取和租约](../../app/persistence/leases.py)及[消费循环](../../app/controler/events/consumer.py)，独立扫描 `notify`。发布用户活动或追加 Flow 指令时，在同一事务中确认投递。GitHub 登录和仓库事件顺序不影响通知投递。

[调度服务](../../app/controler/workflow/service.py) 只激活已入队的指令。通知和普通指令持有相同的目标锁，写入同一个 JobStore 队列，按相同的规则激活并分配给 Worker。投递记录仅追踪各接收方的状态。接收方看见的来源始终由 Controller 从发送作业构造。身份本身不授权文件访问。

### 调度循环等待报警

[结果应用](../../app/controler/workflow/results.py)在成功暂停时把可选的 `finish.wait_for` 交给 [WaitStore](../../app/persistence/scheduling.py)，仅记录直接子 Flow 的当前 Attempt 和来源 Job。旧回执缺失该字段时保留原摘要。协议 v67 需要 Controller 和 Worker 同步升级。

[Controller 扫描](../../app/controler/workflow/blocks.py)在启动、调度变更和周期补扫时读取 [AssignmentStore](../../app/persistence/assignments.py) 的资格和空闲绑定证据。只有未绑定的首次任务才会因其他 Flow 的绑定丧失全部分配路径。剔除有出路的任务后，剩余占用者必须各自显式等待集合内的结果。等待时间只用于展示。Controller 只传递受阻任务、闭环证据和容量未知的任务集合。WaitStore 统一判断派发身份、报警延续与解除，在同一事务应用锁后复核的变更，更新报警、活动和控制台版本，资源明细仅随所有者详情返回。检测不提交执行指令。

工作区 Job 领取时清除该 Attempt 的旧等待声明，声明顺序以执行为准。每轮剔除任务时按 Worker 和仓库索引目录，缩容后仍检查全部保留绑定。先无锁探测，只有可能发生变化才按 Worker、Flow、Job 顺序加锁复核。启动时沿用 Worker 恢复宽限期，沿仍有效的原等待链传递清单未齐的影响，相关 Worker 分批恢复时保留报警身份。清单就绪或宽限到期后重新判断。升级旧库时对照同一 Flow 的活动版本，清除缺少结果证据或结果之后又领取工作区任务的声明。

## 首次工作区选择

启动依赖放行、INITIAL 入队后，[PlacementService](../../app/controler/workflow/placement.py) 在推理前读取 Issue 标题和正文，先锁住所属 Flow，再把输入冻结到 INITIAL 的 `payload.placement.content` 并复用 AskJobs。评估完成后在同一对象保存 `demand` 和 `degraded`。新建 INITIAL 时去掉旧评估，避免手动重试沿用旧结果。读取失败由准备阶段的重试策略判定，永久错误或预算耗尽时通过控制端结果收件箱结算。初始化后 ASK 和首次编码使用同一份快照。推理走独立槽，等待结果时不占编码工作区。

扫描一次读取待评估的 INITIAL、基础优先级、绑定历史、直接输入和集群资源上报状态。仅在需要读取 Issue 时另取完整 Flow。根 Flow 的基础优先级和资源需求通过同一个独立 Ask 评估。已有定级时只评估资源，缺少资源上报时只定级。以 `source_job_id` 关联 INITIAL，`source_key` 区分资源评估、单独定级和各自的一次补评。临时失败或输出无效时保留已验证的部分，再用标准 Job 补评缺失部分。若失败结果指定了重试间隔，从该 Job 的完成时间起算，重启后仍按原时间补评。排队和运行中的推理不再进入待评估列表。控制端监听调度和 Job 完成通知，读取已保存的结果并校验，写入需求的事务同时通知 Worker 重新尝试领取。定期扫描负责补偿遗漏的通知与到期的重试。评估流程通过 `database_work` 在事件循环外执行同步数据库操作。

没有在线 JSON 推理能力、冻结的输入超过 Ask 请求上限或补评后仍有缺项时，新根 Flow 缺失的分类按 `feat` 处理，缺失的资源需求按中档降级。Job 巡检每轮为排队中的评估共用一份推理能力清单。[恢复策略](../../app/domain/recovery_policy.py)在持续缺少兼容 Worker 达到宽限期后决定结算。兼容 Worker 恢复时即清除期限，即使它还在忙。已有卡片缺少优先级字段时按 `research` 读取。

[AssignmentStore](../../app/persistence/assignments.py) 在 Worker 锁内选出全局就绪且没有任何绑定记录的 Flow，并锁定这些竞争者。[领域策略](../../app/domain/scheduling/policy.py)将每 3 次落选折算为临时一级，最高为 `deploy`。同级先比较落选次数，再按 INITIAL 的创建时间和 ID 排队。每个 Flow 从剩余容量中选机，扣减整机执行名额、仓库目录和配额以及资源预算。无匹配时保留排队资格。轮询连接只提交本机首个获选项，其他机器的分配不写租约。首次绑定与 [FlowStore](../../app/persistence/flows.py) 的记账一起提交，获选者保存本次排名采用的基础优先级并清零落选次数，能竞争该名额且未分到任何机器者各加一次。已绑定工作和释放后重新绑定沿用原规则。

[采集器](../../app/worker/resources.py) 通过 Register 和空闲期也会发送的 Inventory 上报执行环境。先升级控制端，再升级 Worker。WorkerStore 按连接代次更新快照。[领域策略](../../app/domain/scheduling/resources.py) 按系统、架构和 GPU 枚举过滤候选，用 45 秒内的余量按等级目标打分。要求 GPU 时需有新鲜的设备信息。所需资源实测为零时等待，正余量低于目标按比例降分。每轮调度只解析一次各 Worker 快照并汇总预留。Linux cgroup v2 下按 CPU 配额和使用量增量计算可用核数，按内存限额和当前用量计算余量。[JobSchedulingService](../../app/controler/workflow/job_scheduling.py) 在事务内读取容量快照，领取前在 Worker、Flow 和 Job 锁内复查连接、任务和具体目录。控制台、循环等待检测和领取共用[调度算法](../../app/domain/scheduling/policy.py)。算法只读取快照，计算预留、资格、排名和等待原因。AssignmentStore 负责查询、加锁和持久化绑定。分数只在本次查询内有效，绑定时间取 `flow_executions.bound_at`。Worker 在采样前记录活跃执行调用 ID。快照未覆盖的活跃执行按同一 Flow、Attempt、Worker、工作区和代次下最近一条已分配 INITIAL 的等级预留，扣除后不足则等待下次同步。CUDA 设置可见范围时由独立进程查询驱动，按 UUID 匹配显存。该预算不限制进程实际使用量。
