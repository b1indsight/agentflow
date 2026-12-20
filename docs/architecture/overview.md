# 从一条需求到一张 PR

有人要求「导出的 CSV 增加一列 UTC 日期」。提交后关掉浏览器，任务还在吗？控制端保存了任务就能再次打开。要确认代码改到了哪里，还得看工作端的执行记录。要确认能否评审，最后看 GitHub 上的 PR 和提交。

[查看交付图](diagram.html) · [亲自走一遍首次交付](../feature-walkthroughs/first-delivery.md) · [沿代码定位责任模块](components.md)

## 控制端记住约定，工作端保留现场

| 你想核对什么 | 去哪里找 | 还需要什么证据 |
| --- | --- | --- |
| 需求是否登记 | 控制端 PostgreSQL 中的 Flow、当前 Attempt 和首个 Job | 从 GitHub 进入时，Webhook 收件成功只说明通知已到。 |
| 谁在修改文件 | 工作区绑定、分配令牌和 Worker 本地执行记录 | 已领取的 Job 可能仍在准备。检查启动通知和日志。 |
| 代码是否可供评审 | 远端分支、已核验的提交和交付记录 | 推送完成后还要核对 PR 的来源、目标和当前提交。 |

## 为什么有 Flow、Attempt 和 Job 三个名字？

Flow 是用户一直访问的任务。一次开工对应一个 Attempt，同一轮中可以有多个 Job。比如先准备目录、再确定分支名、再编码。评审要求补测试时，可以在同一轮追加编码任务，沿用原 PR。

归档后重新开工，Flow 链接不变，新的 Attempt 有自己的交付记录。旧 PR 此时才合并，只能纠正旧轮次的事实。[用两张 PR 区分前后两轮](../plan/flow-attempt-lifecycle.md)

## 一条连接如何成为可用的工作端

Worker 主动连接控制端，报告身份、执行能力、工作区清单和需要恢复的记录。控制端核对旧分配，再由注册回复说明能否接单。清单还没送完时，不能因为已连上就断定有空闲位置。

分配带上工作区标识和代次。即使两个任务使用同一仓库，Worker 也要分别核对写入位置。控制端更换连接时要处理迟到回复，业务层还要防止旧分配改写当前结果。[连接协议](../plan/session-event-architecture.md) · [工作区交接](../plan/workspace-lifecycle-and-cleanup.md)

## 读懂看板上的一个状态

- `queued` 表示等待调度。先查有无满足仓库、能力和绑定条件的 Worker。
- `running` 可能仍在准备。`finalizing` 与它在看板上归为一组，此时应查看收尾进度。
- `review` 时看 PR、当前提交和待处理意见。`blocked` 时先读原因，区分等待用户决定和执行状态待核实。
- `archived` 表示本轮业务结束。旧执行是否已停止、工作区是否已释放，还应核对[停止回执](../feature-walkthroughs/recovery.md)。

## 从调度追到会话

注册就绪后，控制端根据任务要求选择工作区，记录分配并授权执行。Worker 启动编码代理后，控制端按 Attempt 和会话标识向原 Worker [查询历史](conversation-api.md)。即使看到了最后一条消息，也要单独核对结果是否已接纳。

例如，控制端已经收到了 CSV 修改结果，但还没把回复写回 GitHub。这时先查[结果应用](../../app/controler/workflow/results.py)和待执行的外部操作。直接再次派发编码，可能重复修改同一批文件。

状态定义见[领域模型](../../app/domain/models.py)，跨进程的持久记录见[Flow 账本](flow-ledger.md)。

## 两个进程怎样配合

`agentflow serve` 运行**控制端**。它接收 GitHub 通知和控制台请求，并把业务状态写入 PostgreSQL。GitHub 收到 HTTP 202 时，通知已经存好，即使后台还没来得及处理，服务重启也有记录可查。此时不能推断编码已经开始。

`agentflow worker` 运行**工作端**。它主动连到控制端，报告这台机器上哪些仓库位置可以使用。控制端分给它一项工作和一个具体目录，它才在那份仓库里调用 Codex 或 Amp。一个 worker 可以提供多个位置；同一个位置在安全释放前只属于原任务。网络断开既不会搬走这个目录，也不能证明目录里的进程已经退出。

```text
GitHub 的通知 ──┐                          ┌── PostgreSQL：任务、分配记录、结果
                ├── 控制端（serve）─────────┤
浏览器的请求 ──┘          │                └── GitHub API：核对分支、创建 PR、回复
                          │ 已认证的 WebSocket：任务、工具请求、执行结果
                          │ 由工作端主动连接
                    工作端（worker）── 本地仓库、编码进程、原始会话
```

两个入口共享一套业务规则。Issue 标签可以触发任务；没有 Issue 时，用户也可以从控制台直接提交正文和图片。[控制端运行时](../../app/controler/runtime.py)把数据库、工作流服务和接收工作端消息的网关接在一起，服务重启后仍能从库里读回未完成的作业。[工作端运行时](../../app/worker/runtime.py)管理本机的执行与连接，把控制端发来的作业交给执行器。两端通过消息交换执行进度，不要求能直接读取对方的文件系统。

**Job 记录一次工作**。Worker 执行编码、修订、会话归档和模型推理。控制端也用 Job 保存[本地合并通知](../../app/persistence/jobs.py)，这类通知不占用工作区。一次 Job 结束，只能说明这一步有了结果。例如首轮可以完成并留下一个给人的问题；这时 Flow 还在等输入，没有 PR，也不应自动归档。三个对象的定义见[领域模型](../../app/domain/models.py)。

### 一张新卡片怎样拿到第一个执行位置

**登记任务和领取任务可以发生在不同时间。**控制台入口负责确认请求来自有权限的用户，并以 GitHub 安装身份重新读取仓库。业务服务接过确认后的仓库名，把 Flow、首次 Attempt 和首轮 Job 写入同一个数据库事务。这三条记录分别回答「用户要完成什么」「这是哪一次开工」和「下一步要运行什么」。如果写入中途失败，数据库会一起撤销；调度器不会捡到一项找不到所属任务的工作。提交成功后，服务才通知在线工作端有新任务可领。[创建流程](../../app/controler/http/console.py)以及[原子创建测试](../../tests/test_console_api.py)给出了这两个阶段的分界。

调度器需要确认谁能写**这份**工作区。例如一台机器可以同时报告两个可写位置。一次首轮任务会占用其中一个；在这个 Flow 上继续修订时，调度器要沿用已有的归属。换用空闲目录固然能找到另一份相同版本的代码，却未必能找到上一轮的编码会话、本地修改和待确认的执行结果。因此，连接的身份、一次分配的凭据和目录的使用代次需要分别检查；只有 worker 名字相同，还不足以证明同一进程可以接管工作。[分配模块](../../app/persistence/assignments.py)负责在数据库里选择可用工作，[工作区模块](../../app/worker/workspace/workspaces.py)则在本机检查目录归属。两者检查的是不同机器上的事实。

### 注册、换连接与恢复

[控制端 CLI](../../app/cli.py) 通过 [WorkerStore](../../app/persistence/workers.py) 签发随机 token。PostgreSQL 的 `worker_identities` 每个身份一行，保存 ID、名称和 token 摘要。调度只读已注册的 `workers` 与工作区记录。名称只供列表和控制台展示，签发本身不会增加可执行容量。

工作端拨号后，控制端的 WebSocket 入口先把连接交给 [`serve_worker`](../../app/controler/workers/transport.py#L66) 查库验证 Bearer token。握手响应返回 `X-FlowTool-Worker-ID`。[工作端](../../app/worker/runtime.py) 在根目录锁内绑定或核对身份，再发送匹配的 `Register`。通过后，[`ServerRuntime.serve_worker_session(worker_id, register, session)`](../../app/controler/runtime.py#L159) 才接手：`worker_id` 标识机器，`register` 是它报告的能力，`session` 是本次连接，三者不可互换。运行时把处理执行消息与文件消息的回调装到这条连接上，再调用 `Gateway.serve`。因此能连通网络，并不自动获得领取工作或查询文件的权限。

同一台机器重连时会遇到一个实际问题：旧连接可能尚未关闭。[`Gateway.register`](../../app/communication/gateway.py) 先保留新连接的位置，等待前一条连接关闭，再检查新连接是否仍是当前连接。只在条件满足时，调用方才拿到可用的登记对象。接下来 [`ServerCallbacks.on_published`](../../app/controler/workers/callbacks.py) 把工作端能力与本次连接代次登记到存储。**替换连接只改变消息往哪里送**；是否有权继续某个 Job，还要对照工作区、Job 和原分配凭据。

### 从消息里区分「开始」与「结果」

以首轮编码为例，控制端发出 `worker.execute` 时，会先登记这次调用预期收到的结果类型。[`WorkerStateCallbacks.on_execute`](../../app/worker/transport/state.py#L366) 收到 `ExecuteRequest` 后核对调用身份，并把参数交给本机执行对象；对于首次接收的工作，它先发送启动通知，再启动执行。控制端的 [`on_started`](../../app/controler/workers/callbacks.py#L421) 把 Job ID、Attempt ID、worker、分配凭据和连接代次一并交给 `start_assignment`。只有这些条件和当前工作区都匹配，才写入启动时间、延长租约；对于延续已有 PR 的作业，修订次数也在这笔事务内增加。迟到的旧通知不能给新任务“签到”。[启动事务](../../app/persistence/assignments.py#L387)

进程结束后，消息回答的是另一个问题。工作端用 [`ExecutionState.complete`](../../app/worker/state/execution.py#L123) 把本次执行的结果或异常变成一份可重送的记录；控制端的 [`on_result`](../../app/controler/workers/callbacks.py#L436) 核对身份，持久接收记录，再交给工作流处理。因而发生重启时，已经收到的执行结果可以继续用于开 PR 或回复评论，不必再启动一次编码进程。[重连测试](../../tests/test_remote_e2e.py)特意把连接切在“已启动、未交回结果”之间。

### 可运行的例子：同样是超时，为什么一个任务重新排队，另一个保持阻塞？

工作端需要定期续约。**租约过期只说明控制端没有按时收到续约，不能说明执行器是否已经动过代码。**控制端的恢复模块从持久记录中提取事实，再由一个不访问网络或数据库的函数决定 Job 的处置。下面把时间固定，直接调用项目里的判定函数。在仓库根目录用 `uv run python` 执行即可，不需要启动控制端、连接 GitHub 或准备数据库。

```python
from datetime import datetime, timedelta, timezone

from app.domain.recovery_policy import JobRecoveryFacts, decide_job_recovery

now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
before = now - timedelta(minutes=1)
job = JobRecoveryFacts(
    id=81, flow_id=42,
    lease_expires_at=before, recovery_deadline=now,
)
for changes in ({}, {"dispatch_authorized_at": before}, {"result_received_at": before}):
    observation = job.model_copy(update=changes)
    print(decide_job_recovery(observation, now).value)
```

依次输出 `requeue`、`blocked`、`keep`。第一项没有派发授权、启动记录或待确认的停止请求，可以回到队列。第二项只多了一条派发授权，控制端却已无法排除进程启动的可能。第三项已有结果，应交给[结果处理器](../../app/controler/workflow/results.py#L133)继续核验。

[恢复判定](../../app/domain/recovery_policy.py)只决定怎样处置 Job。工作区能否交接还取决于旧写入是否终止。对照[停止与交接](../plan/workspace-lifecycle-and-cleanup.md)，可以看到为什么结果收到后还有另一道检查。

在实际部署里，控制端的恢复循环先读取事实，再把判定应用到数据库。工作端能否重新连上、能否读回本机执行记录，则取决于原机器和磁盘是否仍然可用。上面的例子可以重现规则，却不能用来证明某台离线机器已经停止。要观察两端真正的消息顺序，可以运行[控制端替换测试](../../tests/test_remote_e2e.py)：测试暂停正在执行的作业，断开原连接，换上新控制端，让**原工作端**继续，最后同时检查编码调用只有一次、Job 已完成、PR 也只创建了一次。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_flow_states.py tests/test_remote_e2e.py
```

观察原 Worker 在控制端替换后能否完成同一个任务。应只产生一次执行结果，恢复后的交付仍指向原分支。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/overview.md)
