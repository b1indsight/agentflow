# 取消、drain 与停机

## 请求取消与查看进度

移除触发标签、在 Issue 或 PR 里写 `/flow stop` 均不能停止工作，包括启动白名单用户的评论。控制台所有者可在 Flow 详情确认放弃，持有管理数据库权限的操作者也可使用以下命令。取消不能撤回已经推送的提交、PR 或评论。

```sh
agentflow flow cancel 41
agentflow flow show 41
# 仅当首次返回 attempt=82 时，按原轮次重试
agentflow flow cancel 41 --attempt 82
```

`accepted` 表示刚受理，`already_requested` 表示此前已受理。合并优先时显示 `merged`，已有其他结论时显示 `already_finished`。轮次不符时拒绝，不要去掉 `--attempt` 自动重试。首次命令不带轮次时选择读取到的当前轮。

| 观测 | 如何处理 |
| --- | --- |
| `pending`，`worker_offline` | 等原 Worker 带原日志重连。离线、租约到期和服务重启都不能释放槽位 |
| `ownership_unknown`、`waiting_exit`、`cleanup_failed` | 分别核实进程归属、等待退出或检查执行器清理失败。核对 Job、槽位别名、generation、绑定时间、请求与 epoch 指纹。断线后最近观测仅供排查 |
| `stopped`，`pending_result` 或 `remote_effect` | 执行已停止，等待结果应用或远端写入核验。不要重复执行写入 |
| `reclaiming`、`released` | 前者仍在回收，后者表示控制端已交还槽位并推进代次。只看到归档或 `stop_pending=False` 不能证明已释放 |
| `unassigned`、`unknown` | 前者没有分配位置，后者缺少可信证据，需要核实原记录 |

发出 Assignment 前另存 dispatch authorization；Started ACK 丢失后不再将任务重排为
“从未发送”，对应未知执行保留绑定并等待原 worker/journal。

## 停止确认

协议 v36 中，Worker 在启动前持久记录接单。对于未接单的分配，收到 stop 时直接返回 `not_received`，不写停止回执文件，也不清理工作区。重复 stop 或正常重启后再次收到 stop，只要仍未接单，就返回相同结果。

控制端核对工作区、分配身份、启动及结果记录。接受 `not_received` 后，详情显示「Worker 已确认未接单」，不再为该分配派发 stop；工作区仍受现有释放条件约束。不要删除 journal 或用不完整的快照替换运行中的 Worker 存储。

同一鉴权 WebSocket 使用 wire25 的 `worker.stop` 调用及 `[停止结果 R, server.accept_stop 调用 B]`。
请求绑定 flow、worker、job、assignment token、binding 创建时间、当前 epoch 和独立 request ID；
控制端还核对 job 与 stop 保存的 workspace/generation 快照。停止只作用于目标 workspace 的执行。
worker 必须持有匹配 journal，当前执行只能由持有该 task / 子进程对象的进程取消。
每次 assignment 在启动前持久化执行 nonce；停止凭据包含 nonce，原 journal 继续保存直到 ACK。
这里的 ACK 指业务接纳回复；顶层控制接收 ACK 不确认停止。业务回复丢失后重连重发同一真实
凭据与 B，控制面核验原 digest 和完整提交条件才回复 B，不能仅凭 DB hash 接纳；不根据旧 PID 杀进程。

`WorkerExecution` 持有执行与停止清理任务。关闭或替换 Session 只关闭通信，
已授权的停止继续清理；新连接按同一完整停止身份等待原操作，再发送新 epoch 的回执。
执行离线自然完成时主动写 journal，重连只重放结果，不重新启动编码。

重启后收到匹配的停止请求时，若本地记录仍为 `started` 且没有执行器，Worker 会[读取原 Agent 的进程记录](../../app/worker/agents/process_identity.py)。

整机重启和只重启 Worker 时都按本地进程组判断。Worker 用 `os.killpg(pgid, 0)` 探测原进程组，不发送终止信号。找不到进程组或探测返回 `PermissionError` 时，Worker 保存并返回停止回执。探测成功后，只有确认组长 PID 已被新组长复用才返回停止成功。若组长退出后仍有同组子进程，Worker 继续等待。

Worker 将无权向其发送信号的进程组视为不归自己管理。若重启时更换了运行账号或收紧了权限，旧 Agent 可能仍在运行。此时要先确认旧 Agent 已退出，避免两个进程同时写入工作区。

本地查询只能看到当前环境的进程。换主机或切换容器时，[先停止原 Worker 和子进程](../feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)，避免新实例确认停止后旧进程仍在写入。

若旧记录缺少 PID 或执行 nonce、进程信息暂时无法读取，或原进程组仍在，Worker 保留该 Job 的停止请求和工作区，暂不发送停止回执。Worker 在同一连接上重试，第一次等待 1 秒，此后间隔翻倍，最长 30 秒。等待期间仍发送心跳，控制端维持连接但不续期该 Job。其他工作区可以继续执行和交付。连接关闭时停止重试，重连后收到同一请求再核实。

若长期无法确认，应在原运行环境核实进程和远端操作，保留执行记录。健康文件中的 PID 只标识 Worker 主进程。已脱离原进程组的子进程仍需由部署环境清理。

重放旧 stop 时仍须对账控制面已派发的下一任务。若原 worker 返回的 journal 未记录该任务，
只有未 dispatch 的准备任务可重排；普通已 dispatch 任务记录明确失败，不自动重新运行。
CLOSED/MERGED 的缺失 journal 仍保留原绑定，等待人工核验交付事实。

执行退出后持久保存停止证据。控制端核对回执、结果与远端事实后才能交还原位置。目录可保留到下一次初始化，详见[工作区复用](../feature-walkthroughs/recovery.md#合并后如何回收工作区)。执行器清理失败时保留原绑定和日志，重连重试，不能直接删除元数据。

worker 等待当前 coroutine 退出；Codex 和 VCS 的现有取消路径会 SIGKILL 已拥有的进程组并
等待直接子进程退出，不增加 10 秒 TERM 等待窗口。Amp 先 SIGTERM CLI、有界等待后升级
清理事前捕获的独立子进程组；无法保证任意脱离进程树的进程被回收。停止处理
最多等待执行 task 15 秒；控制端按连接心跳检测断线，不给整机的多个停止任务共用单个 20 秒截止。
超时留下请求/journal，不确认停止。
只适用于可信执行代码的普通子进程；主动脱离进程组的恶意代码不在当前隔离保证内。

已有执行在 worker 进程崩溃后只有 started journal、没有存活执行对象和停止凭据时，恢复保持
blocked。恢复原 journal 不等于证明旧进程结束。不要删除 journal、改 nonce 或直接写 confirmed。
先隔离原运行环境、检查原进程及远端操作事实，再制定人工恢复步骤；此版没有 force-release。

取消期间仍要核对已派发的远端写入。除现有可跳过的展示标签外，已发送且缺少回执的写入即使标为 skipped 也会阻止释放。核实 PR 合并后保留合并成功结论，控制端生成独立的归档通知，原 Worker 和工作区仍受停止与结果结算约束。通知重试不重跑编码。

## Drain

先运行 `agentflow workers`，将示例中的 `worker-1` 替换为 WORKER 列的实际 ID。NAME 列可重名。

```sh
agentflow worker-drain worker-1
agentflow workers
# 需要恢复接受新 Flow 时：
agentflow worker-drain worker-1 --undo
```

这是现有 worker 的运维控制，不是部署命令。draining 位存 PostgreSQL，跨 reconnect/serve
重启保留。drain 只停止分配新 Flow，已有 binding 的 revision/archive 继续运行。
`workers` 显示 DRAINING、FLOW、JOB、连接和恢复诊断；draining 且无 FLOW/JOB 才适合更新。
等待人工 review 的 Flow 可长期占用；需要立即退出时，对具体 Flow cancel，再等停止确认。
不要通过 undrain、重建 Pod、改 worker ID 或超时释放绕过停止确认。

## SIGTERM 与升级

serve 用 Uvicorn 的 20 秒 graceful shutdown 窗口停止接收并收敛请求，后台短事务在 lifespan
退出时完成/取消；持久 inbox/result/stop intent 保留供下次启动恢复。worker SIGTERM 停止连接，
取消当前执行并回收其已拥有的子进程。停机不是业务成功，也不是自动停止确认：只有控制面的
STOP 请求和有效凭据握手能完成取消。未写出凭据的进程崩溃依然按未知执行处理。
容器 stop grace / Kubernetes terminationGracePeriod 至少 45 秒，超时 SIGKILL 只靠持久事实恢复。

Runtime 先停止并 join 通信，再等待全部 execution owner 的停止/执行清理，最后释放根锁。
重复取消外层运行任务不会提前释放根锁；普通 shutdown 不回收 workspace、不合成结果或停止 ACK。

当前在线协议 wire25 / journal v5 / 执行结果 ResultInbox v1 / workspace manifest v3，serve/worker 必须使用匹配版本；
Control 本地归档通知继续使用 ResultInbox v2。
定义见[协议](../../app/contracts/protocol.py)与 [ExecutionRecord](../../app/worker/state/record.py)。
受限历史 v4/v14–v15 journal 与旧 inbox 只读转换，正常写入才升级；未知数据保留并拒绝。
协议切换须先收敛活跃执行和 effects，再协调升级。旧 workers 单列主键不能直接启动新版本，
必须先核对并显式迁移物理 workspace 身份，见[本次升级限制](../plan/worker-workspace-concurrency.md#8-升级与交付限制)。
其他旧格式降级限制见[升级边界](upgrade.md)。同版本重启先 drain、保存数据和 root/HOME，按原身份核对恢复后再 undrain。
不要通过编辑 journal 版本号绕过验证。

## 验证范围

自动化覆盖 PostgreSQL 停止 fence、超时不释放、drain 持久性、合并竞态、未知 effect、完整
双向 worker 协议，以及真实无害父/子进程退出和 ACK 丢失后新 client/journal 重放。
网络重连不会把“没有本地 task”当作停止证明。F3 真实 GitHub/模型取消验收、整套部署中的
serve/worker 分进程故障注入尚待运行环境，不能用上述单机测试代替发布验收。

未 dispatch 的准备任务取消后不等待 worker journal；本地未应用结果仍须先收敛。已确认停止
可在 Flow 重绑后再次 ACK，历史 ACK 不释放新 binding。取消期间找回的创建 PR 会记录其身份
与 merge 事实；已经合并时仍在原 binding 上完成归档，不因为取消丢失 PR 对账入口。
