# 工作端掉线后，怎样避免重复执行？

Worker A 推送了 CSV 修改，控制端在收到确认前重启。先保留 A 的执行现场，记录 Flow ID、Attempt、Job 和工作区代次。即使另一台机器能克隆同一仓库，也未必有原执行日志或尚未提交的文件。

按[执行日志检索示例](first-delivery.md#按-flow-追踪执行)从原 Job 找到 `trace_id`。重连时 `job_recovered` 和后续 `job_result` 应沿用原 ID 与原轮次，同一 Job 不应再次启动。已提交的结果补传时，控制端记录 `job_result_replayed`。即使 Flow 已重新开工，旧结果仍按原 `attempt_id` 查询。见[控制端替换测试](../../tests/test_remote_e2e.py)和[跨轮次回执重放测试](../../tests/test_worker_recovery.py#L273)。

## 定位重连失败阶段

健康文件持续更新但 `connected=false` 时，在原 Worker 的日志中查找 [`worker_reconnect_failed`](../operations/observability.md#worker-重连警告)。另一个探针收到 HTTP 101 只说明探针完成了升级。

用[重连诊断测试](../../tests/test_worker_client.py)模拟同一进程的连续尝试。先拒绝升级，应看到 `before_upgrade`、`InvalidStatus` 和 `http_status=403`，日志里没有响应头或正文。随后接受升级，在发出注册请求前关闭会话，应看到 `after_upgrade` 和 `SessionClosed`。最后拒绝 TCP 连接，阶段应回到 `before_upgrade`，并带有本机的连接拒绝错误码。确认控制端收到本次注册后，再查恢复和回执。

## 核对本地升级与结果确认

停机备份整个 Worker 根目录。在隔离环境使用含历史附件、旧槽位绑定和已结清记录的 v10 副本启动 Worker。只读检查 `PRAGMA user_version` 为 13，确认历史偏移和附件仍对应同一条目，已结清结果没有重发。若旧绑定与槽位代次冲突，启动应失败，库仍为 v10，原有记录和索引完整。见[升级与回滚测试](../../tests/test_worker_sqlite.py)及[离线导入说明](../architecture/worker-storage.md#迁移与验证)。

用[结果确认测试](../../tests/test_worker_client.py)复现未确认结果补传。确认已持久化的结果时，Worker 对目标执行记录执行两次 `SELECT`。第一次定位并解码记录，第二次在写事务内核对各列是否仍与快照一致。整个过程只做一次模型解码。再按[停止演练](../../tests/test_stop_protocol.py)在结果发出后请求停止。结果先确认时必须等停止确认才能清理停止任务。停止先确认时两类路由都已撤销，迟到且从未确认的结果答复按未匹配消息处理。重连后核对同一 Job 没有再次启动。

## 核对重连后的工作区清单

重连时先等 `inventory_pending` 结束。若原空目录未再登记且已无占用，排队任务可以进入 `provisioning`。若缺失的是仍有绑定的目录，续办会报告 `binding_mismatch`。核对原 Worker 的清单与代次，保留原会话，勿手动清除绑定。例如配额为 2，重连后同时缺少一个绑定目录和一个空闲目录，Worker 只补建一个目录。重复请求后再次重连，仍可领取新任务。见[扩容重试测试](../../tests/test_workspace_provision.py)和[重连替换测试](../../tests/test_workspace_claims.py)。

让 Worker 带着 3 份执行占用重连，将执行上限调至 2。即使清单暂缺，原分配仍占名额，恢复同一执行不重复扣减。确认一项结束后仍满额，再结束一项才可领取。若旧执行是否退出尚不明确，等待有效停止回执，不能靠断线释放名额。见[缩容与停止测试](../../tests/test_workspace_claims.py)。

## 核对技能同步是否完成

让执行型 Worker 连接控制端。首次无配置时不应产生任务。配置技能仓库后，观察控制端记录。

```sql
SELECT id, target_worker_id, payload->>'repository' AS repository,
       state, attempt, last_error, result_applied_at
FROM jobs WHERE kind = 'worker_sync_skills' ORDER BY id DESC LIMIT 10;
```

阻塞克隆时任务保持 running。向默认分支再次推送并让新版先完成，旧任务应为 failed（superseded），新任务为 done。解除旧克隆的阻塞，核对新安装仍使用新版。清空配置时应出现仓库为空的任务，等待 Worker 完成后才为 done。见[端到端测试](../../tests/test_remote_e2e.py)。

同步期间断开 Worker 或重启控制端，未完成任务回到 queued。配置未变时重连应沿用原 ID，attempt 增加，迟到的旧回执无效。见[恢复、超时和升级测试](../../tests/test_worker_skill_sync.py)。

## 核对容量任务是否恢复

创建一个尚无目录的仓库任务，等待 Worker 完成注册。在控制端查询以下记录。

```sql
SELECT id, state, target_worker_id, payload, attempt, last_error
FROM jobs WHERE kind = 'worker_provision' ORDER BY id DESC LIMIT 10;
```

发送时应看到 running。回执前断开，原记录回到 queued。重连后需求相同会重新领取，`attempt` 增加，旧回执无效。若库存已满或配额改变，下一轮会将过时请求标为 failed 并记录 `demand_changed`，有新目标时另行排队。成功回执记为 done，库存单独核对。

[容量测试](../../tests/test_workspace_provision.py)覆盖超时和文件系统错误后的 30 秒退避。仓库冲突、无效仓库和响应校验拒绝在当前连接内停止重试，其他仓库可继续申请。重连会重置退避。已经发出的调用可能在断线后完成，Worker 按绝对数量补齐目录，控制端按新库存复核。

## 分派后没有收到 Started

先核对 Job 的 `dispatch_authorized_at`。一旦授权，即使 Started 丢失，也要保留可能已执行的证据，重连后再核对日志。此时取消仍需走停止流程。见[启动确认丢失测试](../../tests/test_cancel_drain.py)。

在[升级测试](../../tests/test_store.py)中，已领取的工作区 Job 缺少租约，也没有派发授权、启动记录或结果。控制端重启后查看 `lease_expires_at`，它应等于启动恢复时间。没有待确认停止请求时，首次扫描将它重新排队，下一次扫描不再重复处理。原令牌失效，新连接可领取同一个 Job。已有租约保持不变。

若 Worker 在启动前拒绝执行，观察失败结果提交前后的队首。提交前保留执行和回复路由。提交后，只有连接和原执行仍匹配时才清理该执行。若取消同时发生，拒绝消息无法证明执行已停止，队首仍须保留 Stop，等待停止回执。若等待期间已换入新执行，新执行和路由应保持原样。见[拒绝、取消和连接替换测试](../../tests/test_worker_recovery.py)。

## 满额时继续、重试与重新开工

用 `agentflow flow quota` 核对全局用量。已在进行中的 Flow 继续输入、安全重试和解除依赖都沿用已有名额。已归档任务重新开工需要一个空位。若控制台或 `agentflow flow resume ID` 返回 `flow_quota_exceeded`，原归档和 Attempt 保持不变。等用量低于上限后刷新详情再提交。成功时沿用 Flow ID 并产生新 Attempt，旧轮次的请求不能再次重开。见[归档、重开与重试测试](../../tests/test_console_api.py)。

## 场景一：保留原工作端，让它重新连接

恢复会话时，Worker 根据当前目录和调用模式重新绑定启动器。[Codex 启动重试测试](../../tests/test_codex_app_server.py#L258)模拟提交任务前的首次启动失败。两次启动沿用同一次授权，平台分别准备命令，任务只提交一次。随后恢复同一会话时重新选择权限。[受限权限测试](../../tests/test_execution_permissions.py#L192)确认拒绝启动时旧进程记录保持原样，同一 Agent 仍能完成下一次获准的调用。

### 在测试环境复现一次断线

只在可中断的测试部署中演练。选择一个没有其他协作者推送的分支，保留原 Worker 和控制端数据库。线上排查可以直接使用现有记录，不必制造第二次断线。

1. 选择已被 worker 领取并开始编码的测试任务，记下 Flow ID、当前 Job 和仓库分支。保留原 worker 进程、工作区和本地执行记录，只让它到控制端的连接中断。
2. 恢复同一数据库上的控制服务，让同一身份的 worker 重连。控制端和工作端会核对原来的分配记录，再继续接收工具请求和最终结果。若编码已在本机完成，需要补传的是结果；不应看到第二次独立的编码执行。
3. 回到相同的 Flow。核对 Attempt、Job、目录代次和远端 SHA，确认原作业继续或原结果得到确认。若目标是开 PR，核对同一分支只出现一张对应 PR。

恢复连接后查看任务活动和原目录。先判断哪一方已经留下了持久记录。

| 最后能确认的动作 | 预期恢复方式 |
| --- | --- |
| 已领取，尚未授权派发，也未启动 | 重连等待期结束后尝试原子重排，待确认停止优先。租约扫描仍可独立处理过期分配。 |
| 已授权派发，启动通知未到 | 保留占用，核对原 Worker。超过恢复期限仍无法确认时会阻塞。 |
| Worker 已保存终态，控制端尚未收妥 | 原 Worker 重传同一结果。检查是否沿用原分配与结果身份。 |
| 控制端已经保存结果 | 检查结果应用和远端操作。必要时重放确认，避免再次启动编码。 |

[控制端替换测试](../../tests/test_remote_e2e.py)在准备工作区时断开连接。恢复后原任务只完成一次。判断依据见[恢复期限](../plan/remove-unused-recovery-deadlines.md)。

断线后，两边各自掌握一部分证据。新控制端启动时[调用 `recover_abandoned_assignments`](../../app/controler/runtime.py)，[在数据库事务内](../../app/persistence/workers.py)把 worker 标为离线，并为可能已经执行的[作业记录恢复期限](../../app/persistence/workers.py)。工作区绑定没有独立的恢复期限。即使作业超时，[控制端仍保留绑定](../../app/persistence/assignments.py)，直到确认可以安全释放。原 worker 重新注册时，[`WorkerExecution.recovery()`](../../app/worker/execution/lifecycle.py)先收集刚刚结束的执行，再从本地记录生成恢复说明，包括执行器是否还在；[注册消息](../../app/worker/transport/state.py)只带上尚未获确认的记录。断开网络没有删除这些记录。[同一场景的断言](../../tests/test_remote_e2e.py)检查断线时执行器仍活着，重连后原结果获确认，编码调用总数仍是一。

若注册恰好赶在执行结束和完成回调之间，[注册测试](../../tests/test_worker_client.py)验证写入失败后仍能重试并补传同一终态。若重连发生在控制端提交结果之前，[接管与恢复测试](../../tests/test_recovery_concurrency.py)验证本地业务变更只提交一次，只有新连接可以确认。单条结果处理失败时，其余结果继续提交，失败项留待下轮重试。

注册发布且断线清理回调安装后，控制端根据工作区当前分配和待确认停止请求[建立对账单](../../app/controler/workers/recovery.py#L196)。连接 epoch 限定本轮对账范围，同一 Job 换 token 后属于另一项分配。拒绝旧报告不会结清当前分配。若[建账查询失败](../../tests/test_worker_handler.py#L436)，连接关闭时仍会清理本轮账单和在线状态，Worker 收不到注册成功回复。

[控制端处理每页恢复记录](../../app/controler/workers/recovery.py#L223)时，先按 Job 查待确认的停止请求。若未命中且 Worker 带回停止请求 ID，再按 Worker 和请求 ID 查原请求。找到就继续停止握手。其余记录才查 Job，核对工作区任务类型、Worker、分配令牌和双方已有的结果摘要。身份不符或摘要冲突时拒绝恢复。

[注册层收齐所有页面](../../app/controler/workers/registration.py)并验证默认工作区后，标记连接就绪。注册回复不再逐项下发 `resume` 或 `replay`。等待期从就绪开始，分页耗时不计入。未结清的任务不阻塞其他任务同步。

[Worker](../../app/worker/transport/state.py) 重新查看原执行器和日志。仍在运行的任务立即发送心跳。已经完成的任务同时补发执行结果和确认请求，包括注册期间刚完成的任务。各任务独立发送，无需等待其他任务的确认。心跳逐条写入，便于对端及时处理传输确认。首轮心跳及待反馈结果写出后，Worker 才对执行器发布连接就绪，同步期间发起的凭据续期会在原连接上等待就绪，等待和请求共用 25 秒超时。断线后请求失败，不会转发到新连接。

[首条有效消息](../../app/controler/workers/callbacks.py)触发核对。停止握手优先。对于活跃执行或尚未应用的结果，控制端先[原子恢复分配](../../app/persistence/assignments.py#L441)，再接回原任务。控制端先核对已存回执的摘要和来源。若失败回执由控制端写入，即使 Worker 补传了[内容相同的失败](../../tests/test_worker_handler.py#L356)，控制端也会拒绝这次补传，原回执仍由后台处理。已生效的 Worker 回执通过核验后直接确认，不再应用结果。Worker 收到匹配确认后才把本地日志标为已确认。从注册报告通过校验起，控制端为等待心跳或结果的 Flow 保留队列位置，防止当前连接抢先接收同一 Flow 的推理或覆盖原日志。其他符合条件的 Worker 仍可接收该 Flow 的推理。原分配失效时释放占位。其他 Flow 仍可派发。

若结果已提交但确认写入失败，原执行继续占据队首。同一 Flow 的后继任务须等[确认成功](../../tests/test_worker_handler.py#L782)后才能派发。写入期间登记停止时，确认成功只释放 Job，停止记录和已收到的回执保留至停止确认发送成功。`MissingExecution` 表示没有待确认的执行日志，校验并持久化后直接结清。检查[并发与失败用例](../../tests/test_worker_recovery.py#L476)可验证旧回复不会释放等待期间替换的新执行。

如果旧的停止确认已从回复缓存淘汰，Worker 可以[重传停止回执和确认请求](../../tests/test_worker_recovery.py#L332)。控制端核对数据库里的原停止请求和回执，保留此次握手的证据直到写入成功。即使相同 Job 和令牌已有新的队列记录，这次回复也不会释放新记录或撤销它的路由。

仅上报 `received` 或没有日志的任务，等到期再检查。仍占有工作区且未启动时，控制端尝试[原子重排](../../app/persistence/assignments.py#L648)。重排成功或确认派发前已终止时，控制端拒绝对应的旧 `received` 报告。Worker 仅清理与原注册消息及原分配令牌匹配的日志。没有上报时不发送拒绝。已启动却没有活跃执行器或不能安全重排时，继续保留任务。

[三项分配的对账示例](../../tests/test_worker_recovery.py)中，任务 7 首次心跳续接成功，立即从 `pending()` 消失，后续编码仍继续。任务 8 主动补传，收到结果后还要等确认回复发送成功。任务 9 没有日志且可能已执行，保留到下一次检查。停止握手同样等最后一次确认，只有 `MissingExecution` 在数据库确认后就能结清。

每隔 `worker_poll_interval`，连接轮询有机会[复查到期条目](../../app/controler/workers/recovery.py)。若数据库已将任务 9 重新入队，本轮将它记为 `REQUEUED`。若仍缺少证据则继续等待。复算不会重发注册回复、重复应用结果或自行释放工作区。连接关闭后丢弃本轮证据，下次重连重新建账。

建账、末页核对和到期复算都按[同一套数据库证据](../../app/controler/workers/recovery.py#L122)判断任务是否仍需 Worker 参与。归档可能在分页期间撤销从未授权派发、从未启动的任务。即使工作区记录已清空，末页也会重新读取原 Job。对于准备阶段由 Controller 写入的失败，首次复查若只有接收时间，就保留分配。后台应用结果后，下次复查读到终态和应用时间，确认任务从未启动，即可结清，无需等待 Worker 回执。这两类任务在建账前已终止时跳过，建账后终止时记为 `RETIRED`。仍需确认停止或接收 Worker 回执时，单凭工作区已释放不能结清。见[数据库回归测试](../../tests/test_worker_handler.py#L321)。

若原机器不能回来，情况不同：控制端可能已经允许执行，只是没有收到启动确认。此时等待租约过期也不能证明命令从未运行。工作区会继续保留，任务可能需要人工核查；不要删除本地记录或另起一份任务来制造一个“空闲”位置。见[丢失启动确认的测试](../../tests/test_cancel_drain.py#L286)。

### 同样是没有新消息，控制端在等什么？

先以 **Job ID** 对照两端的记录。worker 的本地日志说明这个执行器做到哪一步，数据库里的 Job 说明控制端已经接收、应用了什么。下面三个观察点都可能出现在同一轮编码里，但处理方式不同。

- **数据库没有启动时间。** 看控制端是否已经授权派发。工作端先发 `Started` 消息，再持久记录启动，最后才调用执行器。[启动顺序测试](../../tests/test_worker_client.py)分别让发送失败、发送中被取消和本地记录写入失败，三种情况的执行次数都是零，本地仍记为 `received`。控制端却不能仅凭一个空的 `started_at` 得出相同结论，因为它看不到本地发生了哪一种失败。[超时判定](../../app/domain/recovery_policy.py)只在能排除执行、没有待确认停止、且领取租约已过期时才选择重排。
- **日志记录启动，但重连时找不到活进程。** 对普通编码 Job，工作端无法交出原执行器，又没有最终结果。控制端[保留这次分配](../../app/controler/workers/callbacks.py)，不会用相同的任务描述启动一个新进程来代替旧的。排查时请保留原日志、工作区和分支，以便核对是否已经产生提交或远端写入。恢复期限告诉控制端什么时候标记问题，不能告诉它磁盘上发生过什么。
- **控制端已经接收结果，却没有标记应用完成。** 此时检查同一 Job 的远端操作。例如 GitHub 收下了修订评论，连接恰好在回传响应时断开。第一次应用留下状态 `uncertain`；稍后控制端查询原 PR，找到那条评论，补全记录，Job 才变成 `done`。[丢失评论响应的用例](../../tests/test_result_recovery.py)记录到的调用依次是查找、发表评论、再次查找，最终只有一条评论。若一直查不到，又不能证明请求遭到拒绝，重复扫描会保留待处理结果；[三轮扫描的断言](../../tests/test_result_recovery.py)只数到一次发送。

还可以用两个独立信号核对场景一是否真的结束。控制端的 `result_received_at` 说明结果已入库；工作端日志的 `acknowledged` 说明它已收到控制端的业务确认，之后不必再上报这份终态。若数据库已经应用、只是确认没回来，原 worker 可凭相同摘要重放结果。回到[更换控制端的测试末尾](../../tests/test_remote_e2e.py)，核对本地收据的提交 SHA 与交付记录相同，同时观察 `released_at` 仍为空：本轮编码已经结束，Flow 还要保留这个位置接评审后的修改。不要把“释放工作区”当作重连成功的验收条件。

### 合并后如何回收工作区

先核对合并属于哪个 Attempt，再看旧执行是否仍能写入。PR 归档、收到结果和旧进程停止是三个不同的信号。等待停止时，其他独立工作区仍可能接单。若新代次已经接管，迟到的旧回执不能清理新目录。[工作区交接](../plan/workspace-lifecycle-and-cleanup.md)

在[双端测试](../../tests/test_archive_worker_recovery.py)中，原 Worker 还在编码，目录里有未提交的修改。此时控制端收到 PR 合并事件。

1. 控制端将 Flow 标为成功归档，记录本地合并通知并请求原 Worker 停止。通知的 Job 类型是 `archive`，没有 Worker 和分配令牌。GitHub 写入失败时可以[单独重试通知](../../tests/test_archive_status.py)。
2. 停止回执到达前，原工作区保持占用。收到匹配的回执后，控制端释放绑定并推进该槽位的代次。未提交的修改仍在磁盘上，下一次分配初始化时才准备目录。Worker 重启和重复合并对账都不会派发工作区删除任务。
3. 如果能定位执行该 Attempt 的 Worker，控制端通过 `worker.flow_archived` 独立派发 `attempt_archive`。它只归档 Amp 对话，不操作 Git 目录。[重连测试](../../tests/test_console_archive.py)验证未完成的调用可重新领取，旧连接的迟到回执不能结束新调用。

**再次收到任务时，旧编辑会保留吗？** 可以按接单时的仓库、Flow、位置和代次区分三种情况。

- 同一绑定已经成功初始化。重启后再次领取，分支、基线、已跟踪修改和未跟踪草稿都保留。[完整副本和 worktree 测试](../../tests/test_worker_workspaces.py)分别验证两种目录。
- 控制端释放了旧绑定，下一代 INITIAL 领取原位置。Worker 在准备目录时清除旧修改，保留与新基线无冲突的忽略缓存。相邻位置仍可继续执行。[停止与复用测试](../../tests/test_archive_worker_recovery.py)核对原目录和相邻任务。
- Flow 已移到另一个位置。迟到的 ASK 或 CODING 仍携带原目标，打开失败，agent 不会启动。[迟到任务测试](../../tests/test_worker_executor.py)核对错误、工作区清单和新目录里的草稿。

### 初始化或目录交接时断线

**默认推理目录创建中断后怎么办？** Worker 先在 SQLite 预留 ID，创建目录后再登记目录身份。重启时，若只预留了 ID 且目录仍不存在，就用原 ID 继续创建。若同名目录已存在且缺少登记凭据，Worker 会停止初始化并保留现场。见[两种中断情形](../../tests/test_workspace_inventory.py)。默认目录记录接受当前的 `workspace` 或旧版 `slot_id`。两个字段同时出现时，即使值相同也会[拒绝加载](../../tests/test_workspace_inventory.py)，避免在两个来源之间猜测目录归属。

**接单时会清理目录吗？** 不会。[工作区管理类](../../app/worker/workspace/workspaces.py) 根据派发的绑定查找已登记的工作区。位置未知、[扩容只登记了 ID](../../tests/test_workspace_provision.py) 或 CODING 请求更高代次时，Worker 会在[写入接单日志前拒绝](../../tests/test_workspace_inventory.py)。即使新一代 INITIAL 已接单，[原库存和目录仍保留](../../tests/test_workspace_inventory.py)。任务启动后，INITIAL 才能在仓库锁内按最新库存确认目标并准备目录。任务只打开一次工作区，哪怕[编码结果校验失败](../../tests/test_worker_executor.py)，附带的差异仍来自原对象。查询失败会省略差异，保留编码结果。

**旧对象还在等锁时发生换代怎么办？** 假设差异查询已打开第 6 代工作区，但第 7 代 INITIAL 先取得仓库锁并完成交接。旧对象拿到锁后会[再次核对绑定](../../app/worker/workspace/workspaces.py)，[查询返回 `workspace_unavailable`](../../app/worker/transport/business.py)。旧对象也无法更改新目录的 Git 身份和 Skill 链接。已取出的路径无法自行失效，因此原执行退出检查仍是交接的前提。见[两种目录的交接测试](../../tests/test_worker_workspaces.py)。

**INITIAL 中断后，从哪里重试？** Worker 在 SQLite 的[工作区记录](../../app/worker/workspace/workspaces.py)里保存 `preparing` 和 `baseline`。同代次的 ASK、CODING 和差异查询在准备完成前都拿不到工作区。只有[已获授权的 INITIAL](../../app/worker/workspace/workspaces.py) 能继续准备。初始化权限只在本次调用中生效。若[刷新仓库期间执行授权改变](../../tests/test_worker_workspaces.py)，Worker 会在写入新绑定前终止，保留原绑定和编辑。[同一任务中的嵌套读取和子任务](../../tests/test_worker_workspaces.py) 都不能借用该权限。

| 重启前最后一次成功写入 | 同一绑定再次执行 INITIAL |
|---|---|
| 已标记准备中，基线为空 | 重新清理并对齐仓库。[完整副本与 Git worktree](../../tests/test_worker_workspaces.py) 都会清除上一代的修改并保留无冲突的忽略缓存。若[缓存与目标提交冲突](../../tests/test_worker_workspaces.py)，重试仍会报错。 |
| 已标记准备中，基线已写入 | [仅重试常驻 Skill 安装](../../tests/test_worker_workspaces.py)，保留已对齐的目录。安装成功后再核对绑定、目录与仓库，清除准备标记并持久化。 |
| 没有准备标记，基线存在 | 核对后直接复用。旧版本的此类记录也按已交付处理，无法据此还原当时的安装结果。 |
| 没有准备标记，基线为空 | [历史非空目录](../../tests/test_worker_workspaces.py) 可能有未交付的编辑，Worker 报错并保留现场。已登记的空目录仍能继续准备。 |

`preparing` 只在准备期间写入本地记录，不随库存消息上报。旧版 Worker 会拒绝含此字段的清单。回退版本前，应使用当前版本完成中断的初始化，保留原始记录和目录。

### 同一 worker ID 迁移到新目录

1. 停止旧进程和子进程，关闭旧副本自动重启。两份目录上的本地锁不能互相阻止启动。
2. 按[冷备份流程](../operations/backup-restore.md)恢复完整根目录和需要的会话数据，核对清单和 Git worktree 指向。外部绝对路径不会自动改写。
3. 使用原身份、凭据和新根目录启动唯一实例。确认工作区标识、代次与原任务一致。目录为空或身份不符时，停止操作并核对备份。
4. 若旧结果已经生成且原分配仍有效，应看到同一份结果完成确认。保留未提交文件，核对后续修订进入恢复后的目录。[迁移验证](../plan/worker-restart-machine-id-check.md)

核对时可以对照[目录迁移测试](../../tests/test_remote_e2e.py)和[换卷测试](../../tests/test_workspace_inventory.py#L365)。前者模拟确认丢失后恢复原结果，后者改变底层卷并检查执行证据。验收时还要检查未提交文件、会话目录和后续修订实际使用的位置。若需要回退，先停止新实例及其子进程，避免两份副本同时写入。

## 场景二：准备维护，先停止接新任务

在控制端先运行 `agentflow workers` 核对 ID。计划维护时才执行 `agentflow worker-drain <worker_id>`，再查一次列表。排空会阻止接收新 Flow，已有绑定仍可能需要修订或收尾。等这些工作完成后再停机。机器恢复后用 `agentflow worker-drain <worker_id> --undo` 恢复接单。

在控制端执行下面的只读命令，分别核对机器与任务。将示例编号换成实际 Flow ID。

```sh
agentflow workers
agentflow flow show 42
```

在第一条命令的输出里核对 `DRAINING` 和工作区占用。在[第二条命令的输出](../../app/cli.py#L293)里找到 `execution` 的 Worker、目录、代次和 `active`。逐条查看 Job 的 `recovery` 与 `result`。看到 `result=received` 只能确认结果已收妥，还要核对作业状态和未完成的远端操作。

[CLI 的 `worker_drain`](../../app/cli.py#L244)把 worker ID 和 `not undo` 交给 [`WorkerStore.drain`](../../app/persistence/workers.py#L288)，命令输出的是保存的开关。以后调度器[用 `lock_candidate` 复核工作区](../../app/persistence/assignments.py)时，原绑定按 worker、目录和代次匹配；一个新 Flow 要占空目录，还必须检查这个开关没打开。这就是为什么同一台机器可以在排空时完成旧 Flow 的修订，新 Flow 却仍留在队列里。

### 需要结束任务时怎样确认停止

在[入口演练](../../tests/test_router.py)中，启动者移除触发标签，再在 Issue 或关联 PR 留言 `/flow stop`。Flow 和依赖任务均继续。要结束当前轮，请由控制台所有者确认放弃，或按[运维示例](../operations/cancel-drain.md)使用 CLI。原 Worker 离线时先看「停止与回收」，核对工作区仍占用，再让同一 Worker 重连。若执行器无法确认原进程归属，保留日志并等待自动重试。只有看到「槽位已释放」才能确认原绑定已经交还。[取消与对账测试](../../tests/test_cancel_drain.py)还覆盖重复请求、过期轮次、旧连接报告和远端回执缺失。

若明确要结束正在执行的任务，才使用取消。取消会请求停止原进程，不能撤回已经推送的提交或已发送的评论。离线时，发出请求和确认停止之间可能相隔很久；[取消后仍保留位置的测试](../../tests/test_cancel_drain.py)覆盖了这段时间。值班处理可从[运维手册](../operations/runbook.md)查看分配与远端回写记录。

CLI 取消和控制台放弃共用 [`ControlService._finish`](../../app/controler/workflow/service.py)：以当前 Attempt 请求放弃，在[保存结论时登记停止请求](../../app/controler/workflow/service.py)。worker 返回 `ExecutionStopped` 后，[`StopStore.confirm`](../../app/persistence/stops.py#L116)还要在锁内逐项核对请求 ID、当前连接、Job 和分配令牌，首次确认还要匹配工作区代次。[确认测试](../../tests/test_cancel_drain.py)先用旧连接提交回执，得到 `False`；换回当前连接才成功，重复提交同一回执也能得到确认。

若取消发生在授权派发与 Worker 接单之间，Worker 返回 `not_received`，包括首次回答前正常重启的情况。检查控制端只发一次 stop、同一连接可启动另一项任务，见[丢失派发的双端测试](../../tests/test_remote_e2e.py)。

[两个工作区的恢复测试](../../tests/test_stop_protocol.py)模拟 Worker 无法读取原进程的启动时间。第一个工作区等待停止确认时，第二个工作区在同一连接上接单并交付。原进程组退出后，Worker 自动返回停止回执。

[重启后的停止测试](../../tests/test_stop_protocol.py#L340)模拟本地找不到原进程组和无权向该组发送信号两种情况。无论新旧记录，Worker 收到取消请求后都会返回停止回执，并保存控制端的确认。

[停止回执重放测试](../../tests/test_stop_protocol.py#L289)覆盖只重启 Worker 的情况。原 Agent 还在时不会产生回执。确认进程组退出后，Worker 写入停止回执。即使确认消息丢失，再次重启也会返回同一份回执。缺少 PID 的旧任务继续[等待核实](../operations/cancel-drain.md#停止确认)。

**在准备阶段取消，要看上一个实际派发过的 Job。** 如果这是第一次领取，且控制端还没有授权派发，那么 worker 没有可停的写入者。[首轮准备中取消的用例](../../tests/test_cancel_drain.py#L300)先领取，再立即取消；预期停止队列为空、原 Job 失败、位置可供另一项任务领取。即使旧的准备流程稍后返回，它也既拿不到派发许可，又不能清掉新任务的占用。但如果首轮编码已经结束，控制端正在为同一 Flow 准备修订，[修订准备中取消的用例](../../tests/test_cancel_drain.py#L146)得到的却是指向上一次已派发 Job 的停止请求，位置仍然保留。只读最新一行修订 Job 容易漏掉这段历史。

**维护交接时，分别报告业务状态与机器占用。** [归档后等待停止的场景](../../tests/test_cancel_drain.py#L270)取消一个有 PR 的 Flow 后，按仓库和 Issue 查询已经找不到活跃 Flow；按 Flow ID 检查机器绑定，却仍能看到尚未释放的位置。在停止得到确认并完成后续清理前，不要把这个目录交给另一个执行器。反过来，旧请求若只是迟到了，也不能改变新分配：[重新绑定后的回执测试](../../tests/test_cancel_drain.py#L329)先确认原停止请求，再重新开工并分配给另一台 worker；原 worker 重连时重复确认成功，新绑定及令牌都保持原样。确认回复针对的是原请求，和当前谁能写工作区是两次判断。

交接时给出两句话。例如「Flow 42 的本轮已归档，PR 已合并。Worker A 的原目录仍在等停止确认，暂不可复用。」下一位值班人员就能按 Job 和工作区定位剩余工作。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_cancel_drain.py tests/test_stop_protocol.py tests/test_archive_worker_recovery.py tests/test_remote_e2e.py
```

区分未接单、已停止、仍待核实三种情况。停止回执丢失后应能重放，原执行还活着时不能凭超时释放目录。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/recovery.md)

## 结果已保存但未送达

按接收方检查发送 Flow 的活动。Controller 重启后继续消费待投递记录。用户通知等到 Access 验证所有者后再处理，等待期间不消耗重试次数，也不阻塞 Flow 指令。验证后身份不匹配或原 Attempt 已结束时保留结果并显示未送达。

按 `notify.event_type='coding_result'` 和 `event_id`（发送作业编号的十进制文本）查各接收方。消息和摘要已随结果冻结，重启后无需回查发送作业。处于 `processing` 的记录可在 `claim_expires_at` 后重新领取。升级时两种旧版 `result_notifications` 都会迁移，缺少原始结果则整笔回滚，需先核对旧记录和结果计划。

投递时遇到临时错误会退避重试，含首次在内最多五次。排查延迟时，在 PostgreSQL 内比较 `notify.due_at` 与 `now()`，两者使用同一时钟。即使提交后丢失确认，也不必重新执行发送任务。系统异常仍需用户显式恢复，Agent 的排队指令无法解除阻塞。[恢复测试](../../tests/test_revision_recovery.py)

### 解除调度循环等待

复现[循环等待](first-delivery.md#调度循环等待)后重启 Controller。启动时 Worker 暂时离线，恢复宽限期内保留原报警。跨两台 Worker 的闭环中，先接回其中一台，再接回另一台。确认两次扫描都保留原报警 ID，活动中没有额外的解除和重新报警。超过宽限期仍无法核实闭环则解除。提供另一台可用 Worker，或给占用者发送能继续执行的指令。确认报警消失、历史保留一次解除，原绑定未被强制释放。解除只表示闭环证据已消失，任务仍可能排队。见[数据库测试](../../tests/test_scheduling_blocks.py)和[控制台测试](../../app/controler/web/e2e/console.spec.ts)。

## 定时回收与重启

先按[部署流程](../deployment/kubernetes.md)更新数据库，再启动单个 serve。默认每次回收结束后等 5 秒。通过以下查询记录到期时间。

```sql
SELECT name, next_run_at FROM task_schedules WHERE name = 'assignment-expiry';
```

在测试环境停下 serve，等多个周期再启动。若有已过期分配，应看到一次合并回收，随后到期时间更新到本轮结束后 5 秒。若在到期前重启，仍按原时间触发。回收报错后下一周期重试。若业务已提交但调度进度尚未写入，重启可能再次扫描，已完成的状态转移不会重复计数。见[重启、停机和重放测试](../../tests/test_task_scheduler.py)与[并发恢复测试](../../tests/test_recovery_concurrency.py)。

新增固定间隔任务时，在 Runtime 启动调度器之前注册无参异步函数。例如现有回收任务使用以下注册方式。

```python
self.scheduler.register(
    "assignment-expiry", interval=settings.worker_sweep_interval, handler=self._recover_assignments,
)
```

名称应长期稳定且唯一。间隔单位为秒，变更在已保存的到期点执行后生效。移除注册会停止执行，保留历史行。不要把名称改用于其他业务。Handler 自行保证业务幂等，用 `await database_work(...)` 执行同步数据库操作，避免阻塞其他任务。停机取消异步等待，已开始的线程工作会延长停机时间。若 Webhook 也要处理相同业务，让两个入口调用相同的业务方法，由业务层处理目标、事务和并发冲突，Webhook 无需修改周期进度。

## 核对归档与重新开工

在[时间线](../architecture/flow-ledger.md#按版本查看状态和触发来源)中找到 `archive` 和随后的 `attempt_started`。分别将两个版本传给 `flow replay --through-version`，核对 `current_attempt_id` 从旧轮次切换到新轮次。按各自的版本和轮次定位提交成功的状态变更 Span，避免把旧作业的补传归到新轮次。[归档后重新开工测试](../../tests/test_flow_replay.py)

## 如何区分重试和补传

在[启用追踪](../architecture/components.md#一次派发的耗时在哪里查)的环境中按部署与 Flow 筛选，核对原 Job 和 Attempt。用日志的 `trace_id` 查找整个 Flow，按 `span_id` 定位采样到的操作。未采样或导出中断时仍以已提交记录和 Worker 日志为准。

- [显式重试](../../tests/test_remote_e2e.py)可看到 `agentflow.retry` 操作。新派发沿用原 Trace ID，生成新的 Span ID。同一个 Job 再次领取时派发次数增加，并标记 `agentflow.retry=true`。
- [连接重建](../../tests/test_workspace_dispatch.py)后，仍在运行的执行器保留原上下文。控制端按分配校验恢复，`agentflow.recovery_action` 区分 `resume`、`replay` 和 `replay_applied`。心跳没有父级时，恢复操作在同一 Trace 下新建根 Span。
- [Worker 重启后补传已应用结果](../../tests/test_remote_e2e.py)时，查 `result.send` 上的 `agentflow.replay=true` 和 `agentflow.context_missing=true`。控制端从验证过的原 Job 读取 Attempt。Worker 从执行记录取回原追踪 ID 和轮次，只补传和确认，原 Job 不会再执行或再应用一次。
- [控制端扫描未应用结果](../../tests/test_worker_inference.py)时，`result.recover` 从空上下文开始并标记链路中断。达到退避期限后，`result.apply` 再尝试提交原结果。

## 升级后重放 Job 结果与验收请求

先排空旧控制器，再由新版接管读写。旧版无法识别新键，开始写入后不能直接降级。已有活动无需回填。

若创建方在断线前已提交验收，重连后用同一 Job 和请求号重试，核对返回值与第一次相同。即使随后有新结果，旧回执也应保持原值。换请求号后才重新计算剩余结果。控制台应只显示一份相同结果，原来的版本链接仍可访问。见[回执和活动重放测试](../../tests/test_completion.py)。
