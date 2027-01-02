# Flow 取消权限与回收进度

[需求 #108](https://github.com/b1indsight/agentflow/issues/108) · [现有停止协议](../operations/cancel-drain.md) · [恢复演练](../feature-walkthroughs/recovery.md)

## 目标与范围

**只有具备管理写权限的操作者才能通过 CLI 或控制台主动取消 Flow。** GitHub 的 Issue、PR 评论和标签事件均无取消权限。即使投递通过验签，发言人也是启动白名单成员，评论内容仍不能授权控制端放弃任务。操作者在内部入口选定执行轮次后，可以查看请求是否生效、工作区为何仍被占用以及何时可以复用。

沿用现有停止、结果对账、归档和代次交接机制。只补入口约束与可观察证据。Worker 回收缺陷、目录清理策略、强制释放、撤销远端写入和新增取消传播关系均不在本次范围。

## 验收示例

假设 `owner/repo` 的 Issue 7 曾关联已归档的 Flow 40。当前 Flow 41 的 Attempt 82 关联 PR 17，另有任务等待它完成。原 Worker 执行中掉线，控制端已检测到断线。alice 在 GitHub 启动白名单内。以下各行从这一状态独立演示。

| 操作 | 应看到的结果 |
| --- | --- |
| alice 移除触发标签，随后重复投递、重新加回、再收到迟到的移除事件 | 当前轮没有取消请求。加回仍受原有启动授权、标签现状和去重约束 |
| alice 本人在 Issue 7 或 PR 17 新建正文为 `/flow stop` 的评论，签名、安装和仓库均匹配 | Flow 41 仍在等待重连。没有放弃记录、停止意图或修订任务，依赖任务继续等待 |
| 将评论编辑成上述内容、删除后乱序重投、换投递 ID 重放，或在 Attempt 83 开工后补扫旧评论 | 两轮均不会因此取消。换成非白名单用户、机器人、旧 PR 或身份错配的事件，结果相同 |
| alice 未通过控制台所有者认证就请求放弃 Flow 41 | 写请求被拒绝。GitHub 白名单身份不能提升控制台权限 |
| 已通过认证的所有者在控制台确认放弃 Flow 41 的 Attempt 82 | 详情显示「已接收取消 · 正在停止 · 等待 Worker 重连」。原槽位仍占用，即使业务已归档。重复提交不会再次传播依赖取消 |
| 已确认合并后再从内部入口请求取消 | 展示合并成功和独立的回收进度，不改成放弃，不重复建归档通知 |

运维也可从同一初始状态通过 CLI 发起取消并复查，以下为预期输出。

```sh
agentflow flow cancel 41
# flow 41 attempt=82 request=accepted stop_pending=True workspace=held
agentflow flow cancel 41 --attempt 82
# flow 41 attempt=82 request=already_requested stop_pending=True workspace=held
agentflow flow show 41
# attempt=82 stop=pending workspace=held blockers=worker_offline
# worker=worker-1 job=93 generation=6 epoch=disconnected retry=on_reconnect
```

重连后按下列顺序核对同一分配。中间状态可以很短，不要求前端看到每一次变化。

1. 无法确认原进程归属时显示「进程所有权待核实」和下次探测。断开后保留上次观测时间，不能把过期报告当成当前证据。
2. 原执行退出，停止凭据已核验，但有已派发的 GitHub 写入缺回执。显示「已停止 · 等待远端对账」，包含标为 skipped 但仍缺证据的写入。重连重放相同凭据，旧连接的回执无效。
3. 对账完成，停止确认但尚未交还绑定时显示「工作区回收中」。清理失败有独立原因及重试方式，保留现场。仅当原绑定已释放且代次已推进，显示「已停止 · 槽位已释放」。目录可留到下一次初始化。
4. 换到 Attempt 83 后重试 `--attempt 82`，命令非零退出并提示刷新。缺少管理数据库权限、目标不存在或只读也应失败，不能打印成功或连接串。无分配就结束的排队任务显示「无需停止 · 未分配工作区」。

## 跨模块契约与行为

### 谁能停止哪一轮

[当前 GitHub 同步层](../../app/controler/github_sync/triggers.py#L48-L59)能在移除触发标签时取消任务，[评论分支](../../app/controler/github_sync/triggers.py#L93-L116)能在白名单用户本人发令时取消任务。两处调用均移除。外部事件不为取消选择 Flow 或 Attempt，也不生成待内部执行的取消请求。

- **标签**。去掉[仅为移除标签而做的现状回读](../../app/controler/github_sync/issues.py#L43-L75)。投递去重和快照同步照常进行。加标签启动和首次启动补扫仍沿用各自的授权与事实核验。
- **评论**。删除 [GitHub 事件模型](../../app/github/webhooks.py#L51-L57)的 `stop_requested` 字段及[命令解析](../../app/github/webhooks.py#L126-L134)。Issue 和 PR 不再有评论控制分支。实时与补扫共用[讨论规则](../../app/controler/review/feedback.py#L16-L39)，单独的 `/flow stop` 文本不进入待处理反馈，也不触发修订。保留普通讨论、编辑与删除的版本处理，以及独立于正文的 Review 状态判定。
- **投递与升级**。保留 [HTTP 验签](../../app/controler/http/api.py#L234-L263)、[inbox 事务](../../app/controler/events/webhooks.py#L85-L104)及现有发送者、作者、安装和仓库校验。升级后才消费的存量事件、失败重试和历史补扫一律按新规则处理。升级前已经提交的停止意图继续结算。无需为取消新增 GitHub 身份绑定、命令去重表或评论时间窗口。
- **内部授权**。[CLI](../../app/cli.py#L397-L441) 信任持有服务端管理数据库写权限的操作者。`flow cancel` 省略 `--attempt` 时绑定本次读取的当前轮，自动重试应传首次返回的 Attempt。已有 `flow finish` 的放弃操作和[控制台归档](../../app/controler/http/console.py#L381-L400)继续经过同一工作流校验。控制台保留[所有者认证](../../app/controler/http/api.py#L62-L87)、[同源 JSON 写入检查](../../app/controler/http/console.py#L209-L228)、预期 Attempt 和树形归档确认。所有入口都不能通过自报 GitHub 身份取得权限。
- **交付事实**。这项限制针对主动取消。经核实的[未合并关闭](../../app/controler/workflow/lifecycle.py#L164-L173)和合并继续按原有交付规则处理。详情区分交付关闭和操作者主动放弃，不能仅凭 `abandoned` 显示「已接收取消」。

### 业务结论与资源证据

[ControlService](../../app/controler/workflow/service.py#L129-L207) 继续拥有放弃操作，复用 `finish` 的加锁、合并优先和首次放弃时的依赖传播。命令结果来自同一事务的判定，不能在提交后读取另一轮来推测。拟议接口如下。

```python
ControlService.cancel(flow: Flow, *, expected_attempt_id: int) -> CancelResult
CancelResult(flow_id, attempt_id, disposition)
# disposition: accepted | already_requested | merged | already_finished | stale

CancellationProgress(attempt_id, outcome, stop, workspace, blockers, observed_at)
FlowDetail.cancellation: CancellationProgress | None
```

内部管理命令按 Flow 和预期 Attempt 操作，在工作流锁内复核当前轮。已受理同一放弃意图返回已有结果，其他结束原因保持原样，过期不写入。只在提交后通知。进度与命令返回值分离，详情刷新和 CLI 通过同一个持久层只读查询读取一致快照，取消回显只附带与返回 Attempt 相符的进度。按 Attempt、Job 和分配绑定归属取证，不能将上轮已释放的 `flow_executions` 行套给新轮。缺少可信归属时显示未知。

| 状态依据 | 显示和约束 |
| --- | --- |
| [业务归档事实](../architecture/flow-ledger.md) | 展示放弃、合并或其他已有结论。保留历史只读记录，不用业务状态推断停止或回收 |
| [停止意图与回执](../../app/persistence/stops.py#L98-L160) | 区分无需停止、待确认、已停止待结算、已确认。保留 `not_received` 的独立校验，不伪造进程退出。重放已确认凭据只答复原请求 |
| [绑定释放条件](../../app/persistence/flows.py#L637-L676) | 复用持久层现有结果、effect、运行任务与待确认停止判据列出全部阻塞原因。以精确绑定的 `released_at` 和同事务代次推进为交还证据。无 stop、租约到期、断线、清理报告都不能单独证明释放 |
| [合并与归档](../../app/controler/workflow/lifecycle.py#L256-L284) | 先取消后查实合并与先合并后取消均遵循现有合并事实及历史更正规则。尚未收敛的写入继续核对，不盲目重发。原 Worker、位置和代次保留至原执行结清，旧轮合并不能接管新轮 |

当前 [ARCHIVE 通知](../../app/controler/workflow/archive.py#L31-L50)由控制端登记，要求没有 Worker 分配。按[现行恢复分工](../feature-walkthroughs/recovery.md#合并后如何回收工作区)保护原绑定供停止和归档收尾使用，维持独立的会话归档与通知重试。通知失败单列，不派发旧式目录删除任务，也不重启编码。

### 停止诊断如何到达用户

- [执行器](../../app/worker/execution/lifecycle.py#L451-L521) 是进程核验和退出清理的证据来源。沿用原执行对象、journal、nonce 和停止回执。给[停止期间的心跳](../../app/worker/transport/state.py#L434-L450)加可选 `stop_progress(request_id, reason, retry_after_seconds)`，原因限定为正在停止、归属待核实、等待退出、执行器清理失败。状态改变时及时上报，失败断线前尽力发送。未收到证据只能显示等待确认。槽位交还和下一次初始化的磁盘清理分别展示，不能把后一次失败算到上次取消。
- 控制端只在当前鉴权连接上核对 epoch、Worker、Job、分配令牌、请求、绑定时间、位置与代次均匹配后，给未确认意图更新最近一次诊断和观测时间。重连后旧 epoch 仅供历史诊断。诊断不续租、不确认停止、不解锁。继续同连接退避和重连核实。drain 只限制新分配，停机与断线均不生成放弃意图，保留尚未确认的日志和绑定。
- [控制台详情](../../app/contracts/console.py#L259) 在现有可见范围内展示上述进度，用已有详情刷新事件和重连重读更新。不向 GitHub 评论回写内部操作或资源状态。CLI 保留 `stop_pending`，`flow show` 额外列出意图时间、Job、Worker、槽位别名、代次、绑定时间、请求与当前 epoch 的不可逆短指纹、最近原因和重试方式。只输出白名单字段，替换当前 [CLI 直接输出的相关错误](../../app/cli.py#L379-L392)，取消诊断及相关错误不直出令牌、nonce、凭据、路径、原始异常或载荷。
- 为已有停止意图增加可空的诊断字段。旧意图无诊断时按既有证据展示。按[严格版本协议](../../app/contracts/protocol/common.py#L13-L14)同步升级双端及心跳校验，拒绝混用，沿用原回执摘要和重放规则。更新[组件说明](../architecture/components.md)、[恢复演练](../feature-walkthroughs/recovery.md)、[停止手册](../operations/cancel-drain.md)、[投递重试](../operations/webhook-inbox.md)和[升级说明](../operations/upgrade.md)，说明移除标签和发表评论都不再取消任务，原有自动化需改用受控管理入口。

## 验收覆盖

- 改写[入口测试](../../tests/test_router.py#L63-L97)和[持久投递测试](../../tests/test_webhook_inbox.py)中期待 GitHub 取消成功的场景，保留投递顺序与失败恢复覆盖。分别验证移除标签、Issue 评论、PR 评论在白名单用户本人操作、未授权、身份错配、机器人、重复、编辑、乱序、历史重放及换轮后都不能触发放弃、停止或依赖传播。结合[讨论补扫测试](../../tests/test_reconcile_feedback.py#L294-L307)验证旧命令不产生修订，后来改成正常反馈仍可参与讨论。
- CLI 与控制台覆盖首次、重复、历史只读任务、无权、旧轮、并发换轮、无分配、无诊断和多重阻塞。首次有效放弃只传播一次，过期或未授权请求不写入。核对关闭 PR、合并与主动取消的提示互不混淆。用含凭据和本地绝对路径的失败样例核对输出及日志脱敏。验证页面重连后不沿用旧轮状态。
- 在[取消与 drain](../../tests/test_cancel_drain.py)、[停止协议](../../tests/test_stop_protocol.py)和[合并恢复](../../tests/test_archive_worker_recovery.py)场景覆盖断线、停机、清理失败重试、丢失 ACK、旧 epoch 和代次、未接单、远端结果迟到、合并两种顺序以及释放后旧凭据重放。核对旁路工作区可继续运行，未结清位置不能被重新分配。

## 未采用的做法

- 保留白名单用户的评论命令，或给移除标签补相同授权。验签和身份校验能验证事件来源，却仍允许外部输入直接结束内部任务，甚至连带取消等待中的依赖任务。改用受控入口后，操作者需要进入控制台或使用管理 CLI，才能明确选择要放弃的执行轮次。
- 只展示归档或 `stop_pending=False`，从等待时长猜测清理失败。它们都缺乏所有权与远端结果证据。为此接受双端升级成本，诊断永远不能代替释放条件。
