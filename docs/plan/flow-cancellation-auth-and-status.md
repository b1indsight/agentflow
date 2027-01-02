# Flow 取消权限与回收进度

[需求 #108](https://github.com/b1indsight/agentflow/issues/108) · [现有停止协议](../operations/cancel-drain.md) · [恢复演练](../feature-walkthroughs/recovery.md)

## 目标与范围

让有权结束任务的人准确选中一轮执行，并能看出请求是否生效、还有什么在占用工作区、何时可以复用。**拟取消移除标签自动停工的行为**。触发标签只管启动，GitHub 上停止任务要发一条独立的 `/flow stop` 评论。运维继续用当前发行的 `agentflow` 命令。

沿用现有停止、结果对账、归档和代次交接机制。只补入口约束与可观察证据。Worker 回收缺陷、目录清理策略、强制释放、撤销远端写入和新增取消传播关系均不在本次范围。

## 验收示例

假设安装 42 下的 `owner/repo` 中，Issue 7 的旧 Flow 40 已归档。当前 Flow 41 的 Attempt 82 于 10:00:00 开始，关联 PR 17。白名单只有 alice，原 Worker 正在执行，随后掉线，控制端已经检测到断线。以下是拟议行为，每个入口从同一初始状态独立演示。

| 操作 | 应看到的结果 |
| --- | --- |
| alice 移除触发标签，随后重复投递、重新加回、再收到迟到的移除事件 | 当前轮继续。非白名单用户、机器人、大小写变体和无关标签也不能靠移除停止任务。加回仍受原有启动授权、标签现状和去重约束 |
| alice 于 10:00:03 在 Issue 7 或 PR 17 新建正文为 ` /flow stop ` 的评论 | 只有 41 的第 82 轮接受放弃。详情显示「已接收取消 · 正在停止 · 等待 Worker 重连」。原槽位仍占用，即使业务已归档 |
| 重投同一事件、换投递 ID 重放同一评论，或再发一条命令 | 同一轮至多接受一次，不重复停止、传播依赖取消或发送通知。若已重新开工，旧评论不能命中新一轮 |
| 非白名单人员发令、冒用作者、Bot 代发、安装或仓库错配、旧 PR、同秒或更早的评论 | 不改变目标及其依赖。编辑成命令、删除、Review、行内评论、引用、附带说明、清洗后才匹配、补扫历史同样不能发令 |
| 已确认合并后再收到取消 | 展示合并成功和独立的回收进度，不改成放弃，不重复建归档通知 |

运维可在同一场景直接发起并复查，以下输出为预期示例。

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

当前[标签入口](../../app/controler/github_sync/issues.py#L43-L54)只在加标签时校验白名单，[评论入口](../../app/controler/github_sync/triggers.py#L91-L117)已有发送者和作者校验，但会先按 PR 号找 Flow。[现有评论时间边界](../../app/persistence/reviews.py#L102-L110)只适用于重新开工的 Issue，不能保护同一 Issue 的另一条 Flow。

- **接收与授权**。沿用 [HTTP 验签](../../app/controler/http/api.py#L234-L263) 和 [inbox 事务](../../app/controler/events/webhooks.py#L85-L104)。[GitHub 适配层](../../app/github/webhooks.py)保留原始正文精确匹配结果、来源类型、评论 ID 与创建时间、发送者和作者的账号 ID、登录名及类型。启动与停止共用同一非自动账号、非 App 自身、白名单登录名判定，空名单拒绝。停止另要求签名正文结构与 `issue_comment.created` 一致，发送者和评论作者均为用户且 ID、登录名一致。只对原文去首尾空白后逐字比较。普通讨论和 Review 的收集规则不变。
- **标签**。移除 [issue_trigger](../../app/controler/github_sync/triggers.py#L48-L59) 的取消分支和仅为取消所做的标签回读。移除事件仍走投递去重和正常快照更新。首次启动补扫仍核实最近加标签者。升级后未处理的移除事件也不能取消。
- **仓库**。使用已验签的安装 ID、仓库完整名及 GitHub 仓库 ID，校验与目标创建时可信来源记录的身份一致。由[仓库适配器](../../app/github/repositories.py#L156-L164)保留数字 ID，在创建事务中为新 Flow 保存不可变仓库 ID，来自已验签的启动事件或经该安装读取的仓库，派生任务继承相同仓库的可信绑定。旧记录只从可验证的原始创建证据补齐，不用停止评论本身或仅凭现在的同名仓库补绑。缺失、不唯一、改名或转移导致身份不符时拒绝 GitHub 停止，保留受控 CLI 和控制台路径。
- **定位**。GitHub 同步层按 `on_pr` 分流。Issue 只匹配该仓库该 Issue 唯一未归档、非历史只读 Flow 的当前 Attempt。PR 只匹配该仓库该 PR 的交付所属 Attempt，且必须仍为当前轮。两者不互相回退，不按最大 ID 猜测。两类都要求评论创建时间严格晚于当前 Attempt 开始所在的 UTC 秒，缺时间或同秒拒绝。普通讨论仍用原有 cutoff。受理依据是原始创建动作，后续编辑或删除既不授权也不撤销。
- **乱序与重试**。投递 ID 防重之外，在同一 inbox 事务内按安装、仓库 ID、评论 ID 唯一登记命令判定和选中的 Flow/Attempt（可空）。拒绝和无目标也是最终结果，不将命令留给未来的 Flow。同步层将已授权的目标交给工作流，工作流在既有加锁顺序下复核仓库、安装、Issue 或 PR 关联和预期 Attempt，变更则记为过期。事务失败整体回滚，沿用 inbox 重试。若启动积压致评论早于实际开工，用户需在开工后重发。拒绝原因只记预定义的代码，不向无权限者披露任务信息。
- **运维与控制台**。[CLI](../../app/cli.py#L397-L420) 信任持有服务端管理数据库写权限的操作者。省略 `--attempt` 时绑定本次读取的当前轮，独立的新调用可指向新轮，自动重试应传首次返回的 Attempt。保留控制台已有写权限、预期 Attempt 和树形归档确认。GitHub 白名单不授予管理权限，CLI 不接受自报的 GitHub 身份。

### 业务结论与资源证据

[ControlService](../../app/controler/workflow/service.py#L129-L207) 继续拥有放弃操作，复用 `finish` 的加锁、合并优先和首次放弃时的依赖传播。命令结果来自同一事务的判定，不能在提交后读取另一轮来推测。拟议接口如下。

```python
GitHubStopTarget(installation_id, repository_id, repo, kind, number)  # issue | pr
ControlService.cancel(flow: Flow, *, expected_attempt_id: int,
                      target: GitHubStopTarget | None = None) -> CancelResult
CancelResult(flow_id, attempt_id, disposition)
# disposition: accepted | already_requested | merged | already_finished | stale

CancellationProgress(attempt_id, outcome, stop, workspace, blockers, observed_at)
FlowDetail.cancellation: CancellationProgress | None
```

GitHub 入口必须传入已验证的目标，本地管理命令只按 Flow 和预期 Attempt 操作。已受理同一放弃意图返回已有结果，其他结束原因保持原样，过期不写入。只在提交后通知。进度与命令返回值分离，详情刷新和 CLI 通过同一个持久层只读查询读取一致快照，取消回显只附带与返回 Attempt 相符的进度。按 Attempt、Job 和分配绑定归属取证，不能将上轮已释放的 `flow_executions` 行套给新轮。缺少可信归属时显示未知。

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
- [控制台详情](../../app/contracts/console.py#L259) 在现有可见范围内展示上述进度，用已有详情刷新事件和重连重读更新。GitHub 发起者通过有权访问的详情查看结果，不新增公共评论写入。CLI 保留 `stop_pending`，`flow show` 额外列出意图时间、Job、Worker、槽位别名、代次、绑定时间、请求与当前 epoch 的不可逆短指纹、最近原因和重试方式。只输出白名单字段，替换当前 [CLI 直接输出的相关错误](../../app/cli.py#L379-L392)，取消诊断及相关错误不直出令牌、nonce、凭据、路径、原始异常或载荷。
- 新增仓库身份、命令去重记录与可空停止诊断的增量迁移。旧意图无诊断时按既有证据展示。按[严格版本协议](../../app/contracts/protocol/common.py#L13-L14)同步升级双端及心跳校验，拒绝混用，沿用原回执摘要和重放规则。更新[组件说明](../architecture/components.md)、[恢复演练](../feature-walkthroughs/recovery.md)、[停止手册](../operations/cancel-drain.md)、[投递重试](../operations/webhook-inbox.md)和[升级说明](../operations/upgrade.md)，标明移除标签与时间边界的兼容性变化。

## 验收覆盖

- 扩展[入口测试](../../tests/test_router.py)与[持久投递测试](../../tests/test_webhook_inbox.py)，逐入口覆盖示例中的授权、身份缺失与错配、重复、先编辑后创建、机器人、历史重放、同一 Issue 多轮和并发换轮。核对拒绝时无依赖传播，首次有效命令只传播一次。
- CLI 与控制台覆盖首次、重复、只读、无权、旧轮、无分配、无诊断和多重阻塞。用含凭据和本地绝对路径的失败样例核对输出及日志脱敏。验证页面重连后不沿用旧轮状态。
- 在[取消与 drain](../../tests/test_cancel_drain.py)、[停止协议](../../tests/test_stop_protocol.py)和[合并恢复](../../tests/test_archive_worker_recovery.py)场景覆盖断线、停机、清理失败重试、丢失 ACK、旧 epoch 和代次、未接单、远端结果迟到、合并两种顺序以及释放后旧凭据重放。核对旁路工作区可继续运行，未结清位置不能被重新分配。

## 未采用的做法

- 仅给移除标签补白名单。重新加标再移除后，当前标签快照无法证明旧事件对应哪一轮。显式发令增加一次操作，换来可校验的作者、时间和评论身份。
- 按最近 Flow 接收旧指令，或把缺失身份视为兼容数据。两者都可能停止无关工作。选择拒绝有歧义的命令，允许用户在当前轮重新发令或走受控运维入口。
- 只展示归档或 `stop_pending=False`，从等待时长猜测清理失败。它们都缺乏所有权与远端结果证据。为此接受双端升级成本，诊断永远不能代替释放条件。
