# 统一 GitHub 事件处理

## 目标

HTTP 入口在收件提交并唤醒后台后立即返回 202。实时投递定向触发对应 Handler，固定周期触发全部对账 Handler，两个入口共用执行逻辑。让同一 GitHub 事实经 Webhook、补扫或控制台读取得到一致的身份和状态解释。用 PR #388 的取消漏报检验设计。保留各入口能证明的权限差异、现有队列和数据格式。范围限定在 Controller 的 GitHub 输入和观测，不改 CI 超时配置、Worker 权限、通知协议或 Projects 写入策略。

## 现有链路与职责

1. `controler/http/api.py` 在流式读取时限制请求体大小、验签、校验事件头和 JSON 对象。Runtime 将原文摘要和载荷交给 WebhookStore。按仓库取事务 advisory lock 后分配 inbox_position，按 delivery_id 检查类型和摘要。提交后唤醒、返回 202。相同重投不重置进度，冲突 409，数据库不可用 503。
2. WebhookConsumer 在事务外解析 App 身份，按仓库顺序领取。未完成的前项（含 blocked）阻止同仓超车。通用 consumer 在 2 秒语句超时下锁定 claim token。EventRouter 分流，业务侧用 events.recorded_at 独立抢占处理权。随后登记 Skill 回调、观测控制台、按 token 标记 done。事务提交后才运行插件和同步回调。详见[收件箱](../operations/webhook-inbox.md)。
3. PR closed 进入 ControlService，锁内校验身份并调用 record_merge 或 close_delivery。reopened、synchronize 加速 PR 对账。PullRequestReconciler 定期补种已跟踪 PR，锁外读取和取重开凭证，锁内复核 Attempt、安装、交付版本和状态，处理改投、暂停、归档和重开。完成时按 hint_version 保留并发提示。
4. Feedback 对账按来源和游标扫描 Issue 评论、PR 讨论、Review、线程和 CI。锁外分页，锁内复核当前交付，原子写入观测与进度。实时反馈经 ReviewStore.ingest 去重、归并和等待稳定，补扫经 observe_feedback / observe_threads 补缺。CI 事件仅通过 hint_ci 提前健康扫描，最终由 queue_ci_revision 在工作流锁内创建 CODING 任务。
5. GitHub 适配器提取仓库、Issue、PR 集合和 SHA，生成 ConsoleObservation 交给 ConsoleSyncStore.observe_webhook。存储层归档并排队，后台按来源调用 read_source 补读。标签扫描维护仓库标签定义，Projects 从本地期望状态向外投影。notifications.py 消费独立通知队列，Review 通知在事务外检查 PR 后重新锁定领取项。这三者均无权从远端快照推断用户命令。

## 方案

### 验收示例

以有当前交付、处于 REVIEW 且空闲的测试 Flow 为例。分支、仓库和安装相符，PR 打开，当前提交为 B。模拟 GitHub 分页返回非成功汇总，只有一条已完成的取消检查。以下为拟议验收用法。

```python
# GraphQL fixture for the existing reader
context = {"id": "run-388", "status": "COMPLETED", "conclusion": "CANCELLED"}
result = await failed_check_ids(pr, delivery.branch)
assert result == (head_b, ["run-388"])

# Runtime input after HTTP signature verification
payload = {"action": "completed", "repository": {"full_name": flow.repo},
           "check_run": {"head_sha": head_b, "conclusion": "cancelled"}}
await runtime.receive_webhook("check_run", "delivery-388", payload, digest)
```

预期收件提交后即使 GitHub 读取尚未完成，HTTP 也已能返回 202。后台消费使健康 CI 行到期并在提交后唤醒 CI Handler，消费本身不发任务。Handler 确认 B 后只创建一个带 ci_head_sha=B、ci_failure_ids=["run-388"] 的修复任务。重复投递、不同 delivery 重报和再扫描都不重复发单。省略投递也能由周期扫描得到同一结果。

将取消改到 A、当前 B 全绿，应为零任务，即使本地仍记录 A 而触发补读。分页中 A 变 B 则丢弃整轮。B 自己失败时只报告 B 的失败。TIMED_OUT 同样处理。没有可靠原因字段时不能将取消断言为超时，当前 head 上仍有效的手动取消也纳入修复，这也覆盖无法区分原因的取消。成功汇总、未完成、已被成功重跑替换的结果不触发。以远端读取时的当前 head 为准，远端与数据库之间没有原子快照。

### 双入口调度

```text
POST /webhook → 验签、限长、校验 → events 提交 → 唤醒收件消费者 → 202
                                       ↓
                            后台领取和规范化
                                       ↓
                       事务内应用事实、登记需要的对账、确认收件
                                       ↓ 提交后定向唤醒
固定时钟 → 全部对账 Handler ───────→ 同一组 PR / CI / Feedback Handler
                                       ↓
                           锁外读 GitHub，锁内复核并应用
```

- **接收**。沿用 `ServerRuntime.receive_webhook`。请求只等待持久收件，唤醒操作不等待消费、App 身份查询、GitHub 请求或 Job 创建。入库失败不返回成功。后台按原顺序重放，服务重启或丢失进程内通知时仍能从数据库恢复。
- **登记**。Runtime 组装一次 Handler 注册表。每个对账 Handler 声明负责的来源，提供针对已跟踪目标的执行操作。收件消费者在原事务内按类型应用已有业务事实、登记相应来源并标记 done。通过已有的提交后回调把来源通知交给调度器，数据库保存实际目标。事件模块与对账模块均不反向导入对方。
- **实时入口**。健康目标立即到期，缺行时为符合条件的当前交付创建调度行。提交后立即唤醒对应来源，有空闲执行槽就开始处理，不等待固定轮询。一次唤醒可合并多个目标，同一目标合并重复通知。失败或限流中的目标保留原退避期限。
- **周期入口**。启动时及每个固定周期遍历同一注册表，默认每 300 秒一次，沿用 `reconcile_interval_seconds`。按单调时钟计算下一次触发，实时通知和上一批耗时不重置时钟。每轮覆盖所有已注册来源的合格目标，含缺失行和漏投递的目标。按批推进直至本轮处理完毕，保留退避、未完分页与忙碌保护。每个目标每轮最多发起一次常规扫描。错过多个周期合并为一次补扫。
- **执行**。调度器以 `(flow_id, source)` 合并工作，按来源组限制并发，慢速线程补读不能阻塞 CI 和 PR。运行中同键不并发，结束后再检查积压。空闲时等待通知、下一固定周期或已登记的分页和重试期限。删除 PR 和 Feedback 各自整批等待后再休眠的调度循环，保留 PR 合并积压恢复。CI 读取与修复调度从 FeedbackReconciler 移到 CI Handler。Handler 调用原有状态转换，不经第二套 Job 派发逻辑。
- **防漏**。复用 `reconcile_checks.hint_version`。当前 CI 的 `hint_ci` 只更新已有行的时间，`feedback_finish` 会覆盖读取期间到达的提示。改为登记时递增版本，完成时在工作流锁内复核 Attempt、交付和读取版本。版本变化则保留一次待处理机会，失败仍退避。分页保留游标并确保新提示触发后续完整扫描。旧 Attempt 不得推进新 Attempt 的游标或期限。提交前崩溃由收件重试，提交后通知丢失由启动和周期扫描补偿。

| Handler | Webhook 定向触发 | 固定周期触发 |
| --- | --- | --- |
| PR | 关闭或合并证据在收件事务内应用，重开和同步定向补读 PR | 遍历已跟踪 PR，核实生命周期与改投 |
| CI | 失败检查或状态按仓库与 SHA 定位，立即补读当前 PR | 对满足资格的交付复查当前 head |
| Feedback | 直接保存评论、评审、编辑和删除，按目标唤醒 Issue 评论、PR 评论、Review 或线程来源 | 覆盖四种来源，复用相同的分页、版本归并与权限规则 |

“全部”指注册表内所有可对账的 Handler。没有投递身份和操作者证据的周期任务不能重放加标签启动、移除标签取消或 `/flow stop`。Skill 推送回调、控制台归档等只消费显式事件的操作保留在收件链路。控制台远端补读、仓库标签维护、Projects 投影和通知继续遵循各自调度策略。

### 调度验收

用可控时钟和可暂停的 GitHub 读取器验证以下顺序。示例沿用上面的 CI 投递，先让后台消费者暂停。

```python
response = await client.post("/webhook", content=body, headers=signed_headers)
assert response.status_code == 202
assert inbox.list()[0].state == "pending"
assert not github_reads
consumer_gate.set()
await ci_read_started.wait()
assert clock.now == start
assert not other_handler_calls
clock.advance(seconds=300)
await all_handlers_started.wait()
```

在没有其他到期任务的测试环境中，首轮启动扫描已完成。暂停 CI 读取期间再次投递同一目标，第一轮返回旧结果，随后应立即再读一次。重复提示只合并一次，不得多发 Job。暂停线程读取时，CI 应仍能启动。固定周期到达时即使没有新事件，也应覆盖每种 Handler，连续实时通知不能推迟周期。分别注入收件回滚、提交后唤醒丢失、重启、限流、换 Attempt 和跨页换头，核对无提前执行、无丢失、无越权和无重复修复。

### 跨模块接口与方向

- `app/github` 拥有外部格式。提供 `normalize_webhook(event_type: str, delivery_id: str, payload: dict) -> GitHubEvent`，返回按类型区分的不可变联合，涵盖 PR、反馈、Issue、检查、状态、检查套件、Push 和其他事件。共享仓库、安装、发送者及目标引用，各变体只携带相应事实，例如反馈的作者、资源 ID、动作、内容、线程位置和时间，检查的 SHA、关联 PR、状态和结论。保留资源版本和动作元数据供控制台转换。原始载荷仅用于收件、适配和审计。已存 pending 项无需迁移。
- 收件锁定后规范化一次。按动作校验业务必需字段，保留无关动作、未知事件和可选控制台字段缺失时的兼容行为。保留未知事件现有审计及目标刷新能力。远端读取器直接映射到相同事实类型，保留分页、来源、读取边界与缺失证据，不伪造 delivery、sender 或动作。
- Controller 在组装处按变体显式注册有序消费者。`dispatch(event: GitHubEvent)` 使用事务绑定服务、事件审计凭据和提交后回调列表。先执行业务或提示，再登记 Skill 回调，最后执行控制台观测。每种事件只有一个业务抢占点，业务忽略不阻断独立观测。移除 Router 的字典分支及 WebhookConsumer 内按类型判断，保留通用 receipt 生命周期。持久层不调用路由或 GitHub API。
- 共享事实解释由 GitHub 适配层负责，权限与工作流决策由 Controller 负责。ControlService 的关闭和合并接口接收类型化 PR 事实与投递审计引用，ReviewStore 继续接收 FeedbackUpdate 与审计信息。审计引用封装 delivery ID、类型和原文，只有 WebhookStore 用原文写账。远端对账直接复用生命周期操作，不经过收件箱。
- `github.console` 从类型化事件构造 `ConsoleObservation`（仓库、Issue 编号、关联 PR 集合、SHA、刷新来源和版本列表），与远端读取共用资源键和版本转换。存储层改收该对象，删除两处原始 payload 提取。沿用按 Flow ID 排序锁定发布行、PR 优先于 SHA、归属不明不猜 Attempt、历史 PR 只补历史、CI 只刷新当前发布 head 的规则。check_suite 只提示刷新。显式删除保留墓碑，缺页或 404 不推断删除。

### 统一判定与证据边界

| 事实 | 共用判定 | 入口差异 |
| --- | --- | --- |
| PR | 按仓库、安装、PR 与交付匹配，合并优先，历史 Attempt 仅允许归属明确的合并，关闭只作用于当前交付。保留机器人合并 | Webhook 可提交明确关闭证据。重开和同步仅提示，远端验证分支、旧执行结果和重开证明后才恢复 |
| 评论和 Review | 统一作者与 App bot 判定、状态大小写、批准或撤销清空、删除、版本顺序、共享 Issue 创建时间边界及线程身份 | 实时另验 sender。仅白名单本人新建的精确 /flow stop 可取消，仅授权提交的 changes_requested 产生强信号。补扫忽略 pending 和缺失作者，历史命令惰性处理，不补造授权。保留普通讨论和提交宽限期 |
| Issue 与标签 | 复用触发标签名称和大小写规则，区分 Issue 与 PR 评论。机器人过滤仅作用于需要用户行为的消费者 | 实时 labeled 需白名单，unlabeled 沿用非 bot 移除取消规则。标签定义扫描不创建或取消 Flow，Projects 独立重试 |
| CI | github.checks 用同一判定处理 completed 的 FAILURE、TIMED_OUT、STARTUP_FAILURE、ACTION_REQUIRED、CANCELLED 和旧 status 的 FAILURE、ERROR。允许 bot | 提示按本地当前交付仓库和 SHA 匹配，不冲掉失败退避。远端确认 OPEN、同仓同分支、跨页 SHA 稳定及有效上下文，部分响应失败重试。以 Attempt、head、检查 ID 去重，等待输入、反馈批次、停止或重开阻塞期间延后 |
| Push | 仅配置的 Skill 仓库默认分支未删除的推送触发同步 | 提交后执行，独立于工作流 bot 过滤 |

### 事务与故障约束

保留收件锁在先。反馈、PR 关闭或合并及同步提示仍先锁工作流再在原位置抢占事件，Issue、命令和 CI 保留各自原抢占顺序。禁止统一前置 WebhookStore.reserve。控制台写入与 done 同事务，任一写入失败整体回滚。丢失租约不确认，不执行回调。非法业务输入永久阻塞，临时故障退避，最多十次，仅记录脱敏错误码。提交后回调失败不重放已提交事实。保留独立扫描的游标、并发限制、失败退避与限流处理。App 身份和安装级远端读取留在事务外，沿用原凭据作用域，事件、日志和任务不携带令牌。

### 分阶段实施与验证

1. 先用现有入口固化收件、审计、路由、控制台及锁顺序行为，复现取消漏报。统一 CI 判定，覆盖大小写、旧 status、旧 head、分页漂移、同 SHA 重跑、忙碌重试和并发重复提示。
2. 引入类型化适配与有序注册，迁移 Skill 和控制台。用真实数据库验证同仓排序、跨仓推进、冲突、租约过期、回滚、阻塞恢复、回调时机、历史归属和多 PR 关联。
3. 迁移 PR、反馈和标签规则，删除旧入口。用同一事实分别驱动纯 Webhook 加补读、仅对账、乱序混合三组场景，比较最终交付、反馈批次、任务和控制台版本。单独断言权限差异、历史合并、重开证明、游标竞争与凭据隔离。
4. 先用交错执行的数据库测试复现丢提示，再统一版本检查、缺行登记与退避。将 CI 从反馈扫描拆出，接入实时定向唤醒和固定周期，迁移 PR 与反馈来源后移除旧循环。验证两条入口最终执行同一 Handler。
5. 更新 [GitHub App](../architecture/github-app.md)、[Review 链路](../architecture/review-loop.md)、[Review 验收](../feature-walkthroughs/review.md)及收件箱说明，链接实际回归测试。执行 Ruff、mypy、完整 pytest 和数据库集成验证，核对模块依赖与最终差异。

### 未采用的方案

- 仅缩短数据库轮询周期仍会等待整批完成，也无法防止旧扫描覆盖新提示。只用进程内队列则会在重启时丢失工作。

- 只扩充失败常量能覆盖本次漏报，但保留两套完成条件和多处原始字段解释。
- 直接从取消事件派发修复无法排除已被取代的旧 head。接受一次远端补读的延迟。
- 把快照伪装成实时事件会重放命令并混淆审计身份。保留两个输入适配器和显式证据差异。
- 全局过滤 bot 或并行广播会漏掉合并、CI、控制台记录，或破坏事务锁序。采用静态、有序的进程内注册。
