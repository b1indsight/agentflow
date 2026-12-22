# 统一 GitHub 事件处理

## 目标

HTTP 入口在收件提交并唤醒后台后立即返回 202。实时投递定向触发对应 Handler，复用 Controller 的持久化定时任务触发全部对账 Handler，两个入口共用执行逻辑。让同一 GitHub 事实经 Webhook、补扫或控制台读取得到一致的身份和状态解释。用 PR #388 的取消漏报检验设计。保留各入口能证明的权限差异、现有队列和数据格式。范围限定在 Controller 的 GitHub 输入和观测，不改 CI 超时配置、Worker 权限、通知协议或 Projects 写入策略。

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
POST /webhook → 验签、限长、校验 → inbox 提交 → 唤醒消费者 → 202
                                    ↓
                    后台按序领取，规范化并分发给对应 Handler
                                    ↓
                 事务内应用可信事实、登记补读、确认收件
                                    ↓ 提交后唤醒
TaskScheduler → 周期登记受管目标 → 按目标执行 PR、CI、讨论 Handler
                                    ↓
                      按需读取 GitHub，锁内复核和提交
```

- **实时入口**。HTTP 只等待持久化。Handler 能直接处理的投递在收件事务内生效。需要复核时，事务内按 Flow 和来源登记工作，缺行时插入，提交后通知执行器。进程内通知可以合并，重启后仍能找到数据库里的任务。
- **周期入口**。沿用 main 中的 `ServerRuntime.scheduler`。启动前调用 `TaskScheduler.register("github-reconciliation", interval=settings.reconcile_interval_seconds, handler=...)` 注册一个无参异步回调。回调发现受管目标、登记到期工作并唤醒执行器，返回时无需等待 GitHub 请求。每轮即使没有 Webhook 也要主动读取 GitHub 上的最新状态，包括之前未见的评论和评审。
- **时间语义**。`task_schedules` 持有周期登记的下次期限。沿用 #391 的固定延迟，默认在登记结束 300 秒后再登记。Webhook、分页和远端读取耗时不重置该期限。首次注册默认延迟一轮，所以启动时另做一次幂等发现并恢复已到期工作，保留未到期的已有计划与退避。重启时若持久化期限也已过期，两次登记合并。登记已提交但期限未保存时允许重放。
- **执行**。`reconcile_checks` 持有每个目标的进度、提示和重试期限。PR 和其他来源使用各自类型明确的资格规则，发现、领取和计算最近期限共用同一规则。执行器按来源组限制并发，按 `(flow_id, source)` 排除执行中的键。收到通知或单项完成就补充空闲槽，不等整批完成。无工作时等待通知或最近的重试、分页期限。发现满批继续推进，已合并 PR 的积压独立分批恢复，异常记录不能阻塞后续记录或造成空转。
- **防漏**。使用 `hint_version` 区分读取前后的提示。锁外读取，锁内复核 Attempt、安装和交付。读取期间的新提示保留一次复查，分页时在末页后再从头检查。保留退避及原有游标，旧 Attempt 不得推进新 Attempt 的进度。

| Handler | Webhook 定向触发 | 周期触发 |
| --- | --- | --- |
| PR | 直接应用明确的关闭或合并证据，重开和同步定向补读 | 核实已跟踪 PR 的生命周期及改投 |
| CI | 根据仓库和 SHA 登记检查，复查当前 PR | 检查合格交付的当前 head |
| 反馈 | 保存评论、评审、编辑和删除，提示对应来源 | 分页读取 Issue 评论、PR 评论、评审和线程 |
| 控制台 | 归档投递版本并登记详情补读 | 刷新受管 Issue 描述、状态和标签，复用已有讨论页，缺失详情由原队列补读 |

周期覆盖 AgentFlow 跟踪的资源。缺少操作者和动作证据的快照不能触发加标签启动、移除标签取消或 `/flow stop`。Skill 推送、仓库标签定义维护、Projects 和通知保留原有触发方式。

### 调度验收

1. 暂停收件消费者，发送上面的签名投递。断言 HTTP 202、inbox pending、无远端请求。恢复消费，只有对应来源在提交后提前执行。收件回滚不唤醒。
2. 配置两个 CI 并发槽，暂停 A 的 GitHub 读取。此时投递 B，B 必须在 A 释放前启动。重复投递 A 不并发，释放后只追加一次复查。线程阻塞也不能占用 CI 的槽。
3. 令周期登记于 10:00:02 完成，下一期限为 10:05:02。期间持续投递，期限保持不变。漏投一条评论，推进时钟至期限，验证远端读取、反馈和控制台各自的结果。重启保留期限，过期只补一次。批量上限为 1 时，多条已合并记录在同一轮恢复。
4. 暂停读取旧评论 A，先提交同秒编辑 B，再返回 A。反馈和控制台都应显示 B，重复补读不增加副本。分别验证换 Attempt、限流、跨页换头、丢失唤醒及崩溃重放。

### 跨模块接口与方向

- Runtime 负责组装。通用 TaskScheduler 只知道任务名、间隔和回调。GitHub Handler 决定何时需要远端证据，适配器负责安装级读取和类型转换。删除 PR 与反馈各自的周期循环，不新增 GitHub 专用定时器。
- ConsoleSyncStore 统一负责远端版本的 Attempt 归属和归档。讨论补扫与控制台自有补读共用该入口，在读取前记录观测边界，发布时排除读取期间已有更新的对象。保留原事务、发布锁、领取凭据和版本去重。业务 Handler 不直接给控制台记录分配 Attempt。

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
4. 先用交错执行的数据库测试复现丢提示，再统一版本检查、缺行登记与退避。将 CI 从反馈扫描拆出，接入实时定向唤醒和持久化周期登记，迁移 PR 与反馈来源后移除旧循环。验证两条入口最终执行同一 Handler。
5. 更新 [GitHub App](../architecture/github-app.md)、[Review 链路](../architecture/review-loop.md)、[Review 验收](../feature-walkthroughs/review.md)及收件箱说明，链接实际回归测试。执行 Ruff、mypy、完整 pytest 和数据库集成验证，核对模块依赖与最终差异。

### 未采用的方案

- 独立的 GitHub 固定时钟会重复管理期限与重启恢复。接受登记自身耗时造成的少量偏移，避免远端调用拖长周期。
- 统一强制先读远端会延迟明确的关闭和评论事件。交给对应 Handler 判断证据是否充分，远端快照不能替代命令身份。

- 仅缩短数据库轮询周期仍会等待整批完成，也无法防止旧扫描覆盖新提示。只用进程内队列则会在重启时丢失工作。

- 只扩充失败常量能覆盖本次漏报，但保留两套完成条件和多处原始字段解释。
- 直接从取消事件派发修复无法排除已被取代的旧 head。接受一次远端补读的延迟。
- 把快照伪装成实时事件会重放命令并混淆审计身份。保留两个输入适配器和显式证据差异。
- 全局过滤 bot 或并行广播会漏掉合并、CI、控制台记录，或破坏事务锁序。采用静态、有序的进程内注册。
