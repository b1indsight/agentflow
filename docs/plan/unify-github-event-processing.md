# 统一 GitHub 事件处理

## 目标

让 Webhook 和周期任务用相同的目标调用同一个业务 Service。Webhook 提供变化线索和必要的操作证据，Service 从 GitHub 确认当前状态并执行一次业务判定。保留快速收件、同仓顺序、安装凭据隔离、幂等、分页和故障恢复。范围限定在 Controller 的 GitHub 输入和观测，不改变 Worker 权限、CI 超时配置、Projects 写入策略或通知协议。

## 重构前的链路与职责

[收件入口](../operations/webhook-inbox.md)已在原文验签、限长、校验和数据库提交后唤醒后台并返回 202。相同 delivery 重投不重置进度，内容冲突返回 409，数据库不可用返回 503。后台 WebhookConsumer 规范化后交给 EventRouter。路由器直接处理标签、评论和 PR 关闭，CI 等来源则通过 reconcile_checks 提示 GitHubSync。周期任务也登记检查。ResourceSync 集中读取并按结果类型分发，控制台另有补读队列。业务规则因此分布在路由、远端读取和业务处理三处。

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

预期收件提交后即使 GitHub 读取尚未完成，HTTP 也已能返回 202。后台消费使健康 CI 行到期并在提交后唤醒 CI Service，消费本身不发任务。Service 确认 B 后只创建一个带 ci_head_sha=B、ci_failure_ids=["run-388"] 的修复任务。重复投递、不同 delivery 重报和再扫描都不重复发单。省略投递也能由周期扫描得到同一结果。

将取消改到 A、当前 B 全绿，应为零任务，即使本地仍记录 A 而触发补读。分页中 A 变 B 则丢弃整轮。B 自己失败时只报告 B 的失败。TIMED_OUT 同样处理。没有可靠原因字段时不能将取消断言为超时，当前 head 上仍有效的手动取消也纳入修复，这也覆盖无法区分原因的取消。成功汇总、未完成、已被成功重跑替换的结果不触发。以远端读取时的当前 head 为准，远端与数据库之间没有原子快照。

### 两种触发，一个业务入口

```text
POST /webhook → events 提交 → 唤醒 WebhookConsumer → HTTP 202
                                ↓ 规范化、映射目标和操作证据
TaskScheduler → 枚举受管目标 → 提交相同类型的目标
                                ↓
                       按目标调用 Service.handle
                                ↓
                app/github 读取远端 → 锁内复核并应用
```

Runtime 显式绑定事件类型、目标类型、可选的周期发现函数和业务 Service。WebhookConsumer 吸收 EventRouter 的映射职责，删除独立 EventRouter。消费者只按投递类型和动作定位目标、传递证据、完成可靠交接。它不判断 CI 结论、评论权限、标签授权或 PR 是否该关闭。一次投递可触发业务和控制台两个目标。未知事件保留审计和现有兼容行为。

每个 Service 只有一个执行接口 `await service.handle(target)`。例如同一个 PR 的检查提示和周期发现都提交 `CITarget(installation_id, repo, pr_number, attempt_id)`。SHA 用于定位，最终必须重新确认当前 head。执行器按注册关系调用 Service，不读取 GitHub，不按返回的快照类型分派业务。删除 ResourceSync 中的集中业务分支。GitHubSync 只保留目标执行、并发控制和唤醒能力。

| 业务 Service | 目标与触发参数 | Service 负责的处理 |
| --- | --- | --- |
| CI | 仓库、当前交付和 PR，允许从 SHA 定位 | 查当前 head 和有效检查，按 Attempt、head、检查 ID 去重后安排修复 |
| PR | 安装、仓库、PR、对应 Attempt | 核实关闭、合并、重开和分支改投，调用既有生命周期操作 |
| 反馈 | Issue 或 PR、讨论来源、可选评论或评审 ID | 读取评论、评审或线程，归并版本、处理删除和命令证据、合批。远端线程保留代码片段，补读不得延长已有强信号的宽限期 |
| Issue | 安装、仓库和 Issue 编号，可尚无 Flow | 确认 Issue 与标签现状，验证操作身份后委托 ControlService 启动或取消 |
| 控制台 | 资源引用和可选的已读页面 | 复用同一批事实，独立补齐缺少的详情，交给 ConsoleSyncStore 归档 |
| Skill | 配置仓库、分支和提交 | 只处理有效的默认分支推送，提交后调用既有同步回调 |

周期只枚举 AgentFlow 受管的可同步目标。显式动作证据随目标传递，不能通过标记来源为 Webhook 获得授权。历史评论、合并证据及删除墓碑允许保留远端当前快照无法恢复的信息。Skill 推送、仓库标签定义维护、Projects 和通知保持各自的触发范围。

### 持久化与执行

- `events` 保存投递、顺序、领取权、处理进度和审计证据。可合并的状态刷新在同一事务内写入待办并确认收件，提交后唤醒。必须逐条处理的命令、删除、历史合并及独立观测保留原投递，不能仅靠一个待办位替代。此类工作以原收件为持久载体，由执行器调用对应 Service，最终提交前重新核验领取权。同仓前项未完成时后项不能超车。不同仓库通过有限并发独立领取，停机只等待在途投递，遇到限流将 GitHub 指定的重试期限保存到收件记录。首次加标签直接按安装、仓库和 Issue 定位，不预建 Flow。
- `task_schedules` 是常规周期的唯一时钟。保留 TaskScheduler 的 `github-reconciliation` 任务名和已保存的期限，默认在登记完成 300 秒后再次登记。回调遍历已注册的发现函数，分批提交目标，不等待网络请求。重启时恢复待办、发现缺失资源，已过期的周期合并补一次。实时触发不重置周期。
- 将 `reconcile_checks` 迁移为 `github_sync_state`，保留每个 Flow 和来源的触发版本、分页游标、扫描完整性、成功时间和诊断。显式表示待处理状态，独立期限只用于分页、重试和有明确原因的延后。成功完成的普通目标清除待办，等待下一次提交。迁移已有行时保留退避及分页进度，无法证明已完成的行保守补读一次。同步更新初始化、升级校验、索引、监控和运维查询，验证重复升级。已有 events 和 task_schedules 不丢失。
- 执行器按来源组限制并发，同一 Flow 和来源串行，读取中再次触发时保留一次复查。翻页期间的新提示在末页后从头复查。出现空闲槽立即接收其他目标。锁外查询，锁内复核安装、交付、Attempt 和版本。旧 Attempt 不得推进新 Attempt 的进度。限流期间的新提示不能提前结束退避。已合并积压独立分批恢复，异常记录不能阻塞后续记录或造成空转。

### 调度验收

1. 暂停收件消费者，发送上面的签名投递。断言 HTTP 202、inbox pending、无远端请求。恢复消费，只有对应来源在提交后提前执行。收件回滚不唤醒。
2. 配置两个 CI 并发槽，暂停 A 的 GitHub 读取。此时投递 B，B 必须在 A 释放前启动。重复投递 A 不并发，释放后只追加一次复查。线程阻塞也不能占用 CI 的槽。
3. 令周期登记于 10:00:02 完成，下一期限为 10:05:02。期间持续投递，期限保持不变。漏投一条评论，推进时钟至期限，验证远端读取、反馈和控制台各自的结果。重启保留期限，过期只补一次。批量上限为 1 时，多条已合并记录在同一轮恢复。
4. 暂停读取旧评论 A，先提交同秒编辑 B，再返回 A。反馈和控制台都应显示 B，重复补读不增加副本。分别验证换 Attempt、限流、跨页换头、丢失唤醒及崩溃重放。
5. 对同一个目标分别只投递、只定时发现、混合乱序重放。验证两种来源调用同一 Service 方法。把旧关闭事件延迟到 PR 已重开后送达，当前开放状态不能被旧事件覆盖。把失败事件延迟到重跑通过后送达，不创建修复任务。
6. 新 Issue 尚无 Flow 时，只有授权加标签操作能启动一次。仅有标签快照不得创建任务。后续扩展允许[定期扫描](../architecture/github-app.md)核实最近的授权操作后补建从未关联过 Flow 的开放 Issue。验证跨用户编辑、已删除评论、同一命令重投、无身份的历史文本和领取过期。
7. 从含健康、待办、翻页和限流行的旧库升级并重启，验证每类状态。健康目标完成后，即使等待超过原 next_at 也不会自行触发。由 TaskScheduler 的下一轮登记或新提示再次激活。

### 跨模块接口与方向

- `app/github/models/` 按资源组织评论、线程、Issue、PR 与检查。外部继续从 `app.github` 导入资源。投递解析归 `webhooks.py`，跨资源读取归 `queries.py`。
- `app/controler/github_sync/` 中，`triggers.py` 负责事务内交接，`issues.py` 负责标签确认，`dispatcher.py` 只执行已登记目标。CI 和反馈服务分别在各自的业务模块，共享 `observation.py` 中的读取与事务复核。进度存储在 `app/persistence/github_sync.py`。保留原有调度任务名和数据库结构。

- `app/github` 提供类型化事件规范化、安装级查询、分页、限流错误、远端模型和 GitHub 结论语义。不了解 Flow、Job 和数据库。评论和评审共享 Comment 的身份、作者、正文和时间。Webhook 外层保留操作证据，远端分页要求完整标识与时间，控制台单独投影安全展示字段。Service 接收类型化目标，按业务需要调用查询能力。业务授权、幂等和状态转换由各 Service 及既有领域接口负责。没有事件和周期各一套处理方法。
- ConsoleSyncStore 统一决定远端活动的 Attempt 归属、版本顺序和归档。共享观测页，保留控制台详情队列及其独立退避、领取和发布锁。按 Flow ID 排序锁定，PR 优先于 SHA，历史 PR 只补历史。缺页或 404 不推断删除。
- 存储层只维护事务、投递、同步进度和业务事实，不调用 GitHub API 或反向导入 Service。任务注册与运行时依赖在 Controller 组装。

### 统一判定与证据边界

| 事实 | 共用判定 | 入口差异 |
| --- | --- | --- |
| PR | 按仓库、安装、PR 与交付匹配，合并优先，历史 Attempt 仅允许归属明确的合并，关闭只作用于当前交付。保留机器人合并 | 关闭事件只定位目标，确认当前状态后再应用。重开和同步仅提示，远端验证分支、旧执行结果和重开证明后才恢复 |
| 评论和 Review | 统一作者与 App bot 判定、状态大小写、批准或撤销清空、删除、版本顺序、共享 Issue 创建时间边界及线程身份 | 实时另验 sender。仅白名单本人新建的精确 /flow stop 可取消，仅授权提交的 changes_requested 产生强信号。补扫忽略 pending 和缺失作者，历史命令惰性处理，不补造授权。保留普通讨论和提交宽限期 |
| Issue 与标签 | 复用触发标签名称和大小写规则，区分 Issue 与 PR 评论。机器人过滤仅作用于需要用户行为的消费者 | 实时 labeled 需白名单，unlabeled 沿用非 bot 移除取消规则。标签定义扫描不创建或取消 Flow，Projects 独立重试 |
| CI | github.checks 用同一判定处理 completed 的 FAILURE、TIMED_OUT、STARTUP_FAILURE、ACTION_REQUIRED、CANCELLED 和旧 status 的 FAILURE、ERROR。允许 bot | 提示按本地当前交付仓库和 SHA 匹配，不冲掉失败退避。远端确认 OPEN、同仓同分支、跨页 SHA 稳定及有效上下文，部分响应失败重试。以 Attempt、head、检查 ID 去重，等待输入、反馈批次、停止或重开阻塞期间延后 |
| Push | 仅配置的 Skill 仓库默认分支未删除的推送触发同步 | 提交后执行，独立于工作流 bot 过滤 |

### 事务与故障约束

保留收件锁在先及各业务原有抢占顺序，不统一前置 WebhookStore.reserve。远端读取和 App 身份解析不占数据库锁。逐条处理时先持有可过期的领取凭据，远端返回后在事务内重新校验，失去领取权则丢弃结果。业务事实、观测和相应进度原子提交，回滚不通知，提交后回调失败不重放已提交事实。保留收件失败退避、最多十次尝试、永久阻塞和脱敏诊断。安装凭据只用于对应仓库，任务和日志不携带令牌。

### 分阶段实施与验证

1. 先用真实数据库固化收件去重、领取顺序、生命周期、授权和并发行为。完成资源同步状态迁移及恢复验证。
2. 抽取 GitHub 类型化查询能力，按 CI、PR、反馈、Issue、控制台及 Skill 划分 Service。把定向和周期目标接到相同执行入口，逐项移除 EventRouter 和 ResourceSync 里的旧业务分支。
3. 验证实时、周期及混合路径的最终状态、调用次数、凭据隔离和崩溃重放。更新 [GitHub App](../architecture/github-app.md)、[Review 链路](../architecture/review-loop.md)、[Review 验收](../feature-walkthroughs/review.md)及收件箱说明。执行 Ruff、mypy、完整 pytest 和数据库集成验证。

### 未采用的方案

- 独立的 GitHub 固定时钟会重复管理期限与重启恢复。接受登记自身耗时造成的少量偏移，避免远端调用拖长周期。
- 事件和对账分别处理会重复判定。接受确认远端状态所需的额外延迟，合并同目标的状态刷新以控制读取量。不可合并的用户操作保留各自身份和次序。

- 仅缩短数据库轮询周期仍会等待整批完成，也无法防止旧扫描覆盖新提示。只用进程内队列则会在重启时丢失工作。

- 只扩充失败常量能覆盖本次漏报，但保留两套完成条件和多处原始字段解释。
- 直接从取消事件派发修复无法排除已被取代的旧 head。接受一次远端补读的延迟。
- 把快照伪装成实时事件会重放命令并混淆审计身份。保留两个输入适配器和显式证据差异。
- 全局过滤 bot 或并行广播会漏掉合并、CI、控制台记录，或破坏事务锁序。采用静态、有序的进程内注册。

### 架构验收清单

逐项核对生产调用链和测试证据。任何核心项未通过时，保留未勾选状态并说明缺口。

- [x] WebhookConsumer 吸收事件映射，删除 EventRouter。消费者负责领取、规范化、映射、可靠提交和唤醒。权限和 Flow 操作归业务层。[入口测试](../../tests/test_ingress.py)和[事务测试](../../tests/test_webhook_inbox.py)覆盖收件及回滚。
- [x] PR、CI 和反馈分别通过 handle(target) 同步，删除 ResourceSync 的集中业务分支。[双触发测试](../../tests/test_github_sync.py)核对同一反馈 Service 实例和 Attempt。[生命周期测试](../../tests/test_pr_lifecycle.py)核对远端关闭状态。
- [x] GitHub 包封装查询、分页、错误和外部模型。[依赖检查](../../tests/test_github_architecture.py)禁止引入 Controller、持久层和领域模型。
- [x] [Runtime](../../app/controler/runtime.py) 显式注册同步来源和处理方法。[TaskScheduler](../../tests/test_task_scheduler.py) 负责常规对账周期，[执行器测试](../../tests/test_github_sync.py)覆盖定向唤醒和并发空槽。
- [x] github_sync_state 替代 reconcile_checks。[升级测试](../../tests/test_store.py)、[待办与退避测试](../../tests/test_reconcile.py)和[分页恢复测试](../../tests/test_reconcile_feedback.py)验证健康行停止自行调度及异常进度保留。
- [x] [收件测试](../../tests/test_webhook_inbox.py)、[操作证据测试](../../tests/test_router.py)和[控制台测试](../../tests/test_console_sync.py)覆盖同仓顺序、历史版本、权限、租约、幂等、事务及安装隔离。
- [x] [架构测试](../../tests/test_github_architecture.py)检查模块依赖、禁止调用、旧入口和同步 Service 的轮询方法。集成测试验证两种触发共用执行路径。

验收范围包括受管的 GitHub 状态同步。首次授权标签操作在收件后台通过 IssueService.handle 确认标签，控制台补读 Issue 时复用该入口。操作身份、删除证据、历史合并和 Skill 推送随收件处理，定时任务不重放命令。控制台详情队列保留独立领取和重试。发布前对候选提交执行独立审查，逐项复核并报告缺口。
