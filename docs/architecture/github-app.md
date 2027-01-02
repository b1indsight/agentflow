# GitHub App 收到通知后，谁能修改仓库？

假设 Alice 给 Issue #7 加了 `flow` 标签。GitHub 显示投递成功，但工作区里没有新提交。先查投递记录、发起人名单和安装权限。投递记录能证明事件是否送达，发起人名单决定能否创建任务，安装权限决定能对目标仓库执行什么操作。

| 沿着一次加标签的动作读代码 | 模块回答的问题 | 能留下什么证据 |
|---|---|---|
| HTTP 入口和收件箱 | 发送方是否持有 Webhook secret？以前收过这个 delivery ID 吗？ | 原始请求体的摘要、事件名、投递处理状态。此时 GitHub 还没有给 worker 任务。 |
| 事件路由器和 Flow 存储 | 谁在什么仓库的哪张 Issue 上加了哪个标签？发起人有权触发工作吗？ | 符合规则才创建或找到活动 Flow。签名正确的无关事件也可以正常完成收件处理。 |
| GitHub 资源客户端和任务协调器 | 这次安装能操作哪个仓库？本次 assignment 需要哪项权限？ | Control 绑定安装和目标资源，给执行编码的 worker 准备一次受限的推送凭据。 |
| Worker 与结果处理器 | 分支是否已送到远端？谁把交付结果写回 PR？ | Worker 提交推送证据；control 核对远端，按结果执行创建 PR、回复或请求复审。 |

排查时也按这条分工找：GitHub 显示投递失败，先看 A.4；投递成功却未启动工作，先看 A.2、A.3；任务开始准备却推不了分支，查 A.1、A.5。组织看板只反映 Flow 阶段，见 A.6；看板卡片不是任务的启动凭据。

## A.1 认证链

Control 使用 `AGENTFLOW_GITHUB_APP_ID` 和 `AGENTFLOW_GITHUB_PRIVATE_KEY_PATH` 初始化 [GitHubApp](../../app/github/apps.py)，要求 ID 为正数、私钥可读且非空。SDK 用私钥签短期 [App JWT](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-a-json-web-token-jwt-for-a-github-app)。Control 以 App 身份读取自身的 slug，得到 `slug[bot]`，并可换取[安装令牌](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/authenticating-as-a-github-app-installation)。安装令牌通常一小时过期，权限不能超过该 installation 已获授权的仓库与操作。

对于标签触发的 Flow，[投递处理模块](../../app/controler/github_sync/triggers.py)从事件取 `installation.id`，和仓库、Issue 一起交给 control。Control 用安装 ID 选择请求身份，用仓库名和编号绑定操作对象。绑定资源时还没联网；持有一个 PR 编号也不等于知道它是否仍开放。[PR 资源](../../app/github/models/pull_requests.py)将已读取的事实与未读取的字段区分开；交付前仍需复读 PR 和分支。

调用方用 `Repository(installation, full_name)` 或 `Project(installation, config)` 本地绑定资源。需要最新默认分支或归档状态时，调用 [`await fetch_repository(installation, full_name)`](../../app/github/repositories.py) 取得新的 `Repository`。只查分支的 SHA 时，直接调用 [`await fetch_ref(installation, full_name, branch)`](../../app/github/repositories.py)，无需先读取仓库信息。两个函数均位于 `app.github.repositories`。

知道编号时，用 `await Issue(repo, number).refetch()` 或 `await PullRequest(repo, number).refetch()` 读取当前状态；只有分支名时，用 [`find_pull_request_by_head(repo, branch)`](../../app/github/models/pull_requests.py) 查找 PR。读取审核线程时，把 PR 传给 [`fetch_threads(pr, cursor=...)` 或 `list_review_threads(pr)`](../../app/github/models/threads.py)：前者读一页，后者在请求和字节预算内遍历线程及评论。

例如，安装 42 只能为已授权的仓库申请推送凭据。下例需要已配置的 GitHub App 和真实安装，会签发凭据。只在有权限的测试环境里用现成的异步客户端调用，不输出令牌。

```python
async def check_push_scope(github):
    installation = github.installation(42)
    capability = await installation.create_push_capability("octo/repo")
    assert capability.repository == "octo/repo"
```

[签发入口](../../app/github/apps.py)只为 `octo/repo` 申请 `contents: write` 和 `workflows: write`。若 GitHub 返回权限 403 或校验 422，且未识别出限流，改为只申请一次 `contents: write`。每次都核对仓库全名和完整权限，仅允许额外的 `metadata: read`。见[签发测试](../../tests/test_github_client.py)。

读 PR 时也要区分「认识对象」和「知道状态」。历史回执可以只保存 PR 编号、分支、状态和 head SHA，没有 `merged_at`。用 `PullRequest.model_validate` 恢复短回执时，读取缺失的 `merged_at` 会抛出 `AttributeError`；如果输入明确写了 `"merged_at": null`，同一属性才返回 `None`。[短回执用例](../../tests/test_github_client.py#L300)同时检查两种输入。把缺字段一律补成空值会凭空制造一次观察，也无法回答「从上次交付到现在是否已合并」。

## A.2 注册与最小权限

1. 将 App 安装到目标仓库。按[部署配置](../deployment/README.md)在控制端设置 `AGENTFLOW_GITHUB_APP_ID` 和可读的 `AGENTFLOW_GITHUB_PRIVATE_KEY_PATH`。
2. 在 App 中将 Webhook 指向控制端公开的 HTTPS 地址 `/webhook`，选择 JSON，密钥与 `AGENTFLOW_GITHUB_WEBHOOK_SECRET` 保持一致。
3. 订阅 Issues、Issue comment、Pull request、Pull request review 和 Pull request review comment。共享技能仓库还需授权并订阅 Push。可选的 Check run 和 Status 事件能让控制端提前复查失败的检查。
4. 用 `AGENTFLOW_ALLOWLIST` 核对触发者和可直接要求修订的评审者。`AGENTFLOW_REVIEWERS` 决定交付后邀请谁评审，不能授予启动任务的权限。

按下表核对安装方已批准的权限。

| 授权范围 | 谁需要，用来做什么 |
|---|---|
| Repository Metadata: read；Contents: read/write | 识别仓库、读分支与提交、通过 HTTP Git 推送。下发给 Worker 的权限另行收窄。 |
| Workflows: write（可选） | 允许推送 `.github/workflows/`。安装方批准后，工作区初始化、编码和仅答复任务的推送凭据均可获得此权限。每枚凭据只覆盖当前仓库。 |
| Issues: read/write | 控制端读取 Issue、管理标签、回写讨论。 |
| Pull requests: read/write | 控制端创建或复用 PR，读取评审，回复或解决线程，邀请评审者。 |
| Checks: read；Commit statuses: read；Actions: read | 控制端读取当前 PR 的失败检查与提交状态，派发给代理修复。控制台使用 Actions 权限补全工作流名称。 |
| Organization Projects: read/write（可选） | 将 Issue 卡片的 Status 同步到已配置的组织看板。 |

推送普通文件成功，修改工作流却被拒绝时，先查目标安装是否批准 Workflows 写入，再核对当前授权签发时间。[签发器](../../app/github/apps.py)在特定拒绝响应下会回退到只有 Contents 写入的凭据。检查权限时只记录仓库与授权范围。

Control 默认每五分钟复查评审中 PR 的当前提交。安装时可额外订阅 **Check run** 和 **Status** 事件，让 Control 收到失败状态后提前复查。Control 根据状态判定失败，用检查 ID 去重，再用固定指令要求 agent 在本地运行仓库的 CI 检查、修复、验证并推送。CI 提供方的文字和链接不会进入修复提示词。

部署时逐项核对入口和出口，可以避免把不同的问题都归因于「缺权限」：

1. **GitHub 是否应该发消息？** 只给 App 授予 Issues 写权限，并不会订阅 Issues 事件。对照 App 的事件订阅和目标仓库的安装范围，然后到 GitHub 投递记录找这张 Issue 的 `issues` 事件。没有投递时，调整 worker 的 Git 配置不会产生事件。
2. **Control 是否应该接受这个人的操作？** 假设 `alice` 在 allowlist 内，`bob` 仅在 reviewers 内。两个人加相同标签时，入口依据相同的 secret 验签；路由时只有 `alice` 的加标签操作满足发起人条件。若想请 `bob` 检查交付，检查 reviewers；不必为了请求评审顺带给 `bob` 启动任务的资格。
3. **安装能否完成请求？** 即使 `alice` 符合触发条件，GitHub 仍会检查安装实例的仓库和权限。提高发起人权限不会修复 App 无法读仓库的问题。同理，仅为看板补组织权限不会改变 worker 拿到的 `contents` 范围。分别向仓库安装方和 control 管理者核实各自掌握的配置。

## A.3 仓库标签

`AGENTFLOW_TRIGGER_LABEL`、`AGENTFLOW_IN_REVIEW_LABEL`、`AGENTFLOW_DONE_LABEL` 默认分别是 `flow`、`flow:in-review`、`flow:done`；三个名字不能为空，也不能忽略大小写后重名。[后台扫描器](../../app/controler/github_sync/labels.py)约每 300 秒枚举有效安装及非归档仓库，完整读取标签后补缺，不改已有颜色、描述，也不代人给 Issue 加标签。确认齐全后每 24 小时复查，重启后重新确认。限流会延后扫描；`/readyz` 正常不保证标签已建好。[标签核对测试](../../tests/test_github_client.py)

白名单用户的 `labeled` 事件可启动任务。移除标签或在 Issue、PR 评论中写 `/flow stop` 均不能取消任务。需要停止时，请通过[控制台或管理 CLI](../operations/cancel-drain.md)操作。系统回写评审、完成状态时只增删对应标签，保留用户的其他标签。[事件映射与授权](../../app/controler/github_sync/triggers.py) · [标签操作](../../app/github/models/issues.py)

同一轮仓库扫描还会分页检查带触发标签的开放 Issue。即使标签定义已缓存，仍约每 300 秒检查一次，限流时退避。对于从未关联过 Flow 的 Issue，系统从最新一页向前查找当前标签的最后一次操作。只有 Issue 仍开放、仍带该标签、最后一次操作是白名单中真人用户加标签时，才按原有配额补建。该 Issue 有未完成收件时，扫描会等到后续轮次再检查。无授权证据、已归档或已取消的任务不会因此重启。启用时也会检查历史 Issue。详见[补建和告警](../operations/runbook.md#alerts)。

**一个容易误判的空结果。** [标签分页用例](../../tests/test_repository_labels.py)构造了 100 个用户标签，再放入已有的 `Flow`，颜色是白色、描述是 `user text`。扫描器要保证 `flow` 和 `custom:review` 存在。虽然第一页里没有 `flow`，扫描器会读下一页，按忽略大小写的名字认出 `Flow`。`await repo.ensure_labels(definitions)` 首次返回 `("custom:review",)`，表示只创建了这个定义；远端列表包含两个定义后，再调用返回 `()`。两次共发送一次创建请求，已有标签保留原貌。

若列标签时 GitHub 返回 404，同一用例要求抛出错误，创建请求次数仍为一。原因很具体：服务没读到列表，无法区分「仓库没有该标签」和「安装看不到该仓库」。还有一种竞争情形：完整读取之后、创建之前，维护者已经建好了标签。创建返回 422 时，客户端另读指定名字；能确认同名定义才接受现状，不能单凭 422 判成功。以上任何一步都没有给某张 Issue 贴标签，观察仓库标签列表无法推断某张 Issue 启动过 Flow。

## A.4 Webhook 校验

[接收端](../../app/controler/http/api.py)先限制体积，以原始字节核验签名，再检查投递 ID、事件名和内容。202 表示已收件。消费者在数据库事务中处理业务并完成收件记录，提交后才唤醒工作端。

| 现象 | 下一步 |
| --- | --- |
| 没有投递 | 核对仓库是否在安装范围内，App 是否订阅相应事件。 |
| 401、400 或 413 | 分别检查签名、消息格式或请求大小。确认代理没有重新编码正文。 |
| 同一 ID 收到 409 | 对照原始投递摘要。不要用旧 ID 提交不同内容。 |
| 202 后迟迟未开工 | 查看同仓较早的失败投递、当前领取和路由结果。[收件箱操作](../operations/webhook-inbox.md) |

例如，给 `owner/repo#7` 加标签后，若 GitHub 再次投递同一事件，可以沿两个调用点判断该由谁重试：

1. [HTTP 入口](../../app/controler/http/api.py)经 [ServerRuntime.receive_webhook](../../app/controler/runtime.py) 调用 [WebhookStore.receive](../../app/persistence/webhooks.py)，传的是 **delivery ID**、事件类型、解析后的对象和**原始字节**的 SHA-256。正常返回没有 Flow ID：新收件已提交，或同一投递早已收下。重复请求不会重置处理进度。
2. [WebhookConsumer.sweep](../../app/controler/events/webhooks.py) 调用 [WebhookStore.claim](../../app/persistence/webhooks.py)，拿到带领取凭据的 `Webhook`；`None` 表示此刻没有可领的投递。消费者调用 [normalize_webhook](../../app/github/webhooks.py) 一次。Issue 标签命令先由 IssueService 在事务外核对远端标签，再用 `lock(item)` 复核领取权，事务内登记目标、动作证据和控制台观测；`complete(item)` 成功才能连同业务修改提交。处理失败由消费者调用 [WebhookStore.fail](../../app/persistence/webhooks.py) 安排退避或标记 `blocked`。已提交后即使唤醒失败，也由周期扫描接手，无须重新加标签。

[业务触发模块](../../app/controler/github_sync/triggers.py)保存投递身份和必要的操作证据。普通评论、未合并关闭、重开、同步及失败检查只触发目标读取。合并、编辑、删除、评审提交和授权命令保留不可由当前快照还原的证据。机器人过滤仅作用于需要用户行为的分支，不能挡住合并、CI 和控制台观测。默认分支更新只为配置的 Skill 仓库登记提交后回调。

[TaskScheduler](../../app/controler/scheduler.py) 以 `github-reconciliation` 登记定时任务，默认每次登记完成后等待 300 秒。启动时另行发现缺失目标并恢复到期工作，已持久化的期限不重置。[执行器](../../app/controler/github_sync/dispatcher.py)按可用并发槽领取单个目标，同一 Flow 的同一来源串行读取，其他目标无需等整批完成。PR、CI 和讨论各有并发上限。提交后的提示能提前唤醒对应来源，不能提前结束限流退避。分页中到达的提示会在末页后触发一次完整复查。实时唤醒不改变下一周期的时间。

[远端读取器](../../app/github/queries.py)在事务外用对应安装的凭据取回当前状态。[资源同步](../../app/controler/github_sync/observation.py)重新锁定 Flow，复核 Attempt 和交付，将评论与评审同时交给反馈处理器和控制台，连同扫描进度一起提交。控制台统一确定归属，忽略读取开始后已有新版本的对象，避免同秒编辑被旧页面覆盖。周期任务也会登记活跃 Issue 描述和标签的补读。标签现状无法证明谁执行了操作，因而不能据此启动或取消 Flow。

[控制台适配器](../../app/github/console.py)生成目标、版本和刷新来源。[同步存储](../../app/persistence/console_sync.py)按 PR 优先、无关联 PR 时按 SHA 查找交付，按 Flow ID 顺序锁定发布行。历史 PR 允许追加历史，当前发布的 SHA 才能触发 CI 刷新。检查套件只触发补读，远端缺页不能作为删除凭据。

入口保存原始摘要有一个具体后果：`{"action":"labeled"}` 与 `{ "action": "labeled" }` 解析后字段相同，签名和摘要的输入字节却不同。假定两次请求各自通过验签，事件名和 delivery ID 相同，第一份已经收件，第二份会遇到内容冲突。原样重送才是重复投递。代理转发请求时若先解码再生成 JSON，即使只多一个空格，也可能在摘要检查之前就因签名不匹配收到 401。

如果 GitHub 已显示 202，可以用收件箱状态区分下一步：

| 观察到的顺序 | 预期结果和原因 |
|---|---|
| 同一个符合触发条件的加标签事件连续送两次，消费者尚未扫描 | 只有一条 `pending`；第一次扫描处理 1 条，创建该 Issue 的活动 Flow。处理完再原样送一次，扫描处理 0 条，Flow ID 不变。 |
| 消费者领取记录后停顿，领取到期后才恢复 | 旧领取者不能靠原来的凭据确认完成。后续扫描重新领取、核验并完成，避免旧进程覆盖新处理结果。 |
| 同仓库先到的事件反复处理失败 | 退避期间保持仓库顺序。进入 `blocked` 后，只有同一 Issue 或 PR 编号的后续投递继续等待，其他编号可以推进。 |

[收件与重放测试](../../tests/test_webhook_inbox.py)断言重复投递前后的 Flow ID；同文件的 `test_poison_delivery_does_not_block_following_event_and_can_retry` 验证第一条投递达到十次尝试并阻塞后，同仓库其他 Issue 和另一仓库的投递都能完成。重试第一条不会重复处理已完成的投递。这里的重试对象是 delivery ID，重新给 Issue 加标签会制造另一个事件。

## A.5 密钥管理

App 私钥和验签 secret 留在 control。首次派发与续签共用[同一签发入口](../../app/controler/workflow/coordinator.py)，每次都重新申请权限，核验仓库、权限和 bot 身份。[Worker](../../app/worker/execution/executor.py) 在启动 Agent 时传入本轮令牌。一轮结束后若令牌已过期，Worker 通过当前控制连接换发。交付未完成时，用新环境恢复原会话；恢复不要求工作区干净或已有可推送的提交。control 在签发前后复查任务仍有效；请求不能延长租约或选择其他仓库。停止任务后不会再换发，先前交付的令牌仍按 GitHub 的有效期失效。[续签检查](../../app/controler/workers/credentials.py)

因此 worker 可以推分支，却不需要持有 control 用于写 PR 的凭据。首轮工具 `flow.open_pr` 只记录经远端 ref 核验的开 PR 意图；control 收到并接受终态结果后才创建或复用 PR。反过来，GitHub 收到了写请求却没返回响应，本地超时也不能证明远端没有执行：写评论要先按本 App 作者和精确标记找回，不能直接发送第二条。[工具服务](../../app/controler/workers/flow/service.py) · [外部写入处理](../../app/controler/workflow/effects.py)

派发时有两种 token：[JobCoordinator.initialize_execution](../../app/controler/workflow/coordinator.py) 收到的 `token` 标识这次 Job 分配，和 worker、连接代次一起用来核对领取权。另一个 token 由 control 按 Flow 保存的 installation ID 和仓库名调用 [Installation.create_push_capability](../../app/github/apps.py) 换取；返回的 `PushCapability` 才含 GitHub 凭据、有效期及 bot 身份。[协调器](../../app/controler/workflow/coordinator.py)只为工作区初始化和 `CodingTask` 装配这个私密字段。签发失败且领取仍有效，由 control 将 Job 记为失败；签发期间领取权已变化，则丢弃本次准备结果，不交给旧 worker。

`AGENTFLOW_GITHUB_REQUEST_TIMEOUT_SECONDS` 默认 30，须为正有限数；修改后重启 serve。它限制连接、读、写和连接池等待等单个网络阶段，不限制整轮分页或恢复的总时长。[错误分类](../../app/github/errors.py)区分临时故障与有证据的未发送或拒绝；即使 HTTP 200，GraphQL 写入也可能部分成功且附带 errors。[客户端契约测试](../../tests/test_github_client.py)

**有个人 Git 配置的主机。** [凭据环境用例](../../tests/test_worker_github_environment.py)先配置一个能返回个人用户名的全局 credential helper，再在带 assignment 的子进程环境中对目标 URL 执行 `git credential fill`。Git 应返回用户名 `x-access-token` 和本轮凭据；个人名和个人密码均不出现。测试使用假 secret，并捕获输出做断言。在真实主机上，该命令会返回可用密码，不要把命令输出贴进排障记录。

编码进程使用本轮任务的 `GH_TOKEN` 和隔离的临时 gh 配置。推送成功后，control 仍需独立核实远端 ref、PR 和本地计划。

## A.6 可选的组织 Projects v2

`AGENTFLOW_PROJECTS` 用现有项目、单选字段及选项 ID 描述映射。以下配置仅示意结构，需替换为实际 ID。

```json
{"owner/repo":{"installation_id":42,"project_id":"PVT_xxx","status_field_id":"PVTSSF_xxx",
"options":{"todo":"option1","in_progress":"option2","in_review":"option3","blocked":"option4","done":"option5"}}}
```

[投影查询](../../app/persistence/projects.py)取当前有权更新该 Issue 的 Flow，将 `queued / running / review / blocked / archived` 依次映射到上述五种状态；没有 Issue 的任务不会建卡。[同步器](../../app/controler/github_sync/projects.py)分别确认「卡已添加」和「Status 已设置」。添加响应丢失时先查远端；无法确认时保留不确定状态，人工删除的已知卡也不会自动重建。限流或看板离线只延后同步，不阻止 Flow 归档和释放 worker。[投影故障测试](../../tests/test_project_sync.py)

`agentflow project check owner/repo` 只读核对安装、看板、字段和选项；`agentflow project status owner/repo` 查看期望版本、确认版本及错误。修复授权或字段后，`agentflow project retry owner/repo` 重新安排核对，不授权重复添加一张结果未知的卡。

可以把期望版本理解为「根据当前 Flow，现在应该展示什么」，把确认版本理解为「control 在 GitHub 上已经核实到哪一次变化」。例如同步器正在把卡片改为 `in_review`，用户此时取消 Flow，期望版本转为 `done`。旧请求即使成功返回，也只证明较早的一次写入；同步器不能拿旧响应确认新版本。下一轮重新核对并设置 `done` 后，两边才能追平。[并发写入用例](../../tests/test_project_sync.py)同时覆盖了在读取期间发生变化的情形：在写入前已发现期望过时，连那次 `in_review` 都不应发送。

另一个常见现场是服务重启后看到版本落后。若添加卡片已经生效、只是响应丢失，恢复扫描先找现有卡和选项，预期仍只有一次 `add`，状态写也无需重复。若管理员明确删除或归档了已知卡，重试后记录仍可保持阻塞，避免自动推翻人的决定。同一张 Issue 取消旧 Flow 后再启动新 Flow，则由新 Flow 接管既有投影，期望回到 `todo`，不额外添加卡片。这三个场景分别涉及回执、人工操作和归属切换；判断是否要干预之前，先比对 Issue、当前 Flow 和投影版本，再看页面上的 Status 文案。[恢复与接管用例](../../tests/test_project_sync.py)

## 合并指向工作分支的 PR

`flow.get_flow_info` 返回查询时的分支和合并资格。目标必须是本次工作分支。核对来源仓库、目标、完整提交和 CI 后，才可以针对已审阅的 SHA 使用 `flow.merge_pr`。提交发生变化就重新审阅。[控制端复核](../../app/controler/workers/flow/merges.py) · [合并测试](../../tests/test_pr_merges.py)

[Worker MCP](../../app/worker/execution/mcp.py) 向首次编码和修订提供两个工具。[协议 v58](../../app/contracts/protocol/tools.py) 为查询和合并分别定义请求和响应。[Controller 路由](../../app/controler/workers/flow/routes.py) 复用当前编码分配、连接、租约和工作区校验。

[flow.get_flow_info](../../app/controler/workers/flow/info.py) 限定同仓同安装，返回指定 Flow 的工作分支和 PR。调用方缺少合并权限时仍可查询，`can_merge` 表示查询时的判断。查询不占用交付锁，完成任务后丢弃迟到的结果。

`flow.merge_pr` 只接受编号和完整来源 SHA，不要求来源关联 Flow 或先查询。Worker 将合并与交付串行执行。[Controller](../../app/controler/workers/flow/merges.py) 通过 [GitHub 客户端](../../app/github/merges.py) 查验同仓来源、默认分支、精确目标 ref 和 CI。写前在短事务内复查授权并取得一次发送权，用现有安装身份请求带来源 SHA 的同步合并。GitHub 仍执行保护规则。目标无法原子锁定，在途改投可能已生效，事后检查只能报告异常。

[pr_merge_writes](../../app/persistence/merges.py) 按仓库 ID 和 PR 号排除重复写入。明确未发送或被拒绝时释放，其他情况保留原始提交和可用的响应 SHA。已有记录只允许核验，进程重启不会自动续跑。已有 v3 库启动时建表，试用旧协议的库同时迁移已发送或可能已发送的记录。该表不参与交付检查，Worker 不修改工作区。原有归档仍由 webhook 和对账处理。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_ingress.py tests/test_webhook_inbox.py tests/test_github_client.py tests/test_repository_labels.py tests/test_project_sync.py
```

分别检查相同投递不会重复建任务、删除标签时能区分目标消失和标签已删除、项目同步重试不会重复建卡。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/github-app.md)

## GitHub 文本何时可以进入任务？

[文本处理模块](../../app/github/text.py)为 GitHub 资源提供三种可读文本。标题和提交消息用普通文本，正文与评论按 Markdown 区分注释和代码，差异片段用代码转义。评审版本和控制台读取旧记录时也应用这些规则。任务准备在清理后检查 Issue 是否还有可读内容。

Webhook 验签和审计使用原始投递。适配层从原始评论提取停止请求，控制端核对事件类型、作者和权限。机器人回执也按原始行比对。可读文本仍可能包含恶意指令，不能据此授予权限。过滤范围和示例见[外部文本方案](../plan/sanitize-github-external-input.md)。

评审上下文在裁剪后再过滤一次，避免截断的反引号改变注释含义。历史快照沿用入库时的内容计算摘要和核对失效条件。交给 Judge 和 Worker 的是可读副本，读取不会改写快照。
