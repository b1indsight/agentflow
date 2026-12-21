# F06 PR 自动通知与评审 Flow 唤醒

B 交付 PR 进入待审时，Controller 主动请目标分支的工作 Flow 审阅。B 无需再发指令，也无需等合并、归档或 CI 结束。允许 B 明确选择评审人。范围限于 Controller 管理的 PR 交付，不扫描历史 PR，不自动批准或合并。

## 验收示例与预期结果

在 `octo/demo`，A（42，Attempt 7）已推送工作分支 `feat/export`，默认分支为 `main`，配置的 GitHub reviewer 为 `maintainer`。A 创建 B（假设返回 88）后结束本轮等待。B（Attempt 9）推送 `fix/csv` 的提交 H1 后调用以下工具。

```python
# A
flow.create_flow(task_content="修复 CSV 引号转义", base_branch="feat/export", notify=[])
# B
flow.open_pr(title="fix: escape CSV quotes", body="Handle embedded quotes.")
```

B 按现有交付协议返回成功结果，`finish=null`。目前只会请求 GitHub reviewer。预期 #31 从 `fix/csv` 指向 `feat/export`，B 进入 REVIEW，原标签和 `maintainer` 请求保留。即使 CI 还在运行，A 也收到一次来自 B 的评审任务，含仓库、PR 链接、目标分支、完整 H1 和交付摘要。A 可调用 `flow.get_flow_info(flow_id=88)` 复核 PR、拉取差异并审阅。B 没有调用 `send_coding_command`。A 若正忙，任务持久排在已有输入之后，重启后仍只执行一次。

独立重做上述示例，C（123）是同仓第三方，控制台用户 `user:alice` 已验证，管理员将其映射到 GitHub 账号 `alice-gh`。

```python
flow.open_pr(title="fix: escape CSV quotes", body="Handle embedded quotes.",
             review_recipients=["flow:123", "user:alice", "flow:123"])
```

预期仅 C 收到一次任务，alice 在 B 的活动里看到请求，GitHub 请求 `alice-gh` 一次。A 和 `maintainer` 不新增请求。C 不因此获得合并权。其他独立场景如下。

| 条件 | 预期 |
| --- | --- |
| 省略名单，目标为 main、无人持有或两个当前 Attempt 同时持有 | 保留 GitHub 默认请求，记录跳过自动唤醒的原因，不猜测创建者 |
| 仅指定 `user:alice` 或仅指定 `flow:123` | 分别只走用户渠道或只唤醒 C，无默认补发 |
| 显式 `[]` | 无新评审请求，标签、已有 reviewer、线程和 CI 照常 |
| 相同 H1 的结果重放、重复 webhook、消费租约超时 | 每个接收者仍只有一条请求，已完成的 GitHub 请求不重发 |
| B 完成修订并以 H2 重新待审 | 新增一次 H2 请求；仅答疑、无新提交或反馈仍待处理时不发 |
| B 的结果来自旧 Attempt，或 A 在排队后换到 Attempt 8 | 前者不产生事件，后者使旧输入失效并记录原因，8 不接收 |
| 同名分支在别仓、PR 已改投、关闭或 head 过期 | 不向原分支或猜测的新目标发送过期请求 |

## 接口与职责

### 选择评审对象

- Worker MCP 与 Controller 的 `flow.open_pr(*, title: str, body: str, review_recipients: list[IdentityRef] | None = None)` 增加可选参数。沿用 [F04](unify-user-and-flow-identities.md) 的严格身份校验。拒绝裸登录名、非法引用、自指和越仓 Flow。显式列表按身份去重并替换两类默认对象。缺省或 null 使用 `settings.reviewers` 加唯一目标 Flow。与委派的 `TurnContext.notify`、`finish.notify` 独立。
- GitHub 仍接收登录名。现有 `AGENTFLOW_REVIEWERS` 直接使用，不反推 Access 用户。提议新增可选服务端配置 `AGENTFLOW_REVIEWER_LOGINS`，例如 `{"user:alice":"alice-gh"}`。只有显式用户且有映射时才追加对应 GitHub 请求，登录名忽略大小写去重。未映射时仅走 F05 用户活动，并展示未映射原因。不能把 Access subject、邮箱或 Flow ID 当作登录名。用户活动沿用 F05 的 owner 校验，失败单独记录，映射不授予控制台权限。
- Controller 将选择随已校验的工具意图保存，首次交付绑定到该 Attempt 的 `FlowDelivery`（新增可空名单，保留 null 与空数组区别）。修订没有 open_pr 工具，沿用该 PR 的选择。在 ResultPlan 中冻结本轮 GitHub 登录名和显式接收者快照（含目标 Attempt），重试不重读配置。缺省时在得到真实 PR 号并核验目标后才确定自动接收者。旧 Worker、旧 delivery 缺字段按缺省处理，已冻结的旧结果计划按原样恢复，不追补。

### 从交付到待审

[初次交付](../../app/controler/workflow/initial.py) 依据工具回执规划开 PR，[修订](../../app/controler/workflow/revisions.py) 目前仅在有反馈、已解决且有新提交时追加评审效果。两者继续通过 `review_effects` 处理现有标签和 GitHub 请求，替换其中的名单来源，保留现有回执、缺失 reviewer 补发和失败恢复。空名单不撤销已有请求。控制台修订和 CI 修复保持现有 GitHub 行为。

[结果处理器](../../app/controler/workflow/results.py) 在最终提交事务中，核对当前 Job、来源 Attempt、delivery 版本、PR 回执和最终反馈批次状态。只有成功交付 OPEN PR 并进入 REVIEW 才写评审通知。首次以确认的 PR 号和 head 为准；后续要求 code 轮交付不同于上一交付的新 head，且无等待反馈或未完成的线程处理，包括满足条件的 CI 修复和控制台修订。单独的 DELIVERY_APPLIED 也可能来自等待输入，不能用它单独触发。失败、取消、等待输入、普通进展、仅状态刷新和归档均不触发。

复用 [F01](authorize-pr-merges-by-target-branch.md) 的 GitHub 同仓读取 `merges.incoming`，在事务外核对真实仓库 ID、开放 PR、来源分支及 SHA、目标 ref 和远端目标 SHA。将共同的分支范围判断放在共享领域边界，合并时仍由 `merge_blocker` 独立检查权限、CI、草稿和可合并性。评审无需通过合并检查。自动查找按已验证的仓库、精确 base ref 匹配当前 Attempt 的 delivery.branch，排除默认分支、历史、归档及收尾中的记录。在登记通知的事务中判定唯一性，再排除自身；已有来源上下文指向该目标的旧 Attempt 时也不转给新 Attempt。显式 Flow 只要求同仓、当前有效且非自身，无需拥有目标分支。不存在或不唯一时不影响其他渠道。读取暂时失败沿用结果恢复机制，不把未知当作无人持有。

### 可靠投递与失效

- [F05](result-notifications-and-flow-wakeup.md) 当前只消费 `coding_result`，且按数字 Job ID 解码。新增独立 `pr_review` 类型，用仓库 ID、PR 号、来源 Attempt 和完整 head SHA 构成稳定 event_id。同一 PR 在该 Attempt 回退到已通知过的 SHA 时不再唤醒。一次事务冻结整轮选择（含空名单），重放不重新路由。调用 `NotificationStore.record(event_type=..., event_id=..., payload=..., recipients=...)`，沿用按事件和接收者唯一的回执。payload 包含来源 Flow、Attempt、Job、PR 快照、摘要及是否自动选择。GitHub 请求继续由原效果执行器负责，避免两个通道重复写 GitHub。
- 提交后唤醒 `NotificationConsumer`，定期扫描兜底。按类型解码、记录活动和清理失效记录，共用租约、退避、独立结算和 `enqueue_locked_input`。入队与回执同事务，重试沿用 request_id。Flow 输入沿用 NotificationMember，来源绑定 B 和 Attempt 9，默认 notify 为空，指令只要求核实并审阅。评审回复或消费通知本身不产生下一次评审事件。
- 投递前重新读取 PR 事实，锁内复核来源和目标 Attempt、当前交付及自动归属。排队激活前再次检查本地有效性，旧 head、已退役或归属变化的请求标记失效，不转交替代 Attempt。外部读取后仍可能改投，接收方审阅前须再次核对。网络失败独立重试，永久失败在 B 活动中列出对象和原因，不回滚交付或重发其他人的请求。
- 实现时同步更新[评审架构](../architecture/review-loop.md)、[首次交付](../feature-walkthroughs/first-delivery.md)和[复审步骤](../feature-walkthroughs/review.md)，链接上述验收用例对应的行为测试。

## 测试计划

1. 协议和配置测试覆盖旧请求、null、空数组、混合去重、错误身份、缺失映射、owner 不匹配及旧计划恢复。用 GitHub 替身断言实际请求参数、已满足请求的恢复和标签顺序。
2. 用 PostgreSQL 集成测试跑通 A 创建 B 到 A 收到任务，分别模拟空闲、繁忙、重启、并发消费及事务回滚。核对事件、回执、输入队列和实际激活次数，并验证 F05 普通通知仍能独立消费。
3. 用受控 PR 快照覆盖表中归属、改投、跨仓、失效和 H1/H2 场景。回归反馈批次等待、CI 修复、控制台修订、线程处理及 F01 第三方拒绝合并。确认没有自动合并、额外评论或回送任务。

## 取舍

在 open_pr 调用时通知可能早于实际建单；等待合并或归档会错过评审。按创建者寻址无法处理改投和第三方。直接发送临时指令会在重启时丢失，也无法绑定原 Attempt。采用事务回执和投递复核会增加读取开销，但能让每个接收者独立恢复，并保留失败证据。
