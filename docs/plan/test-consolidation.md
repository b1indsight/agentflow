# 怎样合并测试，又能定位是哪一步出了错？

同一次 `flow.open_pr` 调用，第一次读取远端分支失败，第二次读取成功。随后 Worker 重发原请求。测试里两次出现「远端一共读取了两次」，能删掉一个吗？

要看检查发生在什么时候。第一次检查限制了 SDK 的重试次数，第二次检查证明控制端复用了已有回执。如果只检查最后的总数，就分不清请求是在重试时发出的，还是在重放时多发的。[完整场景](../../tests/test_flow_tools.py#L168-L215)保留了这两个观察点。

## 按职责合并测试

文件按被验证的操作归组。只有入口、触发条件和预期结果都相同，才把重复用例收成一个。相同准备步骤可以共用，不同的失败时机仍要能单独复现。

例如，读取分支时，HTTP 状态决定是否重试，成功响应中的 SHA 长度影响[分支解析](../../app/github/repositories.py)。两项判断发生在不同阶段，因此用两组输入覆盖它们。

| 首次响应 | 重试成功后 | 重放同一调用后 |
| --- | --- | --- |
| 503 | 等待一次，保存完整的 40 位 SHA 和工具回执 | 返回同一结果，远端读取总数仍为两次 |
| 429 | 等待一次，保存完整的 64 位 SHA 和工具回执 | 仍关联原请求，回复有新的消息 ID，远端读取总数仍为两次 |

如果以后重试策略依赖 SHA 格式，应恢复交叉组合。远端持续限流时没有成功回执，另用[限流测试](../../tests/test_flow_tools.py#L217)检查调用方拿到的重试信息。

### 全套测试的归属

| 遇到的问题 | 从哪个测试开始 | 关键判断 |
| --- | --- | --- |
| 工具调用成功，终态消息却缺失回执 | [消息协议](../../tests/test_protocol.py#L497) | 准备完成和已开 PR 两种回执都能随消息往返。历史入库格式另查[持久化回执](../../tests/test_receipts.py)。 |
| 添加标签覆盖了用户标签 | [GitHub 客户端](../../tests/test_github_client.py#L655) | 使用增量请求。删除返回 404 时还要确认目标可见、标签确实不存在。 |
| 续读评论时漏掉下一条线程 | [GitHub 反馈读取](../../tests/test_github_feedback.py#L172) | 内层评论和外层线程分别使用自己的游标，续读后原页保持不变。 |
| 迟到的页面覆盖了更新的 Webhook | [反馈对账](../../tests/test_reconcile_feedback.py#L160) | 分别验证普通评论和线程评论。写入失败时数据与进度一起回滚，重启后从[已提交的位置](../../tests/test_reconcile_feedback.py#L538)继续。 |
| 判断完成后重复派发修订 | [评审决策](../../tests/test_control_triage.py#L225) | 批次更新和任务创建一起提交。中断后重试只能生成一项工作。 |
| PR 重开后旧评审又触发编码 | [PR 生命周期](../../tests/test_pr_lifecycle.py#L560) | 失效的评审信号跨批次、跨重启仍保持失效。 |
| 重启后提前核验结果 | [修订恢复](../../tests/test_revision_recovery.py#L783) | 保留远端给出的等待期限。结果核验与派发前准备分别计数。 |
| 会话翻页漏记录或读错 Worker | [单会话读取](../../tests/test_conversation_history.py#L539)与[跨 Worker 查询](../../tests/test_conversation_proxy.py#L339) | 读取器检查游标和字节预算，控制端根据每轮任务的归属选择 Worker。 |
| 旧执行器还在写文件，新任务就接管了目录 | [工作区交接](../../tests/test_workspace_inventory.py#L581) | 必须等待旧写入停止。仅缺结果或停止回执时，单独判断是否可以交接。 |
| 控制端升级后同一任务跑了两次 | [远程执行](../../tests/test_remote_e2e.py#L845) | 原 Worker 重连，原任务只完成一次。 |

### Worker 与模型输出

启动和续聊共用工作区准备，但命令行参数不同。[Amp 驱动测试](../../tests/test_amp_driver.py#L145)检查实际启动命令。续聊沿用原线程，不能把新的模型或推理强度传给已有线程。[非法线程 ID](../../tests/test_amp_driver.py#L362)必须在启动子进程之前被拒绝。

[交付结果](../../tests/test_revision_delivery.py)和 [Worker 启动](../../tests/test_worker_executor.py)分别检查业务模型与交给代理的文件。即使两处都出现 `input_request`，仍要区分字段是否必须出现和字段值是否允许为空。

## 流程与隔离

共享可写数据库或远端会让结果取决于执行顺序。数据库测试逐例建立独立 schema，连接关闭后再核对[账本](../architecture/flow-ledger.md)。需要写入仓库时使用隔离副本，工作区交接仍实际执行 Git 和 jj。外部代理、远端失败和等待时间可以在对应边界模拟。

纯输入校验不应为了复用数据而启动服务。反过来，[创建失败时的事务回滚](../../tests/test_workflow_transactions.py)和[多个 Flow 的并发恢复](../../tests/test_recovery_concurrency.py)必须观察真实提交结果。前端组件、浏览器、部署和在线测试继续使用各自的运行环境。

## 如何验证

按[本地验证说明](../verification/README.md)配置独立的 `AGENTFLOW_TEST_DATABASE_URL`。不配置时，数据库场景会跳过。以下命令从仓库根目录运行。

```sh
uv run pytest --collect-only -q
uv run pytest -q -rs \
  tests/test_flow_tools.py::test_open_pr_ref_recovers_within_the_same_tool_call \
  tests/test_reconcile_feedback.py::test_page_and_cursor_commit_atomically \
  tests/test_reconcile_feedback.py::test_slow_same_second_page_cannot_overwrite_webhook
uv run pytest -q -rs
```

第二条命令分别检查两种远端响应、两类页面的事务回滚，以及两类页面在评论被修改或删除后的表现。检查收集清单时，把原用例对应到新文件、测试名和参数。仅对比总数无法发现同名函数覆盖或不同场景被误合并。

## 配套文档的重写范围

以 [PR #357 的文档清单](https://github.com/b1indsight/agentflow/compare/a4186925cdbc8cc5dd564d228c83825d965fd1c3...e92739300d2ce60c563393cd024546b79f3d9d9e)为界，沿用 [Session 协议说明](session-event-architecture.md)从具体问题切入的写法。读者应能找到触发条件、预期结果、失败后的处理方式和验证依据。

- **架构文档**覆盖[总览](../architecture/overview.md)、[组件](../architecture/components.md)、[交付图](../architecture/diagram.html)、[会话 API](../architecture/conversation-api.md)、[GitHub 接入](../architecture/github-app.md)、[评审循环](../architecture/review-loop.md)和[简化评估](../architecture/simplified-architecture-table.md)。用同一条任务串起各模块的输入、输出和状态归属。保留图示及其文字说明，区分已实现行为和候选改进。
- **功能走查**覆盖[首次交付](../feature-walkthroughs/first-delivery.md)、[会话](../feature-walkthroughs/conversation.md)、[评审](../feature-walkthroughs/review.md)、[断线恢复](../feature-walkthroughs/recovery.md)和[工作区技能](../feature-walkthroughs/workspace-skills.md)。先说明操作者需要的条件，再按实际操作顺序写清每一步能看到什么，以及异常时从哪里继续。
- **方案记录**按主题区分现行合同和历史取舍。协议与历史查询涉及 [Session](session-event-architecture.md)、[统一消息](unified-message-protocol.md)和[跨 Flow 历史](early-session-and-cross-flow-history.md)。工作流涉及 [Attempt](flow-attempt-lifecycle.md)、[任务作废](job-retirement-simplification.md)、[恢复期限](remove-unused-recovery-deadlines.md)、[决策归属](workflow-decision-boundaries.md)和[任务类型](workflow-job-kinds.md)。部署与工作区涉及[更新](server-auto-update.md)、[迁移](worker-restart-machine-id-check.md)、[并发](worker-workspace-concurrency.md)、[工作区生命周期](workspace-lifecycle-and-cleanup.md)和[技能来源](workspace-skills.md)。另有 [GitHub 能力边界](github-capability-boundaries.md)和本页。
- **更新日志**只改[本次条目](../../CHANGELOG.md)，保留其他版本的发布记录。文档重写不改变应用行为、协议、测试代码和部署配置。

例如，读者从「旧 Worker 离线，为什么还能看到新消息」出发，应能从会话走查找到 API 的缺页表现，沿链接查到跨 Worker 的验证场景，并分清旧会话缺失和当前 Worker 离线。协议页应区分心跳与普通消息能携带的内容、固定格式校验与业务拒绝，以及调度键对执行顺序的影响。

保留已有文件路径和仍被引用的章节入口。将长篇修订过程链接到固定提交，避免读者把旧提案当成操作步骤。核对本地链接、章节和源码位置，运行可离线复现的示例，检查架构图的浏览器显示。需要真实发布、账号或外部服务的操作注明前提和未验证部分。

## 历史依据

[原始需求](https://ampcode.com/threads/T-01a1ced6-76ec-73e7-bdd4-bf05dcbb0875) · [早期测试精简方案](https://github.com/b1indsight/agentflow/blob/7af2bbe2fc5af827487857f18803dbc8f272c6c1/docs/plan/test-consolidation.md) · [重写前的场景与取舍](https://github.com/b1indsight/agentflow/blob/e92739300d2ce60c563393cd024546b79f3d9d9e/docs/plan/test-consolidation.md)
