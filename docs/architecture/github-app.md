# GitHub App 收到通知后，谁能修改仓库？

假设 Alice 给 Issue #7 加了 `flow` 标签。GitHub 显示投递成功，但工作区里没有新提交。先查投递记录、发起人名单和安装权限。投递记录能证明事件是否送达，发起人名单决定能否创建任务，安装权限决定能对目标仓库执行什么操作。

## A.1 认证链

控制端从事件取得安装 ID，把仓库和 Issue 绑定到该安装。构造资源只确定身份。要判断 PR 是否开放，需要读取 GitHub 的当前状态。[资源与新鲜度](../plan/github-capability-boundaries.md)

控制端按本次分配签发单仓库推送凭据。Worker 用它推送指定分支。随后控制端读取远端 ref，并按执行结果创建或复用 PR。分配令牌还要与 Worker、连接和任务匹配，GitHub 凭据不能替代它。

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

## A.3 仓库标签

默认触发、评审中和完成标签分别为 `flow`、`flow:in-review`、`flow:done`。后台[标签核对](../../app/controler/reconciliation/labels.py)补齐定义，保留已有的颜色和描述。只有符合条件的加标签事件才能触发任务。若标签已经存在而任务没有创建，继续查收件箱和发起人。

## A.4 Webhook 校验

[接收端](../../app/controler/http/api.py)先限制体积，以原始字节核验签名，再检查投递 ID、事件名和内容。202 表示已收件。消费者在数据库事务中处理业务并完成收件记录，提交后才唤醒工作端。

| 现象 | 下一步 |
| --- | --- |
| 没有投递 | 核对仓库是否在安装范围内，App 是否订阅相应事件。 |
| 401、400 或 413 | 分别检查签名、消息格式或请求大小。确认代理没有重新编码正文。 |
| 同一 ID 收到 409 | 对照原始投递摘要。不要用旧 ID 提交不同内容。 |
| 202 后迟迟未开工 | 查看同仓较早的失败投递、当前领取和路由结果。[收件箱操作](../operations/webhook-inbox.md) |

## A.5 密钥管理

App 私钥与 Webhook secret 留在控制端。Worker 在任务环境里拿到受限凭据。检查隔离时沿[子进程环境测试](../../tests/test_worker_github_environment.py)核对仓库与身份，避免在日志中输出令牌。续期不会延长任务租约。

## A.6 可选的组织 Projects v2

`AGENTFLOW_PROJECTS` 用现有项目、单选字段及选项 ID 描述映射。以下配置仅示意结构，需替换为实际 ID。

```json
{"owner/repo":{"installation_id":42,"project_id":"PVT_xxx","status_field_id":"PVTSSF_xxx",
"options":{"todo":"option1","in_progress":"option2","in_review":"option3","blocked":"option4","done":"option5"}}}
```

用 `agentflow project check owner/repo` 核对配置，用 `agentflow project status owner/repo` 比较期望版本和已确认版本。修正权限后再执行 `agentflow project retry owner/repo`。写入响应丢失时先查现有卡片，防止重复添加。没有 Issue 的直接任务不建卡。[同步逻辑](../../app/controler/reconciliation/projects.py)

## 合并指向工作分支的 PR

`flow.get_flow_info` 返回查询时的分支和合并资格。目标必须是本次工作分支。核对来源仓库、目标、完整提交和 CI 后，才可以针对已审阅的 SHA 使用 `flow.merge_pr`。提交发生变化就重新审阅。[控制端复核](../../app/controler/workers/flow/merges.py) · [合并测试](../../tests/test_pr_merges.py)

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_ingress.py tests/test_webhook_inbox.py tests/test_github_client.py tests/test_repository_labels.py tests/test_project_sync.py
```

分别检查相同投递不会重复建任务、删除标签时能区分目标消失和标签已删除、项目同步重试不会重复建卡。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/github-app.md)
