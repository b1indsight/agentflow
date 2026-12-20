# 重新开工后，旧 PR 还能改变当前任务吗？

同一个 Flow 先后交付 PR #17 和 #29。此时才收到 #17 的合并事件，应把合并事实记到原来的 Attempt。#29 的分支、审核和执行仍然独立。

## 先确认这次操作属于哪次开工

| 操作 | 身份如何变化 |
| --- | --- |
| 创建任务 | 同一事务创建 Flow、首个 Attempt 并排入 `initial`。入队失败时整笔回滚。 |
| 修订、重试失败任务、断线恢复 | 沿用当前 Attempt。替换 Job 或重建编码会话可以改变任务 ID 或会话代次。 |
| 归档后重新开工 | Flow ID 不变。建立新 Attempt，切换 `current_attempt_id`，重新安排初始化。 |
| 重开 GitHub PR | 更新对应交付的事实。已作废的评审授权不会恢复，归档的 Flow 也不会自动开工。 |

[Attempt](../../app/domain/attempts.py)保存会话与交付。ID 是全局标识，不能拿它计算这是第几次开工。排查时先在[活动账本](../architecture/flow-ledger.md)对齐 Flow、Attempt 和 Job，再按交付记录查 PR。

## 两个窗口同时点击重新开工

归档和重新开工都要提交页面读到的 `expected_attempt_id`。[存储层](../../app/persistence/flows.py)在锁内比较当前指针。第一个窗口成功后，第二个窗口的请求就已过期，即使新一轮也已结束。刷新页面，检查当前开工记录和工作区释放情况后再决定是否继续。

## 迁移前的链接

标记为历史记录的 Flow 只展示切换时保存的状态与活动。要继续工作，从旧详情按正常权限创建后继 Flow。新任务保留来源关系，单独建立 Attempt 和工作区，不沿用旧会话、分支或未完成的 Job。同一 Issue 已有活动任务时，先打开已有任务。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_pr_lifecycle.py tests/test_flow_archive_activity.py tests/test_workflow_transactions.py tests/test_flow_attempt_migration.py
```

分别模拟首次创建中断、旧 PR 迟到和历史任务继续工作。核对事务回滚后的记录数，以及事件最终写入的 Attempt。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/flow-attempt-lifecycle.md)
