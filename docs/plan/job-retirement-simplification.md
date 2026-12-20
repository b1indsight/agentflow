# PR 关闭时，排队和运行中的任务怎么办？

一次修订可能正在等候派发，也可能已经推送了提交。关闭 PR 后，两者都失去了继续修订的依据。已经发生的远端操作仍需核对。

## 先判断任务是否作废

[Flow.retires](../../app/domain/models.py)把任务类型、所属 Attempt 和[交付状态](../../app/domain/attempts.py)放在一起判断。按顺序检查，一旦命中就停止。

1. Job 属于另一轮 Attempt。即使是 `archive`，也不能作为当前轮的任务继续。
2. Flow 已有归档原因。除 `archive` 外，原任务作废。
3. 对应 PR 已关闭或合并。除 `archive` 外，原任务作废。

全部未命中，只说明任务还没有因这些条件作废。能否接纳新操作还要检查当前业务状态，派发还要有有效分配。`archive` 保留的是本地合并通知或历史记录，不能借它继续编码。

## 把关闭事件放在三个时间点

| PR 关闭时 | 应观察到的行为 |
| --- | --- |
| [派发准备](../../app/controler/workflow/coordinator.py)尚未完成 | 返回后复核任务资格。即使准备成功，也不能再授权旧修订。 |
| [执行结果](../../app/controler/workflow/results.py)已在路上 | 对应原分配处理结果和回执，不能因此重开交付或触发下一次修订。 |
| [评论请求](../../app/controler/workflow/effects.py)已经发出 | 允许按已有标记找回远端结果。不能用过期意图再发一条新评论。 |

关闭事实与排队任务的作废需要一起提交。若事务回滚，应从原状态重新处理事件。之后即使 PR 重开，也需要新的有效评审依据。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_pr_lifecycle.py tests/test_result_recovery.py tests/test_archive_recovery.py
```

关注关闭与派发准备交错的场景。分别检查 Worker 是否收到任务、迟到结果是否得到处理，以及远端评论数量。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/job-retirement-simplification.md)
