# 谁决定需要修订，谁保证只派发一次？

两条评论同时到达。甲说「日期应按 UTC 导出」，乙说「请保留旧列顺序」。如果只有甲带有有效的修订信号，而本批只选中了乙，就不能把甲的授权借给乙。

## 先固定本批内容

[评审存储](../../app/persistence/reviews.py)在锁内选定反馈，核对对应版本的信号是否仍有效且未使用。[评审策略](../../app/domain/review_policy.py)只使用选中的内容和这次核对结果。

| 选中的内容 | 决定 |
| --- | --- |
| 正文全为空白 | 不创建批次，已有等待批次不受影响。 |
| 只有乙，没有可用强信号 | 创建 `discussion` 批次，暂不生成修订指令。 |
| 甲乙都入选，甲的强信号可用 | 创建 `strong` 批次，按反馈顺序把作者与正文逐行写入指令。 |

最后一种情况下，指令应保留两人的要求。

```text
甲: 日期应按 UTC 导出
乙: 请保留旧列顺序
```

持久化层负责记录信号使用情况。决定产生修订时，批次状态和任务创建必须一起提交。若提交后响应丢失，重试要先检查已有任务。[评审循环](../architecture/review-loop.md)说明哪些讨论还需要进一步判断。

## 同样的分工怎样用于断线

[分配存储](../../app/persistence/assignments.py)在锁内取得最新执行事实。[恢复策略](../../app/domain/recovery_policy.py)返回保留、重新排队或阻塞。真正变更归属仍要在受保护的事务中完成。只看内存中的过期时间，可能漏掉刚到的结果。参见[可运行的期限示例](remove-unused-recovery-deadlines.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_review_batches.py tests/test_recovery_decisions.py tests/test_control_triage.py
```

先单独检查给定输入产生的决定，再核对中断重试后的批次、信号与 Job 数量。纯策略测试无法检验事务是否完整。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/workflow-decision-boundaries.md)
