# 一个 Flow 里为什么有多条 Job？

用户只要求增加 CSV 日期列。控制端需要先准备目录，再决定分支名与技能，最后才能交给编码代理。排查进度时，先读 [JobKind](../../app/domain/jobs.py)，再看该项的执行状态。

## 六类任务分别完成什么

| 类型 | 执行内容 | 完成后检查什么 |
| --- | --- | --- |
| `initial` | [初始化](../../app/controler/workflow/initial.py)仓库工作区 | 基线、绑定和技能准备是否就绪。 |
| `ask` | 只读准备，生成名称、选择可选技能 | 分支名与选择结果。这里不等待用户回答。 |
| `coding` | 首次编码、修订或回答问题 | 看用途、会话、工具回执与交付结果。回答问题可能没有代码提交。 |
| `inference` | 执行独立模型判断，例如分类评审意见 | 核对原请求和判断结果，后续由控制端决定是否安排修订。 |
| `archive` | [控制端处理合并通知](../../app/controler/workflow/archive.py)，也可见于历史清理记录 | 查通知和活动记录，无需等待编码 Worker 接单。 |
| `session_archive` | Worker 清理已结束 Attempt 的会话 | 核对 Worker 处理结果。会话清理可以在没有仓库工作区的情况下完成。 |

## 从最近一条记录向前追

- `initial` 已完成，仍未看到提交。先找 `ask` 的准备结果，再看 `coding` 是否已经派发。
- PR 下出现普通讨论。先找[评审决定](workflow-decision-boundaries.md)。判断完成后，只有需要修改时才会进入[修订流程](../../app/controler/workflow/revisions.py)。
- Job 已经 `done`，Flow 仍未结束。查看[结果处理](../../app/controler/workflow/results.py)安排的后续工作。单项完成不能证明整轮交付已经归档。

同一 Attempt 可以包含多个同类任务。定位重试时保留 Job ID，判断是否重新开工时比较 [Attempt ID](flow-attempt-lifecycle.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_coordinator.py tests/test_revision_recovery.py tests/test_archive_status.py tests/test_worker_inference.py
```

分别核对首次派发、修订恢复、本地归档和独立推理。检查实际执行者和生成的后续任务，避免只看最终状态。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/workflow-job-kinds.md)
