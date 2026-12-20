# 从一条需求到一张 PR

有人要求「导出的 CSV 增加一列 UTC 日期」。提交后关掉浏览器，任务还在吗？控制端保存了任务就能再次打开。要确认代码改到了哪里，还得看工作端的执行记录。要确认能否评审，最后看 GitHub 上的 PR 和提交。

[查看交付图](diagram.html) · [亲自走一遍首次交付](../feature-walkthroughs/first-delivery.md) · [沿代码定位责任模块](components.md)

## 控制端记住约定，工作端保留现场

| 你想核对什么 | 去哪里找 | 还需要什么证据 |
| --- | --- | --- |
| 需求是否登记 | 控制端 PostgreSQL 中的 Flow、当前 Attempt 和首个 Job | 从 GitHub 进入时，Webhook 收件成功只说明通知已到。 |
| 谁在修改文件 | 工作区绑定、分配令牌和 Worker 本地执行记录 | 已领取的 Job 可能仍在准备。检查启动通知和日志。 |
| 代码是否可供评审 | 远端分支、已核验的提交和交付记录 | 推送完成后还要核对 PR 的来源、目标和当前提交。 |

## 为什么有 Flow、Attempt 和 Job 三个名字？

Flow 是用户一直访问的任务。一次开工对应一个 Attempt，同一轮中可以有多个 Job。比如先准备目录、再确定分支名、再编码。评审要求补测试时，可以在同一轮追加编码任务，沿用原 PR。

归档后重新开工，Flow 链接不变，新的 Attempt 有自己的交付记录。旧 PR 此时才合并，只能纠正旧轮次的事实。[用两张 PR 区分前后两轮](../plan/flow-attempt-lifecycle.md)

## 一条连接如何成为可用的工作端

Worker 主动连接控制端，报告身份、执行能力、工作区清单和需要恢复的记录。控制端核对旧分配，再由注册回复说明能否接单。清单还没送完时，不能因为已连上就断定有空闲位置。

分配带上工作区标识和代次。即使两个任务使用同一仓库，Worker 也要分别核对写入位置。控制端更换连接时要处理迟到回复，业务层还要防止旧分配改写当前结果。[连接协议](../plan/session-event-architecture.md) · [工作区交接](../plan/workspace-lifecycle-and-cleanup.md)

## 读懂看板上的一个状态

- `queued` 表示等待调度。先查有无满足仓库、能力和绑定条件的 Worker。
- `running` 可能仍在准备。`finalizing` 与它在看板上归为一组，此时应查看收尾进度。
- `review` 时看 PR、当前提交和待处理意见。`blocked` 时先读原因，区分等待用户决定和执行状态待核实。
- `archived` 表示本轮业务结束。旧执行是否已停止、工作区是否已释放，还应核对[停止回执](../feature-walkthroughs/recovery.md)。

## 从调度追到会话

注册就绪后，控制端根据任务要求选择工作区，记录分配并授权执行。Worker 启动编码代理后，控制端按 Attempt 和会话标识向原 Worker [查询历史](conversation-api.md)。即使看到了最后一条消息，也要单独核对结果是否已接纳。

例如，控制端已经收到了 CSV 修改结果，但还没把回复写回 GitHub。这时先查[结果应用](../../app/controler/workflow/results.py)和待执行的外部操作。直接再次派发编码，可能重复修改同一批文件。

状态定义见[领域模型](../../app/domain/models.py)，跨进程的持久记录见[Flow 账本](flow-ledger.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_flow_states.py tests/test_remote_e2e.py
```

观察原 Worker 在控制端替换后能否完成同一个任务。应只产生一次执行结果，恢复后的交付仍指向原分支。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/overview.md)
