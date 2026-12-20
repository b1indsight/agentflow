# 从异常现象找到负责的模块

给 Issue 加了标签，却没看到 PR。先找到最后一个已经成功的动作，再沿下一行查下去。一次投递、一次任务分配和一次 GitHub 写入使用不同标识。

| 最后看到的证据 | 下一步查哪里 | 用什么关联 |
| --- | --- | --- |
| GitHub 返回投递结果 | [HTTP 入口](../../app/controler/http/api.py)与[收件箱](../operations/webhook-inbox.md) | 投递 ID、事件类型、仓库 |
| 收件记录已完成 | [事件路由](../../app/controler/events/router.py)与[创建事务](../../app/controler/workflow/creation.py) | 仓库、Issue、Flow ID |
| Flow 已排队 | [分配存储](../../app/persistence/assignments.py)与[协调器](../../app/controler/workflow/coordinator.py) | Attempt、Job、Worker、工作区代次 |
| Worker 已接单 | [执行器](../../app/worker/execution/executor.py)与[本地记录](../../app/worker/state/execution.py) | Job 与本次分配身份 |
| 分支已经推送 | [Flow 工具](../../app/controler/workers/flow/service.py)与[结果应用](../../app/controler/workflow/results.py) | 远端 SHA、调用回执、交付版本 |
| GitHub 已有 PR | [交付生命周期](../../app/controler/workflow/lifecycle.py)与[评审循环](review-loop.md) | PR 号、当前提交、反馈版本 |

## 包依赖边界

[领域层](../../app/domain)根据事实作决定，[契约层](../../app/contracts)约束两端可交换的数据。[通信层](../../app/communication)负责连接、调度和回复关联。控制端组合[持久化](../../app/persistence)和 [GitHub 资源](../../app/github)，工作端使用[工作区](../../app/worker/workspace)和[编码适配器](../../app/worker/agents)。引入新依赖前先核对[现有例外](import-direction-audit.md)。

### 4.7 Store（PostgreSQL）

一笔本地事务可以同时写入 Flow、Attempt 和首个 Job。若入队失败，不能留下半个任务。远端创建 PR 无法随数据库一起回滚。控制端需要保存计划、核对远端效果，并区分「尚未发出」与「已发出但没有收到响应」。[事务测试](../../tests/test_workflow_transactions.py)和[故障恢复测试](../../tests/test_result_recovery.py)分别覆盖这两条边界。

## 工作端怎样选目录、工具和模型

分配指定仓库、位置、代次和 Flow。`INITIAL` 对齐工作区，`ASK` 处理命名和可选技能，`CODING` 才进入编码或答疑。明确选择的编码后端跟随 Attempt，未指定时按领取时适用的默认值确定。Worker 还会核对自己允许使用的后端。[任务分工](../plan/workflow-job-kinds.md)

### 有损 fork 怎样复用推理和创建流程？

调用方给出源 Flow 和截点，控制端只在源任务当前轮次中定位公开记录。合适的推理执行者将选定内容概括成新任务的输入，再走创建流程。新 Flow 有自己的身份和执行记录。摘要可能省略细节，需要精确复现时把原始命令、错误和验收条件写进需求。

若截点属于旧轮次，先重新定位当前记录。若只想知道对方进度，使用[跨 Flow 历史查询](../plan/early-session-and-cross-flow-history.md)，无需创建新任务。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_boundaries.py tests/test_workflow_transactions.py tests/test_lossy_flow_fork.py
```

创建事务失败时没有孤立任务。成功派生时，目标 Flow 可以独立推进，原任务的工作区与评审归属保持不变。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/components.md)
