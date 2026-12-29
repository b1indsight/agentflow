# Flow 首次绑定工作区时的全局优先级调度

沿用启动依赖和基线检查。放行后，所有等待首次绑定的就绪 Flow 一起排队，优先级高的先选机器。每选定一台机器就扣除本轮用掉的容量，后面的 Flow 可以改选其他机器。暂时无处可跑的 Flow 留队，调度继续。已绑定工作、释放后重新绑定和独立 Ask 沿用各自的领取规则，不抢占运行中的工作。

## 验收示例

### 两个 Flow 都偏好同一台机器

沿用[多机资源评估场景](../../tests/test_resource_placement.py)。让 `a` 和 `b` 各有一个可用执行名额和一个匹配的空目录，连接代次均为 `epoch`。两台都满足两个任务的约束，`a` 对两项的评分都更高。先暂停工作区领取，允许独立推理完成。两项分别定为 `research` 和 `deploy`，其余条件保持不变。

```python
from app.controler.workflow.creation import FlowService
from app.controler.workflow.job_scheduling import JobSchedulingService

create = FlowService(database).create_flow
study = create("owner/repo", None, 42, task_content="比较三家云厂商的定价并提交选型建议")
release = create("owner/repo", None, 42, task_content="把已验证的版本部署到生产环境")

# Resume workspace claims after both assessments settle.
claim = JobSchedulingService(database).assign_job
on_b = claim("b", "token-b", "epoch")
on_a = claim("a", "token-a", "epoch")
assert on_b.flow_id == study.id
assert on_a.flow_id == release.id
```

当前[每个 Flow 单独选机](../../app/domain/scheduling/policy.py)都会选中 `a`，所以 `b` 先轮询会空手返回。预期部署先选定 `a`，调研使用剩下的 `b`。即使 `b` 先领取，也只提交调研在 `b` 上的绑定，部署等 `a` 领取。换一组相同初始条件，交换轮询顺序，两个绑定应完全相同，均无落选。

### 独立 Ask 夹在调研与部署之间

只留 `a` 的一个工作区，另有独立推理槽。按顺序创建调研 A、入队一条独立 Ask B、创建部署 C。待 A、C 定级就绪后，分别让默认槽可领和不可领 B，使用全新队列各演示一次。

```python
from app.contracts.protocol.execution import AskTask
from app.domain.ask import AskMessage, StandaloneAskInput
from app.persistence.jobs import JobStore

study_a = create("owner/repo", None, 42, task_content="调研云厂商的定价")
ask_b = JobStore(database).enqueue_ask(AskTask(input=StandaloneAskInput(
    messages=[AskMessage(role="user", content="Summarize the pricing question.")],
)))
deploy_c = create("owner/repo", None, 42, task_content="部署已验证的版本")

# Hold B in the queue until both workspace requests are ready.
first = claim("a", "one", "epoch", blocked_flows=set())
if first.id == ask_b.id:
    assert not first.uses_workspace
    first = claim("a", "two", "epoch")
assert first.uses_workspace and first.flow_id == deploy_c.id
```

当前[队列按 Job 创建顺序遍历](../../app/persistence/assignments.py)，A 可以先占用工作区。预期两次都是 C 首先绑定，A 落选一次。B 仍按独立推理的能力和连接限制领取。单独领取 B 时，A 和 C 的计数都不变。

### 其他边界

| 场景 | 预期 |
| --- | --- |
| 部署等待上游或基线，或要求 CUDA 而只有 CPU 可用 | 调研可以绑定，部署不计落选。放行且有匹配机器后才竞争 |
| 单个名额，每次释放后都有新部署到达 | 调研落选 3 次后按 `docs` 排序，15 次后按 `deploy` 排序，第 16 次凭落选次数胜出。绑定后仍为 `research`，计数归零 |
| 同级同次数，或同一 Flow 有多个可选目录 | 先排队的 INITIAL 优先，一次成功领取对每个落选 Flow 至多记一次 |
| 并发抢最后一个名额、空轮询、锁冲突、取消、回滚 | 只有成功提交的首次绑定能触发记账。重启或替换未绑定的 INITIAL 不丢已累计次数 |
| 已绑定的编码工作、释放后重新绑定与新部署并存 | 保持原有工作区和排队规则，已绑定过的 Flow 不参加提级 |
| 直接父级为 `docs`，fork 的历史来源为 `deploy` | 普通派生和 fork 都从 `docs`、零次落选开始，另行评估资源 |
| 首次输出仅分类有效，或仅 CUDA 约束及引文有效，补评超时 | 保留有效部分，只有缺失部分降级。有效的 CUDA 限制仍排除 CPU 机器，重复扫描不发起第三次推理 |

## 跨模块契约与行为

### Flow 持有基础值和落选次数

[Flow](../../app/domain/models.py) 和[持久化模型](../../app/persistence/schema.py)增加 `priority: FlowPriority | None`、`scheduling_misses: int = 0`，分别限制为六档或未定级、非负整数。有效等级在调度时计算。Job 不增加优先级、等待次数或排队位置。

| 从高到低 | 按主要交付目标分类 |
| --- | --- |
| `deploy` | 发布、部署或回滚 |
| `fix` | 修复缺陷或排查故障、回归 |
| `feat` | 新增或改变功能，包括为实现功能而读代码 |
| `refactor` | 保持行为的重构、代码维护或单独梳理代码调用关系 |
| `docs` | 编写或修改文档 |
| `research` | 非代码调研，例如市场调查、产品选型 |

新根 Flow 待推理时为未定级。[派生和 fork 的共同入口](../../app/controler/workers/flow/service.py)在创建事务中读取锁定的直接调用方，通过 `FlowService.create_flow(..., priority=...)` 传给 `FlowStore.insert_flow`。只传基础值，不从依赖、历史来源或临时提级取值。重开保留已有定级。

已有且绑定过的 Flow 缺少基础值时按 `research` 处理。未绑定、未定级的根 Flow 走首次评估。[列表与详情](../../app/contracts/console.py)只读展示基础值，读取旧卡片时缺字段默认 `research`，与新任务明确未定级区分。无需批量刷新卡片，也无需兼容未上线的中间版本。

### 推理沿用标准 Job 生命周期

[PlacementService](../../app/controler/workflow/placement.py)复用冻结的任务正文和[独立 Ask](../../app/controler/workflow/ask.py)。任务正文作为待分类数据。需要资源评估时，同一次结构化输出提供 `priority` 和现有资源需求，分别校验枚举、资源字段和原文依据，保留系统、架构、GPU 三项显式约束。已有基础值时只补资源。支持 JSON 推理但缺资源上报时只定级，沿用无资源上报的适配条件。

- [JobStore](../../app/persistence/jobs.py)继续负责入队、领取后的结算与恢复。已派发的临时故障或无效回答允许一次补评，沿用来源 INITIAL 关联并区分首次和补评，重复扫描、重启和迟到回执不得重置次数。尊重服务方的重试等待时间。派发前断线按原流程重新排队，取消不触发补评。
- 已验证的基础值和资源约束独立保留，补评只补缺项。等待补评时仍不可领取。只向当前 Attempt 仍有效、未绑定且排队的 INITIAL 和所属 Flow 提交结果。显式重新评估可更新资源，不能改写基础值或清除落选次数。
- 入队前无推理能力或评估结束仍缺分类时，新根 Flow 默认 `feat`。资源判断缺失时沿用[中档降级](../../app/domain/scheduling/resources.py)。推理入队后若一直没有兼容 Worker，由 [Job 巡检](../../app/persistence/assignments.py)在恢复期限届满时结算，避免无限等待。其他用途的 Ask 不增加重试。

### 就绪筛选、全局排序和逐个选机

1. [启动调度](../../app/controler/workflow/scheduler.py)继续负责依赖和基线放行。[AssignmentStore](../../app/persistence/assignments.py)提供全局首次绑定快照，每个 Flow 只取当前 Attempt 的一个就绪 INITIAL，排除取消、退避、仍在评估和其他等待条件。只要有过 `flow_executions` 记录，即使已释放，也走原路径。轮询者的仓库、目录和机器不限定这份快照。
2. [领域调度策略](../../app/domain/scheduling/policy.py)先排完整队列。每累计 3 次真实落选临时升一级，封顶 `deploy`。按有效等级降序、落选次数降序、INITIAL 创建时间和 Job ID 升序排列。独立 Ask、已绑定工作和重新绑定均不切断排序。
3. 按顺序为每个 Flow 在剩余容量上重新判断资格和评分。复用连接、后端、仓库、平台和[资源预留规则](../../app/domain/scheduling/resources.py)。优先得分高的机器，同分时按执行槽占用率升序、Worker ID 升序稳定选择，无评分时也使用这两个条件。每次选中立即扣除该机器的执行名额、对应仓库的配额和空目录，以及 CPU、内存、磁盘和适用的显存预算。无合适机器就跳过，继续后续 Flow。

[领取服务](../../app/controler/workflow/job_scheduling.py)保留 `assign_job(worker_id, token, connection_epoch, *, execute, blocked_flows) -> Job | None` 的单连接契约。领域策略返回本轮有序的 Flow、INITIAL 与机器对应关系，以及该名额的落选者。当前连接只能领取分给自己的首项。将这一选择用于原队列的首次绑定机会，其余工作保持原有顺序。移除首次绑定按当前机器预筛和锁后按单个 Flow 重选首选机器的路径，避免拒绝分到第二台机器的调研。

领取事务沿用 Worker、Flow、Job 的锁顺序，锁后按同一全局规则复核连接代次、工作区代次、任务和容量。失效选择不得提交，其他机器的试算不写绑定、租约或计数。下次领取以已提交状态重算。

首次绑定、领取和 [FlowStore](../../app/persistence/flows.py) 的计数更新一起提交。获选者清零。只有本轮未分到任何机器、且在本次获选者扣减容量前有资格使用该机器名额的候选才各加一次。分到另一台机器、锁冲突或无匹配资源均不计。只读查询复用适配规则，不推进计数。

实施时同步更新[组件职责](../architecture/components.md)、[派生说明](../architecture/derivable-flows.md)和[首次交付演练](../feature-walkthroughs/first-delivery.md)，从演练链接到上述场景的行为测试。

## 取舍

- 先按 Worker 筛选会让轮询顺序改变结果。先给每个 Flow 独立选机再比较优先级，会让首选相同的任务错过另一台空闲机器。全局逐个分配增加每轮读取和计算量，也允许高优先级先占用低优先级唯一适配的机器。
- 按 Job 顺序分段排序会让独立 Ask 隔开竞争者。独立推理槽和工作区各自领取，可保留现有连接协议，无需跨连接提前持有租约。
- 固定等级可能让调研无限等待。按轮询次数提级又会受到机器数量和轮询频率影响。按成功竞争记账增加事务写入，但等待进度可在重启后恢复。
