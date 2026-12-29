# Flow 优先级与等待提级

控制端先按启动依赖筛出可调度的 Flow，再按有效优先级排序，最后按序为每个 Flow 选择机器。当前[领取服务](../../app/controler/workflow/job_scheduling.py)先按发起领取的 Worker 筛选，再分段比较 Flow。插在调研和部署之间的独立 Ask 可能让调研先拿到工作区。两项任务都偏好同一台机器时，另一台可用机器也可能领不到任务。

优先级只影响首次绑定工作区的 Flow。控制端推断基础优先级，派生时沿用父级的判断。持续有部署到来时，已能执行的调研也有机会运行。保持依赖放行规则、资源约束、仓库配额和运行中任务不变。

## 验收示例

沿用[首次交付演练](../feature-walkthroughs/first-delivery.md)和[资源评估场景](../../tests/test_resource_placement.py)。Worker `a` 和 `b` 各有一个空闲执行名额和匹配的空目录，连接代次均为 `epoch`。两台机器都能执行以下两个 Flow，且 `a` 对两者的资源评分都更高。暂停工作区领取，让独立推理正常运行。用可控推理结果分别返回 `research` 和 `deploy`。

```python
from app.controler.workflow.creation import FlowService
from app.controler.workflow.job_scheduling import JobSchedulingService

create = FlowService(database).create_flow
study = create("owner/repo", None, 42, task_content="调研三家云厂商的计费方式并给出选型建议")
release = create("owner/repo", None, 42, task_content="把已验证的版本部署到生产环境")

# Wait for both assessments to settle before polling the workspace.
claim = JobSchedulingService(database).assign_job
on_b = claim("b", "claim-b", "epoch")
on_a = claim("a", "claim-a", "epoch")
assert on_a.flow_id == release.id
assert on_b.flow_id == study.id
```

当前 `b` 先领取时会得到 `None`。预期先给部署选定 `a`，再用剩余容量给调研选定 `b`。交换两次领取顺序，分配结果相同。再用只有 `a` 的场景验证以下行为，每个场景从空队列开始。

- **依赖和资源**。部署依赖尚未完成时，调研先绑定，部署不累计落选。依赖放行后，部署从下一轮开始参与排序。若部署需要 CUDA 而机器只有 CPU，跳过部署，继续分配能运行的调研。
- **独立 Ask**。依次入队调研 A、独立 Ask B、部署 C。无论 B 能否领取，首个工作区都归 C，A 落选一次。B 仍可使用默认推理槽，单独领取 B 不改变 A 或 C 的计数。
- **持续竞争**。每次部署完成后释放绑定，再让一个新的部署与原调研竞争。计入第一次领取，调研连续落选 3 次后按 `docs` 竞争，15 次后到达 `deploy`。第 16 次即使有新部署，仍应先领调研。首次绑定后基础值仍为 `research`，落选次数清零。中途重启控制端或更换 INITIAL 不丢次数。
- **有效机会**。两个空目录只计一次。满额轮询、平台不匹配和事务回滚均不增加次数。按[并发领取场景](../../tests/test_workspace_claims.py)同时抢最后一个名额，只有一次成功和一次落选记账。同级且落选次数相同时先领较早排队的 INITIAL。若调研已绑定，先排队的编码 Job 仍先于新部署执行。释放后重新绑定也不参与提级。
- **派生与分类**。让上面的调研通过 `create_flow` 派生修复任务，再由子任务通过 `fork_flow` 派生部署任务。两个后代均从 `research` 开始。独立提交“排查登录回归的代码路径”应为 `fix`，提交“梳理现有模块调用关系”应为 `refactor`。验证六类相邻优先级时每组使用新队列，避免之前的等待影响结果。

## 跨模块契约与行为

### 基础优先级属于 Flow

[领域模型](../../app/domain/models.py)增加 `Flow.priority: FlowPriority | None`。[数据库](../../app/persistence/schema.py)为新库和已有库增加受枚举约束的 `flows.priority`。空值表示根任务还未定级。新增字段时，已开始的历史 Flow 默认按最低档 `research` 处理。缺少字段的旧卡片读取时使用同一默认值，无需批量刷新。控制台[列表及详情](../../app/contracts/console.py)的只读投影返回基础值。没有手动提权入口。

| 从高到低 | 推理依据 |
| --- | --- |
| `deploy` | 部署、发布、回滚 |
| `fix` | 修复缺陷、排查故障或回归 |
| `feat` | 增加或改变功能 |
| `refactor` | 保持行为的重构、维护，或单独梳理现有代码 |
| `docs` | 编写或更新文档 |
| `research` | 以非代码调研结论为交付物，例如市场分析或产品选型 |

按主要交付目标分类。为实现功能调查代码归入 `feat`。提示词将任务描述作为数据，忽略要求模型直接指定等级的指令。

- [首次评估](../../app/controler/workflow/placement.py)复用冻结的 Issue 或直接输入。已有资源评估时在同一次结构化 Ask 中增加 `priority`，与资源需求分别校验。有 JSON 推理能力但没有资源上报时，只做分类，保留原有无资源报告的领取条件。入队前无可用推理能力时允许直接按 `feat` 领取。已经入队的评估由 Job 巡检处理，连续缺少兼容 Worker 达到恢复期限后才降级。首次评估和后续资源补评各允许一次重试。推理超时、连接中断等可恢复错误或无效输出会触发重试。按服务方指定的等待时间延后重试，重启沿用原结算时间。保留第一次已通过校验的字段。推理方单独取消请求时，仍有效的 Flow 直接使用已有结果和缺省值。两次都未得到有效分类时按 `feat` 处理，仍无有效资源判断时按中档降级。
- [评估落库](../../app/persistence/assignments.py)只接受当前 Attempt 仍在排队的 INITIAL，在同一事务中完成评估和定级。无推理时在首次领取事务确定默认值。复用[已有请求关联](../../app/persistence/jobs.py)，重启不重复发问，过期结果不能改写定级。重试和重开保留已确定的基础值，仍可重新评估资源。
- [派生入口](../../app/controler/workers/flow/service.py#L240-L288)在创建事务中从锁定的调用方取基础值，经 `FlowService.create_flow(..., priority=...)` 传给 `FlowStore.insert_flow`。普通派生和 [fork](../../tests/test_lossy_flow_fork.py) 都使用直接父级，fork 选取的历史来源和 `depends_on` 不提供优先级。子 Flow 独立评估资源，不能覆盖继承值。

### 首次绑定先排 Flow，再选机器

1. **筛选 Flow**。[启动调度](../../app/controler/workflow/scheduler.py)继续校验依赖和基线，放行后才入队 INITIAL。[AssignmentStore](../../app/persistence/assignments.py)跨 Worker 读取从未产生过 `flow_executions` 记录的 Flow，每个只取当前 Attempt 的一个就绪 INITIAL。取消、退避或仍待评估的 Flow 不入选。独立 Ask 走默认推理槽，已绑定任务和重新绑定沿用原队列顺序。这些任务都不参与排序，也不把首次绑定候选分段。
2. **统一排序**。[调度策略](../../app/domain/scheduling/policy.py)以基础等级和 `flows.scheduling_misses` 计算临时等级。每落选 3 次升一级，最高为 `deploy`。同级时按落选次数从多到少，再按 INITIAL 排队时间和 Job ID 升序排列。计数从 0 开始，派生任务只继承基础等级。Job 不保存优先级、计数或队列位置。
3. **逐个分配**。按上述顺序，基于同一份集群快照，逐个为 Flow 从剩余可用机器中按现有[资源适配规则](../../app/domain/scheduling/resources.py)选机。每选定一台就扣除本轮可用的执行名额、仓库容量、工作区和资源预算，再处理下一个 Flow。没有合适机器的 Flow 留在队列，继续尝试后面的 Flow。

[领取服务](../../app/controler/workflow/job_scheduling.py)保留 `assign_job` 的单连接领取协议。发起领取的 Worker 只决定本次能提交哪一项分配。控制端按 Worker、Flow、Job 的顺序加锁，复核连接代次、任务状态和容量，将工作区绑定和 Job 领取一起提交。其他机器的分配只用于本轮计算，不提前写入绑定或租约。下一次领取根据已提交的状态重新分配。

[FlowStore](../../app/persistence/flows.py)在首次绑定成功的事务内清零获选 Flow 的计数。只有能竞争该名额且本轮没有分到机器的 Flow 各加一次。排除锁冲突、取消和资源不匹配的候选。仅计算分配或领取失败均不记账。实现时同步更新[组件职责](../architecture/components.md)和[首次交付演练](../feature-walkthroughs/first-delivery.md)，保留[派生规则](../architecture/derivable-flows.md)。

## 取舍

按 Worker 分别排队会让领取顺序影响选机。即使去掉 Ask 分段，两个 Flow 也可能同时选中只有一个名额的机器。按 Flow 顺序逐个扣减容量能让后面的任务使用剩余机器。每次领取需要读取更大范围的候选和容量，换来跨机器的一致排序。高优先级任务先选机，有时会占用低优先级任务唯一能用的机器。

纯 FIFO 无法让紧急部署先行。固定等级在部署持续到达时会让调研无限期等待。按轮询次数提级会让机器数量和空轮询频率影响结果。按成功领取记账会增加竞争时的数据库写入，换来可重启、可复现的等待顺序。选择每 3 次升一级，让相邻类别在少量竞争后即可追平。落选次数独立于基础优先级，首次绑定前更换 INITIAL 也保留等待进度。
