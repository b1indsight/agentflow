# Flow 优先级与等待提级

同一台 Worker 只有一个空闲执行名额时，当前[领取队列](../../app/persistence/assignments.py#L389-L407)按 Job 创建时间、ID 和目录排序。先排队的调研可以挡住后来的部署。计划让控制端在首次分配前推断 Flow 的基础优先级，派生时沿用父级的判断。持续有部署到来时，已经能执行的调研也应有机会运行。

优先级只决定工作区名额给谁。保持启动依赖、选机、仓库配额、工作区绑定和运行中任务不变。用户和 Agent 无需填写优先级。

## 验收示例

沿用[首次交付演练](../feature-walkthroughs/first-delivery.md)和[资源评估场景](../../tests/test_resource_placement.py)。Worker `a` 的连接代次为 `epoch`，执行上限为 1，有两个匹配的空目录，资源充足。先暂停工作区领取，让独立推理正常运行。在同一仓库依次创建两个根 Flow。

```python
from app.controler.workflow.creation import FlowService
from app.controler.workflow.job_scheduling import JobSchedulingService

create = FlowService(database).create_flow
study = create("owner/repo", None, 42, task_content="调研三家云厂商的计费方式并给出选型建议")
release = create("owner/repo", None, 42, task_content="把已验证的版本部署到生产环境")

# Wait for both assessments to settle before polling the workspace.
claim = JobSchedulingService(database).assign_job
first = claim("a", "claim-1", "epoch")
print(first.flow_id)
```

用可控推理结果分别返回 `research` 和 `deploy`，两者资源需求相同。当前会打印 `study.id`，预期打印 `release.id`。重新读取两个 Flow，基础优先级分别为 `research` 和 `deploy`。再验证以下场景。

1. **持续竞争**。每次部署完成后释放绑定，再让一个新的部署与原调研竞争。计入第一次领取，调研连续落选 3 次后按 `docs` 竞争，15 次后到达 `deploy`。第 16 次即使有新部署，仍应先领调研。领取后基础值仍为 `research`，下一轮工作从原级开始。中途重启控制端不丢次数。
2. **有效机会**。两个空目录只计一次。满额轮询、平台不匹配、等待依赖、独立 Ask 领取和事务回滚均不增加次数。按[并发领取场景](../../tests/test_workspace_claims.py)同时抢最后一个名额，只有一次成功和一次落选记账。同级且落选次数相同时先领较早排队的 Job。
3. **派生与分类**。让上面的调研通过 `create_flow` 派生修复任务，再由子任务通过 `fork_flow` 派生部署任务。两个后代均从 `research` 开始。独立提交“排查登录回归的代码路径”应为 `fix`，提交“梳理现有模块调用关系”应为 `refactor`。验证六类相邻优先级时每组使用新队列，避免之前的等待影响结果。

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

### 一次成功领取才产生一次竞争结果

[调度领域层](../../app/domain/scheduling/policy.py)负责等级顺序、提级和同级比较。[领取服务](../../app/controler/workflow/job_scheduling.py)保持 `assign_job` 接口，先确定本次 Worker 可执行的各 Flow 队首工作区 Job，再比较优先级。覆盖 INITIAL、工作区准备 Ask 和 CODING，保留同一 Flow 内的顺序。独立 Ask 使用默认槽，保留原队列位置和选机规则。领取后的[派发队列](../../app/controler/workers/dispatch_queue.py)继续按资源轮转。

- 在当前排队 Job 上持久化非负整数 `scheduling_misses`，新旧记录初始为 0。每落选 3 次临时升一级，最高为 `deploy`。有效等级相同时，落选次数多的先领，再按创建时间和 Job ID 排序。达到最高级后仍保留次数，防止反复入队的旧高优先级任务持续占先。
- [AssignmentStore](../../app/persistence/assignments.py)按 Worker、Flow、Job 的锁序复核候选，保持现有绑定、容量、取消和连接代次检查。以占用名额前的可领取集合为准。成功领取时在同一事务清零获选 Job，给其他仍符合条件的 Flow 各自的队首 Job 加一次。多个目录去重，跳过锁冲突、已取消或失效的候选。没有成功领取就不改计数。取消或替换 Job 时结束该次等待。
- 实施时同步[组件职责](../architecture/components.md)、[派生规则](../architecture/derivable-flows.md)和[首次交付演练](../feature-walkthroughs/first-delivery.md)，将上述例子链接到对应的行为测试。

## 取舍

纯 FIFO 无法让紧急部署先行。固定等级在部署持续到达时会让调研无限期等待。按轮询次数提级会让机器数量和空轮询频率影响结果。按成功领取记账会增加竞争时的数据库写入，换来可重启、可复现的等待顺序。选择每 3 次升一级，让相邻类别在少量竞争后即可追平。将临时等级写回 Flow 会让一次等待永久影响后续轮次和子任务，因此计数只属于本次排队。
