# 由独立的 Flow 调度服务按依赖图安排首次启动

A 可以一次安排 B、C 和 D，拿到三个可查询的 ID 后就结束本轮。B、C 可以并行，D 等两者完成再取共同基线。**谁创建了谁**由 `child_flow_ids` 记录，**谁必须先完成**仅由新 Flow 自己的 `depends_on` 决定。两者都不授予新的操作权限。

Controller 内的 `FlowSchedulingService` 每轮构建活跃依赖图，按拓扑顺序选取候选，核验共同基线后将 INITIAL 入队。控制台和 MCP 搜索通过 `ConsoleStore` 现场计算等待原因。查询与调度复用相同的前置判定纯函数，查询无需启动调度器。Worker 选择和工作区分配仍由现有作业调度器负责。

Agent 通过 `create_flow` 或 `fork_flow` 成功创建任务时，统一登记到调用方的 `child_flow_ids`。只有 `create_flow` 接受 `depends_on`。沿用 fork 现有的会话摘要和基线规则，不扩展历史读取或转发能力。不增加批量编排、条件表达式、父任务自动续办、结果验收或依赖编辑。沿用已有合并观测，不发起合并、不改变 PR 授权。

## 验收示例

设 A 正在首次编码，工作分支为 `feat/report`，仓库的共同目标分支为 `main`。以下是拟议的 MCP 调用示例，按结构化返回值取字段。假设三个新 ID 依次为 201、202、203。

```python
b = create_flow(task_content="导出接口增加日期列", base_branch="main")["flow_id"]
c = create_flow(task_content="增加时区配置", base_branch="main")["flow_id"]
d = create_flow(task_content="按配置时区导出日期并验证", base_branch="main",
                depends_on=[b, c])["flow_id"]
page = search_flows(q=str(d))
item = next(row for row in page["items"] if row["id"] == d)
```

按[创建参数](../../app/contracts/protocol/tools.py#L38-L60)，第三次调用在 B、C 尚未结束时就返回 `{"flow_id": 203}`。A 的有效子项为 `[201, 202, 203]`，B、C 都已有独立的初始化作业。资源充足时两者可同时领取，A 是否结束、B 和 C 的创建顺序都不影响资格。即使调度器尚未运行，D 的首次查询也能从当前依赖关系算出以下字段。

```json
{
  "id": 203,
  "phase": "queued",
  "depends_on": [201, 202],
  "start_wait": {
    "pending": [201, 202],
    "blocked": [],
    "baseline": null
  }
}
```

核对 D 的存储和接口类型。数据库中 `flows.depends_on` 的类型为 `text[]`，D 的值等于 `ARRAY['201','202']::text[]`，B、C 的值均为空数组。列表、详情和 MCP 搜索返回整数数组 `[201, 202]`。另一次创建传入 `depends_on=["201", 202]` 时，进程拒绝整个请求，A 的子项不变。

| 后续动作 | 可观察的结果 |
| --- | --- |
| B 建 PR、通过检查或等待评审，C 已合入并成功归档 | D 仍列 201 为待完成。没有 D 的 INITIAL、工作区需求、执行绑定、ASK、命名推理或编码执行。 |
| 暂停调度循环，B 执行失败，随后重试 | 失败事务提交后立即查询，`blocked` 出现 `{"flow_id":201,"reason":"execution_blocked"}`。重试恢复运行后再查，201 回到 `pending`。全程 D 自身没有写入、没有作业。 |
| 恢复调度前 B、C 都已合入并成功归档 | 列表、详情和 MCP 搜索均返回空的 `pending`、`blocked` 和 `baseline.reason=checking`。查询不会放行 D。 |
| 恢复调度，控制端确认两份交付且共同基线可用 | D 的 `start_wait` 变为 `null`，只有一次首次 INITIAL 入队。无空闲 Worker 时正常排队。首次检出包含两次合并，能同时读到日期列和时区配置。交换 B、C 完成顺序结果相同。 |
| A 另外创建 E，省略依赖或给 `[]` | 同样登记归属，立即走原初始化路径。省略 `base_branch` 时仍取 A 的工作分支，不等待 D。 |

### 验证首次放行

对 D 的所有 Attempt 统计 `jobs` 中 `flow_id=203 AND kind='initial'` 的记录。下面两种情况分别从新建的 D 开始。

- B 尚未完成，给 D 追加一条指令，取消 D 后重开。即使已有其他类型的作业，INITIAL 数仍为 0，D 继续等 B。前置和基线都通过后，两个 Controller 并发复查，提交后 INITIAL 数为 1。
- 首次 INITIAL 已入队，Worker 尚未领取就取消 D。随后重开 B，再重开 D。D 的新 Attempt 直接得到自己的 INITIAL，历史总数为 2，原来的 `depends_on` 不变，`start_wait=null`。再次调度不会新增作业。

### 验证 fork 归属

另取两个正在编码的 Flow A、B。B 的当前 Attempt 有可用会话和已记录的初始提交。A 调用 `fork_flow(flow_id=b)`，成功返回新 ID C。

- 在详情和 `search_flows` 中，A 的子项追加 C 一次，B 的子项保持原样。C 的 `depends_on=[]`、`start_wait=null`，无需等 A 或 B 完成。
- C 沿用 B 的需求摘要、原始基线分支和初始提交。A 的工作分支不同也不改变 C 的检出结果。
- A 从自身 fork 时，新 ID 同样只登记一次，替换历史自引用占位。仅返回候选消息或创建失败时，子项列表不变。

### 用多层依赖验证拓扑选取

沿用上例，在 B、C 还在执行时再创建两个 Flow。F 只依赖 B，G 汇合 D 和 F。假定每次成功交付的提交都已进入 `main`。

```python
f = create_flow(task_content="检查日期列的兼容性", base_branch="main",
                depends_on=[b])["flow_id"]
g = create_flow(task_content="验收导出结果和兼容性", base_branch="main",
                depends_on=[d, f])["flow_id"]
```

箭头从前置指向下游。A 只记录归属，不出现在这张启动依赖图中。

```mermaid
flowchart LR
    B[日期列 B] --> D[按时区导出 D]
    C[时区配置 C] --> D
    B --> F[兼容性检查 F]
    D --> G[验收 G]
    F --> G
```

下表各行表示一次新的调度快照，第三列只列出新增的 INITIAL。

| 快照 | 仍未满足的直接前置 | 本轮新增 |
| --- | --- | --- |
| B、C 执行中 | D 等 B、C，F 等 B，G 等 D、F | 无 |
| B 成功，C 仍在执行 | D 等 C，G 等 D、F | F |
| C 成功，F 仍在执行 | G 等 D、F | D |
| D 成功，F 仍在执行 | G 等 F | 无 |
| F 成功 | 无 | G |
| 对同一状态重复调度 | 无 | 无 |

如果 B、C 在同一轮前都已成功，该轮可同时选出 D、F。即使已遍历到 G，也要等 D、F 各自成功才可选它。若 C 受阻，F 仍可启动。

**查询与调度的边界。** 暂停调度循环，令 B、C 均已成功归档。此时查询 D、F、G，D 和 F 显示等待核验，G 的 `pending` 仍为 D、F。重复读取列表、详情和 MCP 搜索，三者的等待原因一致，GitHub 请求数和 INITIAL 数均不增加。恢复一轮调度且共同基线可用时，只有 D、F 各新增一个 INITIAL。再次查询时 D、F 的 `start_wait` 为空，G 仍等待两者成功。

**独立查询。** 在 B 已完成、C 仍执行时，仅用数据库构造查询对象。不创建调度服务或 GitHub 客户端，也能查看 D 在等谁。

```python
console = ConsoleStore(database)
detail = console.detail(d)
item = next(row for row in console.flows(q=str(d)).items if row.id == d)
assert detail.start_wait == item.start_wait
assert detail.start_wait.pending == [c]
assert detail.action == "waiting_dependencies"
```

C 成功归档后，单独构造的 `ConsoleStore(database)` 对尚未放行的 D 显示 `checking`。再用 Controller 配置的查询对象验证远端失败提示。若共同分支缺少 C 的合并提交，退避期间列表、详情和 MCP 搜索均显示 `missing_merge` 和 `missing_flow_ids=[c]`。查询不延长退避期。

## 创建与查询契约

沿用 [MCP 命令和响应](../../app/worker/execution/mcp.py#L230-L250)与[控制端来源校验](../../app/controler/workers/flow/service.py#L174-L217)。接口草图如下。

```text
create_flow(*, task_content: str, base_branch: str | None = None,
            model: str | None = None, depends_on: list[int] = []) -> {"flow_id": int}
FlowSummary / FlowDetail / FlowSearchItem:
    child_flow_ids: list[int]
    depends_on: list[int]
    start_wait: StartWait | None
StartWait:
    pending: list[int]
    blocked: list[DependencyBlock]  # flow_id, reason
    baseline: BaselineWait | None  # reason, missing_flow_ids
```

- **来源与归属。** Controller 从有效的编码分配取得调用方 A、仓库和安装身份，不接受调用方指定父级。[共享创建入口](../../app/controler/workers/flow/service.py#L174-L217)统一加锁并登记子项。两条路径都在[创建事务](../../app/controler/workflow/creation.py#L18-L41)内写入新 Flow、首个 Attempt 和创建事实、适用的依赖和初始作业，并向 A 的最新子项列表保序追加新 ID。任一失败全部回滚，提交后才返回 ID。每个新 Flow 独立放行，另一次主动调用仍可创建同内容的任务。控制台和 Issue 创建不增加隐含父级。
- **并发与来源校验。** 沿用[先 Worker 后 Flow 的锁顺序](../../app/persistence/database.py#L286-L320)。先锁调用方的相关 Worker，再按 Flow ID 升序锁定调用方及涉及的 fork 来源，相同 ID 只锁一次。锁内重新校验调用方分配，保留 fork 对来源 Attempt、执行绑定和基线的校验。会话选择和摘要仍在写事务外完成。两个 Flow 互相 fork 时，若各自先锁调用方再锁来源，会有相互等待的风险。
- **历史兼容。** [原模型](../../app/domain/models.py#L116-L143)把 NULL 读为自身，历史单值也可能已[迁入数组](../../app/persistence/schema.py#L411-L414)。底层读取仍兼容 NULL、`[A]`、空数组和已有有序引用。展示有效子项和追加时滤掉 A 自身，第一次追加将占位替换为真实子项，保留其他已有 ID。无需批量改写历史，不根据历史引用生成启动边。见[升级与重启用例](../../tests/test_store.py#L42-L66)。
- **有效性和防环。** Controller 在进程内按整数校验，要求元素为不重复的严格正整数，最大值为 `2**63 - 1`。拒绝字符串、布尔值和浮点数。插入前在创建事务内按整数 ID 批量核对目标。目标必须在创建 D 前已提交、可见、同仓库同安装、有当前 Attempt 且非 `history_only`，允许跨父级、已归档和已受阻的目标。非法列表整体拒绝，不泄露不可见对象信息。仅在新建时为新 Flow 写入对既有 Flow 的不可变引用，禁止指向 D 自身和未来 ID。并发创建看不到彼此未提交的新节点，重开也不加边，因此沿依赖引用只会回到更早创建的节点，无需按数字大小推断顺序或遍历父子树。
- **存储。** 在 [Flow 插入](../../app/persistence/flows.py#L223-L248)时才将已校验的 ID 按声明顺序逐项转为十进制字符串，随新行写入 `flows.depends_on TEXT[] NOT NULL DEFAULT '{}'`。省略依赖或显式给空列表均存空数组。放行、取消和重开都保留原数组。首次放行由已有的 [INITIAL 作业](../../app/persistence/jobs.py#L127-L166)证明，不额外保存放行字段。Flow 主键、`child_flow_ids` 和[账本重放](../architecture/flow-ledger.md)判据不变。
- **读取。** 持久层将数组元素还原为整数，供构图、批量读取上游证据和放行前复核使用。控制台投影保持数字 ID，接口不暴露存储字符串。读取依赖时保留原顺序，不能因目标缺失就丢弃该项或把整个数组当作无依赖。
- **接口兼容。** 保留 `start_wait` 的响应结构。只有组装查询结果时才创建 `StartWait`。未放行且正在等待的任务保留 `phase=queued`，返回 `action=waiting_dependencies`，详情的 `reason` 和 `next_condition` 由同一结果生成。已放行、已取消、历史只读或无依赖时返回 `start_wait=null`，保留原始关系。沿用本 PR 的协议版本。

### 查询时计算等待原因

1. [控制台列表和详情](../../app/controler/http/console.py#L136-L161)与[同仓库搜索](../../app/controler/workers/flow/service.py#L236-L252)直接使用 [ConsoleStore](../../app/persistence/console.py)。在原权限、筛选、计数和分页确定后，沿用同一个只读快照，批量读取本页等待首次启动的 Flow 及其上游证据。详情仅查询目标 ID。MCP 搜索通过 `console.using(tx).flows(...)` 复用调用方授权快照。没有相关项时跳过依赖读取。
2. 查询和调度将当前 Flow、按声明顺序排列的依赖 ID 及上游当前 Attempt、交付和归档证据交给同一组[领域纯函数](../../app/domain/prerequisites.py)。函数返回待完成的 ID、阻塞原因和需要核验的合并 SHA，不读数据库、时钟或网络。查询只为本页组装 `StartWait`、`action` 和详情说明。共享上游只读一次。
3. 对异常环，查询沿[本页可达的未放行前置](../../app/persistence/flows.py#L598-L610)检查直接前置是否通向环。此类前置从 `pending` 转入 `blocked`，原因是 `unavailable`。共享祖先本身不算环，已放行节点不再展开。查询不构造全局调度图、不做拓扑排序、不选取候选。
4. 前置全部成功、尚未放行时默认显示 `baseline.reason=checking`。Controller 将现有的进程内基线退避记录以只读视图提供给查询端。只有安装、仓库、目标分支、上游 ID、Attempt、PR 和合并 SHA 均匹配且未过期时，才采用其中的具体失败原因。查询不请求 GitHub，也不写入、清理或延长退避。记录缺失、过期、输入变化或重启后回到 `checking`。不同 Controller 的远端核验提示可能短暂不同。
5. [控制台投影](../../app/persistence/console_schema.py#L58-L110)不保存 `start_wait`、`waiting_dependencies` 或原因副本，也不为等待变化写入活动记录或递增下游版本。[已打开的详情](../../app/controler/web/api.ts#L471-L475)在等待期间收到直接前置的变更通知也重读本地数据，接受下游版本未变的新解释。保留现有页面定期校准和重连刷新，不增加调度唤醒入口。

## 何时可以启动

放行前始终按上游 **Flow 当前 Attempt** 判断。以[归档事务](../../app/persistence/flows.py#L478-L543)、[实际合并记录](../../app/controler/workflow/lifecycle.py#L256-L284)和[迟到更正](../../app/persistence/flows.py#L544-L596)为准，不根据单条通知或 Worker 是否已清理目录推断。

| 上游事实 | D 的处理 |
| --- | --- |
| 当前 Attempt 有归档事实，Flow 为 `archived/succeeded`，有 PR | 还要同一 Attempt 的交付为 `MERGED`，仓库、PR 号与归档证据一致，有实际合并时间和合并提交 SHA。记录该 SHA 用于共同基线检查。 |
| 成功归档且从未交付 PR | 只接受[显式成功结论](../../app/controler/workflow/service.py#L121-L164)，要求非空摘要、无待确认的 PR 创建结果。不产生合并 SHA。 |
| 排队、运行、待输入、评审、PR 创建中或收尾中 | 继续等待。编码成功、推送、PR 已开、检查通过或单独收到合并通知均不足以放行。 |
| 主动取消时 D 已存在且仍等待该前置 | [递归取消](cascade-flow-dependency-cancellation.md) D 及其仍等待首次启动的下游。单独重开前置不会重开 D。 |
| 取消后才创建或重开 D、执行受阻、PR 关闭未合并、证据缺失或冲突 | 在 `blocked` 中按 ID 给出原因。重试、重开或有效更正后自动复查。异常目标失去可见性时只报告不可用。 |

已完成的依赖从第一次检查就计入，无需再收到一次事件。上游重开先于放行提交时，等待新 Attempt 成功。旧 Attempt 的迟到合并不能替新一轮放行，放弃之后才合并也不能绕过现有归档更正规则。放行提交后不追溯撤销或重启 D。

### 共同基线

示例显式选择 `main`，因为默认值是 A 的工作分支。[现有初始化](../../app/worker/workspace/vcs.py#L138-L198)能刷新远端分支或检出指定 SHA，单靠等待时间无法保证某个分支包含两份交付。

1. 创建只保存解析后的目标分支。所有前置成功且有代码交付时，Controller 在数据库事务外用现有安装权限[读取该分支最新 SHA H](../../app/github/repositories.py#L185-L201)。对每个实际合并提交 M，要求 `M == H` 或 [`compare_commits(M, H)`](../../app/github/repositories.py#L139-L148) 证实 H 是其后代。显式处理相等，因为现有比较只接受严格领先。全为无 PR 结论时沿用普通分支初始化。
2. 分支不存在、基线缺少某次合并或远端暂不可查时，分别显示 `branch_missing`、`missing_merge`（标明对应上游）、`verification_unavailable`，保留等待并退避复查。不同目标分支只有在选定基线已包含全部合并时才可放行。由用户或现有交付流程将变更合到共同分支，依赖调度不合并、变基或挑拣提交。
3. 放行时把已验证的 H 写入 [`WorkspaceInitTask.base_sha`](../../app/contracts/protocol/execution.py#L43-L55)，保留 `base_branch` 作为 PR 目标。Worker 的[新建和恢复路径](../../app/worker/workspace/workspaces.py#L345-L384)都须验证该 SHA。分支再移动也不能回落到旧缓存或未经验证的 HEAD。无法取得 H 时沿用初始化失败和重试，禁止继续编码。

## Flow 调度服务

### 职责与触发方式

在 [Controller 运行时](../../app/controler/runtime.py#L195-L226)内注册独立服务，由[FlowSchedulingService](../../app/controler/workflow/scheduler.py)统一调度。服务有自己的运行循环和单轮调度入口，随 Controller 启停，不增加独立部署进程。

| 边界 | 输入与输出 |
| --- | --- |
| 创建与重开 | 在原事务里选定 Attempt。无依赖的新任务直接排入 INITIAL，保留普通分支和 fork 的固定起点。有依赖且从未放行的任务保存依赖关系，提交即返回 ID，不计算或保存等待原因。 |
| [FlowStore](../../app/persistence/flows.py) | 在调用方的事务内批量读取 Flow、依赖数组、当前 Attempt、交付和归档证据。放行时按 ID 顺序锁定相关 Flow，提供锁后的最新事实。 |
| [JobStore](../../app/persistence/jobs.py) | 提供跨 Attempt 的历史 INITIAL 存在性查询。单个 Flow 的检查、批量筛选和锁后复核使用同一判据，批量场景不逐项查库。 |
| 领域纯函数 | 对相同输入给出相同的前置判定。查询、调度选取和加锁后复核共享成功与阻塞规则。领域层不引用数据库行类型、控制台响应模型或 Controller。 |
| `FlowSchedulingService` | 构建调度图、拓扑排序、选取候选并核验共同基线。核验失败时安排复查，成功后在短事务中复核首次放行资格和上游证据，再将 INITIAL 入队。 |
| `ConsoleStore` | 读取控制台数据，按页组合等待状态及展示文案。保持原筛选、计数、排序、分页和对外响应。 |
| [Job 领取与工作区分配](../../app/persistence/assignments.py#L122-L151) | 沿用现有 Worker 容量、执行权限和绑定规则。只消费已经入队的作业，不遍历依赖图。 |

列表、详情、操作后返回的详情及 MCP 搜索均使用同一查询路径。持久层不引用 Controller，不接收调度器实例或绑定方法。每次读取在[同一数据库快照](../../app/persistence/database.py#L262-L271)内完成。

内部接口草图如下。

```text
Prerequisites.evaluate(flow, upstream_evidence) -> Prerequisites
ConsoleStore(database, *, baseline_failures=None)
FlowToolService(github, *, database, console)
```

[Controller 运行时](../../app/controler/runtime.py#L79-L82)为每个实例创建一份基线退避记录。调度器负责写入及过期清理，`baseline_failures` 只允许按核验输入读取截止时间和失败原因。两端使用相同的键，清理后读端仍能看到后续记录。只保留这一份远端失败信息，不缓存整张图或每个 Flow 的 `StartWait`，不增加表、字段或跨进程同步。

[调度服务](../../app/controler/workflow/scheduler.py)通过[公共定时循环](../../app/controler/tasks.py#L10-L24)统一处理启动、变更通知和超时。每轮先订阅[数据库监听器的 Flow 变更信号](../../app/persistence/database.py#L444-L512)，再读取快照。监听重连、创建依赖和上游状态变化都通过这个信号触发复查。调度期间收到的连续通知合并为下一轮。周期性重建可补偿通知丢失和仅远端分支发生变化的情况。等待中的任务无论原因如何变化都不写回。

### 每轮先构图，再选取

1. **确定图的范围。** 取有启动依赖、尚未放行、当前可写且排队的全部 Flow，加入它们的直接前置。同样在等待首次启动的前置也包含在本轮中。每个 Flow ID 只对应一个节点。已放行的上游保留当前完成事实，不重新展开其已经消费的启动条件。已取消的节点不能被调度，仍可作为其他节点的阻塞原因。没有相关边的历史任务无需加载。
2. **构造有向图。** 例如，`D.depends_on=[B,C]` 对应 `B → D` 和 `C → D` 两条边。为每个节点维护后继与入度。忽略所有 `child_flow_ids`，包括历史自引用。图与入度仅在本轮内存中存在。构图前不按时间、ID 或批量上限截断节点和边。
3. **按拓扑顺序选取。** 用 Kahn 算法从入度为零的节点开始遍历，按稳定的快照顺序处理并列节点。对每个节点分别记录未成功的直接前置。遍历一条边会减少排序用的入度，只有上游在本轮快照中已有成功证据才满足业务依赖。只有可首次启动且全部直接前置成功的节点进入候选集。排队、刚被选中和刚被派发都不算成功。同层无关节点可并行，某一支受阻时其他分支继续推进。
4. **隔离异常。** 拓扑遍历结束后若仍有未访问节点，说明存在环及可能受其影响的下游。拒绝放行这部分节点，记录涉及的 ID，在等待原因中标出不可用的直接前置。其他无环分支照常调度。缺失、越权或不可读的前置保留为阻塞条件，不能因查询漏掉一条边而当作已满足。
5. **核验并提交。** 只对选中的候选执行共同基线核验。在选取后限制并发，分批处理完整候选集。远端暂不可用时只对对应的基线请求退避，其他分支照常推进。远端重试时间不参与构图或首次启动资格判断。

### 放行、取消与恢复

- **首次放行判据。** `depends_on` 非空，并且同一 Flow 的所有 Attempt 中均不存在 `kind='initial'` 的作业时，首次启动依赖仍生效。首次 INITIAL 入队事务提交即为放行，无需等待 Worker 领取或完成。已失败、已取消的 INITIAL 也算。追加指令、归档及其他作业均不算。[当前 Attempt 的初始化查询](../../app/persistence/jobs.py#L240-L244)仍用于重试取基线，不能用来判断整个 Flow 是否已经放行。
- 远端读取结束后，调度服务为每个候选单独开启短事务。由 `FlowStore` 按 ID 顺序锁定下游和直接上游，再用独立的后续查询复核历史 INITIAL、下游依赖数组、当前 Attempt、可写性、排队状态及上游成功证据。这样等锁的调度实例能读到前一个事务刚提交的作业。已存在 INITIAL 或快照失效时退出。
- 持锁到[首次 INITIAL 入队](../../app/controler/workflow/attempts.py#L46-L53)事务提交。提交前崩溃会回滚，下轮仍能选中该 Flow。提交后崩溃由已有作业恢复机制继续。并发调度实例至多一个提交首次作业。[正常初始化重试](../../app/controler/workflow/service.py#L441-L466)仍复用已验证基线。
- [取消 D](../../app/controler/workflow/service.py#L112-L160)不影响 A、B、C。若 G 仍等待 D，主动取消 D 也会取消 G。取消先提交则旧决定失效，放行先提交则沿用停派和回收。等待时拒绝手工成功结束和绕过等待的重试。[显式重开](../../app/controler/workflow/service.py#L161-L194)仍检查原 Attempt、归档和释放状态。首次放行前取消的 D 重开后重新进入图，已放行的 D 重开沿用普通初始化。
- [追加指令](../../app/controler/workflow/service.py#L252-L310)仍按请求 ID 入队。等待中的指令保持为不可领取的 `awaiting_turn`。正常启动后按现有会话条件处理。上游成功不会给运行中的 D 或父 Flow 注入指令。

### 新库与从 main 升级

[创建与重开](../../app/controler/workflow/attempts.py#L30-L45)、手工结束、重试、查询和调度共用首次放行判据。移除 Flow 模型和调度路径中对 `start_released_attempt_id` 的依赖，取消单独的放行写入。等待原因继续在查询时计算。

- 新库和现有库使用同一份结构定义。沿用[启动时的结构检查](../../app/persistence/database.py#L141-L177)，缺少时增加 `flows.depends_on TEXT[] NOT NULL DEFAULT '{}'` 和 `jobs(flow_id, kind)` 非唯一联合索引。按 Flow 查询全部作业、查找编码作业和跨 Attempt 检查首次启动都能使用该索引。索引覆盖所有作业，会增加存储和写入成本。
- 从 main 升级时更新 [`console_refresh`](../../app/persistence/console_schema.py#L58-L94)，让已有子项在控制台可见。保留历史 `child_flow_ids` 及其自引用兼容逻辑。原有 Flow 的依赖默认为空，不从子项推导依赖，不改动历史作业或触发重新排队。
- 本 PR 的中间版本未部署。移除仅服务于这些版本的启动拦截、`scripts/remove_flow_start_check.py`、离线迁移用例和部署说明，清理变更日志中的相关提示。升级无需删表、删列或手工运行脚本，保留[更新器的通用保护](../../scripts/server_update/column-check.py#L157-L166)。

## 边界验收

| 场景 | 预期 |
| --- | --- |
| B、C 同轮成功，D、F 同时就绪，G 依赖 D、F | 同轮选中 D、F，G 在两者都成功前始终没有 INITIAL。交换节点和边的输入顺序，候选集合不变。 |
| 先有 32 个长期阻塞节点，后有已满足依赖的任务 | 同轮发现后者，不因前 32 个任务阻塞而漏选。共享上游只加载一次，未就绪节点不请求 GitHub。 |
| 注入 X 和 Y 相互依赖的异常数据，Z 只依赖 Y，查询页仅含 Z，另有独立可运行分支 | 未启动调度器时，Z 的 `blocked` 已列出 Y，原因为 `unavailable`。调度时 X、Y、Z 均不放行，独立分支正常入队。父子自引用和多个节点共享前置均不产生误报。 |
| MCP 完成权限校验后 C 才合入，随后读取当前页 | 本页与等待原因均沿用授权时的快照，下一次搜索才反映 C 的合入。 |
| 远端核验失败，随后过期再出现另一种失败 | 查询依次显示原失败、`checking`、新失败。查询过程中没有新增 GitHub 请求、作业或等待状态写入。 |
| 新建库、从 main 升级后再次启动 | 两条路径均有 `depends_on TEXT[]` 和 `jobs(flow_id, kind)` 非唯一联合索引。旧 Flow 的依赖为空，原有子项可见，作业数量不变。再次启动无需修改表结构。 |
| 新建 D 按顺序依赖 202、201，启动前重启 Controller | D 保存 `["202", "201"]`，查询按原顺序返回 `[202, 201]`，两个前置均满足后才可放行。 |
| 重启时 X 依赖已满足且基线可用，Y 的前置未完成，Z 已有 INITIAL | 首轮只选中 X。Y 的等待原因可查询且变化时不更新 Y 的行版本或控制台投影。Z 保留原作业，不重复入队。 |
| 当前页多个下游共享前置，暂停调度后前置受阻、恢复或重开 | 详情、列表和 MCP 搜索立即一致。已打开的详情收到前置通知后刷新。批量读取不随同层下游个数逐个增加查询，分页和计数不变。 |
| 基线缺少 B 的合并后，B 重开或 Controller 重启 | B 重开后立即显示新 Attempt 的等待原因。仅 Controller 重启时先显示 `checking`，下一次核验恢复准确提示。重复查询不增加远端请求或创建 INITIAL。 |
| 旧 A 的原始子项分别为 NULL、`[A]`、`[]`、`[X,A,Y]`，并发创建 B、C | 查询无自身，已有 X、Y 顺序不变，B、C 各一次。失败创建不留半条关系。无依赖和 fork 的原基线行为各自不变。 |
| A 同时直接创建和从 B 分叉，或 A、B 同时从对方分叉 | 两次创建均能完成，各自只向实际调用方追加新 ID。无死锁、无覆盖、无隐含依赖。 |
| [fork 选择或摘要期间](../../tests/test_lossy_flow_fork.py#L121-L195)来源失效，或初始提交校验失败 | 保留原错误，不创建新任务，不改动任何子项。 |
| 提交重复、数字字符串、浮点数、布尔、非正、越界、未知、自己、未来、跨库、跨安装或只读 ID，或在并发创建中尝试互指 | 非法请求整体失败，无残留 Flow、Attempt、边或作业。合法的跨父级依赖能启动。 |
| B、C 创建 D 前已成功，或 B 为无 PR 成功结论 | 首轮复查直接计入，仅核验涉及的合并 SHA。即使最后一个 M 正好等于 H 也能放行。 |
| D 已在等 B，主动取消并立即重开 B | D 归档且保持取消，须单独重开。 |
| B 取消后才创建 D，重开 B 后旧 PR 迟到合并，新一轮再完成 | 依次可见阻塞、等待新一轮、仍等待、自动放行。另测当前轮有效归档更正能解除阻塞。 |
| 共同分支暂缺 B，随后补齐；Worker 有旧种子或首次克隆 | 补齐前无工作区需求，补齐后两种路径均检出验证过的 H。读远端失败可恢复，不发出合并写请求。 |
| 两个调度实例并发、重复通知、放行事务前后进程退出 | 重启后 D 只有一个原始 INITIAL。等待中的补充指令不抢先执行，启动后上游重开不生成新 Job。 |
| D 在远端检查期间取消，再显式重开 | 旧检查无法唤醒已取消或新一轮 D。新一轮仍须通过检查。已放行后的重开和普通重试不再检查依赖。 |

用[启动行为测试](../../tests/test_flow_starts.py)验证拓扑选取、异常环和批量读取，再以真实数据库事务、并发恢复、工作区初始化和端到端测试验证上述行为。同步更新[派生 Flow](../architecture/derivable-flows.md)、[模块职责](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)和[续办走查](../feature-walkthroughs/continuation.md)，从走查链接对应行为测试。

## 取舍

- 让查询调用调度器或注入它的绑定方法，会让普通读取依赖调度实例。分别实现前置成功判定又容易让查询和派发得出不同结论。共享领域纯函数后，查询只需当前页事实和可选的基线失败信息。代价是查询需要单独识别本页可达的异常环，用跨页环和共享前置用例核对两条路径的结果。
- 数据库无法说明目标分支是否暂时缺少合并提交。每次查询都访问 GitHub 会增加延迟和限流风险。复用本进程已有的退避记录能保留具体提示，代价是重启后要等下一次调度核验才能恢复该提示。
- 单独保存放行 Attempt ID 或布尔值会重复记录 INITIAL 入队事实。使用历史作业可省去额外写入，代价是要保留至少一条已放行任务的 INITIAL 记录。当前取消和重试保留原作业。未来若清理作业历史，须先保证放行事实仍可判定。按 Flow 建唯一索引会误拦正常重试和重开，因此依靠锁内复核防止重复首次派发。
- 启动依赖只在创建时指定，按 Flow 整体读取。字符串数组可直接保存声明顺序，省去单独写入和读取关联表。代价是失去逐项外键、边唯一约束和反向索引，创建时必须校验目标与唯一性，读取时仍要识别失效目标。`BIGINT[]` 可以省去字符串转换，但会将存储格式限定为整数。本期只调整依赖的存储表示，接口仍只接受整数 ID。
- 将等待原因存到下游会让查询结果取决于上一次调度，还会产生额外写入和通知。按请求批量读取当前事实会增加读开销，但能在上游提交后立即反映变化。远端分支的状态由调度器核验，避免每次列表查询都访问 GitHub。
- 让 A 轮询后再创建 D 会失去提前可查的 ID，且依赖 A 继续执行。按子项顺序串行会阻止 B、C 并行，还会误读历史自引用。
- 先派发再让 Worker 等待会占用稀缺工作区。只靠合并回调入队会漏掉已完成、无 PR 成功、重启和归档更正。采用提交通知唤醒和定期重建，代码交付额外执行只读基线核验。
- 逐项检查实现简单，但同一上游可能被反复读取，先截取待检查任务还会延迟其他已就绪分支。每轮构图和拓扑遍历需要与活跃节点数及边数之和成正比的时间和内存。只加载本轮涉及的关系，避免扫描全部历史或持久化另一份图。
- 只比较目标分支名无法发现分支回退。验证提交祖先关系能证明代码基线可达，但不保证后续提交没有撤销业务行为，仍需 D 自己验证集成结果。
