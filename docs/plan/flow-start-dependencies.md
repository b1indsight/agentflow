# 提前创建 Flow，等全部前置任务成功后首次启动

A 可以一次安排 B、C 和 D，拿到三个可查询的 ID 后就结束本轮。B、C 可以并行，D 等两者完成再取共同基线。**谁创建了谁**由 `child_flow_ids` 记录，**谁必须先完成**仅由新 Flow 自己的 `depends_on` 决定。两者都不授予新的操作权限。

范围限于 Agent 的 `create_flow`、首次调度和等待原因的查询。不增加批量编排、条件表达式、父任务自动续办、结果验收或依赖编辑。沿用已有合并观测，不发起合并、不改变 PR 授权、不读取或转发会话历史。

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

当前[创建参数](../../app/contracts/protocol/tools.py#L36-L55)不接受 `depends_on`。预期第三次调用在 B、C 尚未结束时就返回 `{"flow_id": 203}`。A 的有效子项为 `[201, 202, 203]`，B、C 都已有独立的初始化作业。资源充足时两者可同时领取，A 是否结束、B 和 C 的创建顺序都不影响资格。D 的查询结果包含以下字段。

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

| 后续动作 | 可观察的结果 |
| --- | --- |
| B 建 PR、通过检查或等待评审，C 已合入并成功归档 | D 仍列 201 为待完成。没有 D 的 INITIAL、工作区需求、执行绑定、ASK、命名推理或编码执行。 |
| B 执行失败，随后重试 | `blocked` 出现 `{"flow_id":201,"reason":"execution_blocked"}`。重试恢复运行后 201 回到 `pending`。D 保留 ID，用户无需重建或发送指令。 |
| B 最后合入，控制端确认两份交付且共同基线可用 | D 的 `start_wait` 变为 `null`，只有一次首次 INITIAL 入队。无空闲 Worker 时正常排队。首次检出包含两次合并，能同时读到日期列和时区配置。交换 B、C 完成顺序结果相同。 |
| A 另外创建 E，省略依赖或给 `[]` | 同样登记归属，立即走原初始化路径。省略 `base_branch` 时仍取 A 的工作分支，不等待 D。 |

## 创建与查询契约

沿用 [MCP 命令和响应](../../app/worker/execution/mcp.py#L199-L220)与[控制端来源校验](../../app/controler/workers/flow/service.py#L127-L164)。接口草图如下。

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

- **来源与归属。** Controller 从有效的编码分配取得 A、仓库和安装身份，不接受调用方指定父级。沿用模型发现后的二次校验，按现有 Worker、Flow 锁顺序锁住 A 并复核来源。在[创建事务](../../app/controler/workflow/creation.py#L18-L41)内写入 D、首个 Attempt 和创建事实、依赖、A 的子项及适用的初始作业。任一失败全部回滚，提交后才返回 ID。并发追加在锁内读取最新列表，保序、去重，不用旧快照覆盖兄弟项。范围只含直接 `create_flow`，同一次首次调度以 D 为单位去重，另一次主动调用仍可创建同内容的独立任务。共享创建逻辑的 `fork_flow` 仍是独立分叉，保留原起点。控制台和 Issue 创建不增加隐含父级。
- **历史兼容。** [原模型](../../app/domain/models.py#L116-L143)把 NULL 读为自身，历史单值也可能已[迁入数组](../../app/persistence/schema.py#L411-L414)。底层读取仍兼容 NULL、`[A]`、空数组和已有有序引用。展示有效子项和追加时滤掉 A 自身，第一次追加将占位替换为真实子项，保留其他已有 ID。无需批量改写历史，不根据历史引用生成启动边。见[升级与重启用例](../../tests/test_store.py#L42-L66)。
- **有效性和防环。** 只接受不重复的严格正整数 Flow ID，范围与 `send_coding_command` 一致。目标必须在创建 D 前已提交、可见、同仓库同安装、有当前 Attempt 且非 `history_only`，允许跨父级、已归档和已受阻的目标。非法列表整体拒绝，不泄露不可见对象信息。仅在新建时写入从新 Flow 到既有 Flow 的不可变边，禁止指向 D 自身和未来 ID。并发创建看不到彼此未提交的新节点，重开也不加边，因此沿边只能回到更早创建的节点，无需按数字大小推断顺序或遍历父子树。
- **存储。** PostgreSQL 增加 `flow_start_dependencies(flow_id, upstream_flow_id, position)`，两端外键、边唯一、禁止自环，按输入顺序读出并索引上游。Flow 保存一次性的 `start_released_attempt_id` 和待检查的基线原因、下次检查时间。无边即无约束，旧 Flow 不回填、不重新排队。依赖不是生命周期状态，不修改[账本重放](../architecture/flow-ledger.md)的既有判据。
- **可见性。** [控制台投影](../../app/persistence/console_schema.py#L7-L44)和[同仓库搜索](../../app/controler/workers/flow/service.py#L182-L198)共享这些字段。未放行时保留 `phase=queued`，用 `action=waiting_dependencies` 区分普通排队，详情的 `reason` 和 `next_condition` 展示具体 ID、阻塞原因和恢复条件。创建时立即投影，后续由 Controller 在复查时刷新受影响的 D，不能只等 D 自己发生 Job 事件。前置已成功但尚在核验基线时，显示 `baseline.reason=checking`。已放行、已取消或无依赖时 `start_wait=null`，保留原始关系。升级时从存量子项刷新可写 Flow 的归属，旧投影缺字段时兼容读取，不伪造历史等待。同步更新严格的[协议版本](../../app/contracts/protocol/common.py#L13-L31)、两端模型和工具说明，避免旧 Worker 忽略依赖。

## 何时可以启动

放行前始终按上游 **Flow 当前 Attempt** 判断。以[归档事务](../../app/persistence/flows.py#L452-L516)、[实际合并记录](../../app/controler/workflow/lifecycle.py#L233-L265)和[迟到更正](../../app/persistence/flows.py#L518-L570)为准，不根据单条通知或 Worker 是否已清理目录推断。

| 上游事实 | D 的处理 |
| --- | --- |
| 当前 Attempt 有归档事实，Flow 为 `archived/succeeded`，有 PR | 还要同一 Attempt 的交付为 `MERGED`，仓库、PR 号与归档证据一致，有实际合并时间和合并提交 SHA。记录该 SHA 用于共同基线检查。 |
| 成功归档且从未交付 PR | 只接受[显式成功结论](../../app/controler/workflow/service.py#L121-L164)，要求非空摘要、无待确认的 PR 创建结果。不产生合并 SHA。 |
| 排队、运行、待输入、评审、PR 创建中或收尾中 | 继续等待。编码成功、推送、PR 已开、检查通过或单独收到合并通知均不足以放行。 |
| 执行受阻、PR 关闭未合并、放弃或取消、证据缺失或冲突 | 在 `blocked` 中按 ID 给出原因，不跳过、不级联取消。重试、重开或有效更正后自动复查。异常目标失去可见性时只报告不可用。 |

已完成的依赖从第一次检查就计入，无需再收到一次事件。上游重开先于放行提交时，等待新 Attempt 成功。旧 Attempt 的迟到合并不能替新一轮放行，放弃之后才合并也不能绕过现有归档更正规则。放行提交后不追溯撤销或重启 D。

### 共同基线

示例显式选择 `main`，因为默认值是 A 的工作分支。[现有初始化](../../app/worker/workspace/vcs.py#L138-L198)能刷新远端分支或检出指定 SHA，单靠等待时间无法保证某个分支包含两份交付。

1. 创建只保存解析后的目标分支。所有前置成功且有代码交付时，Controller 在数据库事务外用现有安装权限[读取该分支最新 SHA H](../../app/github/repositories.py#L185-L201)。对每个实际合并提交 M，要求 `M == H` 或 [`compare_commits(M, H)`](../../app/github/repositories.py#L139-L148) 证实 H 是其后代。显式处理相等，因为现有比较只接受严格领先。全为无 PR 结论时沿用普通分支初始化。
2. 分支不存在、基线缺少某次合并或远端暂不可查时，分别显示 `branch_missing`、`missing_merge`（标明对应上游）、`verification_unavailable`，保留等待并退避复查。不同目标分支只有在选定基线已包含全部合并时才可放行。由用户或现有交付流程将变更合到共同分支，依赖调度不合并、变基或挑拣提交。
3. 放行时把已验证的 H 写入 [`WorkspaceInitTask.base_sha`](../../app/contracts/protocol/execution.py#L43-L55)，保留 `base_branch` 作为 PR 目标。Worker 的[新建和恢复路径](../../app/worker/workspace/workspaces.py#L345-L384)都须验证该 SHA。分支再移动也不能回落到旧缓存或未经验证的 HEAD。无法取得 H 时沿用初始化失败和重试，禁止继续编码。

## 调度、取消和重开

[当前创建 Attempt](../../app/controler/workflow/attempts.py#L31-L51)总会入队 INITIAL，[工作区需求和领取](../../app/persistence/assignments.py#L115-L151)由可执行 Job 驱动。拆开选定 Attempt 和首次入队。有依赖时先保存可查询的排队任务，不生成可领取作业，也不为等待分配 Worker 或绑定工作区。

1. Controller 在[启动及周期任务](../../app/controler/runtime.py#L195-L226)中分批检查到期、尚未放行的当前 Flow。新建即到期，按下次检查时间推进，避免长期阻塞项占满每批。即使没有通知、Controller 重启、创建与最后一次归档交错，也能从数据库恢复。单项远端错误不阻塞其他项。无需 A 常驻或再次唤醒。
2. 远端读取后，在短事务中遵循[先 Worker 后 Flow 的锁顺序](../../app/persistence/database.py#L264-L292)，同类锁按固定 ID 顺序取得，复核 D 仍为原 Attempt、可写、排队、未结束且未放行，并复核所有上游当前 Attempt、归档结论、PR 和合并 SHA 与检查快照一致。过期结果丢弃重查。条件更新首次放行标记和入队 INITIAL 在同一事务完成，仅更新成功者入队。提交前崩溃两者一起回滚，提交后崩溃由现有 Job 领取和恢复机制继续。首次放行只发生一次，正常租约恢复、[初始化重试](../../app/controler/workflow/service.py#L441-L466)仍允许，重试沿用已验证基线。
3. 等待中的 D 可通过[现有取消路径](../../app/controler/workflow/service.py#L112-L164)放弃并归档，停止复查，不影响 A、B、C。取消先提交则旧检查不能入队，放行先提交则沿用停派和回收。等待时拒绝手工成功结束和绕过等待的重试。[显式重开](../../app/controler/workflow/service.py#L165-L196)仍检查原 Attempt、归档和释放状态。若 D 在首次放行前取消，新 Attempt 重新检查原依赖。已经放行的 Flow 重开按原逻辑初始化，不重复消费首次依赖。
4. [追加指令](../../app/controler/workflow/service.py#L256-L310)仍按请求 ID 入队，等待中的指令保留为不可领取的 `awaiting_turn`，不代替 INITIAL 或触发提前开工。正常启动后按现有会话条件处理。上游完成不会向运行中的 D、父 Flow 或等待用户输入的 Agent 注入指令。

## 边界验收

| 场景 | 预期 |
| --- | --- |
| 旧 A 的原始子项分别为 NULL、`[A]`、`[]`、`[X,A,Y]`，并发创建 B、C | 查询无自身，已有 X、Y 顺序不变，B、C 各一次。失败创建不留半条关系。无依赖和 fork 的原基线行为各自不变。 |
| 提交重复、布尔、非正、越界、未知、自己、未来、跨库、跨安装或只读 ID，或在并发创建中尝试互指 | 非法请求整体失败，无残留 Flow、Attempt、边或作业。合法的跨父级依赖能启动。 |
| B、C 创建 D 前已成功，或 B 为无 PR 成功结论 | 首轮复查直接计入，仅核验涉及的合并 SHA。即使最后一个 M 正好等于 H 也能放行。 |
| B 取消，重开后旧 PR 迟到合并，新一轮再完成 | 依次可见阻塞、等待新一轮、仍等待、自动放行。另测当前轮有效归档更正能解除阻塞。 |
| 共同分支暂缺 B，随后补齐；Worker 有旧种子或首次克隆 | 补齐前无工作区需求，补齐后两种路径均检出验证过的 H。读远端失败可恢复，不发出合并写请求。 |
| 两个调度实例并发、重复通知、放行事务前后进程退出 | 重启后 D 只有一个首次放行记录和一个原始 INITIAL。等待中的补充指令不抢先执行，启动后上游重开不生成新 Job。 |
| D 在远端检查期间取消，再显式重开 | 旧检查无法唤醒已取消或新一轮 D。新一轮仍须通过检查。已放行后的重开和普通重试不再检查依赖。 |

实施时将以上场景落到协议、真实数据库事务与并发恢复、工作区初始化和端到端行为测试。同步更新[派生 Flow](../architecture/derivable-flows.md)、[模块职责](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)和[续办走查](../feature-walkthroughs/continuation.md)，从走查链接对应行为测试。

## 取舍

- 让 A 轮询后再创建 D 会失去提前可查的 ID，且依赖 A 继续执行。按子项顺序串行会阻止 B、C 并行，还会误读历史自引用。
- 先派发再让 Worker 等待会占用稀缺工作区。只靠合并回调入队会漏掉已完成、无 PR 成功、重启和归档更正。选择持久等待和周期复查，代价是放行可能延迟至下一轮到期检查，并为代码交付增加只读基线核验。
- 只比较目标分支名无法发现分支回退。验证提交祖先关系能证明代码基线可达，但不保证后续提交没有撤销业务行为，仍需 D 自己验证集成结果。
