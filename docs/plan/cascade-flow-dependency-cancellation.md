# F03 补充：主动取消前置 Flow 时递归取消等待首次启动的下游

[首次启动依赖](flow-start-dependencies.md)允许提前创建整条任务链。目前主动取消 A 后，直接依赖 A 的 B 会一直显示 `blocked`，C 仍等 B，两个未归档任务都占用名额。目标是让这次取消同时结束已有的等待链，保留每个 Flow 的 ID、依赖和归档原因。重开只作用于指定的 Flow。

范围限于 `depends_on`。父子关系、fork 来源和通知关系均不产生取消权限或传播边。F12 的可选父子归档另行处理。

## 验收示例

沿用[启动测试](../../tests/test_flow_starts.py)的 `delegation` 夹具。调用方独立于 A，额度充足，A 尚未被 Worker 领取。箭头从前置指向下游，下面创建 A → B → C。

```python
_, create, _, runtime, _ = delegation
a = await create("Export dates")
b = await create("Check date format", a.id)
c = await create("Publish report", b.id)
detail = runtime.console_store.detail
assert detail(b.id).start_wait.pending == [a.id]
assert detail(c.id).start_wait.pending == [b.id]

runtime.service.cancel(a)
for flow in (b, c):
    row = detail(flow.id)
    assert row.lifecycle == "archived" and row.archive_reason == "abandoned"
    assert row.start_wait is None
    assert not store.jobs.list_jobs(flow.id)

d = await create("Check timezone", a.id)
assert detail(d.id).start_wait.blocked[0].reason == "abandoned"
runtime.service.resume(a, expected_attempt_id=a.required_attempt_id)
await runtime.flow_scheduler.schedule_once()
assert detail(d.id).start_wait.pending == [a.id]
assert all(detail(f.id).lifecycle == "archived" for f in (b, c))
```

预期无需等待调度轮次，B、C 就各有一条归档活动，各释放一个未归档名额。B 的摘要指明 A，C 的摘要同时指明直接前置 B 和源头 A。D 在取消提交后创建，保留原有的阻塞与恢复行为。即使 A 的新一轮成功，也只有 D 自动取得首次启动资格。单独重开 C 时若 B 仍已取消，C 等待 B。再重开 B 后，B、C 按原依赖逐级核验和启动。

## 触发与传播边界

- [事件入口](../../app/controler/events/router.py)的移除触发标签和 `/flow stop` 调用 `ControlService.cancel`。[控制台归档](../../app/controler/http/console.py)直接调用 `finish`。两条路径在[主动结束命令](../../app/controler/workflow/service.py)汇合，只有当前 Attempt 首次接受主动放弃时才传播。`/flow stop` 仅接受白名单内发送者本人创建的评论。未授权命令只登记投递，不触发取消。保留预期 Attempt 校验和已合并优先规则。旧命令按原约定拒绝，已归档、已有结束意图或实际按合并成功处理时不传播。
- [PR 未合并关闭](../../app/controler/workflow/lifecycle.py)也会写入 `ABANDONED`。它不经过主动放弃命令，不产生级联。执行失败、缺少证据、远端核验失败仍由[前置判定](../../app/domain/prerequisites.py)和调度复查处理。重试、显式重开或有效合并更正仍可解除相应等待。
- 从本次主动取消的根开始，只沿同仓库同安装的反向依赖边，进入仍在等待首次启动的当前 Attempt。沿用 [FlowStore 的活动等待条件](../../app/persistence/flows.py)和[历史 INITIAL 判据](../../app/persistence/jobs.py)。要求可写、有当前 Attempt、排队中、无结束意图且历次 Attempt 均无 INITIAL。等待共同基线和已追加待执行指令都算等待。
- 任一前置被本次取消就足够。只从本次新取消的节点继续传播。按 Flow 和当前 Attempt 去重，菱形汇合只处理一次，遇异常环也会终止。已归档、收尾中、只读或已首次放行的中间节点截断该路径。其他有效路径仍可到达其后继。即使 INITIAL 尚未领取、已失败或已取消，也算放行。根本身可以已启动。
- 取消是一次命令。取消前已提交的等待者纳入本次处理。之后才创建或显式重开的等待者沿用当前上游事实，可能显示 `abandoned`。重复取消同一轮不会重新扫入它们。新一轮的独立主动取消可再次作用于当时的等待者。升级不追溯历史放弃记录。

## 跨模块契约与事务

保留外部命令、响应和数据库结构。内部边界如下，锁的生命周期均为调用方的写事务。

```text
ControlService.cancel(flow) -> None
ControlService.finish(flow, *, reason, summary, expected_attempt_id) -> None
Database.lock_start_graph(repo, installation_id, *, exclusive: bool) -> None
FlowStore.lock_cancellation_scope(root: Flow) -> dict[int, Flow]
```

**稳定创建和重开的先后顺序。** 由[数据库层](../../app/persistence/database.py)按仓库与安装提供独立命名空间的 PostgreSQL 事务级 advisory lock。带依赖的[创建命令](../../app/controler/workers/flow/service.py)和带依赖的重开取共享锁，主动放弃取排他锁。使用已验证身份，在最外层写事务、取得 Issue、Worker、Flow 或配额锁之前进入。MCP 创建先读来源，取得共享锁后仍按现有规则锁定并复验来源。[创建服务](../../app/controler/workflow/creation.py)的直接带依赖调用也须遵守相同顺序。无依赖创建和 fork 不参与。

创建先取得共享锁，取消等它提交后用新语句读取，能看到新边，包括挂在 B 上的新 C。取消先取得排他锁，创建等取消提交后才写入。重开同理，根的重开还受根行锁和既有归档、释放检查约束。锁覆盖提交或回滚，跨 Controller 生效。主动取消在首次读取根任务前检查 READ COMMITTED，避免固定快照误判重开后的轮次或漏掉等锁期间提交的依赖。已归档的重复请求和过期请求跳过依赖图锁，活动任务仍在加锁后复核。所有写入实例须使用同一协议，混跑旧版本时无法保证创建与取消的顺序。

**锁定和复核。** 工作流层在同一事务请求根及候选等待链。持久层批量读取活动依赖，按现有工作流锁规则先统一锁定相关 Worker，再按 ID 升序批量锁定去重的 Flow。沿用归属变化时释放本次锁并重新发现的规则。避免持有根锁后逐个嵌套获取其他工作流锁。锁后用新语句复核根的预期 Attempt、各节点当前 Attempt、活动等待条件和可达性，仅返回仍有效的集合。工作流层决定是否接受根命令和每条归档摘要。

[调度器](../../app/controler/workflow/scheduler.py)继续在事务外核验远端，在 `lock_start` 下复查候选、前置证据和首次入队资格。放行先提交时，取消复核会剪掉已放行路径。取消先提交时，旧快照无法入队。若其间已重开，旧 Attempt 的核验、停止回执和迟到合并均不得改变或放行新一轮。历史更正不撤销下游归档。

**收尾与查询。** 根和下游的结束意图同事务提交，任何一项失败整批回滚。逐项复用 [finalize_flow](../../app/controler/workflow/lifecycle.py) 请求停止、撤销待派发工作并尝试归档。沿用原有结果确认、执行绑定释放和[配额](global-unarchived-flow-quota.md)规则。等待中的下游通常可直接归档。根若需等待 PR 创建结果，仍在收尾，已接受的取消同时结束下游。仅在提交后对实际变化的 Flow 发出既有状态通知。通知丢失无需重放级联。

根保留原摘要。下游使用 `archive_reason=abandoned`，摘要示例为 `Cancelled due to dependencies #202 (root #201, attempt 41).`。多个直接前置同时被取消时按 ID 排序列明，保留源头 Attempt。摘要随归档活动留存，不用于判断是否传播。[控制台](../../app/persistence/console.py)列表和详情可查摘要，详情退出 `waiting_dependencies`。MCP 搜索沿用已有字段，显示归档阶段。三处均保留原 `depends_on`，返回 `start_wait=null`。

## 验收测试计划

在[首次启动测试](../../tests/test_flow_starts.py)中先用示例复现已有下游滞留，再覆盖以下场景。并发用独立数据库连接和明确的事务屏障控制次序，避免依赖睡眠时间。

| 场景 | 核对结果 |
| --- | --- |
| A → B → C，另有上游、纯父子、兄弟和独立分支 | 仅 A、B、C 结束。单独取消 B 只结束 B、C。换不同父级创建 C，结果相同。 |
| A 扇出到 B、C，D 依赖 B、C、X，E 只依赖 X | D 只归档一次，摘要列出 B、C。X、E 不变。另测只取消一个直接前置和两个根并发取消，汇合处无重复活动或通知。 |
| 控制台放弃、停止命令、移除标签、成功结束、PR 未合并关闭、执行失败和恢复 | 前三种通过授权后进入主动路径。非白名单发送者或发送者与评论作者不符时，根与下游都不受影响。其余沿用成功、阻塞和恢复规则。已合并优先和旧 Attempt 拒绝均不引发级联。 |
| B 已归档或曾入队，C 只等 B | 不穿过 B。另加 A → C 仍能取消 C。验证已入队未领取、取消后重开且有历史 INITIAL 两种情况。 |
| B 有等待指令，根有待确认结果，重复请求或重启 | B 的指令不可领取，无新增 INITIAL、工作区或绑定。归档活动、状态通知和名额释放各一次。根按原规则完成收尾和释放。列表、详情、搜索与账本一致。 |
| 创建 B 或 C 与取消交错，归档中途注入失败 | 两种提交顺序分别得到已取消和新建后阻塞。失败不留部分归档、通知或配额变化，重试覆盖完整等待链。 |
| 调度在远端核验或锁前暂停，另一连接取消候选或重开其已成功的前置再取消 | 取消先提交则旧检查不能派发。放行先提交则已放行的下游不受上游取消影响。直接取消已放行的根仍走正常停派。 |
| A 立即重开，重复旧取消、旧合并和停止事件到达，随后分别重开 B、C | A 的新 Attempt 不受影响，B、C 不自动重开。旧事件不能取消或派发新 Attempt。新一轮满足依赖后只入队一次。 |
| 先取消再创建 | 保留 `test_cancel_resume_and_late_merge_during_verification` 的顺序和有效更正放行断言。增加重复旧取消后新建任务仍阻塞的断言，与示例中的已有等待者对照。 |

实现时同步修订 [#351 的阻塞规则与验收表](flow-start-dependencies.md)、[派生 Flow](../architecture/derivable-flows.md)、[模块职责](../architecture/components.md)和[续办走查](../feature-walkthroughs/continuation.md)，从走查链接示例测试。将“上游放弃后仍等待”限定到非主动关闭、取消后新建或单独重开等适用场景。

## 取舍

- 在调度轮次检查 `ABANDONED` 会混淆未合并关闭和主动取消，还可能因立即重开漏掉事件，或误伤事后创建的依赖。
- 逐个提交下游取消会在故障时留下半条等待链。一次事务会随影响范围增加持锁时间，但能让查询和调度看到一致结果，无需持久化传播队列。
- 只锁已发现的 Flow 无法阻止新边插入。共享与排他锁会让同仓库同安装的依赖创建和重开在取消期间短暂等待，换取明确的提交边界。锁内不做远端调用，也不等待 Worker 停止。
