# F12 父子 Flow 归档管理

控制台只保留一组「归档」操作。主按钮一键归档当前 Flow，旁边的范围菜单可选择「同时归档活跃子孙…」。用户可先看清哪些工作会停止、哪些树外任务会受影响，再决定是否一起归档。已有 PR 保持原状。范围限于控制台主动放弃，不改变成功结束、事件命令、重开或调度规则。

## 验收示例

在两份相同的[控制台 API 测试](../../tests/test_console_api.py)数据上分别执行下面两种操作。图中数字是 Flow ID，#10 当前 Attempt 为 101。

- #10 创建 #11、#13，#11 创建 #12。历史记录中 #10 的子项为 `[10, 11, 13, 11]`。#11 已归档，#12 正在执行，有打开的 PR #88。
- #13 依赖 #12 和树外 #20。树外 #21 依赖 #13，#22 依赖 #21。#13、#21、#22 都还在等待首次启动。#20 正在执行，另有独立任务 #30。没有任务依赖 #10。

**默认操作。** 点击「归档」仍只发一次现有请求，无额外确认。

```python
base = "/api/flows/10"
body = {"expected_attempt_id": 101}
result = client.post(base + "/archive", headers=headers,
                     json={**body, "reason": "abandoned", "summary": ""})
assert result.status_code == 200
assert result.json()["id"] == 10
```

仅 #10 进入收尾或已归档。#12 继续运行，#13、#21、#22 仍等待。若另有等待 #10 的任务，默认操作仍按 [Flow 214](cascade-flow-dependency-cancellation.md) 取消该等待链。「只归档当前」限定主动选择，不能豁免已有依赖规则。

**可选操作。** 在第二份数据上打开「归档」的范围菜单，选择「同时归档活跃子孙…」，核对影响清单，再确认。关闭清单后，主按钮仍只选择当前 Flow。

```python
path = base + "/archive"
preview = client.post(path + "/preview", headers=headers, json=body).json()
assert {row["flow_id"] for row in preview["targets"]} == {10, 12, 13, 21, 22}
assert preview["skipped"][0]["flow_id"] == 11
result = client.post(path, headers=headers, json={
    **body, "reason": "abandoned", "summary": "",
    "include_descendants": True, "scope": preview["scope"],
})
assert result.status_code == 200
assert len(result.json()["results"]) == 5
```

预览和取消对话框均无写入。确认前明确显示「共停止 5 个 Flow，含当前、2 个活跃子孙和 2 个树外等待者。跳过已归档的 #11。PR #88 将保留」。逐项展示 ID、标题、状态、原因和 PR 链接。突出两类警示：

- #13 等待树外 #20。#20 继续执行。列出跨界依赖的方向，已放行的树外下游也标明不会被连带取消。
- 树外 #21 等待 #13，#22 等待 #21，两者也将取消。#13 同时属于子孙和 #12 的等待者，显示两个原因，只计一次。连带取消不会把 #21 自己创建的无依赖任务纳入。

确认后 #10、#12、#13、#21、#22 各接受一次结束请求。若 #12 已完成业务归档，即使 Worker 尚未确认停止也显示「已归档」。仍需核实 PR 创建结果的项显示「收尾中」。#11 原记录、#20、#30 及 PR #88 均不变。若范围变化，整批拒绝并展示新预览，需再次确认。

## 模块边界与契约

[创建服务](../../app/controler/workers/flow/service.py)在创建事务中把 `create_flow` 和 `fork_flow` 的新 ID 记在调用方的 `child_flow_ids`。[F03](flow-start-dependencies.md) 的这份 Flow 级记录跨 Attempt 保留。只沿它向下走，忽略自身占位，空列表视为叶子，重复、共享路径和环按 ID 截止。穿过已归档和已有结束意图的节点查找活跃后代，跳过这些节点自身。fork 基线来源、通知对象、分支和依赖均不决定归属。无需迁移或改写历史数据。

[控制台](../../app/controler/web/App.tsx)沿用归档可用条件和提交中的互斥保护。两种范围都通过 [archiveFlow](../../app/controler/web/api.ts) 提交。范围菜单不记忆上次选择。清单组件负责展示预览、确认和逐项结果，切换 Flow 或 Attempt 时不得再提交旧预览。无活跃子孙时禁用批量确认，仍显示默认归档会影响的等待者。

[同源接口](../../app/controler/http/console.py)只保留一个归档写命令，另提供只读预览。[控制台契约](../../app/contracts/console.py)按请求范围区分响应，原客户端无需修改。

```text
POST /api/flows/{id}/archive/preview {expected_attempt_id}
  -> ArchivePreview {scope, targets, skipped, external_dependencies}
POST /api/flows/{id}/archive {expected_attempt_id, reason, summary}
  -> FlowDetail
POST /api/flows/{id}/archive {expected_attempt_id, reason: "abandoned", summary,
                              include_descendants: true, scope}
  -> ArchiveBatch {results}
targets[] = {flow_id, attempt_id, title, state, reasons, sources, pr_number}
skipped[] = {flow_id, attempt_id, reason}
external_dependencies[] = {upstream_id, downstream_id, effect}
results[] = {flow_id, attempt_id, lifecycle, archive_reason}
```

省略 `include_descendants` 或传 `false` 沿用原行为。只有显式传 `true` 才要求预览摘要，且只允许主动放弃。缺少摘要、单项请求夹带摘要、非布尔范围或批量成功结束均返回 422，无写入。摘要已过期返回 409，不能退回单项提交。移除本 PR 新增的 `/archive-tree` 和 `/archive-tree/preview` 路由，前后端同步切换。

`scope` 为服务端对根、创建关系、各项 Attempt、影响原因、跳过项、PR 及跨界警示的稳定摘要。摘要由工作流内部的 `ArchiveScope` 生成，标题、提示文字和响应格式不参与计算。仅用于校验预览，客户端不能指定目标或归档结论。复用控制台访问控制、同源校验和现有错误映射。根须仍可主动归档。逐项校验同仓库同安装、可见可写和当前 Attempt。遇缺失、越界、历史只读或无法核实的创建引用，拒绝整批，提示范围无法核实，不泄露不可见详情。

### 两种规则如何合用

[ControlService](../../app/controler/workflow/service.py) 的 `finish(flow, *, reason, summary, expected_attempt_id, descendant_scope=None)` 统一执行结束命令。HTTP 层验证请求组合后传入可选摘要，不接收目标 ID 列表。原调用方省略摘要，沿用单项返回约定，控制台照常读取根详情。带摘要时返回已处理的 Flow，由控制台转换为逐项结果。删除独立的 `archive_tree()` 写命令。

主动放弃在一个事务中确定范围、锁定并复核、逐项收尾，提交后统一通知。范围选择只决定主动目标和是否需要校验预览。默认只选根，跳过创建树遍历和跨界查询，保留已归档重放和过期 Attempt 的快速判定。批量选择根和活跃子孙，锁定范围另含跳过的中间项和警示关联。两者都将主动放弃源交给同一等待链计算。成功结束保持原校验，也不参与依赖传播。

对每个主动目标保留已合并优先，按已有合并事实处理的项单列为成功，不作为放弃源。任何路径都不发起 PR 关闭或合并。普通放弃沿用 `abandoned`，子孙摘要标明发起根和 Attempt。

[FlowStore](../../app/persistence/flows.py) 提供创建范围与跨界依赖查询。沿用 #372 的首次启动条件，预览、单项和多项复核共用 `cancellation_waiters`。保留首次放行、已收尾等截断条件和直接前置归因。只从本次新接受放弃的目标沿反向依赖传播。跨界警示覆盖创建树与外部之间的双向关联，另列完整连带链。按 Flow 和 Attempt 合并两组结果，重叠项保留两类原因，多个源汇合列明直接前置。每项只调用一次[生命周期收尾](../../app/controler/workflow/lifecycle.py)，提交后只发一次相应状态通知。

### 并发、重试与部分失败

- 预览通过 `Database.read_snapshot()` 在同一只读快照中读取创建关系、交付、等待者和跨界依赖。确认沿用 #372 的 READ COMMITTED 写事务，先取仓库和安装的启动图排他锁，再对创建树（含跳过的中间项）、候选等待链及影响警示的相关记录统一按现有 Worker、Flow 顺序加锁。锁内不等待远端或 Worker。
- 无依赖创建和 fork 未取启动图锁，但写入子项前会锁调用方。锁后用新语句重新读取创建边、依赖、当前 Attempt 和交付事实。发现新增未锁节点时回滚，禁止持锁追加逆序锁。调度已放行、重开、并发归档、PR 变化等导致预览失效时返回 409，刷新并重新确认，不静默扩大或缩小范围。确认先提交时，后续创建仍须通过来源有效性校验。事后新增等待者沿用 #372 的阻塞规则。
- 结束意图、停派、撤销待执行工作和停止请求同事务提交。中途写失败全部回滚，无部分通知，允许重新预览后重试。双击、响应丢失或提交后通知失败时先刷新预览中的各项，按原 Attempt 核对。根已收尾或归档时旧批次不可再次执行，已重开的项提示轮次已变，不对新一轮补发。无法确认结果时明确显示未知并提供刷新。
- 提交后各项独立对账。按项显示已归档、收尾中和错误原因，提供详情入口，通过已有状态更新和重新读取追踪。沿用现有停止确认、待确认结果、恢复与重试条件。单项卡住不回滚其他项，不重复取消整树。归档活动、配额释放和原 Worker 的工作区回收仍由原机制负责，归档完成不代表清理完成。

## 测试计划

| 层次 | 场景与预期 |
| --- | --- |
| 控制台 API 与浏览器 | 按示例核对两种操作都只向 `/archive` 写一次、默认响应兼容、取消预览零写入、无效参数组合拒绝、树外警示、重叠原因和唯一计数。覆盖无子孙、切换任务、重复确认、409 后重新确认和部分收尾刷新。 |
| 创建归属与权限 | 覆盖真实创建与 fork、历史自身占位、重复、环、归档中间项、重开后的子孙。跨源请求、只读、跨安装、跨仓库、缺失引用和过期 Attempt 均无越权读取或写入。 |
| [首次启动](../../tests/test_flow_starts.py) | 默认操作仍取消已有等待链。多根菱形汇合、树外上游、已放行下游和仅有通知关系分别核对。每个受影响 Attempt 的归档活动、通知、配额变化至多一次，无关任务可照常调度。 |
| PostgreSQL 并发 | 独立连接和事务屏障交错无依赖创建、带依赖创建、fork、首次放行、重开、合并回执与重叠批次。核对两种提交顺序，旧确认不作用于新 Attempt，失败不留半批写入。 |
| [停派](../../tests/test_cancel_drain.py)与[回收](../../tests/test_archive_recovery.py) | 注入中途写失败、响应丢失、停止延迟、未决 PR 创建、Worker 离线和迟到回执。核对不可再领取、恢复后释放、已有 PR 关联保留、无关闭或合并请求，已合并项不触发下游取消。 |

实现时同步更新[派生 Flow](../architecture/derivable-flows.md)、[模块职责](../architecture/components.md)和[续办走查](../feature-walkthroughs/continuation.md)，从走查链接示例测试。

## 取舍

- 默认递归会让一次普通归档意外停止独立工作。范围菜单将预览和确认限制在用户主动选择子孙时。
- 独立批量写接口需要另行维护 Attempt 校验、加锁、归档和通知顺序。统一写命令需要区分两种响应，换取旧调用方兼容和一致的事务边界。
- 浏览器逐项调用归档会遗漏未加载节点，首次调用就可能触发未展示的树外取消，失败后难以安全续办。一次事务增加大树的持锁成本，换取一致的结束意图。
- 单独实现依赖递归容易与 #372 的首次放行和重开条件分歧。共用多源判定需要回归单根路径，但让预览与执行遵守同一规则。
