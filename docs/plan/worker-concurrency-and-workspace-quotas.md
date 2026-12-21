# F10 工作区配额与调度等待原因

沿用[每仓库工作区配额](worker-workspace-concurrency.md)，不增加整机并发限制。目标是让用户和 F11 能查明任务为何排队，并避免重连后已消失的空目录一直占用配额。报警由 F11 负责。首次依赖放行、级联取消、推理通道和全局未归档额度均不改动。

## 验收示例

设唯一在线的 W 为 api、web 各登记两个空目录，每仓库上限为 2。安装 42 可访问两仓库，全局初始为空。在已登录的控制台执行以下调用，保持前两个 Job 运行。

```js
async function submit(repo, task_content) {
  const response = await fetch("/api/flows", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ repo, installation_id: 42, task_content }),
  });
  const body = await response.json();
  return [response.status, body.id ?? body.detail];
}
const [, a] = await submit("team/api", "检查日期列");
const [, b] = await submit("team/api", "检查金额列");
const [, c] = await submit("team/web", "核对导出按钮");
```

1. 三次均返回 201 和独立 ID。W 可以同时执行 A、B、C，web 还可再领取一个新 Flow。该跨仓库行为保持不变。
2. 再调用 `await submit("team/api", "检查税额列")` 创建 D。当前只能看到排队。预期返回 201，查询 D 的详情得到 `scheduling.state = "waiting"` 和 `reason = "repo_full"`。F11 可查到 W 的 api 配额、当前目录、绑定、执行中 Job 分别为 2、2、2、2。
3. A 等待用户输入后，执行中 Job 降为 1，绑定仍为 2，D 继续等待。给 A 发指令可在原目录和会话续跑。B 归档并安全释放绑定后，D 可领取该目录的新代次。若先有另一台合格 Worker 提供空目录，D 可直接由它领取，A 仍留在 W。
4. 独立场景下，W 的 api 配额为 1，唯一目录未绑定且无执行。W 重连并提交不含该目录的完整清单。目前旧记录仍会挡住扩容和新目录登记。预期清单未齐时显示 `inventory_pending`，确认缺失后可请求替代目录并显示 `provisioning`，登记后才可领取。若缺失目录仍绑定 A，则保留占用，A 唤醒时报告 `binding_mismatch`，禁止改投。

## 跨模块契约与行为

### 保持现有调度规则

- 控制台、Issue、MCP 创建及 fork 沿用 [FlowService](../../app/controler/workflow/creation.py) 的校验与 [F09 全局配额](global-unarchived-flow-quota.md)。默认第 21 个未归档 Flow 仍被拒绝。仓库满额时允许合法创建并排队，创建不预留工作区。创建返回的 Flow 详情附带当时的调度判断，MCP 仍返回 ID。
- [F03](flow-start-dependencies.md) 的 FlowSchedulingService 按拓扑和共同基线放行首次启动。依赖未通过时只展示 start_wait，不创建 INITIAL、不请求目录。放行后才参与工作区竞争。
- [AssignmentStore](../../app/persistence/assignments.py) 按 Worker 和仓库分别检查 `AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT`（默认 2）。未绑定 INITIAL 需要有配额、匹配的空目录和可接受新绑定的 Worker。已绑定任务只匹配原 Worker、目录和代次，允许 draining 机器收尾。单目录一次只执行一个工作区 Job，默认推理目录不参与。
- 继续按创建时间和 ID 选可领取项，多机先成功领取者胜出。保留 Worker → Flow → Job 锁序、事务内复查与原子绑定。诊断快照不授权领取。

### 清单变化与配额

[WorkerStore](../../app/persistence/workers.py) 在重连时清空 inventory_epoch，领取只认当前连接的目录。workspace_demand 和 report_workspace 共享同一供给计数，避免一处允许扩容、另一处拒绝登记。

[注册处理](../../app/controler/workers/callbacks.py) 在当前连接的注册清单收齐后通知 WorkerStore 完成核对。分页期间暂存新目录并保留旧占用，整批按 Worker 锁和连接代次核验，避免新目录先于旧目录上报时误拒。完整清单中出现的目录与缺失但仍受绑定、执行或未确认停止保护的目录按身份去重计费。缺失且无保护的历史行退出配额统计，保留代次防护。缩容保留原绑定，禁止超额新增。断线、旧连接页面或单次增量上报不能证明目录消失。沿用原有每仓库配置。

协议 v64 的 `worker.provision` 携带 `target_count`，等于仓库上限减去清单缺失但仍占用配额的目录数。Worker 按本地上限和该目标中的较小值补齐，重复请求不额外增加目录。Controller 单独记录 Worker 上报的代次。初始化可以升级代次，成功时 Worker 刷新清单。续办必须匹配上报代次和绑定代次，否则返回 `binding_mismatch`。

### F11 只读查询

拟由 AssignmentStore 提供批量 `scheduling_status(flow_ids) -> dict[int, SchedulingStatus]`。与领取和扩容共用资格条件，包括当前 Attempt、后端许可、停止确认、结果应用和准备退避。ConsoleStore 在同一读快照组合 start_wait 与可空 scheduling，详情和搜索仅返回授权 Flow 的状态与主原因。无待调度工作时为空。

F11 在服务端读取 flow_id、job_id、观测时间和各候选 Worker 的连接、清单就绪状态、目标仓库配置额度、当前目录数、计费目录数、未释放绑定数、current_job_id 占用数、匹配空目录数及排除原因。等待中的绑定计入配额，执行结束后不计执行占用。各计数独立展示，避免重复扣减。

| 状态 | 主原因选择 |
| --- | --- |
| ready | 任一候选可领取即就绪。 |
| waiting | 优先报告 Job 自身的停止、结果或退避等待。存在可恢复候选时依次取 workspace_busy、provisioning、repo_full、inventory_pending、worker_offline。 |
| unschedulable | 无匹配执行能力或仅有拒绝新绑定的机器时为 no_eligible_worker。原绑定在完整清单中缺失或代次冲突为 binding_mismatch。需注册、配置变化或恢复处理，保持排队并重评。 |

实施时同步更新[组件职责](../architecture/components.md)、[Worker 存储](../architecture/worker-storage.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[续办](../feature-walkthroughs/continuation.md)和[恢复](../feature-walkthroughs/recovery.md)说明。

## 测试计划

- PostgreSQL 集成测试复现上述示例，用屏障让两个 Flow 争最后一个仓库绑定、两台机器争同一 INITIAL，断言仅一方成功。验证另一仓库仍能领取，等待与唤醒不重复绑定。
- 注册与恢复测试覆盖清单分页乱序、断连重连、旧连接迟报、新旧目录替换、配额下调、未确认停止和安全释放。验证扩容与登记使用相同计数，无超额、无错误回收。
- 查询测试比较同一事实下的诊断和领取，覆盖多机候选、离线与后端不匹配、F03 多前驱放行、F09 满额后已有任务推进。验证查询无副作用且外部响应不泄露其他租户信息。

## 取舍

仅看运行中 Job 会把等待输入的绑定误判为空目录。仅看历史目录总数会阻止补齐缺失目录。按完整清单和受保护分配共同核对，需要等待注册分页结束，但能保留旧写入的安全边界。沿用现有分配记录，避免引入独立计数器及断线对账。
