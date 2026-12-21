# F10 Worker 整机并发与工作区配额调度

同一 Worker 为两个仓库各登记两个目录，今天可以同时领取四个工作区 Job。建议默认整机最多执行两个，跨仓库共享。等待用户或评审的 Flow 保留目录和会话，其他仓库可以利用空出的执行名额。[F09](global-unarchived-flow-quota.md) 仍单独限制全局未归档 Flow，默认 20 个。沿用 [F03 首次放行](flow-start-dependencies.md)，不涉及级联取消、报警或推理并发调整。

## 验收示例

以下是拟议的验收步骤。设 W 是唯一在线 Worker，整机和每仓库上限均为 2，已分别登记 api、web 各两个空目录。安装 42 对两仓库有权限，全局初始为空。在已登录的控制台依次创建，保持前两个 Job 运行。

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

1. 三次均返回 201 和独立 ID。今天 W 还能领取 C。预期 C 的 INITIAL 排队，无绑定。此时查询 C 得到 `worker_busy`，W 的配置、清单、有效上限、占用分别为 2、4、2、2，web 绑定为 0。
2. A 交付并等待输入后，W 领取 C。A 的目录、代次、会话不变。再创建 api 任务 D，返回 201，原因为 `repo_full`。即使 B 也进入等待，D 仍不能借用 A 或 B 的目录。
3. 给 A 发下一轮指令。即使 api 绑定已满，A 也能用空出的执行名额在原目录续跑。若 B 尚在执行，A 先等一个名额。B 归档并安全释放绑定后，D 才能竞争该目录，使用新代次，仍受整机上限约束。
4. 另起场景，在有效编码分配中调用以下 MCP 工具，假定两个上游合法。

```python
child = create_flow(task_content="验证合并后的导出", base_branch="main",
                    depends_on=[201, 202])["flow_id"]
```

立即得到 ID，占一个全局名额。任一上游未成功或共同基线未通过时，子项没有 INITIAL、扩容请求、绑定或执行占用。两者通过且基线有效后仅入队一次。若这是第 20 个 Flow，第 21 次合法新增仍报 `flow_quota_exceeded`。Job 结束不会恢复全局额度，归档才会。满额不妨碍已有子项放行。

## 跨模块契约与行为

### 创建与首次放行

控制台、Issue、MCP 创建及 fork 继续经 [FlowService](../../app/controler/workflow/creation.py) 和 AttemptService。保留去重、授权、显式模型校验、依赖校验和全局额度事务。未放行时仅返回 F03 的等待信息。[FlowSchedulingService](../../app/controler/workflow/scheduler.py) 仍独占依赖图、基线核验和延迟首次入队。普通创建及已放行任务保留原 INITIAL 作为排队凭据，保留 fork 的基线 SHA。

从创建起，对可启动的 INITIAL 立即按下述同一规则判断能否领取、是否需要准备目录或只能等待。创建响应的 Flow 详情展示该判断，MCP 仍返回 ID，后续可查询。即使当前没有匹配机器也保留合法任务，允许后续注册恢复。创建不选定 Worker、不持有执行名额，也不在已锁 Flow 的事务内反向加锁。容量快照不保证随后领取成功。

### 三种计数

| 依据 | 作用 |
| --- | --- |
| 配置 | 新增正整数 `AGENTFLOW_WORKER_EXECUTION_LIMIT`，建议默认 2。按稳定 worker_id 计，部署约定一台机器一个身份。原 `AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT` 仍默认 2，分别限制每个仓库的目录供给和未释放绑定。 |
| 清单与绑定 | N 为当前连接已确认的不同仓库工作区总数，按目录去重，含已绑定目录，排除默认推理目录和旧连接记录。每仓库绑定 B 取未释放的 flow_executions，含等待和暂时失联的绑定。 |
| 执行 | H 为该 Worker 跨仓库仍占用的不同工作区 Job 数。以 workers.current_job_id 为主，合并尚未证明停止的旧分配，按 Job 去重。领取成功即计入，覆盖准备、派发、执行和停止确认窗口。单独的 inference 通道不计。 |

在线、可执行且完成清单同步后，有效上限为 `min(execution_limit, N)`，否则为 0。剩余为 `max(0, 有效上限 - H)`。N 包含已占用目录，避免重复扣减。即使剩余大于零，也必须匹配目标仓库的具体目录。缩容不抢占，已有绑定可超过新仓库额度，新增绑定须等 B 低于额度。

WorkerSettings 经 Register 传递 `execution_limit`，注册服务校验后由 WorkerStore 写入 workers 主记录，重连刷新。新增列和旧注册消息缺省均取 2，拒绝显式非法值。沿用 inventory_complete，在收齐并核对恢复信息后发布当前 epoch 的就绪标记，断线立即失效。先升级 Controller 再升级 Worker，避免旧协议解析器收到未知字段。保留旧绑定、代次及会话，无新增配额表。默认值会降低原先跨仓库超过两路的并行度，可显式调高。

### 领取、扩容与恢复

- [AssignmentStore](../../app/persistence/assignments.py) 统一提供需求、领取和只读诊断的候选事实，领域规则从同一组事实得出决定。保持当前 Attempt、后端许可、准备退避、待停止、结果处理和同 Flow 串行约束。只扫描已就绪 Job，按创建时间和 ID，跳过当前不可领取项，避免堵住其他仓库。
- 未绑定 INITIAL 只在非 draining、B 未满、具备匹配空目录且有执行余量的机器上竞争。多个合格 Worker 沿用先成功领取者胜出，单机按目录标识稳定选择。已绑定工作只认原 Worker、目录及代次，允许 draining 机器收尾，不新增绑定、不迁移。唤醒遵守相同执行上限。
- 没有可用目录且仓库仍可扩容时，workspace_demand 可在整机繁忙或 N 为零时请求准备。沿用每连接每仓库请求去重与失败退避，登记后才可领取。多机可能预热不同空目录，但只有一个取得绑定。清单收齐后，缺失且无绑定、无执行风险的旧目录退出供给计数，登记检查同步调整。缺失的受保护目录继续占仓库额度，等待恢复核对，禁止覆盖。
- [协调器](../../app/controler/workflow/coordinator.py) 继续调用 assign_job。沿用 Worker → Flow → Job 锁序，在同一事务重查容量、资格、绑定及代次，原子提交绑定、令牌和 current_job_id。竞争失败回滚或跳过。只读快照和进程内请求均无权预留。
- 复用结果结算、安全退回、停止确认和归档释放路径。等待输入时清执行占用，保留绑定。断连、租约过期、停止请求或传输 ACK 单独均不能证明旧写入结束。旧 epoch 报告不能释放新分配。结果、重连、清单更新后通过现有唤醒和轮询重新评估。

### F11 只读查询

拟由 AssignmentStore 提供批量 `scheduling_status(flow_ids) -> dict[int, SchedulingStatus]`，ConsoleStore 在同一读快照组合 F03 的 start_wait 与新增可空 scheduling 字段，供 Flow 详情和搜索读取。F11 直接读服务端完整结果。对外仅展示当前 Flow 的状态和原因，隐藏其他机器及仓库明细。无待调度工作时为空。依赖或基线等待优先，避免把未放行任务算成缺容量。

内部结果含 flow_id、job_id、观测时间、状态、主原因及各候选的 worker_id、连接与清单就绪情况、配置上限、N、有效上限、H、仓库上限、B、目标目录可用数、绑定匹配情况和排除原因。实时派生，查询不触发调度。

| 状态 | 判断与重试 |
| --- | --- |
| ready | 任一候选可立即领取。 |
| waiting | 存在可恢复候选。先报告 Job 自身的停止、结果或退避等待，再依次取可行路径中的 worker_busy（已有适用目录）、provisioning、repo_full、inventory_pending、worker_offline。保留各机原因。 |
| unschedulable | 无登记机器、所有机器均不支持目标后端或执行类型、仅有拒绝新绑定的机器时为 no_eligible_worker。绑定在完整清单缺失或代次冲突为 binding_mismatch。需注册、配置变化或恢复处理，不能靠释放执行名额解决。保持排队并重评。 |

实施时同步更新[组件职责](../architecture/components.md)、[Worker 存储](../architecture/worker-storage.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[续办](../feature-walkthroughs/continuation.md)和[恢复](../feature-walkthroughs/recovery.md)说明。

## 测试计划

- 领域表测覆盖零库存、配置高低于清单、满额与缩容、候选原因优先级、推理隔离。协议测试覆盖旧注册、非法配置、分页与重连。
- PostgreSQL 集成测试复现验收示例。用屏障让同机两个仓库争最后一个执行名额、两个 Flow 争最后一个仓库绑定、两台机器争同一 INITIAL。各轮仅一次成功，核对令牌、目录、绑定和剩余数，事务回滚后可再领。
- 双机调度验证 W 满载、离线或后端不符时另一台领取未绑定任务，已绑定唤醒不能改投。覆盖无候选后新增 Worker、等待期间无目录泄漏、扩容失败退避及其他就绪任务继续运行。
- 恢复测试覆盖断连时正在准备和已派发两种情况、迟到清单及结果、停止确认、目录减少和重新登记。验证旧写入未排除前不超发，安全释放仅生效一次。
- 创建入口回归覆盖控制台、Issue、MCP、fork、F09 并发边界、F03 多前驱与重复扫描。比较只读诊断和同一事实下的实际领取，验证查询无副作用，外部响应不泄露其他租户信息。

## 取舍

仅累加每仓库额度会随仓库数放大并发。按绑定数限制执行会让等待输入的 Flow 长期占用 CPU 名额。创建时预留目录会把未就绪依赖带入竞争。独立计数器还需在断线和重放时对账。选择在现有事务内从分配事实计算，代价是领取时增加跨仓库读取，且不保证多机均匀分配。
