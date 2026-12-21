# F10 补充方案 · 每台 Worker 跨仓库共享执行上限

[原 F10](worker-concurrency-and-workspace-quotas.md) 限制每台 Worker 为单个仓库保留的工作区。仓库增多时，同机可执行的 Job 数仍会随目录总数增长。拟让同一 `worker_id` 的所有仓库共享执行名额，默认 10。沿用每台机器一个稳定 Worker 身份的部署方式，不合并不同 ID 的进程。

每仓库工作区默认 2，[全局未归档 Flow](global-unarchived-flow-quota.md) 默认 20。创建、依赖放行、目录扩容和绑定回收规则保持不变。独立推理通道不占执行名额。本方案不涉及实际部署或报警策略。

## 验收示例

仅 W1 在线，使用默认配置。安装 42 可访问 team/r1 至 team/r6，每仓库已登记两个匹配的空目录，清单完整，全局初始为空。在已登录的控制台提交任务，每次等上一项开始执行再提交下一项，保持前十项运行。

```js
async function submit(n) {
  const response = await fetch("/api/flows", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      repo: "team/r" + n, installation_id: 42, task_content: "检查导出结果",
    }),
  });
  if (response.status !== 201) throw new Error(await response.text());
  return response.json();
}
const order = [1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6];
const next = () => submit(order.shift());
await next(); // 逐次调用共 11 次，记录每次返回的 Flow ID
```

1. 现状下 W1 可领取第 11 项。预期 11 次创建均成功，第 11 项保持排队且尚未绑定。详情显示 `scheduling = {state: "waiting", reason: "worker_full"}`。W1 整机占用 10/10，r6 仍有两个空目录。
2. 让 r1 的第一项结束本轮并等待用户输入。W1 保留 r1 的两份绑定，释放一个执行名额。下一轮调度可领取 r6，整机回到 10/10。此时唤醒第一项，它在原目录等待 `worker_full`。另一项进入评审并结束执行后，第一项可在原绑定续跑。再提交第三个 r1 Flow，仍因 `repo_full` 排队。
3. 独立重放第 1 步。让有 r6 空目录的 W2 上线，第 11 项可由 W2 领取，W1 保持 10/10。若仅 W1 在线且显式设置 `AGENTFLOW_WORKER_EXECUTION_LIMIT=3`，同序列第 4 项已须等待，此时 r2 还有一个空目录。

## 跨模块契约与行为

### 配置与注册

- [WorkerSettings](../../app/worker/config.py) 增加 `worker_execution_limit: int = 10`，从 `AGENTFLOW_WORKER_EXECUTION_LIMIT` 读取。未设置使用默认值，非正整数或非法输入在启动时报错。
- [Register](../../app/contracts/protocol/messages.py) 新增必填严格正整数 `execution_limit`，由 Worker 每次注册上报。[注册处理](../../app/controler/workers/registration.py) 传给 [WorkerStore](../../app/persistence/workers.py) 的注册接口，随连接代次写入 Worker 主行。目录行不单独配置。沿用精确协议版本校验，从当前 v65 升至实施时下一版本，双方配套升级，旧协议或缺字段拒绝注册。
- [数据库结构](../../app/persistence/schema.py) 为 workers 增加正值约束、非空且默认 10 的 execution_limit 列，同步已有库补列和结构检查。保留历史绑定、分配与目录代次。配置随新注册生效，旧连接不得回写。缩容至 3 时若已有 5 份占用，允许原分配收尾，降至 2 才可再领一份。

### 领取和释放

[协调器](../../app/controler/workflow/coordinator.py) 会在异步初始化完成前连续领取。[AssignmentStore](../../app/persistence/assignments.py) 维持原接口 `assign_job(..., slot="execute") -> Job | None`，对所有工作区 Job 统一检查上限。推理分支 `slot="infer"` 保持独立。

- 在同一领取事务内沿用 Worker → Flow → Job 锁序，验证当前连接，在锁内按 Worker 汇总所有仓库目录行中非空的 `current_job_id`。包括清单暂缺和旧连接留下的占用，排除主行。沿用候选顺序和锁内复查，只有占用小于上限且原条件全部通过才可原子提交分配、必要的新绑定和目录占用。满额返回 None，不提前绑定或改变 Job 状态。事务回滚不留占用。
- 新 INITIAL 和已绑定的新一轮 Job 均须竞争名额。后者仍只允许原 Worker、目录和代次，保留 draining 收尾规则。重连恢复同一分配沿用原占用，核验分配身份后可继续，满额或缩容也不重复申请。断线、租约到期、清单重置和仅在控制端标记失败都不能证明旧执行已停止。
- 复用[结果应用](../../app/persistence/jobs.py)和[停止回执](../../app/persistence/stops.py)的目录释放条件。已领取待准备即占用，收到结果尚未应用时保留。正常完成、可证明未启动的拒绝或安全退回、有效停止回执清除对应占用后，下轮调度即可复用。已授权且可能仍在运行的旧分配必须保留目录占用，直至取得退出证据。迟到或重复回执不得清除新分配。停止记录与目录不重复计数，后续绑定清理仍按原确认流程处理。仅等待输入或评审的绑定不占名额。

### 调度状态与 F11

`scheduling_status(flow_ids)` 的服务端候选 `WorkerCapacity` 增加 `execution_limit: int` 和 `execution_used: int`，同一快照使用与领取相同的整机口径。原 `executing` 仍只统计目标仓库，`available` 仍表示匹配目录数。

- 保留 Job 自身等待优先级。逐机先判原有资格和目录条件，只有原本即可领取且整机已满的候选返回 `worker_full`。无匹配目录时继续报告原原因，包括 provisioning、repo_full、workspace_busy 或 binding_mismatch。
- 任一候选可领则汇总为 ready。都不能领时，若至少一台只差执行名额，优先汇总为 waiting / worker_full，其余沿用原排序。对外仍只给状态与原因，不暴露其他仓库或机器明细。
- [F11 草案](https://github.com/b1indsight/agentflow/pull/378) 可按候选读取整机占用、上限和原因，区分容量等待和仓库绑定阻塞。单凭整机满额无法推断依赖环。报警、计时和通知留给 F11。诊断不参与领取授权。

实施时同步更新[组件职责](../architecture/components.md)、[Worker 存储](../architecture/worker-storage.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[续办](../feature-walkthroughs/continuation.md)和[恢复](../feature-walkthroughs/recovery.md)，补充配置示例并链接验收测试。

## 测试计划

- PostgreSQL 集成测试复现上述三个场景。用独立事务和屏障让不同仓库的新任务与已绑定续办争最后一席，断言仅一次成功、无多余绑定。覆盖两机争同一任务、领取回滚和满额时独立推理仍可进行。
- 生命周期测试覆盖准备中断、结果待应用、成功与失败、等待输入与评审、租约过期、旧执行停止凭据缺失、重连清单缺项、同一分配恢复、迟到及重复回执。逐步核对目录占用与可领取数，验证不会提前释放或永久占用。
- 配置、协议与迁移测试覆盖默认值、显式覆盖、零、负数、小数、非数字、缺字段、旧协议、旧库升级及重注册缩扩容。验证每仓库默认 2 和全局第 21 个未归档 Flow 仍被拒绝。
- 查询测试对照相同事实下的实际领取，覆盖多机混合原因、原绑定代次不符、仅一台可领和释放后状态变化。验证详情与搜索一致，F11 能区分整机和仓库计数，外部响应无跨租户明细。

## 未采用的方案

提高每仓库上限无法限制多仓库总量。统计未释放绑定会让等待评审的 Flow 长期挤占执行名额。只在 Worker 本地设置并发限制会让控制端提前绑定并误报就绪。采用已有目录占用需要在领取和诊断时跨仓库汇总，但无需维护第二套会在断线后失真的计数器。
