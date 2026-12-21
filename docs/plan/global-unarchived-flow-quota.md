# F09 全局未归档 Flow 配额

Controller 默认允许同时保留 **20 个未归档 Flow**。所有用户和 Agent 跨仓库、安装、Worker 共用同一额度。满额时直接拒绝新增占用，不排队等空位。已有任务仍可推进到归档。用户、仓库、父 Flow 都没有独立配额。Worker 并发、工作区调度（F10）和报警（F11）保持独立。

## 验收示例

在已登录的控制台运行下面的示例。假设安装 42 能访问两个仓库，全局已有 19 个未归档 Flow，其中一个在等待依赖。两个请求都能通过仓库校验。

```js
async function create(repo) {
  const response = await fetch("/api/flows", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ repo, installation_id: 42, task_content: "检查导出列顺序" }),
  });
  const body = await response.json();
  return [response.status, body.id ?? body.detail];
}
await Promise.all([create("team/api"), create("team/web")]);
```

当前两个请求都可能成功。预期恰有一个返回 `[201, 新 ID]`，另一个返回 `[409, "flow_quota_exceeded"]`，顺序不限。全局恰有 20 个。此时从有有效编码分配的 Agent 分别调用以下工具，假设依赖和源会话都合法且截点唯一。

```python
create_flow(task_content="验证导出", base_branch="main", depends_on=[17])
fork_flow(flow_id=17, through_item_id="item-3")
```

两次调用均返回错误 `flow_quota_exceeded`，没有新 ID，调用者的子任务列表不变。请求结束一个任务后，在 `finalizing` 阶段仍拒绝。归档提交后，重试第一条调用得到新 ID，即使依赖尚未完成也占最后一席。对这个新 Flow 继续输入或重试保持 20 个。

若此时对另一个已归档且已释放执行资源的 Flow 调用 `POST /api/flows/8/resume`，提交当前轮次 `{"expected_attempt_id":81}`，预期同样返回 409，原归档记录和当前轮次不变。再归档一个后重发，预期返回 200，沿用 ID 8、创建新 Attempt，总量回到 20。重放旧轮次请求按现有过期规则拒绝。

## 接口与事务

### 计数与配置

以同一 Controller 数据库的 `flows WHERE state <> 'archived'` 为准，每行占一个名额。[状态定义](../../app/domain/models.py)中的 queued（含等待依赖、还没有 INITIAL 的任务）、running、review（含等待输入）、blocked、finalizing 全部计入。无需读取看板、Job、Worker 绑定或父子关系。[数据库约束](../../app/persistence/schema.py)保证只读历史已归档。写入结束原因、取消请求、PR 合并、Worker 释放均不能单独释放名额。只有归档事务提交才释放，回滚仍占用。

建议在已有单行 `runtime_settings` 增加 `max_unarchived_flows INTEGER NOT NULL DEFAULT 20 CHECK (max_unarchived_flows > 0)`，新库与现有 v3 增量升级一致。拟提供管理命令 `agentflow flow quota` 显示当前用量及上限，`agentflow flow quota --limit 30` 修改同一行，非正数拒绝。所有进程和直连 CLI 共用数据库值，下一次准入生效，不改编码模型 revision。缺少配置行或数据库异常时中止写入并报存储错误。

升级无需重算计数器或修改历史。上线时先停止旧版写入端，完成升级后统一启用新版 Controller 和管理 CLI，避免旧写入绕过检查。若存量 23 个或运行中调低上限至 20，保留全部任务，允许继续、重试和归档。降到 20 仍拒绝新增，降到 19 才恢复。

### 同一个名额只交给一个事务

- [FlowStore](../../app/persistence/flows.py) 提供事务内的 `require_flow_capacity() -> None`，额度用尽抛出专用 `FlowQuotaExceeded`。先检查当前写事务隔离级别，仅在 PostgreSQL 默认的 READ COMMITTED 下对 `runtime_settings` 单行执行 `FOR UPDATE` 并读取上限 N。用**独立的下一条语句**取得等待结束后的新快照，找到第 N 个未归档 Flow 就拒绝。预检也在达到上限时停止。管理命令仍显示精确用量，即使存量已超限。上限调整也由同一行锁串行化。若隔离级别不兼容，拒绝新增占用，避免锁等待结束后仍读到旧快照。控制台返回 HTTP 409，控制台、CLI 和 Agent 使用 `flow_quota_requires_read_committed`，Issue 收件箱标记 `blocked` 和 `FlowQuotaIsolationError`。
- [创建服务](../../app/controler/workflow/creation.py)保留 Issue 去重与参数校验。在唯一插入点 `FlowStore.insert_flow` 执行准入，覆盖直接使用 `FlowStore.create_flow` 的无调度路径。新 Flow 选首个 Attempt 不再检查。附件、活动、首轮、按需入队的 INITIAL 及 Agent 更新调用方 `child_flow_ids` 共用外层事务。失败向外传播并整体回滚。
- [显式重开](../../app/controler/workflow/service.py)保留 Issue 互斥、工作流锁、当前轮次、归档凭证和资源释放校验，在重置同步状态和创建 Attempt 前执行同一准入。继续会话、解除依赖、调度、普通 retry 及归档通知补偿都不增加未归档行，沿用原有条件。retry 不能替代 resume 复活归档任务。
- 沿用各入口现有的 Issue、调用者和源 Flow 锁顺序，最后才取配置行锁，持有到[最外层事务](../../app/persistence/database.py)结束。嵌套保存点成功不提前释放锁。持锁期间不等待远端或领取其他已有 Flow 的锁。归档只减少用量，无须获取配额锁。与归档重叠的检查可按计数时已提交的旧状态拒绝。若最后一个名额的写入回滚，下一位等待者能读到 19 并成功。

### 各入口如何返回拒绝原因

| 入口 | 调用方可见结果 |
| --- | --- |
| [控制台](../../app/controler/http/console.py)直接任务、Issue 创建和 resume | HTTP 409，响应 `{"detail":"flow_quota_exceeded"}`。界面提示「全局未归档 Flow 已达上限，请等待任务归档后重试」。保留输入。重复活跃 Issue 仍返回原有 flow_conflict。 |
| [管理 CLI](../../app/cli.py) 的 flow create、flow resume | 非零退出，输出同一错误码和恢复办法，不打印成功 ID。 |
| [Issue 标签事件](../../app/controler/events/router.py) | Webhook 202 只确认持久收件。允许名单和触发标签匹配后，首次创建满额即向消费者抛出专用错误。[消费者](../../app/controler/events/webhooks.py)回滚业务事务，将该 delivery 永久失败标记为 blocked，`agentflow inbox status` 显示 `error=FlowQuotaExceeded`。不自动重试，不向 GitHub 发评论。释放名额后可显式 `agentflow inbox retry DELIVERY_ID`，仍需重新准入。重复投递与已有活跃 Issue 继续去重。 |
| [Agent 工具](../../app/controler/workers/flow/service.py) create_flow、fork_flow | 沿用 `FlowToolRejected(CONFLICT, "flow_quota_exceeded")`，通过 `FlowCommandResult.error` 传回 MCP，无 flow_id。保留分配授权、模型、依赖与基线校验。 |

fork 需要特别处理。[摘要生成](../../app/controler/workers/flow/fork_history.py)会先提交独立的推理 Job。历史匹配返回多个候选时没有创建请求，不占额度。确定唯一截点、复核权限后，在启动摘要前先只读检查一次，已满则直接拒绝，连推理 Job 也不创建。预检不预留名额。摘要期间若其他入口抢先占满，最终创建事务仍须拒绝。已完成的独立推理保留原有生命周期，不产生待运行的孤儿 Job、子 Flow 的 Job 或任何父子写入。

实现时同步更新[组件职责](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、[恢复流程](../feature-walkthroughs/recovery.md)和[收件箱操作](../operations/webhook-inbox.md)，从演练链接到对应行为测试。

## 测试计划

1. **最后一席。** 真实 PostgreSQL 中预置跨仓库、跨 Worker 的 19 个未归档 Flow，覆盖所有阶段及无 Job 的依赖等待。使用独立连接和屏障，让控制台、CLI、Issue 消费、不同 Agent 的 create_flow 和 fork_flow（摘要就绪）同时竞争，使用不同 Issue 和父任务排除其他互斥。重复运行并轮换先到者。恰好一方成功，核对其首轮、按需 INITIAL 和子关系，其余均得到各入口的配额错误。再让 resume 与创建竞争，验证仍只有一个赢家。
2. **满额与释放。** 逐入口验证 20 时拒绝、收尾中拒绝、归档回滚仍拒绝、归档提交后成功。核对 HTTP、界面、CLI、MCP、收件箱错误及显式重放。验证重复 Issue、重复 delivery、无权限和无效依赖保持原有语义。分别覆盖 fork 已满不启动推理和摘要完成时刚好满额。
3. **失败原子性。** 分别在插入后、写附件后、创建 Attempt 后、INITIAL 入队后、写父子关系后及重开重置后注入异常。按 ID 和关联字段比较事务前后数据及活动记录，确认无残留且原归档信息未变。让另一连接在外层提交前竞争，验证内层成功后外层回滚能把最后一席交给等待者。
4. **重开与重试。** 覆盖示例中的重开成功、满额拒绝、旧轮次重放及同一 Flow 并发重开。满额时继续输入、重试阻塞任务、依赖解除后首次调度均不重复计数。归档通知重试不重开。
5. **配置与升级。** 新库和旧 v3 库默认 20，校验非法值、跨进程调额与创建竞争、存量 23 → 20 → 19 的边界，以及只读历史排除。回归现有创建、归档、恢复、工具协议和 Webhook 测试。

## 取舍

仅限制 Worker 并发会漏掉等待和评审任务。按入口先查再写或使用进程锁，多个连接都可能读到 19。另存已用计数器需要为归档、重开、历史升级维护一致性。选择单行锁和实时计数，代价是新增占用短暂串行，并可能与修改运行设置互相等待。摘要、GitHub 校验等慢操作留在锁外，避免拖住所有创建者。
