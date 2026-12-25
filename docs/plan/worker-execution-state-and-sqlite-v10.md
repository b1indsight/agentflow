# 简化 Worker 执行与状态主链路，清理 SQLite v10 存量库

**目标**

单元 A（Flow #288）承接[单元 B](simplify-worker-workspace-and-transfer.md)（#413）。让并发 Flow 共享执行器，各自隔离运行数据，每次状态转换只校验一份持久化记录。消除重复写入和常态读取中的历史格式转换。保留全部对外行为、协议、错误语义、权限预留和包依赖方向。

[历史字节游标](history-byte-cursor.md)（#410）已占用 SQLite v10。**提议用 v11 承载本次清理**，覆盖已运行 v10 的 Worker，保留 v3–v9 自动升级。只改变本地数据库版本，执行记录版本仍为 5。Agent 驱动与历史子系统留给单元 C（Flow #289，`#flow/289/conversation`）。实施时补齐与 B 的双向链接，C 方案落库时再互链。

## 方案

### 验收示例

从旧 v10 目录启动。Flow 3 的 Job 5 已启动，另一个 Flow 同时运行。库中有旧格式工作区、已结清的历史回执及 Codex 历史和附件。以下示例使用同一目录，先升级再记录一次调用。

```python
from app.worker.state.database import transaction
from app.worker.state.execution import ExecutionState
from app.worker.state.record import AgentInvocationRecord

with transaction(root) as db:
    assert db.execute("PRAGMA user_version").fetchone()[0] == 11
    columns = {r["name"] for r in db.execute("PRAGMA table_info(executions)")}
    assert {"archive_task", "acknowledged_terminal"} <= columns
    assert not columns.intersection({
        "revision_phase", "fallback_consumed", "retire_after_ack", "cleanup_verified", "deleted",
    })
    keys = {r[0] for r in db.execute("SELECT key FROM kv WHERE key GLOB 'job/5/invocation/*'")}

state = ExecutionState(root, 3)
before = len(state.load().invocations)
state.record_invocation(AgentInvocationRecord(mode="resume", session_id="s5", exit_code=0))
assert len(state.load().invocations) == before + 1
with transaction(root) as db:
    assert {r[0] for r in db.execute("SELECT key FROM kv WHERE key GLOB 'job/5/invocation/*'")} == keys
```

当前每次调用还会写一个独立键。预期只追加到本 Job 的执行记录。重开库后工作区归属、代次、目录身份、历史字节偏移与附件不变，已结清行可读且不重放。另用仓库或代次不符的旧绑定触发失败，确认升级回滚，原版本和数据完整。

按[恢复演练](../feature-walkthroughs/recovery.md)在结果发出、确认到达前断线。重连授权后重发相同终态，两个 Flow 的会话、用量、工具答复和凭据互不串用。令 execution 指向该 Job 的执行实例，reply 和 message 为匹配当前连接待确认请求的答复和信封。对已完成且无停止的 Job 执行以下调用，用读库计数核对从查找到确认只解码一次目标行。

```python
await callbacks.on_accept_result(reply, message)
assert execution.result_for_registration() is None
```

最后一行是独立查询。错误令牌必须在修改前被拒绝。另测结果待确认时到达停止请求、两种确认顺序、重复及冲突答复，确认不会提前释放停止任务或重复启动 Agent。

### 跨模块接口与行为

#### 执行与持久化

- `WorkerRuntime` 在组装工作区池时核对根目录和 Worker 身份，保留现有错配错误。每个 Runtime 创建一个 `WorkerExecutor(code_agent, *, workspaces, skills, allowed_agents, renew)`。移除构造参数 `worker_root`、`worker_id`、`state`、`on_session_started` 和 Runtime 的 `observe_session` 闭包。
- `WorkerExecution` 为每次分配建立独立上下文，调用 `executor.execute(task, secret, *, context, tool_caller)`。上下文含本 Flow 的 `ExecutionState`、`observed_session_id` 和 `agent_usage`。首次观察到 Codex 会话时通知现有变更观察者，连接从执行实例读取上报值。换单重置，断线保留。执行器不保存当前任务，凭据脱敏范围随调用退出。上下文定义在执行层，避免执行器反向导入生命周期模块。
- Runtime 通过 Job 和令牌定位执行。查找与处理共享同一份已校验记录，可由 Runtime 的同步事件入口把匹配记录直接交给生命周期处理，例如连接核对答复后通过 `runtime.accept_result(accepted)` 完成查找和确认。生命周期负责收集完成任务、取消和停止互斥，`ExecutionState` 负责令牌、终态、摘要和确认条件及写入。先核对身份，若收集完成任务产生新记录则沿用写入结果。跨等待或外部写入后重新读取，禁止跨事件缓存或持事务等待。保留原校验顺序、异常类型及消息。
- `record_terminal` 直接使用类型化终态，保留落库与读取时的证据校验。删除 `_TERMINAL` 往返、仅不可达的编码结果异常分支和 `WorkerMCP.last_call_id`，保留可达的解析错误、`@tool` 守卫、交付回执及 VCS 校验。保留 `permissions.py` 和 `permissions=FULL_ACCESS`。
- 删除 `_tool_ready`、`next_tool_call()`、`wait_terminal()` 和 `ExecutionState.replay()`。测试通过生产变更通知、待处理工具调用和注册结果观察行为，不另建等待接口。

#### 连接内的 Job 状态

`WorkerStateCallbacks` 每条连接按 Job 保存一份上报令牌、授权、会话上报标志、停止请求与任务、待确认结果和停止请求。仅为校验错误匹配的 Started、ExecuteResult、StopResult 各保留方法和消息 ID。Dispatcher 仍管理答复路由，按 reply_to 保存的有界已确认缓存继续识别重复与冲突。

| 事件 | 保持的行为 |
| --- | --- |
| 接单与重连 | Started 发送成功后才启动，失败撤销跟踪。分页注册按本次上报令牌恢复授权，拒绝恢复时撤销相应路由。连接重建不继承旧授权。 |
| 停止与确认 | 停止中抑制常规会话和结果上报。结果确认先到时保留停止任务与停止确认路由，停止确认清理两类待确认项。保持缺失执行的停止回执和断连观察任务清理。 |
| 校验错误 | 只对当前 epoch 下方法与消息 ID 均匹配的三类上报或两类确认请求触发恢复。同批普通失败答复先处理完，保留未匹配错误处理和发送失败回滚。 |

#### 本地存储与升级

1. 新库直接创建最终表。旧库在同一写事务内取得锁后复读版本，按版本向前升级。保留 v3 已确认回执、v4 工作区选择、两种 v6、v7 会话清理、v8 旧 Ask 回执及 v9 到 v10 的历史转换。已有 v10 跳过历史重写。成功才发布最终版本，拒绝未知版本。
2. v10 到 v11 只迁入原来可见的 `deleted=0` 行，避免复活墓碑。移除示例中的五列及 `executions_active`，删列前校验旧退休标记与归档确认关系。保留 `archive_task`、`acknowledged_terminal`、原始回执及摘要，继续检查身份、停止凭据与终态一致性，启动扫描仍排除归档任务。同步调整查询、记录模型及 Kubernetes 演练，使用 `read_execution(row)`。
3. 仅对 `workspace/inference` 和 `workspace/slot/*` 的值做一次格式转换，保留键名。把 `slot_id` 改为 `workspace`，嵌套 binding 核对工作区、仓库和代次后提取 `flow_id`，空绑定保持未分配。同步处理执行行内旧工作区及归档元数据。保留目录身份、释放证据和原有冲突检查。存储层不导入工作区、执行层或脚本。
4. 调用明细只写 `executions.invocations`，停止新增孤立键，既有孤立键原样保留。新模型只接受 start 和 resume。旧库升级和离线导入时校验并移除 `after_push_expiry`，将旧 fallback 按重新启动归入 start，保留顺序、会话、退出码与失败信息。此映射会失去旧模式标签，不改变重放决策。
5. 旧文件只经 [离线导入脚本](../../scripts/migrate_worker_storage.py)转换。把 `ExecutionRecord._legacy_fields`、`Workspace._legacy_record` 及旧推理目录解析从常规读路径移出，在导入前处理 selected 字段、归档身份及旧清单。复用存储层的纯数据转换，保留冲突拒绝、原子导入与重复运行保护。

实施时更新[组件职责](../architecture/components.md)、[存储结构与样例](../architecture/worker-storage.md)、[首次交付](../feature-walkthroughs/first-delivery.md)和[恢复演练](../feature-walkthroughs/recovery.md)，链接行为测试。覆盖真实旧版表结构、两种 v6、v10 重开、损坏证据、离线导入、并发隔离和确认交错。保持 [包边界](../../tests/test_boundaries.py) 不变。

### 放弃的方案与取舍

- 继续标为 v10 会让已升级的库直接跳过初始化。每次连接探测列会长期维护两套同版本结构。采用 v11 需要旧版 Worker 回退前恢复升级前的库。
- 把当前 Flow 写到共享执行器会在异步交错时混用状态。显式上下文让每次调用多传一个参数，作用域可验证。
- 长期缓存执行行会使停止与确认读到旧证据。限制在一次同步转换内复用，允许跨等待重新读取。单一 Job 阶段枚举也无法表示结果与停止同时待确认，因此保留两个独立位置。
