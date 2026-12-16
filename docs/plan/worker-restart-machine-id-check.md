# 同一 worker ID 在迁移后接管工作区

旧进程停机后，新进程用原 `worker_id` 和完整的 worker 数据启动。即使挂载路径、设备号或 inode 变化，也能沿用原来的工作区和执行记录。沿用现有的 Flow 绑定、认证和恢复协议，无需重新登记工作区或手改 SQLite。

## 1. 初始方案

### 验收示例（预期，尚未运行）

在隔离环境中，`worker-1` 有一个推理目录和一个已绑定的独立仓库副本。让一次编码完成并写入本地结果，在收到确认前断开连接。记录 Job、工作区 ID、代次和结果摘要。停止旧 worker 和子进程，禁用自动重启，保持控制端原分配有效。新环境已配置相同的服务地址、凭据和所需的会话数据。

```sh
# The source is an offline snapshot. The destination does not exist yet.
cp -a /mnt/snapshot/worker-1 /srv/restored/worker-1
AGENTFLOW_WORKER_ID=worker-1 \
AGENTFLOW_WORKER_ROOT=/srv/restored/worker-1 \
uv run agentflow worker
```

- 当前启动时会因[库存归属](../../app/worker/state/inventory.py#L101-L103)不符而失败。即使只放开这一处，[目录检查](../../app/worker/workspace/workspaces.py#L166-L186)和[执行记录读取](../../app/worker/state/database.py#L63-L66)仍会阻止接管。
- 预期新进程以原身份注册，推理目录可用，仓库工作区 ID、代次、Flow 绑定和本地改动保持不变。按[现有恢复流程](../feature-walkthroughs/recovery.md)补交同一结果并收到确认，摘要一致，编码总共只执行一次。后续修订仍使用该工作区。只改变设备号或 inode、路径保持不变时，结果相同。
- 换用 `worker-2` 指向该副本，或让第二个进程打开已加锁的同一根目录，启动仍失败。只有同名 ID 和空目录时，无法恢复旧任务。工作区缺失或被换成指向外部的软链时，禁止对该位置执行或清理。

### 跨模块接口与行为

- **启动与恢复**。保持 [WorkerRootLock](../../app/worker/runtime.py#L150-L175) 的独占锁和 `worker/id` 校验。未显式传 ID 时仍读取保存值。执行记录和库存不再用历史绝对路径、设备号、inode 判断归属。推理目录和仓库槽位按当前根目录下登记的相对位置定位，跨进程不比较旧目录的物理编号。
- **现有数据**。现有 SQLite 库可直接启动。`workspace/root`、执行记录的 `root_identity` 和槽位的 `directory_identity` 兼容旧格式。保留目录尚未创建或已释放的状态含义，不能把空值当成接收任意已有目录的许可。旧版 JSON 导入和历史文件链接不在本次改动范围。
- **写入与清理**。保留路径边界、槽位与仓库归属、Flow、代次、释放凭据及 Git worktree 与种子仓库的关联检查。进程运行期间仍检测已打开的目录被替换。跨重启信任操作者提供的完整副本，无法仅凭 ID 识别停机期间被替换的普通目录。各副本的文件锁互相独立，迁移前必须让旧副本停止写入。
- **控制端**。保留[原分配校验](../../app/controler/workers/callbacks.py#L697-L722)。过期分配、摘要冲突仍按原流程处理。没有终态且无法确认旧执行状态时，不自动重跑。迁移不修复失效的 Git 绝对路径或外部会话引用，使用关联 worktree 时须保证它仍指向迁移后的种子仓库。
- **验证与文档**。将[恢复演练](../../scripts/smoke/recovery.py#L231-L244)中要求拒绝副本的断言改为核对恢复记录，单独验证上述注册、结果确认和后续修订。同步更新 [Worker 存储](../architecture/worker-storage.md)、[恢复流程](../feature-walkthroughs/recovery.md)和[备份恢复指引](../operations/backup-restore.md)，区分本地记录读取成功和完整活动 Flow 恢复成功。

### 未采用的方案

- 只去掉执行记录的根目录校验，启动仍会卡在工作区初始化，仓库目录也无法复用。
- 允许任意 worker ID 接管，需要改动控制端的任务归属和调度协议。同 ID 接管可以复用现有绑定。
- 删除全部目录检查会让错误的挂载或软链进入清理流程。只取消跨重启的物理身份比较，保留当前目录和操作权限检查。

## 2. PR 变更时间线

### 001 同 ID 接管已实现

- [迁移用例](../../tests/test_remote_e2e.py#L742)在编码确认丢失后冷复制根目录，核对结果、库存和下一轮修订使用的路径。[换卷用例](../../tests/test_workspace_archive.py#L191)覆盖原路径恢复和旧实例拒绝继续操作。
- 现有 SQLite 字段和控制端协议保持不变。设备号和 inode 的比较限于当前运行期，旧 JSON 导入仍按原路径核验。恢复演练单独报告副本中的记录是否一致。
- 沿用初始方案的取舍。独立副本间无法共享目录锁，切换前需要停掉旧实例并核验副本。详见[恢复流程](../feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)。

### 002 重启后隔离无法确认停止的 Job（提议，待批准）

**触发条件。** Worker 进程重启后，SQLite 中的 Job 仍是 `started`，新进程没有旧执行器，也没有终态或停止回执。若控制端已有待确认的停止请求，[注册流程](../../app/controler/workers/callbacks.py#L202-L220)会先发送 `worker.stop`。此时 [Worker 无法证明旧进程已退出](../../app/worker/execution/lifecycle.py#L427-L436)，[读取停止任务结果](../../app/worker/transport/state.py#L310-L315)时异常传到连接层。重连后同一请求再次触发断线。注册完成后才取消也会经[轮询](../../app/controler/workers/callbacks.py#L282-L295)触发该问题。

**验收示例（预期，尚未运行）。** 在隔离环境启动一个编码 Job，让进程在写入 `started` 后退出，不写终态或停止回执。使用原 ID 和根目录启动新 Worker。分别在新 Worker 注册前和注册后执行以下操作。

```python
service.cancel(flow)
stop = store.stops.pending(worker_id)
assert stop is not None and stop.job_id == job.id
assert store.flows.get_flow_execution(flow.id).released_at is None
```

- 连续轮询并跨过心跳超时，连接代次保持不变。该 Job 的停止请求继续待确认，日志能定位 Job 和原因。控制端不为它反复发送停止请求，不重跑编码，也不清理或复用该工作区。另一个空闲工作区仍能在同一连接上接单和交付。
- 若只是网络中断，原 Worker 正在清理，[新连接仍应等待同一次停止](../../tests/test_stop_protocol.py#L156-L196)。已有真实停止回执时照常重放，未接单时仍按 `not_received` 处理。后续重连若出现可核验的回执，应能结清原请求。

**跨模块行为。** 沿用现有 [RecoveryDescriptor](../../app/contracts/protocol/execution.py#L183-L190)。Worker 报告尚在执行的停止操作时也带上原 `stop_request_id`，区分正在清理和进程重启后没有执行器的情况。该 ID 只关联请求，单独出现不能证明停止。控制端在当前连接内按 Job 和分配令牌记录无法确认执行器退出的 `started` 分配。注册和后续轮询统一跳过对这些分配的停止派发，不建立等待回复的活动调用。已获准恢复并重新启动的归档执行仍可正常停止。新连接重新核对恢复信息，不把本次判断永久写入数据库。

保持 [停止确认规则](../operations/cancel-drain.md)和工作区代次不变。两端使用现有报文字段，先升级 Worker，使正在清理的请求可被识别。实施时同步更新[恢复说明](../feature-walkthroughs/recovery.md)。没有新的执行证据时，原工作区仍需人工核实。本次不增加强制释放功能。

**未采用的方案。** 缺少旧进程句柄不能证明旧执行器已退出，直接确认停止或回答未接单会让工作区过早释放。只在 Worker 吞掉异常会让控制端继续等回执并可能触发接收超时。仅跳过注册阶段的请求也挡不住下一轮轮询。

### 003 重启后由 Worker 直接确认停止（提议，待批准）

本提议取代 [002](#002-重启后隔离无法确认停止的-job提议待批准)。只修改 Worker 的停止处理。重启后，若本地已有 `started` 记录，停止请求匹配这次分配，且当前 Worker 没有对应的执行器，就按停止成功处理。仅收到停止请求时适用，重启本身不会自动结束 Job。

**验收示例（预期，尚未运行）。** 沿用[重启测试](../../tests/test_stop_protocol.py#L227-L239)的已启动记录和停止请求。在新 Worker 中加载该记录，不启动执行器。

```python
execution = WorkerExecution(worker_id="w", executor=SimpleNamespace(), state=journal)
receipt = await execution.stop(request)
assert receipt == journal.load().stopped
assert receipt.execution_nonce == journal.load().execution_nonce
assert await execution.stop(request) == receipt
```

通过现有连接发送同一请求，验证 Worker 发回 `ExecutionStopped` 并完成停止确认，继续保持连接。若确认丢失，再次重启后重放原回执。控制端无需反复重连即可按原规则结清停止请求。没有收到任务结果时，[控制端将 Job 记为停止导致的失败](../../app/persistence/stops.py#L165-L190)，停止成功不代表编码成功。

**接口与边界。** [Worker 停止流程](../../app/worker/execution/lifecycle.py#L404-L458)继续校验 Flow、Job、分配令牌、停止请求和执行 nonce，沿用[持久化回执及确认机制](../../app/worker/state/execution.py#L240-L269)。有执行器时仍等待取消和清理，清理失败不能报告成功。确实未接单时仍返回 `not_received`。控制端、注册字段、协议版本和存储格式均不改动。

**取舍。** 002 会使原工作区长期等待人工核实。新方案允许控制端确认停止并按现有规则复用工作区。新 Worker 无法凭内存中的执行器缺失证明旧子进程已经退出，[外部 CLI 可在独立会话运行](../../app/worker/agents/cli_process.py#L117-L133)。若旧子进程仍在写入，可能与后续任务冲突。部署时需确保旧实例及子进程已停止，Worker 不会凭旧记录猜测或终止系统进程。

### 004 找不到原 Agent 进程时确认停止（提议，待批准）

本提议收紧 [003 的成功条件](#003-重启后由-worker-直接确认停止提议待批准)。[CLI 启动器](../../app/worker/agents/cli_process.py#L115-L133)在运行时持有 Agent 的 PID。[健康文件](../../app/worker/health.py#L16-L20)只记录 Worker 主进程 PID，[现有执行记录](../../app/worker/state/database.py#L27-L35)没有 Agent PID。Worker 会[先写入 started 再启动执行器](../../app/worker/execution/lifecycle.py#L106-L128)，单凭这条记录无法判断 Agent 是否启动过。

**验收示例（预期，尚未运行）。** 在隔离测试中，让一个已开始执行的 Job 启动可控的 Agent 子进程。等 Worker 保存进程信息后，模拟 Worker 异常退出，让 Agent 保持运行。新 Worker 使用同一根目录，在能看到该进程的环境中加载原记录。沿用[重启测试](../../tests/test_stop_protocol.py#L227-L239)的停止请求，分两次检查。

```python
with pytest.raises(WorkerProtocolError):
    await restarted.stop(request)
assert journal.load().stopped is None
agent.terminate()
await agent.wait()
receipt = await restarted.stop(request)
assert receipt == journal.load().stopped
assert receipt.execution_nonce == journal.load().execution_nonce
```

原 Agent 和所属进程组退出后，再收到匹配的请求时，Worker 保存并发送 `ExecutionStopped`，完成确认并保持连接。确认丢失后重放同一回执。若主进程已退出但原进程组仍有成员，不能提前确认。若 PID 已被无关进程复用，不向它发送信号。

**跨模块行为。** 仅改 Worker。CLI 启动器在启动时向当前 Job 的执行记录登记 PID、启动时间和进程组，关联原分配的 `execution_nonce`。同一 Job 的后续 Agent 调用更新对应进程信息，不能用上一轮的退出记录推断下一轮也已退出。只保存进程识别所需的数据，不记录命令行、环境变量或凭据。[停止处理](../../app/worker/execution/lifecycle.py#L404-L458)沿用原请求校验和回执机制。有执行器时仍按原流程取消并等待清理。仅在重启后缺少执行器时查询原 Agent，查询结果只用于判断停止，不改变启动、接管或注册条件。

**兼容性和取舍。** 查到原进程仍在、权限不足、查询失败、无法观察原主机或容器的进程，均不能据此确认退出。旧记录没有 PID，或在启动和登记之间发生崩溃，也无法据此确认。建议这些场景保留原来的待确认行为，仍可能发生重连。只按进程名搜索会混淆并发 Job，只查 PID 会受到编号复用影响。脱离原进程组的后代仍依赖部署环境清理。实施时同步更新[存储说明](../architecture/worker-storage.md)和[停止确认说明](../operations/cancel-drain.md)。

### 005 已按 004 实现进程退出检查

Worker 将进程信息写入[本地键值表](../architecture/worker-storage.md)，按执行 nonce 隔离并发任务。原进程组退出后，重启的 Worker 收到匹配请求时按原协议确认停止。[重启与重放测试](../../tests/test_stop_protocol.py#L245)覆盖进程仍在、退出及回执丢失三个阶段。无 PID 的历史任务继续待确认。沿用控制端和原有协议，未采用 002 的派发调整或 003 的无条件确认。

### 006 整机重启后直接确认停止

005 将启动 ID 变化和 PID 命名空间变化都视为无法核实，导致整机重启后重复断联。现在[退出检查](../../app/worker/agents/process_identity.py)识别到不同的有效启动 ID 时直接确认原进程组已退出。[整机重启测试](../../tests/test_stop_protocol.py#L295)验证 Worker 跳过新系统中的进程查询并完成停止确认。仅 PID 命名空间变化或缺少进程记录时仍待核实。跨主机恢复沿用[先停旧实例的迁移流程](../feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)。

### 007 移除系统启动 ID 判断，取代 006

整机重启和只重启 Worker 统一走[本地进程组检查](../../app/worker/agents/process_identity.py)。Worker 只记录 PID、进程组 ID 和进程启动时间，忽略旧记录的 `scope`。找不到进程组或确认组长 PID 已复用时返回停止成功。缺少 PID 或查询权限不足时仍待核实。[兼容性测试](../../tests/test_stop_protocol.py#L298)验证新旧记录都能完成停止确认。

### 008 进程组探测被拒绝时确认停止

调整 007 的权限处理。重启后，若 `os.killpg(pgid, 0)` 抛出 `PermissionError`，Worker 按无法管理该进程组处理，沿用原停止回执流程。缺少 PID、探测成功后读不到进程启动时间等情况仍待核实。[停止协议测试](../../tests/test_stop_protocol.py#L299)覆盖新旧记录的停止确认和读取启动时间被拒绝的情况。

### 009 停止验证未通过时保持连接

[执行器](../../app/worker/execution/lifecycle.py)不能确认停止时保留该 Job 的工作区，暂不生成回执。[连接层](../../app/worker/transport/state.py)继续发心跳，并按 1 至 30 秒的退避间隔重试。关闭连接会取消重试等待，已开始的停止清理仍由执行器负责。沿用 008 的进程组探测规则，保留请求身份和回执校验。[跨工作区测试](../../tests/test_stop_protocol.py#L272)验证另一项任务能正常交付，原任务也能在同一连接上完成停止确认。
