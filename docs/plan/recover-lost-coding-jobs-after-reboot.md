# 主机重启后如何结清丢失的编码执行

原 Worker 带着只有 `started` 的 journal 上线后，控制台应指出缺少哪项证据。运维人员能查看同一次分配的执行、结果和交付记录，确认旧进程不能再写入后，选择应用保存的结果、重试或结束 Flow。无法核实的分配继续占用原工作区。

范围限于当前 Attempt 的工作区 `coding` Job。保留普通断线续接、未接单停止、正常取消和结果重放的语义。[结果应用与超时清理的竞态](https://github.com/b1indsight/agentflow/issues/10)和[取消入口](https://github.com/b1indsight/agentflow/issues/108)分别处理。

## 验收示例（拟议）

Flow 42 的 Job 87 已在 Worker A 的工作区第 6 代写下 `started` 和执行 nonce。宿主机重启，执行器丢失，Worker 使用原身份和 SQLite 上线。当前[重连对账](../../app/controler/workers/recovery.py)保留分配，[控制台](../../app/persistence/console.py)仍提示等待重连。[超时扫描](../../app/persistence/assignments.py)可能已经标记失败并请求停止。[Worker](../../app/worker/execution/lifecycle.py)能根据原进程组补发回执，但缺少进程记录时可能一直等待。

1. 断线时显示「等待原 Worker 重连」，提示恢复原实例和存储。清单收齐且确认没有原执行器后显示「Worker 已在线，无法确认原编码执行」，列出 Job、停止进度和只读核对命令。即使 Job 已因恢复超时失败，也能找到这个入口。
2. 运维人员核实宿主机已重启，隔离可能仍在运行的旧副本，确认旧进程和脱离进程组的子进程不能再写入工作区或 GitHub，核实在途写入已结束，保全未提交修改。在受信任的控制端运行下列命令。示例假定原分支尚未推送、没有 PR、没有保存的终态，快照值已缩写。

```bash
agentflow flow recover 42 --job 87
# snapshot=91a7  worker=A  generation=6  journal=started  executor=absent
# stop=pending  result=none  effects=settled  branch=absent  pr=none

agentflow flow recover 42 --job 87 --expect 91a7 --action retry \
  --isolation-record INC-204 --writers-fenced --writes-reconciled \
  --reason "Host reboot verified, old credentials revoked, no pending writes"
# waiting_for_stop
```

3. 若缺少原 PID 记录，Worker 按下述隔离确认流程处理该请求。等待期间该 Flow 不派发新任务。停止确认后重新只读核对，用返回的新快照提交同一选择。若检查时已有匹配的停止确认，可直接完成。

```bash
agentflow flow recover 42 --job 87
# snapshot=2bf4  stop=confirmed  result=none  effects=settled  branch=absent  pr=none

agentflow flow recover 42 --job 87 --expect 2bf4 --action retry \
  --isolation-record INC-204 --writers-fenced --writes-reconciled \
  --reason "Host reboot verified, old credentials revoked, no pending writes"
# recovered  job=87  released_generation=6  next_job=88  kind=initial
```

4. Job 87 以失败结清，旧工作区推进至第 7 代。重复最后一条命令仍返回 88。原停止回执因 ACK 丢失而重发，只补回原确认。新任务的 journal、绑定、心跳和结果不变。

其他核对结果决定可用操作。只读命令列出允许的选择和阻塞原因，禁止跳过检查直接释放。

| 核对结果 | 操作及可观察结果 |
| --- | --- |
| Worker 有终态或控制端有保存的结果 | 优先重放。控制端已有完整收件记录时，`--action apply` 交给原结果应用流程。已应用只返回原结论。无需再次编码，成功交付后仍按正常生命周期管理绑定。 |
| 没有结果，已确认停止，远端与预期基线一致 | `--action retry` 结清旧分配并重新初始化。已有 PR 的续办保留原 PR、指令和反馈批次。 |
| 操作者决定放弃且所有写入已核清 | `--action finish` 按现有废弃流程结束，不删除分支、不关闭 PR、不声称编码成功。已合并的 PR 走合并对账和成功归档。 |
| 有未解释的提交、PR、结果冲突、待结算写入或无法核实隔离 | 返回具体缺口，保留绑定。先核对交付或恢复原记录，再重新检查。单独的 `turn_aborted: interrupted`、在线状态和超时均不足以放行。 |

## 跨模块契约

### 从注册清单产生诊断

[WorkerRecovery](../../app/controler/workers/recovery.py) 核对分配身份后记录当前连接的观测。依据 [RecoveryDescriptor](../../app/contracts/protocol/execution.py) 中的 `state`、`executor_active`、结果摘要和停止请求区分活执行、等待重放及只有启动记录三种情况。有待处理 stop 时也要保留匹配的清单事实。[注册](../../app/controler/workers/registration.py)完成且工作区和代次匹配后才能发布。清单未完、缺报或身份冲突显示「正在核对」或具体缺口，不推断执行丢失。

持久化层把观测绑定到 Job、分配和连接 epoch。在断线、连接替换、活心跳、结果、停止或分配变化时失效或更新，触发受影响 Flow 的[控制台投影](../../app/persistence/console_schema.py)刷新。沿用现有诊断和下一步字段，结果、外部写入和收尾的提示保留优先级。已确认停止但仍待处置时显示「停止已确认，请核对交付并选择重试或结束」。页面不提供强制解锁。

### 运维核对和停止证明

- [CLI](../../app/cli.py) 仅解析参数和展示脱敏结果。工作流服务提供 `inspect_recovery(flow_id, job_id) -> RecoverySnapshot` 与 `recover_coding(request) -> RecoveryOutcome`。快照包含不透明校验值、观测、停止状态、结果和远端摘要、允许的操作和缺失证据。写请求指定 Flow、Job、快照、操作和原因，处理无结果执行时必须提供可追溯的隔离记录。操作者来自受信任的运维执行环境，不能由请求指定。权限沿用控制端运维 CLI，不向编码工具或普通控制台用户开放。
- 对照当前 Attempt 的冻结输入、交付基线、结果收件箱及已派发的 effects。使用安装身份[读取分支](../../app/github/repositories.py)，按记录的编号和[同仓库 head 查询所有状态的 PR](../../app/github/models/pull_requests.py)，核实仓库、base、head SHA、开闭及合并状态。没有预期分支时核对命名和已登记的交付事实。远端不可读、同名多条、基线变化或写入去向不明时停止。已经推送但缺少终态时，不能用分支存在代替成功结果。先通过既有交付对账确认归属，未解决前禁止重跑。
- [结果应用](../../app/controler/workflow/results.py)继续独占摘要校验、远端写入对账与业务提交。仅 Worker 持有终态时等待认证连接补传，不能从 CLI 注入结果。待停请求与终态同时出现时先核对并保全终态，不用人工停止覆盖结果。已退休或不符合原接收条件的结果保留供核查，禁止复活旧分配。
- 无结果时复用原分配的 [stop 请求和回执](../../app/persistence/stops.py)。尚未超时则在同一事务内按执行未知规则阻塞原 Job 和 Flow、登记停止请求；已超时则复用已有请求。正常探测及已保存的回执优先。只留下 `started` 且进程记录缺失时，运维人员须提供独立于 Worker 的主机隔离或销毁记录、旧凭据失效及在途写入核查结论。运维人员负责查证外部记录，系统记录其声明和引用，工单号本身不能证明进程退出。
- 只有运维人员明确确认 `--writers-fenced` 和 `--writes-reconciled`、提供记录及原因，且系统核对通过时，才允许补充停止证明。工作流服务将授权与原 stop 关联持久化。持有该 Worker 连接的控制端在停止轮询时发送一次性隔离确认，绑定当前 epoch、原 stop 身份、工作区、代次及审计记录 ID。由 [Worker 停止流程](../../app/worker/transport/state.py)交给正在等待的原停止操作，无需另起第二个 stop。
- Worker 重新核对原存储、执行 nonce、分配、工作区及 `started`。仅在进程记录确实缺失、无执行器、无终态且没有相反证据时，允许依据隔离确认用原 nonce 持久化停止回执并走原 ACK。连接被替换后未使用的确认失效。活进程、读取错误、缺失 nonce、损坏或替换的 journal 均不能借此放行。控制端不能代写回执。现有[进程探测](../../app/worker/agents/process_identity.py)会将无权发信号视为不归当前账号管理，因此即使已有停止回执，无结果的人工处置仍须独立确认旧环境已隔离。

### 结清、并发和审计

1. 写操作先按原分配和请求查已提交结论。待停止时仅记录核对和停止进度，不预授权将来的派发。停止确认后重新读取远端事实。网络读取在事务外进行，提交时沿用现有锁顺序复核 Flow、Attempt、Job、Worker、分配令牌、连接、绑定时间、工作区和代次，以及停止、结果、effects 和交付版本。过期快照或竞争失败返回重新核对。GitHub 不参与数据库事务，派发前继续执行原有基线检查。
2. [StopStore](../../app/persistence/stops.py) 负责验证真实回执并清除匹配的 Job 占用。[FlowStore](../../app/persistence/flows.py) 独占释放绑定和代次推进。无结果重试时，工作流将旧绑定释放、状态转换、唯一后继和审计结论一起提交，任一条件不满足则回滚。只有 [INITIAL 能领取无绑定工作区](../../app/persistence/assignments.py)。普通重试沿用[重试输入](../../app/controler/workflow/service.py)，PR 续办在新工作区初始化后从已核验的 PR head 恢复原轮次，复用反馈重试逻辑，避免重新创建首轮交付。不能安全重建时保留绑定并说明原因。
3. 结束沿用原 Attempt 的归档规则、子 Flow 范围确认和合并优先级。已请求结束的只推进原收尾，不再接受重试。已归档仍有原绑定时仅允许核清该绑定，禁止修改归档结论。普通重试入口和调度不能绕过尚未结清的人工恢复决定。
4. PostgreSQL 持久记录核对人、时间、原因、证据引用、原分配指纹、远端及结果摘要、动作、拒绝原因或提交结论和后继 Job。控制端可按 Job 查历史，Flow 活动仅展示脱敏摘要。不得记录令牌、nonce、凭据或原始会话。每次分配最多一个最终处置。相同请求重放原结论，冲突动作拒绝。旧连接或错误身份仅拒绝，已确认的同一凭据允许重复 ACK，不得触碰新分配。

## 兼容性与验证

控制端增量保存观测与恢复审计，旧数据缺省为未核实。隔离确认扩展通信协议，控制端和 Worker 协调升级，保留原 SQLite、历史停止摘要和结果回执。升级不主动处理遗留分配。实施时同步更新[组件职责](../architecture/components.md)、[存储边界](../architecture/worker-storage.md)、[升级步骤](../operations/upgrade.md)、[恢复演练](../feature-walkthroughs/recovery.md)和[运维手册](../operations/cancel-drain.md)，说明隔离记录的核查方式和不能继续时应保留的现场。

- 确定性复现使用真实临时 SQLite，持久化启动记录后丢弃内存执行器，以同一根目录和 Worker ID 重建实例。控制时钟、进程探测和 GitHub 响应，分别在超时前、超时已有 stop、确认丢 ACK 后接入。验证离线、分页注册、在线无执行器及停止进度的文案，以及其他工作区可接单。
- 覆盖进程组已退出、仍活跃、PID 记录缺失但已隔离、隔离确认过期、缺失 nonce、存储身份不符。断言证据不足时无释放、无派发、无 GitHub 写入。
- 覆盖结果已保存、仅 Worker 有终态、远端变化、未结算 effect、PR 续办和已合并。用同步屏障让结果到达、连接替换或绑定变更发生在核对与提交之间，断言失效请求没有副作用。
- 并发重复提交及提交后丢回复，验证一次代次推进、一个后继或一次归档。新任务占用后补发旧心跳、结果、停止回执和 ACK，验证新任务不变。回归[断线续接](../../tests/test_worker_client.py)、[停止重放](../../tests/test_stop_protocol.py)和[已有结果恢复](../../tests/test_worker_recovery.py)。

## 取舍

只改善提示仍会让缺少 PID 的任务永久占用。按超时、重启或进程日志自动重派无法排除另一主机仍有写权限。直接改库确认停止会绕过 Worker 的 journal、代次和 ACK 核验。采用受限的运维确认会增加一次跨端协议升级，也要求运维人员核实部署环境，但可以保留原停止和结果协议的身份校验，并追溯谁依据什么证据做了处置。
