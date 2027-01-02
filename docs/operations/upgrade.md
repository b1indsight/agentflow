# 当前版本部署与重启

## 从 v77 迁移至 v78

[协议 v78](../../app/contracts/protocol/common.py)增加停止心跳诊断。暂停新派发，同时更新控制端、管理 CLI 和 Worker，保留原身份、工作区和 journal，确认同版本重连后恢复派发。控制端启动时为 v3 数据库添加可空的主动取消时间、绑定轮次、未接单标记和停止观测字段。旧回执仍按原身份验证，历史证据不足时显示未知。

移除触发标签和评论 `/flow stop` 不再发起取消，升级后才消费的旧投递同样适用。已有停止意图继续结算。请将依赖这两种入口的操作改为[控制台或管理 CLI](cancel-drain.md)，不要将外部评论直接转发给管理命令。

## 从 v76 迁移至 v77

[协议 v77](../../app/contracts/protocol/common.py) 为单文件应用增加登记标记和读取时的 Attempt 校验。暂停派发，等在途任务结清后同时升级控制端和所有 Worker，确认全部重连后恢复派发。保留原 Worker 根目录和身份，备份时包含 `files/artifacts/`。无需修改数据库表结构，旧文件保持原有权限。回退前先恢复升级前的备份，避免旧版本将应用引用当成普通文件引用。

## 从 v75 迁移至 v76

v76 要求 Worker 在后台技能同步结束后发回[结果](../../app/contracts/protocol/workspace.py)。v75 不发送该回执，两端严格校验协议版本，不能混跑。

1. 暂停新派发，等旧任务和回执结清。停止旧 Worker、控制端和其他写入方，备份 PostgreSQL 及 Worker 根目录。
2. 先启动新版控制端，保留 DDL 权限并为 `jobs` 表锁预留时间。启动时自动更新任务类型约束，为工作区预建和技能同步创建活跃任务唯一索引。两类独立任务各自生成追踪 ID，归档仍沿用所属 Flow 的追踪 ID。
3. 用原身份和原目录启动 v76 Worker。SQLite 仍为 v13，已固定快照保持有效。有配置时注册会重新同步，旧版未跟踪的克隆不会补写历史 Job。[核对任务状态](../feature-walkthroughs/recovery.md#核对技能同步是否完成)后恢复调度。

回退时停止两端并恢复升级前的备份和对应程序，避免旧控制端读到无法识别的新类型。

## 从 v74 迁移至 v75

暂停派发，协调升级控制端和所有 Worker。即使关闭追踪也需使用同一协议版本。v75 为派发、结果和确认请求逐项传递可选的 `traceparent`，沿用 v74 的持久化追踪 ID，无需额外回填。确认 Worker 全部上线后恢复派发。开启追踪时按[首次交付](../feature-walkthroughs/first-delivery.md#按-flow-追踪执行)核对日志和导出的 Span。

## 从 v73 迁移至 v74

控制端和 Worker 的执行及归档消息新增必填的 `trace_id`。暂停派发，停止旧版服务，备份 PostgreSQL 和各 Worker 根目录。先启动一个新版控制端，等它完成回填，再启动其余控制端和新版 Worker。协议版本不匹配时无法注册。

- PostgreSQL 升级会锁表，为已有 Flow 和 Job 回填追踪 ID。升级前可在备份上演练，按数据量预留维护时间。旧归档缺少 `flow_id` 时，先按 Attempt 查找所属 Flow。无法确认归属的已结清归档和独立 Ask 各自获得一个 `trace_id`，保留原有归属字段。
- Worker 自动升级到 [SQLite v13](../architecture/worker-storage.md#迁移与验证)。旧执行记录仍可补传，控制端用原 Job 关联。升级前已写出的日志保持原样。
- 用 `agentflow workers` 确认上线，再按[日志检索示例](../feature-walkthroughs/first-delivery.md#按-flow-追踪执行)验证两端，恢复派发。需要回退时同时恢复两端备份和对应版本的程序。

## 从 v72 迁移至 v73

**控制端和各 Worker 启动时分别升级。** 控制端只需访问原 PostgreSQL 和历史目录，无需挂载 Worker 根目录或手动运行会话迁移脚本。空库可直接启动。尚未完成 Ask 迁移的早期 v72 部署，先用 `c2eedcf8` 的源码完成下节步骤。

1. **在旧版上收尾。** 暂停派发新任务，等执行结束、回执结清、旧归档队列清空。停止旧控制端、Worker 和其他写入方。备份 PostgreSQL 和控制端历史目录，各 Worker 在本机备份原根目录。
2. **启动 v73 控制端。** 确认数据库账号有 DDL 权限。[首次启动](../../app/persistence/database.py)会锁定相关表，在同一事务内校验旧回执、更新任务和历史索引。保留 `attempts.codex_session_id`、`attempts.session_generation` 和 `jobs.observed_session_id` 的原值。发现未结清任务或校验失败时，升级会回滚。用旧版处理未结工作或核对备份后再启动。[自动升级逻辑](../../app/persistence/attempt_upgrade.py)
3. **在各台机器上启动 v73 Worker。** 保留原身份和目录，Worker 首次打开本地数据库时自动升级到 [SQLite v12](../architecture/worker-storage.md)。两端都使用[协议 v73](../../app/contracts/protocol/common.py)。核对 Worker 上线和控制台历史后恢复调度。

**历史可读范围。** 从首页重新打开旧任务，即使原 Worker 离线，控制台也能读取已同步到控制端的历史。升级不会补齐仅留在 Worker 上的内容，也不为旧 Attempt 恢复续聊绑定。需要继续旧任务时，重新开工创建新 Attempt。新任务的续聊绑定保存在执行它的 Worker 本机。[历史读取和重复启动测试](../../tests/test_attempt_migration.py)

升级成功后如需回退，恢复升级前的数据库、历史目录、各 Worker 备份和对应版本的程序。

## 从 v72 的 main 一次性迁移 Ask

已有数据库以 `main` 提交 `db0bdeca` 的 v72 结构为起点。**先迁移，再启动新版控制端。** 新建空库可直接启动。仍在使用 v71 的库先用 `db0bdeca` 完成当时的升级。即使已经运行 v72，库里仍可能留有更早的回执。

1. 停止新任务派发，等待执行结束，停掉旧控制端、Worker 和其他写入方。备份 PostgreSQL，先用恢复出的副本演练。新旧控制端的槽位字段和完成通知通道不同，不能混用。
2. 在 `c2eedcf8` 的源码根目录运行 `scripts/migrate_ask.py`。把示例里的 `ask_target` 换成指向目标数据库和正确 schema 的 libpq 服务名，使用能修改表和视图的账号。第一条命令只读，检查 `pending` 报告中的独立 Ask 数、待转换回执数和关联结果计划数。
3. 核对备份和预检结果后执行第二条命令。脚本在同一事务中获取排他锁、重新校验并写入。成功返回 `migrated`，再次检查应返回 `current`。在正式库重复相同步骤，再继续上节的 v73 迁移。

```bash
uv run --locked python -m scripts.migrate_ask --database-url 'service=ask_target'
uv run --locked python -m scripts.migrate_ask --database-url 'service=ask_target' --apply
uv run --locked python -m scripts.migrate_ask --database-url 'service=ask_target'
```

脚本把默认槽位的占用和领取时间迁入本行的 `current_job_id` 和 `last_assigned_at`，保留仓库槽位的值。评审批次原有任务关联迁到 `ask_job_id`。每次调用只保留请求 ID 和超时，提示词从冻结输入读取。旧 `flow_naming` 按文本处理。历史失败次数、通知和消费状态保留。

旧 `worker.infer` 回执校验通过后转入 `ResultInbox`，重算回执摘要并同步关联结果计划。已有 v72 回执的摘要保持不变。脚本不会重放模型调用或外部操作。迁移完成后删除 `jobs.inference` 和旧槽位列。

如果锁冲突、任务归属冲突或回执校验失败，写入会回滚。保持服务停止，按报错检查写入方、Job、槽位或回执，处理后重新预检。成功后如需回退，恢复升级前的数据库备份和对应旧版程序。

## 检查 Worker 执行权限

升级前检查各实例的 `worker.env`。省略 `AGENTFLOW_TRUSTED_HOST_EXECUTION` 时，旧版禁止执行，新版默认允许编码工具以 Worker 账号的权限执行命令。仅验证连接的实例应先设置 `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。执行任务的实例应先确认账号、容器或虚拟机已经隔离，且进程环境不含控制端凭据。新版忽略 `AGENTFLOW_EXECUTION_ISOLATION`，升级完成后可删除该项。

## 导入原有 worker

已有协议 v53 的部署从环境变量映射切换时，先备份原配置与数据库。在能访问同一 PostgreSQL 库的控制端环境保留原 `AGENTFLOW_WORKER_TOKENS`，用**新版** CLI 运行：

```sh
agentflow worker-import
```

命令创建登录表并导入原 ID 与 token 摘要，名称默认沿用原 ID。重复导入相同映射不会改动记录。若已有 ID 或 token 对应另一台机器，整批导入回滚。核对原映射后再试。仅在导入成功后切换控制端。新版服务只查库，移除旧环境变量不会撤销已导入的凭据。

升级时保留原 ID、token 和目录。先升级控制端，再启动同版本的 worker，用 `agentflow workers` 核实原 ID 上线。新版 worker 需要握手响应头 `X-FlowTool-Worker-ID`，不能先连旧控制端。保留原工作区、任务绑定和 SQLite，不要为现有根目录重新签发 token。新安装直接[签发新身份](../deployment/README.md)。

## 协议与数据库版本

当前 serve 与 worker 使用[协议 v78](../../app/contracts/protocol/common.py)。旧版部署按上文步骤升级，确认服务账号有 DDL 权限。

早期有损 fork 预览版也曾使用 v54，但消息格式不同。使用过预览版的部署请先让已受理的 fork 完成，再同时替换两端。

[有损 fork](../feature-walkthroughs/conversation.md#四从已有会话创建独立-flow) 沿用源分支。Worker 通过 `WorkspaceInitResult.base_sha` 报告实际检出的提交，仅在已校验的回执含有 SHA 时固定新 Flow 的起点。命令成功时仍返回 `flow_id`，仅在 fork 匹配多条消息时返回 `candidates`。摘要通过独立 Ask 保存结果。

从 v52 升级时请留意 v53 的变化。每轮 agent 操作统一为编码 Job，会话归档 Job 通过 `worker.flow_archived` 接收执行回执。升级前先结清旧回执并归档所有 Flow，再一起升级控制端与 worker。控制端启动时为 Attempt 添加等待输入标志、更新控制台视图，并把待发归档通知迁入 `session_archive` Job，保留目标 worker 和会话 ID。[统一编码轮次](../plan/unify-coding-turns.md)

worker 首次打开旧 SQLite 库时，在同一事务内把已确认的 v42 coding 和 revision 回执移到本地历史字段，保留原始回执、摘要和派发标识供核验。
首次部署选择新数据库/schema 与新 worker root，serve/worker 固定到同一 commit/镜像 digest；
空 schema 初始化为 v3；已有 v3 库启动时校验结构、应用[声明的增量](../../app/persistence/schema.py)，并在更新控制台视图时刷新旧的 `unknown` 操作投影，不补写历史账本。应用账号需具备相应 DDL 权限。未标记旧库须离线迁移；不要手工补版本标记。前置的[多工作区并发版本](../plan/worker-workspace-concurrency.md)仍须独立核验 workers 结构及物理位置迁移。

升级文件存储版前，停止 worker，备份原根目录，再用离线迁移脚本将原目录中的文件导入 `worker.sqlite3`。后续 ACK、执行证据、库存和文件映射只写入新库，回退前须核对升级后的外部操作。[本地存储迁移](../architecture/worker-storage.md)

## 将旧 Flow 保留为只读历史（数据库 schema v3）

**只迁移全部 Flow 均已归档的旧库。** 预检和 `--apply` 都检查这个条件。发现未归档记录时报告 Flow ID 和状态并停止，不跳过记录，也不替用户归档。迁移保留原链接、归档结论和任务正文，释放 Issue 所有权。旧详情只供查阅；切换后创建的 Flow 可正常运行，归档后仍可重新开工。

只支持从已有六态账本、合表和多工作区的未标记轮号库迁移。空库直接初始化为 v3。旧库不能通过启动服务来升级；未知或混合结构需人工核对。先在旧版本核对账本、按[冷备与恢复](backup-restore.md)恢复独立 PostgreSQL 副本。以下从**新版本源码根目录**运行，service 名指向副本，不要让副本连接生产 Worker 或 GitHub：

```sh
uv run python -m scripts.migrate_flow_attempts --database-url 'service=restored_copy' > preflight.json
uv run python -m scripts.migrate_flow_attempts --database-url 'service=restored_copy' --apply > applied.json
uv run python -m scripts.migrate_flow_attempts --database-url 'service=restored_copy' --apply
```

第一条只读。检查 `status`（待迁移库应为 `legacy`）和全部 `conflicts`。预检拒绝未完成的 Job（含独立推理）、未应用的收件、未释放的绑定/Worker 占位、未确认停止、未结清的工具调用或副作用、未处理 webhook、未定的 Projects 远端新增、仍在处理的评审批次。不要删队列、伪造停止回执或覆写结果让检查通过。回到旧版本按报出的身份结清；无法证明真实进程已退出或远端写入已对账时，停止升级。

`--apply` 在独占锁内重做检查，同一事务内完成身份回填、历史标记、队列退役和版本提交。按同一 Flow 内的旧轮号关联已有 Attempt，保留其 ID、时间戳和会话。归档卡片、作业或活动引用的轮号缺少 Attempt 时，只用 Flow 创建时间（首轮）或唯一的重开记录补建；归属冲突或缺少所需时间则停止。迁移不重放旧状态机。历史收件、计划和 effects 原样保留，不再派发或重试。

在恢复入口前，二次执行应返回 `status=current, applied=false`。对比备份：Flow ID、选择的 Attempt、归档结论、活动版本/key/父引用/元数据、作业收件和 digest 应对应；无归属的共享活动仍无归属。核实 `SELECT count(*) FROM flows WHERE NOT history_only OR is_issue_owner` 为零，旧 Console 同步不再 pending、无 claim，旧 Projects/对账不再排队，来源限制、覆盖缺口和已采集正文仍可查看。**不要用重新采集旧内容验证切换**。在隔离副本上打开原链接，确认归档记录可读且不可重新开工。

正式切换需另行授权。停止**全部**入口、控制端、Worker、定时写入方；记录/排空在途任务、外部操作和未确认停止，保存并验证数据库及原 Worker root/HOME 备份可恢复，再在停写库执行上述核对。API、Console、CLI、Worker 同步发布。恢复写入前若失败，事务会回滚；若已提交可恢复停写备份并运行旧版本。恢复写入后**不可**直接降级或覆盖库：先停写、保存增量与外部事实，再前向修复或对账恢复。

## 升级前核对数据库与工作区

- 仍有 `issue_flow_owners`、`flow_deliveries` 或 `webhook_inbox` 的六态库须先停写、备份并按[合表记录](../plan/flow-event-table-merge.md)手工迁移，再启动新控制端。直接输入的任务没有 Issue；首次写入后，即使任务已归档，也不能直接降级到只支持 Issue 的版本。
- 更早的四态库须在[固定旧版本](https://github.com/b1indsight/agentflow/tree/6600d34dbf14e22f76d835405dd8742ac3f902f5)单独检出 `scripts/migrate_flow_states.py`。先预检，核实未知执行与归属冲突；应用时须提供 `--apply --expect-report <预检指纹>`。数据、schema 或迁移规则变化后重做预检。仅校验通过且已应用的 v13 非推理结果可列入 `inbox_conversions`，备份原行并转换到 v14；不转换在线协议或 Worker journal。
- 四态迁移不会迁移旧的单行 Worker 主键。须分别核对实际 Worker 身份、root 与 workspace，再迁移到 `(worker_id, workspace)`。保留原 ID、root、HOME 和逐 Flow journal；不要靠复制目录或替换 ID 接管未结执行。更新方式见 [Worker 安装与更新](../deployment/worker-update.md)。

## 合并归档与资源回收分离

v53 移除了 `worker.execute` 的工作区清理命令和结果，以及注册消息里的 `archive_resume`。旧版 Worker 即使只恢复编码也会发送该字段。请同时更新两端。此变更无需迁移数据库，已完成的[历史清理回执](../../tests/test_receipts.py#L47-L58)仍按原摘要核验。

对可运行的 Flow，Control 核验 PR 合并后先提交业务归档，原 Worker 的停止、精确回执与 GitHub 通知独立收尾。新合并不再派发 Worker ARCHIVE；当前 Control 合并通知写 inbox v3，Worker 执行写 v1。只读历史不参加这套恢复流程。

在维护窗口暂停入口和新分配，备份数据库及原 worker root/HOME，盘点冻结任务、dispatch authorization、终态回执、effect ledger、停止请求和各位置 generation。当前环境已由用户确认不存在遗留 Worker ARCHIVE 任务，本次不新增该类任务的恢复或交接逻辑；既有历史格式读取、原回执与 digest 保持不变。若盘点发现不符合此前提的任务，停止升级并单独核验。

新版本的有界积压扫描会归档当前轮次已有完整合并时间/SHA 的记录，包括原绑定缺失或已释放的记录；不补造合并证据、不复活绑定、不改变仍 open 的执行失败。启动该恢复属于生产状态写入，必须单独取得部署与生产恢复授权，计划或本地实现审批不包含该授权。

业务归档不证明目录清理完成。原 Worker 确认执行及其子进程已退出、远端结果与已发操作结清后，Control 原子释放绑定并推进 generation，立即允许位置复用，不等待固定宽限期或 journal ACK。下一 INITIAL 在获得独占后清理旧工作副本；stop 不做 Git 清理。库存只刷新目录身份与在线信息，不能清空 claim、释放绑定或推进 generation；原 root/journal 或 generation 证据丢失时继续拒绝不安全接单并人工核验。相邻工作区可独立运行，同一 Flow 的 resume 仍等待旧绑定释放。

通知权限失败只保留冻结的失败 effects，可通过 `flow retry` 补发；发送结果不确定时先查询原 marker，不重发，也不恢复编码。轮次已 resume 或 Issue 已换 owner 时不让旧通知覆盖新的标签。

**写入 inbox v2 后不能直接换回旧二进制。** 旧 reader 不认识 Control 通知，旧业务规则也不能安全解释“已归档但仍持有资源”。先核对并收敛 v2 通知、未决 effects 和真实工作区，另行制定回退方案；不得删除收件、清空 journal、伪造 ACK，或仅凭备份覆盖升级后的外部事实。本次没有执行部署、生产积压修复或生产目录清理。

## v17 → v18 协调升级

v18 增加通用 `worker.infer` 和注册中的必填可空推理能力，网络不兼容 v17；持久格式不变。
在受控维护窗口暂停新入口与分配，等待编码执行及已派发 effects 收敛，再协调更新 serve/worker。
推理无 journal，连接关闭会取消本连接的推理；未保存决定的 READY 批次可在后续扫描重新计算。
升级或分区可能重复计算和计费，不能假定旧原生进程已经退出。保留并核查 worker root/HOME。

首次启动前核对 controller 的 bub model/key/base：三项均空会启用 worker 路由，半配不会转派。
worker root 须在 Git 仓库/worktree 外，原生登录态和隔离要求见[部署说明](../deployment/README.md)。
回退 v17 同样需要两端协调；先核验当前业务状态并准备本地 bub 配置，旧版没有此 worker 推理路由。
不清空 journal/inbox，不伪造确认；持久格式相同不代表可以无损滚动回退。

## 历史：v16 → v17 协调升级

v17 引入仅含固定 code/message 的 `tool_result.error` 验证错误，持久格式与 v16 相同。
网络只接受 v17，不兼容 v16 或更早版本，也不自动降级。安排受控维护窗口，停止新分配，等待活跃执行结束与
已派发外部 effects 收敛；drain 仍允许已有 Flow 收尾，不能将 drain 本身当作全部执行已停止。
普通执行 Task 不能靠 started journal 跨进程恢复。升级前备份并只读盘点实际格式；未知记录
先保留并制定处理方案，不能清空 journal/inbox 或伪造确认。

serve 与 worker 协调升级并考虑现有 recovery grace。回退 v16 也须双端协调并另行核验运行中
业务状态，不能只换一端；持久格式相同不代表可以无损滚动回退。本次不提供自动回滚或部署。

## v15 及更早版本的持久格式边界

SQLite 离线导入接受按 Flow 分文件保存的 journal v5。更早的 worker 执行证据需要单独处理。控制端继续校验其支持的历史 inbox 记录。[导入范围](../architecture/worker-storage.md#迁移与验证)

**不能直接降级到旧持久格式：** 写入 v5/v1 后，早于 v16 的二进制与旧来源 SQL 不理解新格式。默认向前修复；
反向转换和 effects 对账需要单独设计。不能用旧备份覆盖升级后的外部事实，也不能删除
journal 或伪造 ACK 来恢复运行。不承诺无损滚动升级或一键回退。

## 同版本重启

同版本重启保留现有恢复契约：

1. 暂停入口并 drain worker，记录未完成任务与无法收敛的原因。
2. 按[冷备](backup-restore.md)保存数据库、worker root/HOME 及身份映射。
3. 停止所有写入进程；使用相同版本初始化 schema，初始化可重复执行。
4. 按原身份启动 serve/worker，检查 readiness、journal、inbox 和结果恢复状态。
5. 验证后恢复入口并 undrain。Docker/K8s 两种角色使用同一版本镜像。

受限 decoder 之外的旧版数据需独立保留，应用不自动删除或批量迁移。备份恢复使用生成备份的
同一应用版本；不能仅修改 journal/manifest 的版本号来加载不同契约的数据。部署仍需单独授权。
