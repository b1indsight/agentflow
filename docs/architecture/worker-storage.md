# Worker 需要持久化哪些数据？SQLite 适合存什么？

每个 worker 在自己的根目录使用一份私有数据库 `worker.sqlite3`。数据库版本 13 包含以下表。

| 表 | 保存内容 | 读写单位 |
|---|---|---|
| `kv` | worker ID、Attempt 与本地会话的绑定、工作区库存、技能版本和安装记录 | 仓库槽位、各仓库的技能版本和每个已安装技能分别有自己的键。 |
| `executions` | 各 Flow 最近一次分配的执行证据 | 以 `flow_id` 为主键。Job ID、状态、ACK、摘要等各占一列，终态、停止回执、Agent 调用列表和工作区绑定等复合值各自存为 JSON。 |
| `file_links` | 文件句柄、注册后端和来源身份 | 以句柄为主键，按来源索引查重。旧链接继续使用原句柄。新交付使用 `shared` 快照和 `received` 副本，保存绑定、Attempt、绝对路径、设备和 inode。读取旧记录时忽略 `size_bytes`，接收响应仍返回实际大小。旧 `workspace` 后端保持原绑定约束。`history` 保存工作区绑定、文件类别、相对路径、设备和 inode。控制台链接不能复用此句柄。跨仓授权只保存在 Controller，Worker 不缓存收件权限。 |
| `history_items` | 脱敏、替换链接后的标准条目 | 主键为 `(flow_id, attempt_id, seq)`，每个 Attempt 独立去重，`seq` 从零开始，记录该行在 JSONL 导出中的起始字节偏移。 |
| `history_attachments` | 展示名、媒体类型、句柄和条目内的本地链接 | 按条目主键和正文中的引用顺序关联。 |

数据库的事务范围是单次本地状态更新，进程锁仍覆盖整个 worker root。接单和更新执行证据时，Worker 在 SQLite 写锁内核对当前行。若同一同步事件已解码该行，只有持久化各列仍与快照一致时才复用它。快照过期时拒绝写入，保留当前分配。[数据库实现](../../app/worker/state/database.py)

Controller 在 [Worker 注册](../../app/controler/workers/registration.py)清单收齐后一次登记整个快照，先核对已有目录再接纳新增目录。重连后缺报的目录保留历史代次，有未释放绑定、执行占用或未确认停止时仍计入仓库配额。登记事务只锁当前 Worker。在线增量上报只更新提交的目录。Controller 分别保存分配代次和 Worker 实报的 `reported_generation`，初始化允许升级代次，续办要求两者一致。这里判断的是清单身份，磁盘路径缺失但 Worker 仍上报该身份时，原有目录校验依然生效。

协议 v66 在 Worker 主行记录跨仓库执行上限，旧库补列默认 10。控制端统计同一 Worker 所有仓库目录行非空的 `current_job_id`，包含已领取待准备、清单缺失但尚未安全释放的分配。默认推理目录和仅保留绑定的工作区不占名额。结果应用和停止回执沿用[原分配身份校验](../../app/persistence/stops.py)，无需维护额外计数器。

## 控制端怎样记录工作区容量任务？

[ProvisionStore](../../app/persistence/provisioning.py) 将 `worker_provision` 写入控制端 PostgreSQL 的 `jobs`。同一 `target_worker_id` 和 `payload.repository` 只能有一条 queued 或 running 记录。`target_count` 是仓库配额扣除缺报但仍受保护的目录后的绝对目标。任务没有 Flow、Attempt 或执行槽。排队中的 initial 可以在收到库存后立即领取，无需等容量回执。

[WorkerJobStore](../../app/persistence/worker_jobs.py) 与 Attempt 归档共用分配及结算逻辑。领取时核对 Worker 当前连接和库存代次，写入 RPC 消息 ID 作为 `assignment_token`。结果必须匹配运行中的 Job、任务类型、Worker、令牌和当前连接代次。连接替换、断开或控制端启动时，[WorkerStore](../../app/persistence/workers.py) 清除运行中任务的分配并重新排队。

现有 v3 库在[控制端启动](../../app/persistence/database.py)时锁定 jobs 表，更新类型约束并创建部分唯一索引 `ux_jobs_active_provision`。升级前应为表锁和索引创建留出时间。原有内存请求由新连接按库存重新计算。容量请求沿用原有消息格式。技能同步回执需要[两端升级至 v76](../operations/upgrade.md#从-v75-迁移至-v76)，Worker SQLite 仍为 v13。

## 控制端怎样记录技能同步？

[WorkerSkillSync](../../app/controler/workers/skills.py) 在执行型 Worker 注册、配置变化或技能仓库默认分支推送时合并刷新请求。它在执行派发前通知来源，凭据只在派发时临时取得。[SkillSyncStore](../../app/persistence/skill_sync.py) 复用 WorkerJobStore 的领取和结算。每台 Worker 最多一条活跃的 `worker_sync_skills`，不占 Flow 或执行槽。载荷只有 `repository`，清空时为 null。首次无配置不创建任务，重连可继续未确认的清空。若新连接未收到来源，Worker 仅在收到新工作区分配时停用之前的来源，恢复旧执行不触发重置。

[Worker](../../app/worker/transport/workspace.py) 在后台发布快照或清空结束后回执。首次安装等待可用版本，后续安装可先用同仓库的最近快照，已固定版本不随同步变化。缺少凭据时仍告知仓库并回报失败。新推送可以取代同仓库未完成的任务，只有当前克隆能更新[版本指针](../../app/worker/workspace/skill.py)。

同步超时沿用 Worker 心跳超时时长。过期回执和重复回执不能改写终态。超时不取消本机后台操作，失败后等待下一次刷新或重连，不在每次轮询时重试。断线或控制端重启后，重新核对配置，同一来源沿用原 Job 并换发令牌和只读凭据。

## 执行上下文的保存范围

从[协议 v75](../operations/upgrade.md#从-v74-迁移至-v75) 起，执行消息支持逐项传播追踪上下文。即使关闭遥测，两端也要使用相同版本。v74 已用于 Flow 级稳定标识 `trace_id`，不支持逐项传播。[执行协议](../../app/contracts/protocol/execution.py)在 `ExecuteRequest`、`ExecuteResult`、`AcceptResultRequest` 每个载荷项上分别携带可选的 W3C `traceparent`。执行日志与 Span 共用 `trace_id`。跨进程只接续同一 Trace 的父 Span，每个操作的 `span_id` 由本地 SDK 生成。缺失或无效的 `traceparent` 不影响分配凭据、调用编号和摘要校验。没有消息级上下文，也不接受 baggage。见[混合消息和终态身份测试](../../tests/test_protocol.py)。

[ExecutionContext](../../app/worker/execution/executor.py) 只在内存保留本次分配的 OTel 上下文。换连接时可继续用原执行 Span 关联回传，换作业时重置。`traceparent` 不进入 SQLite 执行记录、终态摘要或回执编号，v75 无需为它迁移数据。进程重启后从日志补传时缺少原父级，按[恢复流程](../feature-walkthroughs/recovery.md#如何区分重试和补传)核对原 Job。

## 会话读取

[绑定表项](../../app/worker/state/sessions.py)使用 `kv` 的 `attempt/{attempt_id}/session` 键。首次写入后，同一 Attempt 只能重复登记相同的原生 ID。续聊、修订、历史查询和归档都从本机取回该值。已有 Codex 记录可直接按 Attempt 查询。备份时保留完整 Worker 根目录。

Runtime 提供查询截止时间、执行中的凭据集合和文件操作。共享入口按会话 ID 选择 [Amp](../../app/worker/agents/amp/history.py)（`T-`）、[Agy](../../app/worker/agents/agy/history.py)（`agy-`）或 [Codex](../../app/worker/agents/codex/history.py)（无前缀）。只有 Codex 在读取期间设置推送凭据脱敏上下文。Amp 的实时捕获与 `_RepairBuilder` 导出修复共用 `_project_block` 块投影与 `_append_record` 落盘逻辑，读取检查点与记录文件统一经 `open_history_file`（`O_NOFOLLOW` + `S_ISREG`）。Agy 从本机 transcript 分页并统一经 `parse_agy_session_id` 校验 UUID。两者的普通查询在返回前登记文件，所有只读查询均跳过登记和发布。

[历史链接处理](../../app/worker/agents/history_links.py)在普通历史页返回前将用户和助手正文中的 HTTP(S) 网址转成 Markdown，沿用原页游标与字节上限。外部网址不触发文件读取。显式链接保留标签和标题，自动登记的文件用最终展示名作标签。代码、工具输出和只读查询不新增文件登记。

Codex 只在录制或从原始会话恢复时按工作区绑定登记文件。读取旧记录时可转换网址，但只发布已有附件，不在当前目录查找旧路径。Agy 在返回页副本上登记，自动识别的绝对路径也必须由原会话主目录校验。Amp 无法核验原工作区，保留普通路径文字，私有附件仍走专用登记入口。已发布的离线快照不批量改写。[会话示例](../feature-walkthroughs/conversation.md#并排查看代码截图和流程图)

Amp 历史实例、Agy 原生历史和各 Codex rollout 读取器分别有两个并发名额。受限读取在同步线程退出时归还名额，第三次并发读取立即报 `query_busy`。Codex 的 SQLite 分页不占 rollout 名额。

## Codex 的标准历史

执行期间，[Codex 适配器](../../app/worker/agents/codex/__init__.py) 用 `store.recording(binding, attempt_id)` 打开写入器。`_Turn.event()` 将完成通知交给转换器，等待 `writer.append(items)` 提交后继续读 stdout。实时和恢复共用转换器、`_link_batch` 和 `link_record`（无外链与内联媒体的纯文本条目在 `_prepare` 后直接短路返回，仍保留字节上限校验与 `FILE_URL` 掩码）。转换器在构造消息前清理正文和元数据，内部将实时与回放路径拆离并共用无分支投影辅助。实时录制和恢复共用 `HistoryStore._insert()`，写锁收尾与取消中止统一经 `async_utils.shield_join` 实现。写入器、Codex 读时再脱敏和旧库迁移共用 [共享历史脱敏](../../app/worker/history_redaction.py)（`redact_history_item` / `tool_summary`）与 [SQLite 历史格式](../../app/worker/state/history.py)，校验最终正文，只关联正文中保留的附件。[附件登记](../../app/worker/agents/history_links.py)用最终本地链接和编码后的文件名计算 UTF-8 增量，放不下时保留普通路径，含凭据的路径在登记失败或空间不足时也会遮蔽。本地登记使用真实路径。解码后的文件名若命中本轮或环境凭据，写入前按 URL 编码后的字节数用下划线等长遮蔽，仅保留未命中凭据的常规扩展名。链接和附件表共用遮蔽后的展示名。写入器在开启历史写事务前完成脱敏、匿名调用 ID 生成和 UTF-8 序列化。读取时，`HistoryStore` 把匿名 ID 放入 `HistoryItem` 的私有属性，由 `CodexAgent` 将 `read_items()` 惰性行生成器传入 [`codex/history.py:page_codex_history`](../../app/worker/agents/codex/history.py) 统一完成游标校验、分页、脱敏与只读视图大小核算（`codex/history.py` 不反向依赖 `history_store.py`）。[共享历史入口](../../app/worker/agents/history_links.py)对所有后端统一执行只读过滤，复用 `HistoryItem.anonymous_id` 保留的配对键，`HistoryPage` 的公开响应不包含该私有属性。无法编码为 UTF-8 的孤立代理码位会在计算长度前替换成 `[masked]`，保留可读文字和后续记录。事务内从上一条记录末尾开始分配偏移，每行占用 JSON 原文的 UTF-8 字节数加一个 LF 字节，正文与附件关联一起提交。关闭录制时，写入器拒绝排队和新增的写入，等待已持有写锁的追加操作完成，再解除 Attempt 绑定并释放 Flow 锁。中断后已提交的批次保留。

[HistoryStore](../../app/worker/agents/history_store.py) 用 `export_jsonl(attempt_id)` 导出该轮快照，传入 `offset` 和 `limit` 可按记录分页。导出内容只保留本地引用。导出时用 `with_attachments=True` 可在每行 JSONL 之外取得对应的附件列表。调用 `await writer.register_files(path)` 可取得本地句柄，调用 `await worker.publish_files(handle)` 向控制端登记并取得链接。

控制台和只读请求都按 Attempt 调用 `HistoryStore.read_items()`，取得 `HistoryItem` 和是否还有下一条记录的标志。查询与导出共用同一条读取路径，在同一事务内统计和读取记录。只读查询不加载附件关联。普通查询通过 `publish_files()` 发布已登记的附件，只读查询跳过发布。缺失记录需要显式恢复。查询与导出的 `offset` 仍按条数计算，负值或超过记录总数时返回 `cursor_invalid`。版本 10 升级在同一事务内转换原有附件标记，按最终 JSONL 顺序重算正文和附件的 `seq`，保留去重键。版本 9 以已部署的 main 为准，Ask 回执已迁移，历史仍按行号排序。升级时暂存正文和附件两张表，每个 Attempt 的首行从字节 0 开始。

[HistoryRecovery.recover](../../app/worker/agents/history_store.py) 接收原生文件路径和一个 Attempt 的原始分配 `(binding, attempt_id)`。调用方确认该文件只属于这一轮。[Codex 读取器](../../app/worker/agents/codex/history.py)核对文件名，与模型设置、用量读取共用安全打开和会话元数据核验。转换器分别提取原生记录与实时事件的工具字段，共用脱敏和输出格式。完成附件处理后，在同一个 SQLite 事务中删除该轮旧数据并插入全部新记录。转换结果暂存在内存中。写入和恢复在同一 Flow 内互斥，提交失败保留旧数据。

普通附件直接引用工作区原件。原地修改后可下载最新内容，删除或文件身份变化后返回 404。内嵌图片、音频和生成图片在 `artifacts/<workspace>/<generation>/` 内按内容去重。文件服务从 Worker 根目录逐级打开目录，使用同一目录描述符写入临时文件、发布和验证内容。该目录禁止通过正文路径注册。登记与下载均在工作区锁内校验绑定。工作区重新分配后旧链接失效，换代初始化时清除上一代媒体，即使磁盘用量低于回收阈值也会清除。历史正文和附件关联继续保留。

## 文件留存和按需回收

SQLite 升级、离线导入与启动读取共用[工作区清单模型、键常量与索引校验](../../app/worker/state/inventory.py)（`POOL_ROOT`、`INFERENCE`、`SLOTS`、`validate_worker_id`、`read_inventory` 均归口于此，`state/database.py` 保留兼容重导出）。每个槽位的相对路径必须与仓库名和目录编号一致，释放回执的 Job ID 和分配令牌必须成对出现。准备中的槽位必须保留有效绑定，且不能携带释放回执。升级在提交前核对这些条件及跨槽位的唯一性，任一校验失败都会回滚。实时句柄、锁和目录描述符只在当前进程有效。清理 Skill 时，先删除匹配的链接和生成的忽略文件，再一起删除回执和快照固定记录。替换时先登记新项，保留旧回执直到磁盘更新完成。同名技能切换目标时，先按旧回执删链，再登记新目标并建链。

[工作区初始化](../../app/worker/workspace/workspaces.py)在槽位换代时记录 `previous_generation`，沿用原进程退出和分配校验；`provision()` 复用初始化清单并跳过已就绪未绑定槽位的空写事务，`prepare()` 仅在跨 `await` 后与每次 `WorkspaceCheckout` 访问时复核归属。技能回收 `SkillService._prune()` 在单次只读事务中汇总 `latest`、仓库版本与 `skill/pin/*`，`SkillLinks.entries()` 对损坏回执统一抛出 `VcsVerificationError`。仓库准备成功后，Worker 在当前仓库锁内按[产物规则](../../app/worker/workspace/artifacts.py)检查预算。各仓库的预算检查串行执行，其他槽位仅统计占用。每次删除前复核初始化授权和目录身份。准备中断后按旧代次的访问记录重新筛选，保存新基线时清除旧代次标记。同代续办、归档、重连和资源上报均不触发回收。缺失或异常槽位单独跳过并告警，其他槽位继续回收。Git 索引缺失或在查询期间发生变化时，保留对应产物。混合目录按单个文件路径复核。工作区内文件的最近使用时间取访问时间、修改时间和 Worker 登记读取时间的最大值。后者保存在 `kv` 的 `access/` 前缀下，按槽位、代次、设备、inode 和相对路径区分。

[文件服务](../../app/worker/transfer.py)在 Worker 根目录下的 `files/shared` 和 `files/received` 分别按 Flow 和 Attempt 隔离快照和副本。两者不计入工作区预算。文件接口用[路径规则](../../app/worker/permissions.py)和打开的目录描述符校验来源，不改变 Agent 进程的系统权限。

## 表结构和样本行

以下 DDL 取自 `worker.sqlite3` 的 `sqlite_schema`。样本来自测试分配，路径和设备身份使用示例值。

```sql
CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE executions (
    flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
    state TEXT NOT NULL, result_digest TEXT, terminal TEXT, acknowledged_terminal TEXT,
    invocations TEXT NOT NULL, archive_task TEXT,
    root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL,
    workspace TEXT, workspace_bound INTEGER NOT NULL DEFAULT 0,
    execution_nonce TEXT, stopped TEXT,
    version INTEGER NOT NULL, coding_agent TEXT, trace_id TEXT, attempt_id INTEGER
);

CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT NOT NULL, source TEXT NOT NULL);

CREATE INDEX file_links_source ON file_links(source);
```

### kv · 键名与更新范围

下表用 A 代表仓库槽位 ID，用 B 代表推理槽位 ID。实际键中的槽位 ID 是 32 位十六进制字符串。

| key 示例 | value 示例（TEXT） | 更新时机 |
|---|---|---|
| `worker/id` | `worker-1` | 首次启动由配置写入；之后从同一 root 读取，用于连接认证与注册 |
| `agent-process/<execution_nonce>` | Agent 的 PID、进程组 ID 和进程启动时间 | 同一次分配每次启动工作区 CLI 前将值清空，取得进程信息后写入。缺键或空值均不能证明旧进程已退出 |
| `workspace/root` | `["/srv/worker",1,100]` | 库存初始化时记录路径、设备号和 inode |
| `workspace/inference` | `{"workspace":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","directory_identity":[1,101]}` | 登记推理槽位和实际目录身份 |
| `workspace/slot/A` | 下方的槽位 JSON | 该槽位的分配代次、绑定或基线变化 |
| `skill/version/B/owner/skills` | `cccccccccccccccccccccccccccccccccccccccc` | 该技能仓库发布快照 |
| `skill/latest/B` | `cccccccccccccccccccccccccccccccccccccccc` | 与该仓库版本一起提交，供清理时保留最近发布的快照 |
| `skill/link/A/review` | `/srv/worker/inference/B/skill-repositories/<sha>/review` | 在槽位 A 安装或移除 review 技能 |

`workspace/slot/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` 的完整值如下。同一槽位的绑定和代次一起提交。旧版的 `release_job_id` 和 `release_assignment_token` 只保留到下一次代次变更。即使有 100 个槽位，更新其中一个的基线只写该槽位的一行；Flow 从一个槽位改绑到另一个时，同一事务更新这两个槽位。上报库存、核对目录和检查 Flow 唯一归属时仍会读取库存记录。

```json
{
  "workspace": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "repository": "owner/repo",
  "generation": 1,
  "flow_id": 3,
  "target_ref": "refs/remotes/origin/main",
  "baseline": null,
  "relative_path": "workspaces/owner/repo/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "kind": "copy",
  "directory_identity": [1, 102],
  "release_job_id": null,
  "release_assignment_token": null
}
```

### executions · 一个 Flow 的完整行

Flow 3 的 Job 5 已开始，结果尚未产生，ACK 标记为 0。下面按列名展示 SQLite 原始值。带引号的数组或对象是存入 TEXT 列的 JSON 字符串，裸 `null` 表示 SQL NULL。

```json
{
  "flow_id": 3,
  "job_id": 5,
  "trace_id": "3c9fda03ea8546f2b07f51a8be37d459",
  "attempt_id": 8,
  "assignment_token": "assignment-1",
  "state": "started",
  "result_digest": null,
  "terminal": null,
  "acknowledged_terminal": null,
  "invocations": "[]",
  "archive_task": null,
  "root_identity": "[\"/srv/worker\", 1, 100]",
  "acknowledged": 0,
  "workspace": "{\"repository\": \"owner/repo\", \"workspace\": \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\", \"flow_id\": 3, \"generation\": 1}",
  "workspace_bound": 1,
  "execution_nonce": "27679d5aa01d4a78b49943a51ed06ec0",
  "stopped": null,
  "version": 5,
  "coding_agent": null
}
```

### file_links · 一个已注册文件

同一来源再次注册可取回这个 handle。`source` 是 JSON 文本，记录文件路径、设备号和 inode。每个句柄都有登记的后端。

```json
{
  "handle": "678d61588f54435db906606052333364",
  "backend": "codex",
  "source": "{\"device\": 1, \"inode\": 103, \"path\": \"/srv/worker/workspaces/owner/repo/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/README.md\"}"
}
```

## 单个 worker 的持久化清单

| 数据及数量口径 | 当前载体 | 重启后谁还需要它 |
|---|---|---|
| 根目录归属，每个 worker root 一份 | `worker/id` | 启动时核对配置的 worker ID，防止另一个身份接管同一目录。旁边的 `.worker.lock` 用进程持有的文件锁互斥，文件存在本身不能证明 worker 在线。[根目录锁](../../app/worker/runtime.py) |
| 执行证据，每个保留的 Flow 一份当前记录 | `executions` 的一行 | 重连时按 Job ID、assignment token、状态、结果摘要和停止回执核对或重放。记录还保存执行 nonce、Agent 调用记录、目标槽位和代次、根目录身份。旧版归档字段仅用于读取历史记录，启动扫描跳过旧工作区归档任务。[记录模型](../../app/worker/state/record.py) · [恢复与回收](../../app/worker/state/execution.py) |
| 工作区库存，每个仓库槽位一条，另有一个可选推理槽位 | `workspace/slot/<id>`、`workspace/inference` | 复用时核对仓库、相对路径、槽位 ID、代次和 Flow 绑定。控制端确认原执行停止并释放绑定后，新分配使用更高代次。[槽位与复用逻辑](../../app/worker/workspace/workspaces.py) |
| 文件句柄，每个已注册的不同来源一个条目 | `file_links` 的一行 | 客户端用原句柄重新打开文件。worker 保存后端及其验证过的来源身份，跨 Job 保留，在原位置替换文件也不能让旧链接指向新文件。[注册与查询](../../app/worker/transfer.py) |
| 技能版本和安装记录，每个推理槽位按仓库记录版本，每个仓库槽位按技能记录链接 | `kv` 中的版本和链接记录，磁盘上的技能快照和实际链接 | 复用固定版本、识别 worker 安装的链接、回收已无引用的快照。恢复时需要核对真实链接目标。[技能安装与回收](../../app/worker/workspace/skill.py) |
| 会话历史，按后端和会话增长 | Amp 在 `amp-history/` 按会话保存 JSONL 和检查点；Codex 按 Attempt 读取 SQLite，agy 读取原生会话文件 | 用于续读对话、分页和识别记录缺口。Amp 的检查点含大小、代次和完整性。agy 还只读其 CLI 的 SQLite 库定位工作目录，该库由 CLI 管理。Bub 当前不支持历史查询。[Amp](../../app/worker/agents/amp/history.py) · [Codex](../../app/worker/agents/codex/history.py) · [agy](../../app/worker/agents/agy/history.py) · [Bub](../../app/worker/agents/bub/__init__.py) |
| 仓库和执行现场，按仓库和槽位占用磁盘 | `repos/` 种子仓库、`workspaces/` 检出目录、`inference/` 推理目录 | 种子可从远端重新取得；活动工作区可能含未提交修改和本地 VCS 状态。继续修订依赖原目录及其身份，单独恢复库存记录无法恢复这些内容。[目录管理](../../app/worker/workspace/workspaces.py) |

控制端 PostgreSQL 持有 Flow、分配和交付的业务事实。worker 本地只保存执行和恢复所需的证据。连接上的消息身份、活跃进程、短期推送凭据以及健康探针的 PID 和时间戳都无需导入恢复库；其中 assignment token 用于匹配分配，需要随执行记录持久化。[控制端与工作端分工](overview.md) · [执行状态](../../app/worker/state/execution.py) · [健康探针](../../app/worker/health.py)

## SQLite 带来的变化

文件句柄查询只读一个条目。注册时在写事务内按来源查询，有匹配就返回原句柄，有新来源才插入行。并发注册沿用同一套去重规则，也保留了旧数据中指向相同来源的多个有效句柄。[读写实现](../../app/worker/transfer.py)

**重启后的停止请求。** [执行器](../../app/worker/execution/lifecycle.py)把本次分配的记录键传给任务，[CLI 启动器](../../app/worker/agents/cli_process.py)保存进程信息。[退出检查](../../app/worker/agents/process_identity.py)只在收到匹配的停止请求且执行器已丢失时使用这些信息。Worker 查询本地进程组，用进程启动时间区分复用的 PID。读取旧记录时忽略 `scope`，新记录不再写入该字段。换卷、注册和读取其他执行记录不依赖这些值。记录留在本机 SQLite，无需升级表结构。

**同一身份可以换卷。** `workspace/root` 和执行记录的 `root_identity` 保存写入时的路径、设备号和 inode。新进程按 `worker/id` 打开整份数据，不要求当前挂载与历史值相同。推理目录和仓库槽位的 `directory_identity` 仍区分已创建与未创建或已移除的目录。Worker 首次访问已登记的目录时在内存中记录当前设备号和 inode，随后拒绝在本次运行期间被替换的目录。旧版 JSON 导入仍需在原根目录执行。见[迁移示例](../feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)。

每个 Flow 可以独立读写和查询执行记录。[启动扫描](../../app/worker/state/execution.py)只加载 `archive_task IS NULL` 的记录；运行期按 Job 定位优先命中内存分配，重启恢复先核验已固定的根目录身份再回退为单条标量 SQL `flow_for_job`，接单槽位占用检查仅核对内存中含活跃任务的执行并通过 `has_unsettled_workspace` 先用标量条件排除终态行、再对极少数非终态候选行调用规范解码 `read_execution` 校验 `workspace` 与 `stopped` 证据，在不跨 `await` 缓存 `ExecutionRecord` 的前提下避免对已结算历史 Flow 做线性全量解码。收到停止确认后，Worker 保留工作区内容和本地证据。下一次初始化会核对代次并准备目录。SQLite 的单写者限制要求事务保持简短。[恢复](../../app/worker/state/execution.py) · [工作区复用](../../app/worker/workspace/workspaces.py) · [SQLite 事务](https://www.sqlite.org/transactional.html)

## JSON 与 SQLite 初版的本地实测

以下库存数据测于 SQLite 格式 v1，当时整份库存保存在一个键中。格式 v2 按槽位写入，表中库存延迟仅作为历史对照。

一万条文件映射时，按句柄查询的 P95 从 4.895 毫秒降到 0.148 毫秒，新增从 8.463 毫秒降到 0.503 毫秒。100 条映射时 JSON 更快。单个 Flow 的读写和小库存操作也略慢，SQLite 版本每次操作都要打开连接。一次扫描 100 个 Flow 时，SQLite 能用一条查询取出所有记录，校验耗时也计入下表。[连接和事务](../../app/worker/state/database.py) · [Flow 扫描](../../app/worker/state/execution.py)

| 操作（映射数为初始值） | JSON P95（毫秒） | SQLite P95（毫秒） |
|---|---:|---:|
| 100 条映射，按句柄查询 | 0.084 | 0.111 |
| 100 条映射，重复注册 | 0.088 | 0.114 |
| 100 条映射，新增 | 0.416 | 0.532 |
| 10,000 条映射，按句柄查询 | 4.895 | 0.148 |
| 10,000 条映射，重复注册 | 5.098 | 0.134 |
| 10,000 条映射，新增 | 8.463 | 0.503 |
| 按 ID 读取一个 Flow | 0.089 | 0.124 |
| 将一个 Flow 从 received 更新为 started | 0.381 | 0.462 |
| 扫描并校验全部 100 个 Flow | 7.223 | 2.853 |
| 读取库存并生成上报结果（3 个槽位） | 0.115 | 0.164 |
| 保存同一份库存清单（3 个槽位） | 0.182 | 0.252 |

**首次导入另计。** 对只有一万条旧映射的新测试目录，当时的 SQLite 原型首次查询含建表、校验并导入，在三轮中的中位数为 28.8 毫秒；JSON 首次查询为 5.8 毫秒。表中查询和注册从第二次访问开始计时。

**测量条件。** 在同一台 Apple M5 的本地磁盘上，用 Python 3.12.13、SQLite 3.50.4 对比 JSON 版 `13c3829` 和 SQLite 版 `543534c`。两版运行同一组串行调用，三轮各用新目录，轮换版本运行顺序。每轮查询已有句柄、重复注册同一来源，再新增一个来源，共 100 次循环；合成来源包含路径、设备号和 inode。Flow 测试通过执行状态接口创建 100 个不同的 Flow，每个启动、读取各一次，再扫描全表 30 次。库存包含一个推理槽位和两个仓库槽位。P95 取三轮合并样本的第 95 百分位，包含正常的连接、序列化及提交开销。结果反映本机热缓存下的存储延迟；生产磁盘、并发写入和整项任务耗时需要分别测量。

## 迁移与验证

新库直接建 v13。升级 v12 时，在 `executions` 增加可空的 `trace_id` 和 `attempt_id`。新分配保存控制端提供的 Flow 追踪 ID 和原轮次，恢复日志从本地记录取值。旧记录留空，补传时由控制端查询 Job，终态和摘要不变。

升级 v11 时，已确认的旧版终态转入 `acknowledged_terminal`，保留原始摘要。升级前须结清回执。各 Worker 首次打开数据库时在本机自动升级，旧 Attempt 的续聊绑定不会重建。见[升级步骤](../operations/upgrade.md#从-v72-迁移至-v73)。v3–v10 库首次打开时，在同一写事务内按原版本升级，最后更新 `user_version`。v10 已按字节索引历史，升级时不改历史和附件。迁移先检查旧归档退休标记，再清除墓碑和部分索引，重建执行表。保留 `archive_task` 和 `acknowledged_terminal`，归档行仍可按 Flow 读取，启动扫描跳过归档任务。

[旧格式转换](../../app/worker/state/legacy.py)由数据库升级和离线导入共用。旧槽位的 `slot_id` 改为 `workspace`，嵌套绑定与槽位的仓库、目录编号和代次一致时才提取 `flow_id`。代次兼容旧清单中的整数字符串。升级提交前按启动时的规则检查清单，包括 Worker 身份、根目录记录和槽位约束。缺失必需记录、格式损坏或绑定冲突都会回滚整次升级。旧调用的 `fallback` 归入 `start`，移除 `after_push_expiry`。后续只向 `executions.invocations` 追加明细，保留已有的 `job/<id>/invocation/<n>` 键。回退 v10 前需恢复升级前的备份。

[SQLite 升级到版本 9](../../app/worker/state/database.py)时，Worker 在启动扫描前将已确认的旧版 Ask 成功回执从 `terminal` 移至 `acknowledged_terminal`。原始内容、任务身份和摘要保持不变。启动时仍校验这些记录，但不会重放它们。未确认的旧版回执仍会阻止启动，升级协议 v70 前需结清旧 Ask。见[启动回归测试](../../tests/test_worker_sqlite.py)。

脚本接受文件存储版写出的 `journals/flow-<id>.json`（v5）以及带有 `backend` 和 `source` 的文件映射。更早的单文件 journal、v4 记录或缺少后端的映射会使导入失败，原文件保留。

使用旧文件的 worker 升级前，先停止该实例，备份原根目录，在本仓库运行以下命令，然后用同一根目录启动新版 worker。

```sh
uv run python -m scripts.migrate_worker_storage /path/to/worker-root
```

脚本持有 worker 根目录锁，在临时库中导入身份、库存、技能记录、Flow 执行证据和文件映射。校验和提交成功后发布权限为 0600 的 `worker.sqlite3`。旧文件保留，失败后可以修正输入再运行。已有数据库时脚本会退出，避免覆盖执行证据。新 worker 首次使用空目录时会直接创建当前结构。[迁移脚本](../../scripts/migrate_worker_storage.py)

备份时可停 worker 后保存整个根目录，包含数据库、仓库和实际工作区。降级到只懂 JSON 的版本前需要恢复配套的升级前备份；升级后收到的执行和确认只存在于新库。[恢复与回收](../../app/worker/state/execution.py)
