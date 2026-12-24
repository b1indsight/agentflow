# Worker 需要持久化哪些数据？SQLite 适合存什么？

每个 worker 在自己的根目录使用一份私有数据库 `worker.sqlite3`。数据库版本 7 包含以下表。

| 表 | 保存内容 | 读写单位 |
|---|---|---|
| `kv` | worker ID、工作区库存、技能版本和安装记录 | 仓库槽位、各仓库的技能版本和每个已安装技能分别有自己的键。 |
| `executions` | 原 Flow journal 的全部字段 | 以 `flow_id` 为主键。Job ID、状态、ACK、摘要、代次等各占一列，终态、停止回执、修订调用列表和工作区绑定等复合值各自存为 JSON。 |
| `file_links` | 文件句柄、注册后端和来源身份 | 以句柄为主键，按来源索引查重。旧链接继续使用原句柄。新交付使用 `shared` 快照和 `received` 副本，保存绑定、Attempt、绝对路径、大小、设备和 inode。旧 `workspace` 后端保持原绑定约束。`history` 保存工作区绑定、文件类别、相对路径、设备和 inode。控制台链接不能复用此句柄。跨仓授权只保存在 Controller，Worker 不缓存收件权限。 |
| `history_items` | 脱敏、替换链接后的标准条目 | 主键为 `(flow_id, attempt_id, seq)`，序号在会话内连续。跨轮重放保留首次归属。 |
| `history_attachments` | 展示名、媒体类型、句柄和条目内引用（旧记录保留控制端链接） | 按条目主键和正文中的引用顺序关联。 |

数据库的事务范围是单次本地状态更新，进程锁仍覆盖整个 worker root。[数据库实现](../../app/worker/state/database.py)

Controller 在 [Worker 注册](../../app/controler/workers/registration.py)清单收齐后一次登记整个快照，先核对已有目录再接纳新增目录。重连后缺报的目录保留历史代次，有未释放绑定、执行占用或未确认停止时仍计入仓库配额。登记事务只锁当前 Worker。在线增量上报只更新提交的目录。Controller 分别保存分配代次和 Worker 实报的 `reported_generation`，初始化允许升级代次，续办要求两者一致。这里判断的是清单身份，磁盘路径缺失但 Worker 仍上报该身份时，原有目录校验依然生效。

协议 v66 在 Worker 主行记录跨仓库执行上限，旧库补列默认 10。控制端统计同一 Worker 所有仓库目录行非空的 `current_job_id`，包含已领取待准备、清单缺失但尚未安全释放的分配。默认推理目录和仅保留绑定的工作区不占名额。结果应用和停止回执沿用[原分配身份校验](../../app/persistence/stops.py)，无需维护额外计数器。

## Codex 的标准历史

执行时，[Codex 适配器](../../app/worker/agents/codex/__init__.py)按当前分配固定 Flow 和 Attempt，在启动进程前打开写入器。`_Turn.event()` 将当前完成通知交给转换器，等待 HistoryStore 追加后再读下一条。[转换器](../../app/worker/agents/codex/converter.py)只接收从 stdout 解码的完成通知。文件输入只用于历史损坏后的恢复，由调用方一次提供各轮的原始 WorkspaceBinding 和 Attempt ID。执行、重连和控制台查询均不会自动导入。`CodexHistoryConverter.convert()` 直接从 App Server 通知生成 `HistoryItem`，一个已完成的工具同时生成调用和结果。`HistoryRecovery.recover()` 直接调用 [CodexHistory.from_file()](../../app/worker/agents/codex/history.py) 校验并读取原生文件。两条路径共用 `converter.py` 中的可见性检查、字段脱敏和媒体处理方法。实时事件与原生偏移使用不同的来源键。通过 `async with store.recording(binding, attempt_id) as writer` 固定本轮归属，调用 `await writer.append(items)` 追加实时事件。新会话收到 ID 后通过 `await writer.append((), session_id=sid)` 加锁并标记来源。续办直接向 `recording` 传入 `resume=sid` 预留会话锁。显式重建使用 `HistoryRecovery.recover`，成功后续办从新历史末尾追加。

`recording()` 返回独立的 [HistoryStore](../../app/worker/agents/history_store.py) 实例。共享实例和已退出录制的实例均拒绝 `append()`。录制期间，`await writer.register_files(path)` 通过[文件服务](../../app/worker/transfer.py)校验工作区归属和文件，返回本地句柄。在线读取时，`await worker.publish_files(handle)` 向控制端登记该句柄并返回公开链接。正文用 `attachment:0` 等条目内引用，避开原文已有的标记。同一条目中，句柄和展示名均相同的引用共用标记。指向同一文件的不同别名各自保留文件名和媒体类型。私有句柄保存在关联表中。`HistoryStore`在同一短事务内追加正文和附件关联。分配过期或本地校验失败时保留原文，写入失败则回滚该批并停止本次记录。写入、执行收尾、SQLite 分页和离线 JSONL 导出均无需控制端登记。

`HistoryStore` 在 `kv` 中保留 `history/recorded/<session_id>` 来源标记和 `attempt/[flow_id,attempt_id]` 到会话的映射。版本 6 升级时在同一事务迁移条目和附件，单轮对应多个会话时回滚。新建 Codex 会话时，驱动等待后台线程完成首次写入，再报告会话 ID 并提交执行。续办不写标记。已标记的会话始终读 SQLite，忽略旧的失败值和遗留的 `/active`。序号从已提交条目取得。写入中断后已提交部分仍然可读，未提交的尾部可能丢失。检测到提交记录之间缺行时报告 `history_unavailable`。旧会话即使有续办后缀，也继续读原生文件。

执行和显式恢复共用 Worker 根目录下的会话文件锁。写入器跨批次持锁，直到在途写入处理完毕。退出后写入器拒绝追加。SQLite 写事务只覆盖单批，其他会话可在批次间写入。会话锁随描述符关闭而释放，锁文件存在本身不表示正在执行。调用方必须确认原生文件完整可信并核实原始归属。恢复期间同一会话的续办在启动 App Server 前被拒绝。恢复只开放 `HistoryRecovery.recover`，调用方无法直接提交暂存批次。Worker 在私有 `files/` 目录下创建临时库，按顺序处理所有批次。读到原生文件末尾且会话、偏移顺序和每轮条目数量通过校验后，才允许替换。临时库必须覆盖目标会话所有已知的 Flow 和 Attempt 组合。在同一事务中替换该会话的条目、附件关联及来源标记，提交前复核文件身份和修改时间。失败保留旧历史，未关联媒体随工作区换代清理。重建会删除原生文件中没有的旧记录，控制端已归档的活动不会自动改写。`export_jsonl(attempt_id)` 只导出指定轮次。跨重建的 JSONL 导出若还需读取下一批，会报错，调用方应从头重试。

导入键采用 `file:<offset>`，会话 ID 通过轮次映射取得。旧的 `file:<digest>:<offset>` 继续可读，导出保留原键。原生游标仍校验文件身份。实时来源键仍用于事件重放去重。

[WorkerRuntime.read_history](../../app/worker/runtime.py) 统一处理控制台和只读查询，由配置的 CodexAgent 选择数据源。读取时按当前凭据重新脱敏正文和附件名。时间戳和工具名脱敏后超长时显示为 `[REDACTED]`。工具调用 ID 含敏感信息、已有脱敏占位符或长度超限时清空配对键，只保留 `tool_call` 或 `tool_result` 摘要，省略参数、结果及附件。返回前校验公开页的字段和字节预算，失败时报告 `history_unreadable`。新会话在同一 SQLite 快照中读取条目和附件，按最终展示 ID 控制页大小。关闭事务后，在线展示才按句柄去重登记。仅替换当前条目中有关联的标记，登记失败时下次读取重试。只读请求不登记附件，隐藏工具内容和文件链接。Amp、Agy 和协议 v68 保持原样。

普通附件直接引用工作区原件。原地修改后可下载最新内容，删除或文件身份变化后返回 404。内嵌图片、音频和生成图片在 `artifacts/<workspace>/<generation>/` 内按内容去重。文件服务从 Worker 根目录逐级打开目录，使用同一目录描述符写入临时文件、发布和验证内容。该目录禁止通过正文路径注册。登记与下载均在工作区锁内校验绑定。工作区重新分配后旧链接失效，换代初始化时清除上一代媒体，即使磁盘用量低于回收阈值也会清除。历史正文和附件关联继续保留。

## 文件留存和按需回收

[工作区初始化](../../app/worker/workspace/workspaces.py)在槽位换代时记录 `previous_generation`，沿用原进程退出和分配校验。仓库准备成功后，Worker 在当前仓库锁内按[产物规则](../../app/worker/workspace/artifacts.py)检查预算。各仓库的预算检查串行执行，其他槽位仅统计占用。每次删除前复核初始化授权和目录身份。准备中断后按旧代次的访问记录重新筛选，保存新基线时清除旧代次标记。同代续办、归档、重连和资源上报均不触发回收。缺失或异常槽位单独跳过并告警，其他槽位继续回收。Git 索引缺失或在查询期间发生变化时，保留对应产物。混合目录按单个文件路径复核。工作区内文件的最近使用时间取访问时间、修改时间和 Worker 登记读取时间的最大值。后者保存在 `kv` 的 `access/` 前缀下，按槽位、代次、设备、inode 和相对路径区分。

[文件服务](../../app/worker/transfer.py)在 Worker 根目录下的 `files/shared` 和 `files/received` 分别按 Flow 和 Attempt 隔离快照和副本。两者不计入工作区预算。文件接口用[路径规则](../../app/worker/permissions.py)和打开的目录描述符校验来源，不改变 Agent 进程的系统权限。

## 表结构和样本行

以下 DDL 取自 `worker.sqlite3` 的 `sqlite_schema`。样本来自测试分配，路径和设备身份使用示例值。

```sql
CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE executions (
    flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
    state TEXT NOT NULL, result_digest TEXT, terminal TEXT, revision_phase TEXT,
    fallback_consumed INTEGER NOT NULL, invocations TEXT NOT NULL, archive_task TEXT,
    root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL, retire_after_ack INTEGER NOT NULL,
    cleanup_verified INTEGER NOT NULL, workspace TEXT, selected_repository TEXT,
    selected_workspace TEXT, selected_generation INTEGER, execution_nonce TEXT, stopped TEXT,
    version INTEGER NOT NULL, coding_agent TEXT, deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1))
);

CREATE INDEX executions_active ON executions(flow_id) WHERE deleted=0;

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
| `workspace/inference` | `{"slot_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","directory_identity":[1,101]}` | 登记推理槽位和实际目录身份 |
| `workspace/slot/A` | 下方的槽位 JSON | 该槽位的分配代次、绑定或基线变化 |
| `skill/version/B/owner/skills` | `cccccccccccccccccccccccccccccccccccccccc` | 该技能仓库发布快照 |
| `skill/latest/B` | `cccccccccccccccccccccccccccccccccccccccc` | 与该仓库版本一起提交，供清理时保留最近发布的快照 |
| `skill/link/A/review` | `/srv/worker/inference/B/skill-repositories/<sha>/review` | 在槽位 A 安装或移除 review 技能 |

`workspace/slot/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa` 的完整值如下。同一槽位的绑定和代次一起提交。旧版的 `release_job_id` 和 `release_assignment_token` 只保留到下一次代次变更。即使有 100 个槽位，更新其中一个的基线只写该槽位的一行；Flow 从一个槽位改绑到另一个时，同一事务更新这两个槽位。上报库存、核对目录和检查 Flow 唯一归属时仍会读取库存记录。

```json
{
  "slot_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "repository": "owner/repo",
  "generation": 1,
  "binding": {
    "repository": "owner/repo",
    "slot_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "flow_id": 3,
    "generation": 1
  },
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
  "assignment_token": "assignment-1",
  "state": "started",
  "result_digest": null,
  "terminal": null,
  "revision_phase": null,
  "fallback_consumed": 0,
  "invocations": "[]",
  "archive_task": null,
  "root_identity": "[\"/srv/worker\", 1, 100]",
  "acknowledged": 0,
  "retire_after_ack": 0,
  "cleanup_verified": 0,
  "workspace": "{\"repository\": \"owner/repo\", \"slot_id\": \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\", \"flow_id\": 3, \"generation\": 1}",
  "selected_repository": "owner/repo",
  "selected_workspace": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "selected_generation": 1,
  "execution_nonce": "27679d5aa01d4a78b49943a51ed06ec0",
  "stopped": null,
  "version": 5,
  "coding_agent": null,
  "deleted": 0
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
| 执行证据，每个保留的 Flow 一份当前记录 | `executions` 的一行 | 重连时按 Job ID、assignment token、状态、结果摘要和停止回执核对或重放。记录还保存执行 nonce、修订调用与 fallback 消耗情况、目标槽位和代次、根目录身份。旧版归档字段仅用于读取历史记录，启动扫描跳过旧工作区归档任务。[记录模型](../../app/worker/state/record.py) · [恢复与回收](../../app/worker/state/execution.py) |
| 工作区库存，每个仓库槽位一条，另有一个可选推理槽位 | `workspace/slot/<id>`、`workspace/inference` | 复用时核对仓库、相对路径、槽位 ID、代次和 Flow 绑定。控制端确认原执行停止并释放绑定后，新分配使用更高代次。[槽位与复用逻辑](../../app/worker/workspace/workspaces.py) |
| 文件句柄，每个已注册的不同来源一个条目 | `file_links` 的一行 | 客户端用原句柄重新打开文件。worker 保存后端及其验证过的来源身份，跨 Job 保留，在原位置替换文件也不能让旧链接指向新文件。[注册与查询](../../app/worker/transfer.py) |
| 技能版本和安装记录，每个推理槽位按仓库记录版本，每个仓库槽位按技能记录链接 | `kv` 中的版本和链接记录，磁盘上的技能快照和实际链接 | 复用固定版本、识别 worker 安装的链接、回收已无引用的快照。恢复时需要核对真实链接目标。[技能安装与回收](../../app/worker/workspace/skill.py) |
| 会话历史，按后端和会话增长 | Amp 在 `amp-history/` 按会话保存 JSONL 和检查点；Codex 新会话读取上述标准历史，旧会话和 agy 读取原生会话文件 | 用于续读对话、分页和识别记录缺口。Amp 的检查点含大小、代次和完整性。agy 还只读其 CLI 的 SQLite 库定位工作目录，该库由 CLI 管理。Bub 当前不支持历史查询。[Amp](../../app/worker/agents/amp/history.py) · [Codex](../../app/worker/agents/codex/history.py) · [agy](../../app/worker/agents/agy/history.py) · [Bub](../../app/worker/agents/bub/__init__.py) |
| 仓库和执行现场，按仓库和槽位占用磁盘 | `repos/` 种子仓库、`workspaces/` 检出目录、`inference/` 推理目录 | 种子可从远端重新取得；活动工作区可能含未提交修改和本地 VCS 状态。继续修订依赖原目录及其身份，单独恢复库存记录无法恢复这些内容。[目录管理](../../app/worker/workspace/workspaces.py) |

控制端 PostgreSQL 持有 Flow、分配和交付的业务事实。worker 本地只保存执行和恢复所需的证据。连接上的消息身份、活跃进程、短期推送凭据以及健康探针的 PID 和时间戳都无需导入恢复库；其中 assignment token 用于匹配分配，需要随执行记录持久化。[控制端与工作端分工](overview.md) · [执行状态](../../app/worker/state/execution.py) · [健康探针](../../app/worker/health.py)

## SQLite 带来的变化

文件句柄查询只读一个条目。注册时在写事务内按来源查询，有匹配就返回原句柄，有新来源才插入行。并发注册沿用同一套去重规则，也保留了旧数据中指向相同来源的多个有效句柄。[读写实现](../../app/worker/transfer.py)

**重启后的停止请求。** [执行器](../../app/worker/execution/lifecycle.py)把本次分配的记录键传给任务，[CLI 启动器](../../app/worker/agents/cli_process.py)保存进程信息。[退出检查](../../app/worker/agents/process_identity.py)只在收到匹配的停止请求且执行器已丢失时使用这些信息。Worker 查询本地进程组，用进程启动时间区分复用的 PID。读取旧记录时忽略 `scope`，新记录不再写入该字段。换卷、注册和读取其他执行记录不依赖这些值。记录留在本机 SQLite，无需升级表结构。

**同一身份可以换卷。** `workspace/root` 和执行记录的 `root_identity` 保存写入时的路径、设备号和 inode。新进程按 `worker/id` 打开整份数据，不要求当前挂载与历史值相同。推理目录和仓库槽位的 `directory_identity` 仍区分已创建与未创建或已移除的目录。Worker 首次访问已登记的目录时在内存中记录当前设备号和 inode，随后拒绝在本次运行期间被替换的目录。旧版 JSON 导入仍需在原根目录执行。见[迁移示例](../feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)。

每个 Flow 可以独立读写和查询执行记录。[启动扫描](../../app/worker/state/execution.py#L62-L67)只加载未删除且没有旧归档命令的记录。收到停止确认后，Worker 保留工作区内容和本地证据。下一次初始化会核对代次并准备目录。SQLite 的单写者限制要求事务保持简短。[恢复](../../app/worker/state/execution.py) · [工作区复用](../../app/worker/workspace/workspaces.py) · [SQLite 事务](https://www.sqlite.org/transactional.html)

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

脚本接受文件存储版写出的 `journals/flow-<id>.json`（v5）以及带有 `backend` 和 `source` 的文件映射。更早的单文件 journal、v4 记录或缺少后端的映射会使导入失败，原文件保留。

使用旧文件的 worker 升级前，先停止该实例，备份原根目录，在本仓库运行以下命令，然后用同一根目录启动新版 worker。

```sh
uv run python -m scripts.migrate_worker_storage /path/to/worker-root
```

脚本持有 worker 根目录锁，在临时库中导入身份、库存、技能记录、Flow 执行证据和文件映射。校验和提交成功后发布权限为 0600 的 `worker.sqlite3`。旧文件保留，失败后可以修正输入再运行。已有数据库时脚本会退出，避免覆盖执行证据。新 worker 首次使用空目录时会直接创建当前结构。[迁移脚本](../../scripts/migrate_worker_storage.py)

备份时可停 worker 后保存整个根目录，包含数据库、仓库和实际工作区。降级到只懂 JSON 的版本前需要恢复配套的升级前备份；升级后收到的执行和确认只存在于新库。[恢复与回收](../../app/worker/state/execution.py)
