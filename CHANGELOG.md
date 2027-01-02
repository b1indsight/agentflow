# Changelog

- 控制台只从 JSONL 读取 Worker 正文。旧记录迁移完成前，列表显示元数据，正文请求返回 503。

- M5 F4：Docker smoke 保持 worker 运行并验证 serve 换 IP 后连接 epoch 更新，排除旧 online 状态及容器重启误报。

- M5 F2：补充真实并发接收提交顺序回归，并验证移除事务锁会导致测试失败。
- M5 F3：父观察器收到 SIGTERM 后回收观察进程组并释放运行状态锁。
- M5 F8：恢复测试从实际连接读取 fixture 端口，兼容 URL 省略端口的 libpq 配置。

## Unreleased

- 主动取消 Flow 改由管理 CLI 或控制台发起。移除标签与 GitHub 评论不再触发取消。详情和 `flow show` 分别展示停止、对账与槽位释放进度。按[协议 v78 升级说明](docs/operations/upgrade.md#从-v77-迁移至-v78)同步更新两端。

- Webhook 清理改为每轮结束后等待 60 秒。用完成时间区分未完成收件与历史数据，减少清理扫描和重试时的索引写入。首次升级请预留[校验和建索引的停写窗口](docs/operations/webhook-inbox.md#升级收件索引)。

- [设置页](docs/feature-walkthroughs/README.md#切换设置分类并保留草稿)左上角可搜索分类、设置项和已加载的 Worker。选中结果后自动跳到对应位置，保留未保存的修改。

- [任务侧栏](docs/feature-walkthroughs/first-delivery.md#从任务详情辨认是否开工)将新建和转入的任务追加到所属阶段末尾，减少已有任务的滑动。后台刷新保留顺序，看板排序不变。

- Worker 重试连接时记录 [`worker_reconnect_failed`](docs/operations/observability.md#worker-重连警告)，区分 WebSocket 升级前后失败，并在可用时提供 HTTP 状态码或系统错误码。

- 修复旧版工作区任务缺少租约时一直占位的问题。控制端重启后，未授权派发且未启动的任务可由[租约扫描重新排队](docs/feature-walkthroughs/recovery.md#分派后没有收到-started)。

- **CLI 输出变更**：`agentflow flows` 默认列出最新 50 条，每页一次查询。读取全部历史的脚本需[按 ID 续读](docs/feature-walkthroughs/first-delivery.md#按页查看-flow)。`flow verify` 省略 ID 时仍校验全部 Flow。

- 控制台设置页沿用详情页侧栏和固定顶栏。切换[设置分类](docs/feature-walkthroughs/README.md#切换设置分类并保留草稿)可保留未保存的输入，手机从左上角打开导航。

- 控制端在启动时及约每 5 分钟检查开放 Issue。对于从未创建过 Flow 的 Issue，若触发标签仍在且最近加标签的用户在白名单内，会自动补建，历史 Issue 也在检查范围内。[查看补建和告警](docs/operations/runbook.md#alerts)

- 修复普通 Issue 因 GitHub SDK 的缺省字段被误判为 PR、无法创建 Flow 的问题。单条投递进入 `blocked` 后，同仓库其他 Issue 和 PR 可以继续处理。已阻塞的投递仍需[手动重试](docs/operations/webhook-inbox.md)。

- Worker 内置 [Artifact 使用说明和样式指南](docs/feature-walkthroughs/workspace-skills.md#不设置来源也有两份内置技能)。无需配置共享技能仓库，已有工作区也会在下次使用时补齐。

- 编码 Agent 可用 `register_artifact` 保存单文件 HTML 应用，在[会话正文中运行、查看源码或展开到文件栏](docs/feature-walkthroughs/conversation.md#在回复中运行单文件应用)。控制端和 Worker 需[配套升级至协议 v77](docs/operations/upgrade.md#从-v76-迁移至-v77)。

- 控制端将 `worker.sync_skills` 记为持久化 Job，后台发布或清空完成后再结算。控制端和 Worker 需[配套升级至协议 v76](docs/operations/upgrade.md#从-v75-迁移至-v76)。

- 控制端将 `worker.provision` 记为持久化 Job。断线后按最新库存和配额重新领取，容量请求不占执行槽。[核对恢复结果](docs/feature-walkthroughs/recovery.md#核对容量任务是否恢复)

- 会话在 Worker 历史中展示编码结果的回复正文和摘要，文件可直接预览。任务结果和已发布通知不再重复显示正文，执行失败和通知未送达的提示仍然可见。

- 控制台会话恢复展示旧版 Worker 保存的回复正文。正文与摘要相同时只显示一次，无需迁移历史记录。

- 目标工作分支前移后，同仓子 PR 仍可收到评审通知并通过合并资格检查。合并时继续核对已审阅的来源提交，写后验证合并结果包含预检时的目标提交。[合并走查](docs/feature-walkthroughs/continuation.md#合并指向工作分支的-pr)

- Flow 详情侧栏只保留 Inbox 和已归档。Inbox 按受阻、待审核、进行中、待处理排序，任务状态变化时保留整行滑动和立方体动效。

- 支持[系统快照对照](docs/feature-walkthroughs/system-snapshots.md)和单个 Flow 的按版本追踪、重放。开启 OpenTelemetry 后，日志与两端的 Span 共用 Flow 的 `trace_id`，每次操作在本地生成 `span_id`。状态变更 Span 标明事务结果。控制端与 Worker 需[一起升级至协议 v75](docs/operations/upgrade.md#从-v74-迁移至-v75)。

- Flow 搜索和历史读取默认限同一 GitHub App 安装下的同仓库任务。管理员可用 `AGENTFLOW_FLOW_READ_RULES` 为单个 Flow 开放一个或多个跨仓目标，授权不扩展到 Fork。[配置和验证](docs/feature-walkthroughs/first-delivery.md#验证-flow-搜索范围)

- 历史会话正文里的 HTTP(S) 网址会转成 Markdown 链接。Codex 和 Agy 能核验原工作区的文件路径会登记为可预览的文件链接，代码示例保持原样。[会话示例](docs/feature-walkthroughs/conversation.md#并排查看代码截图和流程图)

- 控制台打开的会话在 Job 成功或失败后自动加载后续记录，保留阅读位置和输入草稿。

- 同一 Flow 的控制端和 Worker 执行日志共用 `trace_id`，归档重开和断线重连后仍可按原 ID 检索。用 `attempt_id` 区分轮次，用 `job_id` 定位步骤。旧版部署请先核对 [v74 的数据迁移要求](docs/operations/upgrade.md#从-v73-迁移至-v74)。

- Codex 编码任务可调用本地 `update_steps` 更新清单，支持嵌套子任务和明确的验证步骤。同一 Attempt 续跑时自动带入最新进度。控制台在输入框上方分层显示[任务清单和完成数](docs/feature-walkthroughs/conversation.md#查看-codex-任务清单)。

- Flow 首次绑定工作区时按有效优先级在整个集群选机，每次选择都扣除本轮容量。每真实落选 3 次临时升一级。派生和 fork 继承直接父级的基础优先级。

- 网页、MCP 和 Fork 共用控制面历史查询服务。MCP 和 Fork 只读已提交的 JSONL 快照，归档未就绪时立即报告 `history_unavailable`。同步任务仅由后台循环领取。MCP 和 Fork 在同一快照内复用一次查询得到的索引，超过 32,000 条时返回 `history_limit`。

- 后端测试复用 Flow、PR 交付、Webhook、工作区和 Worker 连接夹具，共用恢复注册和停止回执的构造逻辑，精简进程及 GitHub 替身，移除仅供测试使用的 GitHub 同步调度、Worker 连接和任务结果提交入口。测试直接使用 Database 的连接、时钟、数据库地址和锁，移除 Store 的 5 个转发入口。

- Worker 消息和工具正文改由每个 Attempt 的 JSONL 文件提供，`console_activity` 只保存这些活动的元数据和索引。启动时独立迁移旧正文，备份和恢复时需同时保留 PostgreSQL 和历史目录。

- 移除 `GET /api/flows/{flow_id}/conversation`。网页会话页继续使用 `GET /api/flows/{flow_id}/activity` 读取已同步的活动，追加 `refresh=true` 可请求后台同步。

- 控制面后台同步按 Flow 分目录，每个 Attempt 保存一个 JSONL 文件。归档记录 ID 去掉会话前缀，PostgreSQL 保存已提交的字节进度，写入失败保留原游标并重试。[目录与恢复](docs/architecture/conversation-api.md#控制面如何保存历史)

- Worker 精简 Agent 驱动与历史子系统：Amp 改用单遍增量流解析器 `_AmpStream` 接入 `stream_stdout` 并移除 `observe_stdout` 与 8 MiB stdout 全量缓冲，`amp/history.py` 拆平 `_RepairBuilder`、共用块投影与 `open_history_file` 安全打开；`cli_process.py` 与 `history_store.py` 统一复用 `async_utils.shield_join`（支持 `on_cancel` 即时中止）；`CliCodingAgent` 上提共享执行信封、脱敏前原始长度校验与环境拼装并清理 Codex/Agy/Bub 冗余代码（同时统一 `parse_agy_session_id` 修复 `agy/usage.py` 非法 UUID 未捕获 `ValueError`）；`codex/converter.py` 拆离实时与回放转换，`history_redaction.py` 统一 `redact_history_item`/`tool_summary`，Codex 分页与初始模型设置迁入 `codex/history.py`（消费调用方传入的惰性行流，保持单向无存储依赖）；`history_links.py` 收窄 `_spans` 至文本目标并在 `_prepare` 合并内联媒体、短路纯文本 `link_record`；对外功能、协议、历史格式、权限控制与包边界保持不变。

- Worker 将 `workspace/vcs.py` 单向拆分为 `vcs_cmd.py`、`checkout.py` 与 `vcs.py`，消除跨模块私有导入与孤立裸仓配置漂移，统一 `vcs_stdout`/`jj_log` 与 `shield_join` 不可中断收尾，精简工作区供给/准备、技能回收、文件传输策略常量与自更新校验（复用 `releases.fetch_github_json`），并将 `write_images()` 迁入 `agents/base.py`；对外功能、协议、SQLite v11 表结构与全部安全防线保持不变。

- Worker 拆分传输客户端、共享连接就绪态与按需挂载的工作区回调，消除事件循环、文件工具、Job 查找和派单占用检查中按 Flow 数量线性读库与全量日志解码，并收口执行生命周期状态机、编码单循环与本地清单归属；对外协议与 SQLite v11 表结构保持不变。

- Worker 为每次 Codex、Amp 和 Agy 调用独立绑定工作目录和权限。启动重试沿用本次绑定，恢复会话时重新绑定。现有命令、后端原生权限和部署配置保持不变。

- Worker 统一 CLI 进程清理与会话历史读取。模型目录查询保留总时限，强杀后等待超时只记录警告，避免覆盖原始失败或取消。

- Worker 在并发执行间共享执行器，按分配隔离会话与用量，按 Job 处理重连和停止确认。本地 SQLite 自动从 v3–v10 升级到 v11，保留历史游标和结清回执。升级前请停机备份根目录，回退旧版本时恢复该备份。

- Worker 分离工作区初始化与只读查询，统一 Skill 链接、差异预览、文件目录校验和编码提示词的处理。工作区重构沿用现有数据库结构和传输协议。

- Worker 关闭历史录制时等待正在追加的批次写完，避免丢失消息及附件。历史查询和导出统一拒绝负偏移。

- Codex 实时录制、恢复和会话查询统一通过 `HistoryStore` 读写，写入前生成完整本地附件链接，单条公开内容最多保存 8 MiB。Worker SQLite 从 main 的版本 9 升至版本 10，按 JSONL 行首字节位置索引正文和附件。会话读取仍沿用现有分页和预览限制。Runtime 统一过滤只读响应，分页和输出复用同一匿名工具调用 ID。

- 控制台合并两秒内的看板和详情变更通知，减少连续更新时的重复请求，保留即时状态推送和手动刷新。

- 工作区 Ask 和独立推理统一任务及成功回执结构，命名和技能选择由工作区准备业务处理。升级前需结清旧工作区 Ask，再将 Controller 与 Worker 同步升级到协议 v70。Worker 本地数据库升级时保留已确认的旧版 Ask 回执。

- Worker 在 Codex 执行期间将标准历史写入 SQLite，按 Flow 和 Attempt 分页，按 Attempt 导出 JSONL。支持从可信原生文件重建指定轮次。数据库升级至版本 8，移除会话映射，保留原有条目和附件关联。控制台和只读查询通过 `export_jsonl()` 读取 SQLite。Worker 协议升至 v69，控制端与 Worker 需一起升级。

- 控制台提前对大文件差异启用虚拟滚动，输入补充要求时不再重新渲染整个详情区。

- 控制台在切换 Flow 时复用最近五个会话的正文，暂停隐藏会话的读取，减少长篇 Markdown 的重复渲染。

- GitHub 任务、评审和控制台过滤不可见字符与正文中的 HTML 注释，代码中的隐藏字符以转义形式展示。停止命令和机器人回执仍按原文识别。部分组合 emoji 会拆开显示。

- CI 使用固定的 Worker CPU 读数，真实采样耗时可单独测量。并发测试用事件控制关键执行顺序，缩短超时测试的等待。

- 纯文档 PR 跳过测试、打包和镜像构建，合入 main 后照常执行。CI 在 pytest 日志中列出最慢的测试阶段。每个分片的普通数据库测试复用表结构，迁移测试保持隔离。减少数据库和临时 Git 仓库的准备开销，前端生产构建在打包任务中执行一次。

- Worker 将共享快照与接收件保存在工作区外，按文件权限限制访问，仅在工作区换代初始化时按预算回收编译和测试产物。Controller 与 Worker 需同步升级到协议 v68。

- 控制台统一四类 Job 活动键，保留旧键读取和重放，新增覆盖全部来源的 Flow、Attempt、键组合索引。移除待处理、父键和对象索引，将每轮开始事件并入证据唯一索引。升级时先排空旧控制器。

- Flow 首次分配工作区前可通过现有推理通道评估需求，按 Worker 平台和当前 CPU、内存、磁盘及 GPU 余量调度。调度器保留尚未被采样覆盖的执行预算，CUDA 采集遵循可见设备设置。容器按 cgroup v2 估算 CPU 和内存，所需资源耗尽时等待。已评估但尚未绑定工作区的排队 Flow 可以手动重试以重新评估。

- GitHub 同步服务迁入 `app.controler.github_sync`，资源模型迁入 `app.github.models`。公共资源仍从 `app.github` 导入，调度任务名与数据库结构保持不变。

- Worker 在编码任务有新提交时本地试合并一次，发现冲突后提示原编码代理处理。

- Webhook、远端对账和控制台共用评论与评审的核心字段，操作授权仍由原始投递提供。

- 评审上下文查询不再下载无关评论的代码片段，避免响应超限。反馈同步仍在首页和续页读取代码片段。

- Webhook 按仓库有序并发处理，标签查询遵守 GitHub 限流期限，停机只等待在途投递。远端行内评论保留代码片段，补读不延长已有的请求修改宽限期。

- GitHub 实时提示与定时发现共用业务服务。未合并的关闭、新评论和触发标签会先核对远端状态。升级前停止旧版写入进程，初始化会将 `reconcile_checks` 迁移为 `github_sync_state`，保留分页和退避进度。

- GitHub 对账复用 Controller 持久化定时任务。Webhook 提交后按来源唤醒，空闲槽可立即处理其他 Flow。控制台复用评论与评审补读结果，保护读取期间的编辑。

- 统一 GitHub Webhook、对账与控制台的事件处理。当前 PR 顶端仍有效的取消或超时检查会触发 CI 修复。旧提交的取消不会派发修复，同一轮次、提交和检查只报告一次。

- Controller 持久化过期分配回收的下次执行时间，重启后合并漏跑。升级前按原流程更新数据库，新增 `task_schedules` 表。

- 持久层消除编码/推理领取、工作区围栏写入、推理巡检、控制回执写入与评审批次推进中的同事务重复读锁与回读，收拢各仓储重复 SQL 片段，并移除无生产调用方的遗留兼容包装，保持 `worker -> Flow -> job` 锁序与既有存储契约不变。

- Flow MCP 共用工具定义和实时调用入口，控制端按服务方法标记自动注册普通查询和命令，并集中处理分配检查与写出守卫。工具可见性、消息格式和交付重试语义保持不变。

- 控制台 Flow 写请求与设置保存统一校验来源和媒体类型。请求字段也有误时，跨源请求优先返回 403，非 JSON 请求优先返回 415。

- Codex、Amp 和 Agy 共用会话历史的页容量与游标边界检查。已有游标可继续使用，实时日志仍等末行写完后再返回。

- Worker 查询、文件请求和推送凭据续签共用连接级后台任务池实现，保留各自的并发上限、写前权限复核和断连回收行为。

- Controller 将分派授权、启动确认和启动前拒绝处理集中到每条连接的 AssignmentDispatch。保留并发停止请求，复核失败结果与执行身份后再释放队首。

- F11（协议 v67）：控制台在[确认调度循环等待](docs/feature-walkthroughs/first-delivery.md#调度循环等待)时立即报警，恢复后自动解除。Controller 和 Worker 需同步升级。

- F10（协议 v66）：每台 Worker 的工作区 Job 跨仓库共享执行上限，默认 10，可用 `AGENTFLOW_WORKER_EXECUTION_LIMIT` 调整。整机满额时显示 [worker_full](docs/feature-walkthroughs/first-delivery.md#判断首次启动卡在哪里)。Controller 和 Worker 需同步升级。

- F06：PR 进入待审后自动唤醒目标分支唯一所属的活跃 Flow。可在 [open_pr 指定评审对象](docs/feature-walkthroughs/first-delivery.md#唤醒目标分支的评审-flow)，评审请求不改变合并权限。

- F08（协议 v65）：创建者可用 `confirm_completion(flow_id)` [验收无 PR 结果](docs/feature-walkthroughs/first-delivery.md#跨-worker-验收无-pr-报告)。只结清已进入创建者执行轮次的结果，仍有工作时保留会话。Controller 和 Worker 需同步升级。

- F10（协议 v64）：Flow 详情和搜索新增[工作区调度状态](docs/plan/worker-concurrency-and-workspace-quotas.md)。Controller 和 Worker 需同步升级。重连后按剩余配额补齐工作区，保留缺失绑定的配额并阻止旧代次续办。

- F05（协议 v63）：先升级 Controller 再升级 Worker。移除 request_user_input MCP，改用[最终 JSON 的 finish](docs/plan/result-notifications-and-flow-wakeup.md) 指定用户和 Flow。升级会迁移旧投递记录到 `notify`。同一目标的相邻通知可以合并执行，逐接收方去重，迟到回复不会唤醒新 Attempt。

- F12：控制台保留一键归档，可从同一按钮的范围菜单选择[同时归档活跃子孙](docs/feature-walkthroughs/continuation.md#同时归档活跃子孙)。确认前列出树外依赖和会连带取消的等待者，已有 PR 保持原状。

- 编码 Agent 可以[跨 Worker 交接非代码文件](docs/feature-walkthroughs/README.md#把一份报告交给另一台-worker)。原件保留在源工作区，读取时由控制端转发。跨仓共享默认关闭，管理员放行方向后，源 Flow 可用 `share_file` 单独授权或撤销目标 Flow 当前轮次的读取权限。Controller 和 Worker 需同步升级至协议 v61。

- F04：控制台和 Flow 委派的每轮任务携带已验证来源、请求号及混合接收方。此能力从协议 v60 开始支持。

- F03：主动取消 Flow 时，[递归取消依赖它且尚未首次启动的下游](docs/feature-walkthroughs/continuation.md#任务还在等待首次启动)。单独重开上游不会恢复下游。`/flow stop` 仅接受白名单内发送者本人创建的评论。请同步升级各 Controller，确保并发创建和取消使用一致的事务锁。

- 调整配额时，旧事务快照仍能得到明确的隔离级别错误。用 `agentflow inbox status --blocked` 可按收件顺序查看待重放的阻塞投递。

- Worker 重连后先发送运行状态和待确认结果，再开放凭据续期等请求。等待首轮心跳期间，Controller 暂停向该 Worker 派发同一 Flow 的推理，其他符合条件的 Worker 仍可接单。Controller 逐项对账，仅对到期未结清的任务执行恢复检查，停止握手优先。请协调升级两端，旧 Worker 会等待逐项恢复许可。

- 修复旧事务快照可能导致未归档 Flow 超额的问题。新建和重开要求数据库写入事务使用 READ COMMITTED，配置不符时明确拒绝。

- Controller 全局默认允许 20 个未归档 Flow。新建和重开在锁定配置时读取上限，检查到足额即停止。用 `agentflow flow quota` 查看用量，`--limit` 调整上限。满额拒绝新建和重新开工，归档后释放名额。Issue 触发被拒绝时请按[收件箱说明](docs/operations/webhook-inbox.md)处理。

- 控制台侧栏和 Inbox 用透明的圆角线框立方体显示任务状态。进行中时立方体水平自转，切换阶段时任务行在可见分组之间滑动。开启减少动态效果后直接更新状态。

- Codex 历史按过滤后的有效内容计量，支持播放和下载内嵌 WAV、MP3。Worker 文件读取、预览和下载上限提高到 2 MiB。

- 会话输入区的添加图片和发送图标与快捷键提示同色。文件页签的关闭图标和差异标题的折叠箭头跟随各自文件名的颜色。

- 修复点击文件链接时查看器加载或渲染失败导致的整页白屏。错误提示只显示在对应文件页签，仍可切回会话继续编辑草稿。

- 控制台统一搜索框、选择器和图文按钮的可见留白。新建 Flow 的标题、提示和编辑区对齐，设置页选项垂直居中，文件工具栏两端按文字和图标轮廓对齐。

- 按职责合并协议、GitHub 反馈、评审与修订恢复、会话和工作区等测试，保留重试与重放各自的断言。重写[架构说明](docs/architecture/overview.md)、[功能走查](docs/feature-walkthroughs/first-delivery.md)和[测试索引](docs/plan/test-consolidation.md)，补充可运行的验证示例。

- [Flow 首次启动依赖](docs/feature-walkthroughs/first-delivery.md#提前创建有前置依赖的-flow)支持通过 `create_flow(depends_on=[...])` 提前拿到任务 ID。`create_flow` 和 `fork_flow` 都将新任务登记到调用方的子项列表。调度服务与控制端的恢复任务共用定时循环，收到变更通知可提前复查。调度服务每轮按依赖图拓扑排序，等待全部前置成功、确认共同基线后自动排队。控制台和 MCP 搜索独立计算等待原因，与调度共用前置判定规则，查询不会触发派发。启动依赖随 Flow 存入 `depends_on TEXT[]`，接口仍使用整数 ID。首次放行依据该 Flow 的历史 INITIAL 作业判断，已放行的任务重开时无需再等前置。控制端和 Worker 需一同升级到协议 v59。

- 编码 Agent 可用 `get_flow_info` 查询同仓 Flow 的工作分支与合并权限，用 [`merge_pr` 合并审阅过的版本](docs/feature-walkthroughs/continuation.md#合并指向工作分支的-pr)。本地同步由 Agent 负责。查询和合并分别使用独立的请求与响应，Controller 与 Worker 需配套升级至协议 v58。

- 新增 [`read_flow_history`](docs/feature-walkthroughs/conversation.md#五在另一个-flow-编码期间查看进度)。同一仓库和安装下的编码 Agent 可在 Codex 首轮运行期间跨 Worker 读取已写入的消息和工具状态。控制端与 Worker 需[同步升级至协议 v58](docs/operations/upgrade.md#协议与数据库版本)。

- 新增 MCP 工具 [`fork_flow`](docs/feature-walkthroughs/conversation.md#四从已有会话创建独立-flow)。可按原文选取当前 Attempt 的历史截点，隐藏工具内容并提炼需求。工具在同一次调用中创建独立任务并返回新 Flow 的 ID。新 Flow 沿用源分支，仅在已校验的初始化回执含有 SHA 时固定提交。控制端和 Worker 需一同升级至协议 v54。

- 精简 Python 全量测试，复用只读 Git 初始仓库，减少重复建库、工具启动和固定等待。每个用例仍独占可写工作区、远端和数据库模式。详见[测试整理记录](docs/plan/test-consolidation.md)。

- Worker 启动检查与编码子进程过滤统一按不区分大小写的变量名识别凭据。开启执行时，环境中的 Judge 密钥和 Metrics 令牌也会阻止启动。

- **Worker 升级提醒**：`AGENTFLOW_TRUSTED_HOST_EXECUTION` 默认开启，原来省略该项的实例将允许编码工具以 Worker 账号的权限执行命令。仅验证连接的实例请在升级前显式设置 `false`。`AGENTFLOW_EXECUTION_ISOLATION` 已移除，实际隔离仍由[部署环境](docs/deployment/README.md#2-启动-serve-和-worker)提供。

- 控制端新增 `agentflow worker-token [--name NAME]`。新 worker 凭 token 登录，自动取得 UUID。已有 v53 部署先用新版 CLI [导入旧凭据](docs/operations/upgrade.md#导入原有-worker)，再依次升级控制端和 worker。服务端不再读取 `AGENTFLOW_WORKER_TOKENS`。

- [GitHub App 安装获批](docs/deployment/README.md#4-验证-github-接入)后，可用 Git 或 jj 推送工作流变更。

- 控制台浏览器回归测试复用接口模拟、会话分页、控件定位和布局检查，保留原有场景与截图。详见[测试整理记录](docs/plan/console-e2e-reuse.md)。

- Worker 直接从 SQLite 读取工作区，按接单时记录的完整绑定交付目录。默认推理目录创建中断后，重启可沿用预留 ID，并拒绝接管未经登记的同名目录。默认目录记录可用旧字段 `slot_id` 或现行字段 `workspace`，同时包含两者的记录会被拒绝。扩容中断时，仅登记了 ID 的位置无法接单。任务启动后才准备目录。初始化权限仅对本次获取生效，嵌套读取和子任务无法继承。编码完成后直接从原工作区读取差异。清理中断后，同代 INITIAL 会重新清理并对齐仓库。若已记录基线，则只重试常驻 Skill 安装。已完成的工作区重连时保留编辑和原快照。位置换代后旧对象失效。参见[工作区交接和旧版兼容说明](docs/feature-walkthroughs/recovery.md#合并后如何回收工作区)。

- 控制端与 Worker 需一起[升级至协议 v53](docs/operations/upgrade.md)。移除旧工作区归档任务及其恢复和重试。PR 合并后，控制端记录合并通知，通过 `worker.stop` 确认原执行停止。会话归档继续独立派发，历史清理回执仍可读取。

- `WorkerView` 和 `FlowExecution` 不再返回 `recovery_deadline`。控制端只使用 Job 的恢复期限，保留数据库里的旧绑定列和历史值，无需迁移。详见[断线恢复](docs/feature-walkthroughs/recovery.md#场景一保留原工作端让它重新连接)。

- Worker 重启后通过本地进程组确认停止，找不到原进程组或无权向该组发送信号时返回停止成功。暂时无法核实进程状态时，Worker 保持连接并单独重试该任务，其他工作区可继续执行。详见[停止确认](docs/operations/cancel-drain.md#停止确认)。

- 旧 worker 停机后，新进程可用相同 `worker_id` 从完整的根目录副本恢复工作区和执行记录。路径、设备号或 inode 变化不再阻止启动。迁移前请[核对副本和外部引用](docs/feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)。

- 控制台文件预览支持 Markdown 中的 Mermaid 流程图和独立的 `.mmd`、`.mermaid` 文件。点「预览」在本地生成雾蓝风格的静态图，点「查看源码」返回原文。

- Flow MCP 新增 `create_flow` 和 `send_coding_command`。首次编码或修改 PR 时可创建独立任务，指定基准分支和模型，或向已有 Flow 追加指令。详见[调用示例和执行流程](docs/architecture/derivable-flows.md)。

- 任何 Agent Worker（含仅执行推理的原生 Worker）承接推理任务时，优先跟随 Flow 当前 Attempt 的 `coding_agent` 并使用对应后端的工具模型与推理强度设置；仅在缺少该 `coding_agent` 或本机未授权时回退到排名第一的后端。启动分支命名与可选 Skill 选择统一迁入工作区只读 `ASK` 作业（`INITIAL → ASK → CODING`）：Worker 在 `INITIAL` 阶段前置链接常驻 Skill 并持久化固定本地快照引用，`ASK` 阶段在目标工作区原地以工具模型（不附带推送凭据与 MCP）完成命名与可选 Skill 本地建链（已有分支保留原标题与分支，且无可选 Skill 时零模型调用短路），`CODING` 阶段不再安装 Skill。控制端与 Worker 需一起升级到协议 v46，无需数据库迁移。

- 首次编码与已有 PR 的后续操作统一为编码轮次。每条网页追加指令独立排队，显式重试沿用失败任务的指令。开放 PR 支持暂停等待输入，回复后沿用工作区和会话。所有 Flow 归档后，将控制端和 worker 一起升级到协议 v43。

- Codex 工具结果中的内嵌 PNG 通过普通文件接口读取，多张截图不再因 Base64 撑大单行而挡住后续消息。原始历史和游标不变。

- 设置页的工具模型与编码模型使用相同布局，两个分组都可选择在线执行 Worker 允许的所有编码后端所报告的模型。控制端与 Worker 需一起升级到协议 v38，无需数据库迁移。

- Worker 不再读取 `AGENTFLOW_CODING_AGENT`。升级前用 `AGENTFLOW_ALLOWED_CODING_AGENTS` 指定允许的后端。Worker 按后端 ID 的字符串升序取首项作为启动默认值，与填写顺序无关；未设置列表时只允许 Codex。

- 长时间编码和修订任务可在 Agent 返回后换发已过期的推送凭据。交付未完成时，Agent 可在原会话继续处理未提交的修改，无 24 小时上限。停止或改派的任务不能换发。控制端与 Worker 需协调升级到协议 v37；不需要数据库迁移。

- 创建 Flow 或重新开工时可以选编码 Agent；控制台设置页也可以为每台 Worker 指定默认值。当前 Attempt 的重试和修订始终使用已选 Agent，不影响推理请求。

- 取消未接单的任务时，Worker 返回 `not_received`，不清理工作区，也不因这次取消反复重连。控制端与 Worker 需协调升级到协议 v36。

- Worker 可通过在授权列表中加入 `agy` 启用 Antigravity CLI，在控制台选择新编码会话的模型与推理强度，以 `agy -p` 执行编码任务并续接原会话。控制台可分页查看保留在 Worker 上的 agy 会话历史和工具记录，并打开指向原工作区的文件链接。修订时，只有 CLI 明确在执行前拒绝不存在的会话，才进入已有的会话恢复流程。启用前先更新控制端，使其能登记 agy Worker。

- 控制台侧栏通过当前 `serve` 的 SSE 连接接收 Job 结果和批量清理后的 Flow 状态，直接移动已加载的卡片，不再为这些变化请求列表。独立 CLI 的变更可手动刷新查看。

- 新评审批次不再继承历史澄清问题。Judge 优先派发已同意的改动，其次回答独立问题；数据库定义和已有批次的历史列值不变。控制端与 Worker 需协调升级到协议 v35。

- 会话刷新从已读页尾继续，不再为恢复阅读位置而从头翻页。更早的补录和编辑在上翻时显示。

- 新 Flow 安装共享 skill 时直接使用当前来源最近同步成功的本地快照，不访问远端。Worker 同步后回收无引用的旧版，保留仍在使用的版本和至少一份快照；清空来源不会删除最后一份。

- Flow 详情中的文件页签可以拖到任意已显示的页签栏。拖到「执行记录」后可在主栏读文件，再点「会话」回到原来的阅读位置。

- 会话详情区宽度达到 960 px 时，打开文件默认在会话旁预览；空间足够时可并排阅读多个文件。窄屏沿用原来的文件页签切换。

- GitHub 适配器改为显式绑定 `Issue(repo, number)` 和 `PullRequest(repo, number)` 后调用 `refetch()`。按分支查找或创建 PR、读取审核线程改用[对应资源模块的函数](docs/architecture/github-app.md#a1-认证链)。

- Amp 推理结束后归档一次性 thread；Attempt 结束后通知原 worker 归档编码 thread。服务端归档状态不等待 worker 清理，工作区仍需安全释放后才能复用。Control 和 worker 需一起升级到协议 33。

- Amp 编码会话从首轮起保存 worker 的公开事件，长会话按本地游标分页；旧会话及记录缺漏按需从原生导出回填。回填按工具调用 ID 和段内文本顺序对齐，保留已显示的消息 ID，遇到歧义不覆盖。无需重跑任务或迁移数据库。

- Worker 支持独立判定路径读写权限及出站 TCP 规则。Codex 与 Amp 默认行为不变，构造时拒绝无法执行的受限策略。

- 网页新建任务和追加输入可上拉增高、选择或拖入图片，发送前可预览及移除。图片随首轮和修订输入交给编码 Agent；serve 与 worker 需同时升级到 wire31。

- 项目、安装包、CLI 和插件入口组改名为 `agentflow`；配置改用 `AGENTFLOW_` 前缀。旧命令和旧配置键不再提供，现有部署见[升级说明](docs/deployment/README.md#从-flowtool-升级)。

- 会话消息与评审回复先显示预览，进入可视区后自动补齐；跨批次的 Markdown 连续显示，正文中的 diff 沿用评审代码块的行号与增删高亮。

- Worker 注册及保存 skill 仓库设置时，在推理 workspace 内同步仓库。首次编码前自动链接 `always_on: true` 的 skill，再让 agent 根据描述选择其余 skill。serve 与 worker 需一起升级至 wire30，无数据库迁移。

- 首次编码的 Worker Agent 可用只读 MCP 工具 `search_flows` 搜索当前仓库的看板任务。serve 和 worker 需同时升级到 wire29，无数据库迁移。

- 数据库启动只在空 schema 建表；已有 v3 库只读校验，旧库必须离线迁移。重启不再自动合表或补写历史快照。

- 切换前已归档的 Flow 保留原链接，只能查看历史；切换后新建的 Flow 归档后仍可重新开工。升级须先结清在途工作，再按[离线升级说明](docs/operations/upgrade.md)操作。

- Flow 保留原 ID，每次显式开工建立一个 Attempt；Job、编码会话、交付和归档历史按 Attempt 归属。归档/重开的客户端需传 `expected_attempt_id`。已有数据库须按[升级说明](docs/operations/upgrade.md)停写、备份并迁移，不支持新旧控制端混跑。

- 网页会话可在所有未归档状态发送消息，收尾期间仅留言。会话同时显示编码摘要和待澄清问题。显式重试修订时使用原会话处理本地与远端变化，不提前覆盖工作区。serve 与 worker 须协调升级到 wire28。

- [README](README.md) 改为首次启动、创建和查看 Flow 的使用指南；排障、升级和[本地验证](docs/verification/README.md)按模块查阅。合并重复测试，运行行为不变。

- `issue_flow_owners` 与 `flow_deliveries` 并入 `flows`，`webhook_inbox` 并入 `events`。保留 Issue 展示归属、当前交付版本和 Webhook 的独立收件/业务登记状态。已有库须停写、备份并手工合表后再启动新控制端；启动不会执行本次升级，不支持新旧控制端混跑，未部署。

- 设置页从在线 Codex / Amp 编码 worker 读取模型和推理强度，同类取并集。部分查询失败时保留成功结果；刷新不会写入设置。新增只读 worker 请求，serve 和 worker 需一同升级至 wire27，不需迁移数据库或升级 code agent。

- 对账调度表合并：`flow_reconcile` 与 `feedback_reconcile` 合并为 `reconcile_checks`，每行是一个 Flow 在一个
  来源上的定时检查，PR 状态检查为 `source='pull_request'` 并保留 `hint_version`。启动时自动迁移两张旧表的行
  （含退避截止、诊断、游标与唤醒计数）后删除旧表，部署前需备份。对账行为、`reconcile_due` 指标与
  `ReconcileStore` 接口不变。未部署。

- 评审反馈表合并：`review_items` 并入 `review_versions`，GitHub 反馈对象改按全局 `(kind, github_id)`
  识别，唯一索引保证每个对象只有一段历史，版本号最大的一行即当前版本；新对象的 `item_id` 为
  `github_id*4+kind` 编码，升级前的对象保留原 ID，冻结批次、Judge 决策与结果 digest 不变，Worker 协议不变。
  删除 `review_pending_edits`（无法定序的同秒编辑改为丢弃，由下一次对账收敛）、无读取方的
  `review_thread_observations`，以及空转的 `generation`、`force_triage`、`signal_retired` 字段。
  同一 Issue 上较早 Flow 已记录且未再编辑的评论不再进入新 Flow。启动时自动迁移；若同一对象分属多条
  Flow 则中止升级。迁移会删除三张表，部署前需备份。未部署。

- 将仅供 Worker 使用的 `VcsExecutionContext`、`VcsOutcome`、`InitialCodingOutput` 和
  `LegacyStopped` 移入各自的 VCS、执行器和 journal 模块，不保留旧路径转发；
  共享通信、模型与推理端点类型保持原归属，不改序列化、校验或运行行为。
- 删除仅有一个生产实现的 `TaskExecutor` 协议，`WorkerExecution` 直接依赖 `WorkerExecutor`；
  保留执行、取消和恢复行为，同步测试替身。
- 撤回 Worker 简化对包外推理合同的扩大修改：保留 `Inference`、请求/输出/能力模型、
  控制端与独立 `BubInference`，恢复 `worker.infer`、wire26 及原有持久化格式和幂等索引，
  删除此次引入的数据升级。WorkerRuntime 仅将外部推理请求交给共享 `CodingAgent.start`，
  在既有 inference workspace 原位执行并转换返回结果；不另建推理执行器。
  公共 start/resume 仍统一总超时、最终答案字节上限、schema 临时文件与严格 JSON 校验，
  原生后端负责进程、空闲超时和取消回收。删除 Worker 类关系图文档及重复的生命周期参数组合测试。
  未部署，未操作线上数据库。
- Worker 的推理、历史和文件操作复用现有编码 Agent。推理直接在已登记的 inference workspace
  启动新会话，按调用传入答案预算；仅通过 prompt 约束只返回结果，不新增工具禁用模式。
  `CodingAgent` 提供文件注册/读取协议及本地默认实现，`AmpAttachment` 归入 Amp 后端，
  文件 callback 按登记归属调用原有 Agent；保留旧文件链接。删除 workspace manifest v1
  的两个 Legacy 模型及转换，旧格式只报错、不改写；不改 wire 或部署。
- Worker 后端职责收拢：`CodingAgent` 移入 worker，统一编码与只读历史接口；Codex/Amp 的
  原生 history 各归对应后端，执行状态不再读取历史。Amp 进程监督直接并入 `AmpCodingAgent`，
  删除 `_Init` / `_Result` 包装类及三份搬空模块；保留严格终态校验、超时、脱敏与取消回收。
  不改 wire、journal、数据库或部署。
- Flow 事实账本：`flows` 的每次账本列变化在同一事务内向 `console_activity` 追加一条不可变事实，
  状态转换以 `FlowEvent` 命名，另有创建、归档、归档后合并、归档更正和标题事实；标题与两类指针的写入
  收进 `FlowStore`，边界测试禁止其他模块写 `flows`。新增 `agentflow flow verify [FLOW_ID]` 重放并报告差异，
  不自动修复；存量 Flow 在启动时补一条快照作为起点。任务原文不进入活动正文，只记录摘要。
  设置当前 attempt 不再推进 Flow 的 `updated_at`。不新增表或列，不改 wire、API 或控制台展示。
- Worker 兼容 Amp 私有附件：将允许的附件地址转换为原有文件链接，使用自身 Amp 登录态按需读取，
  经现有 owner 文件 API 和文件页签预览；前端与 controller 保持不变，不增加 Amp 专用显示标记。
  保留 512 KiB 上限、进程写入配额及临时文件清理，不读取 `amp-media-source` 本地路径，
  不公开附件、不缓存图片，也不修改原生历史、游标、数据库或 wire 字段。旧归档通过刷新分批补齐。
- 详情输入统一为向现有 Flow 追加一次 Agent 任务：API、Service 和前端组件使用 Agent task 命名，
  继续复用普通 REVISION 与共享任务编辑器。删除 Service 的 author 参数，会话输入使用固定 user 角色，
  不再保存 owner 邮箱；保留历史请求的幂等重放能力。
- INITIAL、REVISION、ARCHIVE 的任务准备与结果计划构造分别归入对应 workflow 模块；命名跟随 INITIAL，
  answer/revise 的远端核验跟随 REVISION，共用有界读取和计划构造。公共入口保留派发复查、失败批次绑定、
  冻结计划恢复及原子提交，`retry` 的共同生命周期检查不变；不改数据库、wire、结果格式或副作用顺序。
- 推理调用的取消、结算（退避、三次上限、结束原因、worker 避让）、单次尝试与候选 worker 选择，以及准备阶段的
  重试预算改由 domain 纯函数决定。`WorkerStore` 按职责拆开：保留会话与库存，领取与租约归新的
  `AssignmentStore`，推理调用归新的 `InferenceStore`，Flow 执行绑定的读取与释放归 `FlowStore`；
  `JobStore.cancel_jobs` 改名为 `AssignmentStore.retire_queued_work`。`Database` 提供公开的 worker 锁方法。
  数据库结构、wire 协议、worker → Flow → job 锁顺序和对外行为不变。
- Flow 六态的合法转换统一由领域事件决定，运行期状态更新收拢到 FlowStore；元数据更新不再回写状态。
  公共上下文复用事务、锁后重读及轮次/attempt 比较，领取与回收复用预锁事实并保持 worker → Flow → job
  顺序；job 入队只接收当前事务中的单一 Flow 对象，不再隐式加锁。保留结果恢复、合并立即业务归档、
  时间戳及归档证据行为，不改变数据库、wire 或 ResultPlan 格式。
- 共用 Flow 的 job 作废规则与 effects 的计划归属判断，保留派发资格、结果恢复、冻结 attempt、
  归档通知及远程读取后的写入复查边界；不改变数据库、wire 或持久化结果格式。
- 删除控制器旧冻结答复及专用发送状态、旧 failure 评论抑制和普通推理回写 Flow 标题的兼容执行路径。
  answer/revise 仍由 worker 执行，结构化命名、历史决策读取与通用结果对账保持不变；
  不迁移中间状态或自动删除既有数据库列。
- 会话历史返回前由 Worker 收集并登记实际 Markdown 本地文件链接，只替换发送副本的目的地址，
  不增加 `file_refs` 或修改原生历史、Amp 缓存及游标。控制台点击已登记链接后在当前详情按文件名
  打开可切换、关闭和去重的编辑器页签，代码与文本按原文件行号显示，只读行号不进入复制内容；
  支持安全源码/位图预览、错误重试和二进制下载。文件在 512 KiB 上限内完整读取，仅挂载当前文件，
  不缓存文件内容，也不接入会话数据缓存。文件名仅随显示链接片段传递，文件请求仍使用随机 ID。
  显式刷新分批重读旧历史并重试登记，不重跑编码任务。复用既有 owner 文件 API；
  当前两端沿用 main 的 wire26，正文转换不新增历史协议字段。
- 新增 `/console/#settings`，按 Codex / Amp 类型从预置下拉列表选择全局编码默认模型与推理强度；Amp worker
  CLI 升至固定版本 `0.0.1794672034-g01d6fa`，支持 `--model provider/name`。配置持久化到 PostgreSQL，
  owner 同源 API 使用版本检查防止旧表单覆盖，前端保留失败及未知保存结果的草稿并支持回读核对。
  新会话 start 使用 assignment 选择，已有会话 resume 不加模型/模式/强度覆盖；独立 inference/Judge 不变。
  页面仅保留每组模型标题与图标设置入口；支持中等强度的模型默认预选 mid（medium），显式保存后生效，
  已保存的显式强度保持不变；Amp 须先选具体模型才能指定强度。
  worker 独立注册 coding_agent，wire26 须协调升级；新增设置表和 worker 类型列，journal/inbox 不变。
- 固定协议收敛为 `worker.*` / `server.*` 两个特殊 ToolCall 包：每个包由静态类型别名声明一次，方向联合与固定方法集合由此派生，
  执行归属由模型 `execution()` 提供，删除心跳、活性、迟到响应和 `on_rejected` 中按类型或方法名维护的名单。
  畸形响应统一交给原调用方的 `on_rejected`（改为 async），持久项恢复由发送方负责；infer 失败随请求绑定处理。
  新增固定命令只需定义模型并加入本包别名、`routes.register` 和调用方。`routes.register` 与 wire25、journal/inbox 不变。
  接收方不再因畸形持久项或迟到畸形响应主动断开，provision 结果不再刷新 coding 接收期限。
- INITIAL 复用同一次 worker 推理生成标题与描述性分支名，完成后才开始编码，不再为新任务生成 `flow/<id>`。直接处理 `title` / `branch_slug`，实际分支复用已有 delivery 保存，重试与 resume 沿用该分支；无效输出、超时和远端预存分支阻止编码。无需新增分支列、占名索引、回填、wire 消息或协议版本，已有 PR 不重命名。
- 新增 `WorkerRuntime.register_file(path)` 和 owner-only `GET /api/files/{link_id}`：通过现有
  Session/Gateway 登记并读取 worker 本地文件，持久化随机句柄，server 不接收路径。
  保留 512 KiB、文件身份、连接隔离、超时与并发限制；wire25 须协调升级，journal/inbox 不变。
- GitHub 推送凭据准备时保留 Bot 查询客户端，避免 SDK 弱引用导致客户端提前回收、编码任务在下发前以 `RuntimeError` 失败；身份与权限校验保持不变。
- Webhook 冷启动查询 App 身份遇到 GitHub 错误时遵守 `Retry-After` 并退避，新事件不会提前触发重试；等待可取消，未处理 receipt 及数据库线程关闭语义保持不变。
- 同一 PR 的来源分支允许外部 push/rebase/force-push 和目标分支调整，不因历史 SHA 漂移暂停 Flow。revise 编码前安全同步 Git/jj，以实际 fetch 基线校验结果和识别 no-op，保留脏文件、未发布提交、反馈版本及回执恢复保护；过期 Judge context 连同决定重建。wire24 须协调升级，journal/inbox 不变，不自动解封已有 BLOCKED Flow。修复未合并 PR 缺少 `merge_commit_sha` 时读取失败，合并证据仍严格验证。
- Worker 编码 workspace 首次准备时配置当前 App bot 的 Git 作者/提交者，后续提交检查身份并将原有效作者保留为 `Co-authored-by`，包括显式 `git commit -m`。App JWT 核对当前 App ID，从 slug 自动解析并共享 bot login，移除手工 `AGENTFLOW_BOT_LOGIN` 配置；凭据生成、评论恢复及反馈过滤使用同一身份，仍拒绝其他 App 的 bot。后续准备不重写配置。配置按 worktree 隔离，不修改个人全局身份、jj 身份或历史提交；只读 answer 不修改配置。assignment 增加 bot login/用户 ID，wire23 需协调升级，journal/inbox 版本不变。
- Judge 的 answer/revise 统一创建 worker 任务，answer 显式要求只回答、不改码；worker 比较本地提交不变，controller 核对目标 open PR 的冻结 head。复用逐条线程答复和回执恢复，answer 不更新交付提交、不请求再次 review。Judge 上下文仅包含相关 PR、冻结反馈、所在讨论和引用片段，无关大 diff 不再造成 WAIT。wire22 须协调升级；journal5、历史结果和上下文 digest 保持不变。
- Issue 成为可选输入：看板顶栏“新建 Flow”选择授权代码仓库并输入内容，无需 GitHub 事件；
  同时提供 owner-only 创建 API、分页目标清单与管理 CLI。原始任务持久保存并用于首轮、修订和审核，
  无 Issue 时跳过专属来源/关闭指令/归档目标，PR 闭环与停止恢复规则保持不变。
  wire21 使用纯文本 task_content，Issue 输入在准备时拼接最新标题和正文；展示标题异步推理，
  未生成时依次回退到 Issue 缓存标题、PR 标题、Flow 编号。server/worker 须成组升级；journal/inbox 版本不变。
  六态库幂等增加输入列和 XOR 约束；首次创建 NULL Issue 任务后不能直接降级旧程序。
- 控制台详情页使用标准 Tabs 组件，统一标签声明、路由校验与内容类型检查；保留现有外观和按需加载，
  支持键盘导航、面板无障碍关联及多标签横向滚动。
- 测试复用真实 PostgreSQL、Worker 执行、Git/MCP 和双端通信流程，合并重复场景并保留独有断言。
  删除内部仓储/事务状态机替身、全局构造补丁、过期概念清单和无调用方辅助；GitHub 等外部
  服务及明确故障边界继续可控模拟，不改变产品行为。
  Worker/Server 测试改用正常构造和配置校验，删除模拟 workspace 与手工初始化运行时；
  Controller 重连、停止和 inference 并发复用真实交付流程，保留不同故障窗口和资源关闭检查。
- INITIAL 完成校验失败先反馈给原 Code Agent，在同一会话、工作区及原始 Git/jj 基线上最多追加两轮纠正。
  保持 MCP 和 schema 有效，每轮独立复验；命令失败或保留 session 的执行超时可继续诊断。
  会话、任务归属或能力失效及取消时停止，已确认交付不可重复调用或更换 head。
- 已合并 PR 的 Flow 立即提交 ARCHIVED/SUCCEEDED 和唯一归档 activity，不等待原 Worker 在线、
  执行绑定释放、工作区清理或 GitHub 通知；原 Worker 通过既有停止协议确认执行退出。精确停止
  回执、远端结果和已发操作结清后，Control 释放绑定并推进 generation，立即允许位置复用，
  不增加固定等待；下一 INITIAL 由 Worker 独占后清理旧副本，不等待 journal ACK。
  同 Flow 的 resume 仍等待旧绑定释放，库存不授权释放或推进 generation。
  本地 Control 通知复用 jobs/result/effects，仅写 inbox v2，不新增表或 Worker wire 类型；
  权限失败只重试冻结缺项，旧轮/新 Issue owner 的标签受保护，未知通知先查询原 marker。
  修复旧轮本地通知未完成时阻塞 resume 后 INITIAL 调度的问题，保留真实执行和未结清结果的保护。
  完整合并事实的旧积压有界恢复，open 的失败 Flow 不变；不新增旧 Worker ARCHIVE 任务兼容，
  既有历史格式读取及 digest 保持不变。未合并的放弃/调查结束规则保持不变。
  此项替代下文早期“合并后等待清理归档/下一代交回原 Flow”的规则；升级与 v2 回退边界见部署文档。
- Worker 支持不同 workspace 上并行执行多个 job；Flow 与 workspace 双向独占，同 Flow 串行。
  扩充 workers 为 `(worker_id, workspace)` 复合主键，不新增 workspace 表或 Registry；
  默认无仓库 workspace 供推理，仓库库存按 worker 上报限额及排队需求自动补充，配置 3 可正常派发。
  wire20 按具体位置和 generation 派发，分页登记库存与恢复，逐 job 心跳和停止；有界 Session
  队列对有效突发施加背压。journal 按 `journals/flow-<flow_id>.json` 独立保存，不使用 current 指针。
  workspace 不另设状态；占用由 Flow 绑定与 job 决定，停止等待原执行退出，不依赖目录清理或 ACK。
  controller 释放绑定时推进 generation；worker 在接替前核对旧执行，ACK 只结清 journal。
  旧 workers schema 须核对物理身份后显式迁移；旧 Flow 状态迁移只更新其目标结构，不改执行表。
- workspace 补充请求返回关联的成功/失败结果，单仓库目录故障不再关闭共享 worker 连接。
  controller 限制在途请求、按错误分类阻止或延迟重试；真实库存先于结果上报，目录故障修复后重新核验，
  不持久化隔离状态。未知目录仍不收编；临时创建失败重用原位置，不反复消耗额度。
- Flow 采用 queued/running/review/blocked/finalizing/archived 六态，保留现有处理器、事务、ResultPlan
  和 activity 触发器。看板隐藏 finalizing 独立列，Projects 从 Flow 投影。
  Issue/PR 标签沿用原有初始化和 LabelEffect，仅在交付、合并清理节点更新，不新增六态标签同步或重试表。
  状态标签失败保存错误后跳过，不阻塞 PR 关联、交付或归档，也不单独重试；触发标签职责不变。
  未合并关闭进入废弃收尾；归档结果仅 succeeded/abandoned，无 PR 调查可凭结论成功结束。
  收尾等待停止、结果、必要副作用和工作区处置后才释放绑定并归档；失败与未知执行进入 blocked。
  显式恢复开启同一 Flow 新轮次，隔离旧交付/任务/反馈；核验归档前合并的迟到证据后自动更正成功，
  不自动恢复。轮次与归档历史统一写入 activity，删除独立 Round 表及人工更正入口。
  旧 PR、Worker 活动按真实身份标记轮次，未知/共享内容留空；旧四态库需离线预检迁移，启动不猜测旧状态。
  精简迁移中的重复 schema 执行与报告包装，复用测试步骤；保留数据转换、预检、备份和事务回滚。
  跨轮同步、Issue 占用和恢复回滚复用原有测试；字段异常直接验证请求模型，迁移正反例共享准备数据。
- 修复恢复轮次的 Git ref 前缀冲突与 INITIAL 失败提前释放绑定；复用停止清理完成工作区隔离。
  原 Issue 旧评论即使首次补拉或编辑也不进入新轮反馈；同秒/缺失创建时间保守拒绝。
  resume 的持久化重置归回各仓储并保持同一事务；旧库允许迁移尚未创建 Attempt 的新排队任务。
  移除协调器测试替身中复制的归档策略。
- CI 的 Prometheus 与 worker 镜像工具下载增加有限重试和超时，容忍临时 HTTP 504；保留固定
  版本和 SHA256 校验，永久 HTTP 错误及校验失败仍阻止构建。
- 新增通用 `worker.infer` 文本/JSON 推理 Job（wire19），复用现有 Job 分配、结果受理及恢复流程，
  删除独立 Router/Pool。controller 托管仅 infer 的 bub mini worker，合条件时优先；未配置、
  半配、忙或能力不符时选普通 worker。普通 worker 同时提供 execute/infer，无 repo 绑定也可推理，
  复用 Codex/Amp 在初始为空的非 Git 临时目录启动新答案会话；编码与推理各有独立持久槽。
  control 保留 review 校验、决定持久化与 GitHub 操作；推理不改变 Flow 仓库绑定。
  总截止及最多 3 次授权派发跨重启保存，可恢复失败按剩余预算重试，永久错误保守 WAIT。
  耗尽通知与结果终结原子保存，补写失败不重跑模型；可恢复失败的 READY 批次后续扫描可开启新 Job。
  执行记录显示推理 Job 与派发次数，通知继续使用活动账本幂等和快照分页，无新轮询或 GitHub 通知。
  按 Job/token 取消推理并等待回收，不中断同 worker 编码；目录分离不构成原生工具沙箱。
- 修复 review 上下文失效后复用旧推理结果：PR head/base 变化时解除旧推理 Job 关联，
  恢复时核对冻结上下文；相同上下文仍复用已保存答案，不重置活动任务预算。
- 接收端核实旧心跳对应的任务已结束且分配身份匹配后，跳过续租，不再误断共享连接；
  不刷新其他任务的存活期限，随包业务内容仍独立校验和处理，错误身份仍拒绝。
- 编码准备接入现有 Session.watch，慢 GitHub 读取和 capability 签发不再阻塞同连接的推理派发、
  结果、心跳和历史读取；准备完成后仍串行校验并授权下发。停止撤销未下发准备，连接关闭或替换
  等待准备清理；已撤销的观察仍由 Session 保持清理所有权，避免取消与关闭交叉时提前接手。
- 精简推理调用层：移除未使用的 Runtime 实例、重复异常包装与过时测试字段，保留失败归因、
  持久通知和三次尝试预算；纠正 worker 双槽与统一 Job 调度的过时说明。
- Amp/Codex 编码改为连续无新 stdout/stderr 输出才超时，默认仍为 1200 秒；半行、工具
  调用/结果和进度续期，移除 REVISION 外层总时限，保留历史导出和单条 VCS 命令的总时限。
  两后端空闲秒数均要求正有限值。INITIAL 保留安全失败详情和 execution 阶段，controler
  不再误标 Codex/VCS；超时说明具体后端、静默时长与原因，不自动重放未知执行。
- Amp/Codex worker 继承专用运行环境的原生 skills/MCP 和自定义变量，先过滤 ambient
  Flow、Git/GitHub/SSH 认证与父会话身份，再注入当前 assignment 能力。Amp 删除临时全量
  settings、workspace 设置拒绝和固定工具集合上限，仅用原生 `--mcp-config` 覆盖 `flow`；
  修订时以不可连接的 loopback 端口零替换旧 broker（固定 CLI 不支持 `disabled`，会有连接警告）。
  用户权限和 workspace 审批不自动放行，Schema/VCS、Git/gh 凭据与进程监督不变；
  历史导出沿用原生配置。部署文档说明继承范围、自定义秘密脱敏限制及旧 thread 验收边界。
- Worker/server 两端 Runtime 统一持有 Gateway，以同一个 Session 事件入口驱动每连接的
  worker 状态/业务回调与 ServerCallbacks；移除旧 Client/Handler 消费循环，按 `package.method`
  精确注册请求模型与回调；回复按 `reply_to` 关联原调用，worker 不再注册工具名来接收结果。
  通信关闭不取消执行，控制收件与提交/停止证据保持独立；history 与其他 payload 统一 FIFO。
  删除 WorkerClient，主动拨号、认证、退避重连与连接任务关闭等待直接归 WorkerRuntime；
  Connection 接口与 WebSocketTransport 一并归入 worker/runtime.py，删除 transport/client.py；
  WebSocket IO 适配行为不变，进程停机仍等待执行清理后释放 root lock。
  通信层统一使用 message 命名：非控制变体为 WorkerMessage / ServerMessage，共用 message_header；
  完整消息钩子为 on_message / on_message_done，不再引入 frame 术语或保留旧名别名，wire 字段不变。
  结果接纳类型明确分为 AcceptResultRequest、AcceptResultResponse 与 ResultAcceptance，
  分别表示请求、回复及回复数据；不保留旧类型名，server.accept_result 路由与 wire 格式不变。
  Dispatcher 统一把验证错误交给连接业务对象的 `on_error`，请求回调只接收注册模型；
  删除逐方法重复错误转发，保留处理顺序与业务关联校验。
  普通回复由 Dispatcher 按原调用 ID、method 和结果模型关联，匹配后先执行可选 on_reply，
  再交付给该调用的接收函数；删除 worker 状态类的工具回复中转，连接退出只清关联、不取消执行。
  WorkerRuntime 平级挂载 WorkerStateCallbacks 与 WorkerBusinessCallbacks，两者互不持有或调用；
  状态类处理连接与执行状态协议，业务类处理 Flow 工具发送/回复和 worker.history，server 保留 ServerFlowCallbacks。
  删除 Session 查询表、Responder、history handler/busy 队列及混合消息 shortcut；history 与慢回调互相等待。
  Broker 通过配对 Session/Dispatcher 登记临时回复，管理查询 Future、4/64 限额及发送加等待总预算；
  实际关闭及时失败查询，EOF 先排空已收到的回复/拒收；history 不刷新执行存活期限。
  Flow 通过共同 driver 的 before_wait 自行管理观察与退休，授权后的拒收由 Dispatcher 路由回原调用。
  正常终态仍可消费已发工具的迟到回复，stop 撤销关联，旧执行缺少恢复决定时禁止工具重放。
  server 保留 Flow 请求路由，历史任务结果仍可通过持久 assignment 身份核对后接纳。
  工具 Future 仍归执行 owner，Flow 权限和停止检查保持原顺序，未注册工具不会触发业务执行。
  wire 升级为 v17：可关联的 payload 校验失败整批拒收，返回固定两字段 `tool_result.error`，
  无诊断详情；普通 Future 失败后连接继续，关键协议失败保留证据并恢复关闭。
  Assignment 拒绝经 SQL 预启动围栏写入 control 结果并提交后收尾；journal5/inbox1 不变。
  双端需协调升级，无 v16 wire fallback；本次不包含部署、事务 outbox 或 HA。
- 统一 worker/server 协议第二步：Session 接入逐项分派、有界控制 ACK 与原连接 history 关联，
  worker 使用单一业务消费循环；终态 `[T,A]` 在应用提交后接纳，停止 `[R,B]` 仍需真实凭据与 effects 收敛。
  接入 journal5 / inbox1 持久读写、已知旧格式只读转换和来源 SQL，移除旧 wire 调用与内联 journal 模型；
  保留原执行 Task/Future、binding、摘要和 tool ledger。v15/v16 需协调升级，新格式写入后不可直接降级；
  Runtime 对称装配、可靠领域事件/outbox 与部署不在本次范围。
- 统一 worker/server 协议第一步：wire16 结构采用顶层控制与 typed call/result 列表，
  区分帧 ACK、reply_to 与稳定业务身份；定义 journal5、ResultInbox v1 及严格旧格式只读 decoder，
  保持 terminal/stop 摘要和既有持久证据。运行时、存储 IO 和调用方迁移留在第二步；
  当前为不可独立运行、合并或部署的 draft 中间态，不以结构测试代替全链路验收。
- Worker 与 server 共用进程级 `Gateway`，统一 peer/session 登记、替换、路由与通信关闭；
  server 多 worker，worker 至多一个 server。删除 WorkerGateway 和 Broker 的独立连接表，
  接入函数负责认证/首帧，WorkerHandler 保留业务；无 Endpoint/Run 中间对象。
  重叠替换只发布最新连接，进程退出等待所有已持有的 Session，停止期间的迟到拨号不能借用执行。
  server 关闭已断开的 socket 视为正常完成，不再因此拒绝后继连接；其他关闭错误继续传播。
  保留 WorkerExecution、journal 与 Flow binding 的所有权、wire v15/journal v4 和结果/停止提交语义。
- Worker 与 server 共用连接级 `Session`，统一单 reader、有界执行 FIFO、串行发送与临时查询关联，
  删除原 WorkerConnection、Broker pending 表及 Client 查询分流任务；慢工具、结果应用和停止清理
  期间仍能查询历史。保留全局/单连接配额、超时和 epoch 隔离，发送前检查工具是否已取消；
  关闭只回收通信，不取消执行或释放 binding。wire v15、journal v4、数据库和结果/停止 ACK 不变；
  公共 Gateway、envelope 和 outbox 留待后续阶段。
- Worker 执行生命周期移入进程级 `WorkerExecution`，持久状态明确为 `ExecutionState`；
  替换整个 Client 不取消或重复执行，工具调用保留原 call_id 与等待者，离线完成先落盘再重放。
  显式停止清理不受断线取消，Runtime 等已拥有的子进程清理结束后再释放根锁；
  保留 wire v15、journal v4、digest、ACK 和未知旧执行的恢复限制，未引入公共 Session/Gateway。
- Worker 发送工具请求前再次检查等待状态，跳过借出后已取消的请求，避免废弃调用阻塞后续工具或终态；
  已发送调用仍先消费匹配回复，Future 的创建与完成继续由执行所有者负责。
- 修复详情会话从底部向上滚动时的内容反复闪烁；分组与工具配对不再依赖挂载范围，
  已挂载行按普通流衔接并统一保留阅读锚点。工具／操作组点击展开、整组离屏收起；
  大跨度跳入未挂载区域仍可能短暂留白。
- 修复长折叠组持续自动读取历史、刷新回填时丢失可见组展开状态，以及重进会话页签后的
  阅读位置偏移；折叠组不再增加显示行时可手动继续读取，页签返回仍默认折叠。
- Worker 可直接读取 journal v4 中上一代协议 v14 的结果和停止回执，保留身份、摘要和工作区归属；
  读取只在内存转换，正常 ACK/状态保存时写为 v15，无需手工清理。不放宽网络协议，也不兼容 v3/v13。
- Worker 发布核验复用运行列表返回的成功 attempt，删除重复的运行详情请求与 `ReleaseEvent`
  包装，直接返回已核验 SHA。保留固定 attempt 的发布步骤与当前 main SHA 核验，
  成功路径从 4 次 API 请求减为 3 次。
- Worker 安装后的 CLI 核验以新进程退出码为准，删除帮助文本中的 `--update` 匹配、ANSI 清理及专用测试配置。
- Server 队列不再因未完成的独立部署或关联终态事件直接退出消费者；由部署层拒绝冲突镜像，
  单个事件失败后继续接收，同镜像可以续作。保留停旧操作优先恢复和授权一致性检查，
  删除操作记录中重复的列快照逐字段校验，保留字段存在、候选输入身份和真实列检查。
- Server 队列消费者 `run` 固定部署，移除 `--apply` 参数、消费事件的预检模式及
  `checked` 状态，直接部署 CLI 仍可独立预检。首次部署只取一次列快照，保留恢复时刷新及并发保护。
  发布解析保留首次 main 检查，删除镜像 manifest 核验后的二次查询；不因期间的新 push 跳过已核验镜像。
- Server 部署测试删除 Flow/job/drain 构造和历史负向断言，仅列兼容检查使用真实 PostgreSQL。
  队列 CLI 续作用例直接入队，签名 HTTP 由事件测试覆盖；保留停启顺序、报告权限、密钥隔离和故障恢复检查。
- Server 独立监听仓库 Workflow runs Webhook，验签后原子持久写入主机 JSON 队列，
  由单消费者核验发布并部署，不要求更新器直连业务 PostgreSQL。
  同镜像可在检查、缩零、删旧、启动和 Ready 结果落盘中断后直接续作，已 Ready 不重复停启；
  候选 Pod 按固定归属/UID/输入复用，Kubernetes 写入响应丢失按实际状态核对，拒绝冲突与版本回退。
  保留删列检查、正常停旧启新和普通恢复；无全局暂停、Worker 门槛、备份或自动回滚。
  三个 Server 脚本集中到 `scripts/server_update/`，直接复制，不提供安装器或工具自升级。
- `agentflow worker --update` 自动查询最新已核验发布，在原有可信 uv Git 安装中更新包及依赖，
  新解释器核验 revision、导入路径、CLI 和依赖后退出，无需指定 SHA。
  安装级锁保护共享安装的普通 Worker 与更新，不创建新环境、版本目录、源码跳过分支或后台服务；
  操作者先正常停止旧进程，成功后按原方式启动，保留身份、root、journal 和认证。

- Amp 编码适配层明确命名为 `amp_agent.AmpCodingAgent`，公共进程调用层改为 `amp_process`；
  同步运行时、历史查询与测试引用，不保留旧名称别名，行为及配置不变。

- Amp 脱敏只解码 JSON 字符串字面量，已解析的工具载荷直接遍历并一次序列化，避免普通数字或
  括号文本触发 JSON 解码上限，并保留孤立代理码点的转义。续跑复用共享 SessionId 校验；
  删除重复的分页条数与输出长度检查，缓存、消息数预算和协议版本不变。

- Amp 脱敏继续检查 JSON 解码后的字符串和键，覆盖转义换行后的外部 token、嵌套工具载荷及
  结构化最终答案；沿用同一凭据规则，保留非敏感 JSON 的原始格式和普通路径。

- 修复 Amp JSONL 中合法 Unicode 分隔符导致的误拒收；历史与诊断统一过滤 `sgamp_` 等凭据，
  初始化前失败保留有界脱敏 stderr，仍不自动重跑。控制侧 worker 历史查询延长至 30 秒，
  为 20 秒 Amp 导出及进程清理留出预算。

- worker 取消后清理未提交修改和未跟踪文件，将原 copy/worktree 归还空闲池，保留目录与
  ignored 缓存；回收完成后才发送停止凭据，清理失败不释放控制面绑定。沿用原停止消息、
  protocol v14 / journal v4 / manifest v1，不增加字段或整目录删除。旧停止重放仍核对下一
  任务，已 dispatch 却缺 journal 时明确失败且不重跑，避免空等。入口优化见 #108。

- worker 可保持默认 Codex，或以 `AGENTFLOW_CODING_AGENT=amp` 选择固定版本的 Amp CLI；Amp
  单轮超时为 `AGENTFLOW_AMP_RUN_TIMEOUT_SECONDS=1200`。worker 镜像固定安装
  `0.0.1792555249-g702cd1` 并校验官方 Linux x64 SHA-256，serve 不安装 Amp。部署示例说明
  专用持久 HOME 的原生登录/可选 `AMP_API_KEY`、逐轮 GitHub App Git/gh 凭据、原生历史快照
  的滞后可能及未知续跑不自动重跑；镜像 smoke 只检查 CLI 启动和角色边界，不构成真实模型或
  GitHub 闭环验收。Amp 会话查询在取消回收合同上递增为 protocol v15，沿用 journal v4 / manifest v1，
  支持外部追加与公开块分页；错误 result 即使
  CLI 退出 0 也失败。取消先 SIGTERM，再升级清理捕获到的独立子进程组，仍依赖外部隔离。

- worker 自动 clone 缺失/空 seed；每次编码使用 assignment bot 的临时 gh 包装、独立配置与
  隔离的 Git helper，INITIAL 的 MCP/最终远端核验也使用当前 token。执行位置按 worker/仓库
  复用一个完整副本并以临时 Git worktree 溢出，总上限默认 2，可用
  `AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT` 配置；归档按持久位置/代次释放，保留温热缓存，
  拒绝覆盖异常或未知目录。worker 镜像安装 gh。protocol v14 / journal v4，旧目录不自动接管。

- serve 后台自动发现 GitHub App 已授权的非归档仓库，补齐三个配置标签，保留已有名称、颜色与描述。
  未建齐或检查失败每 300 秒检查，确认齐全后每 24 小时复查并补回缺失项；只在内存缓存成功检查，
  重启后重新扫描，不新增数据库表或维护机制。支持分页、自定义名称、并发创建核实和停机取消，
  运行期间尊重 Retry-After，初始化不阻塞 readiness。已有触发标签的大小写不影响触发/取消。

- 受阻 Flow 的概览提供「重试」，复用现有安全重试，保留停止确认、结果对账及归档绑定限制。
  请求未执行或被拒绝时显示原因；受理后刷新真实详情与分组，不承诺任务已运行。
  重试与展示归档互斥；响应丢失时提示先刷新核对，不自动重复提交，切换 Flow 不受旧响应覆盖。

- 会话连续同来源、同作者消息共用头像与作者栏，Worker 分组保留执行和会话归属边界，
  来源信息、正文分页与编辑差异独立保留。正文支持安全的 Markdown/GFM 渲染；原始 HTML
  保持转义，图片显示为链接，工具输出与 diff 保持原文。代码块在可用宽度内自动换行，
  保留缩进、换行及完整文本，避免窄屏只显示长代码的一部分。
  相对链接与图片地址按消息原始来源解析；脚注和回链在各自消息内定位，不覆盖会话路由。
  脚注回链保留引用点的键盘 Tab 顺序；标签与重复引用的 ID 不再冲突，确保回到正确引用。

- 修复 CI 工作流名临时查询失败后无法恢复：允许恢复结果形成新版本，重复读取仍去重。

- CI 检查活动使用产生检查的 `app.name` 显示作者，并在紧凑活动栏显示
  `{workflow}: {job}: {status}`，保留每条检查的摘要与来源入口。工作流名按 Actions suite
  身份读取，同页去重且共用 2 秒补全预算；名称暂缺时显示“未知工作流”并保留原状态，
  来源明细记录原因，后续刷新可重试。工作流名称补全需要 GitHub App 的 Actions read 权限。

- 控制台支持 cancelled Flow 手动展示归档：概览提供归档按钮，持久移入「已归档」并标注
  「已取消 · 已归档」，保留取消状态与全部历史；搜索、计数及侧栏同步更新，失败可重试。
  owner 同源 JSON 写入口不创建清理任务、不改变 GitHub 或 Worker，也不跳过停止确认与结果对账；
  投影重建和服务重启保留记录，现有安全重试恢复运行时自动清除展示归档。

- 会话中的标签等空事件改为紧凑动作摘要；GitHub 评论末尾的 effect 标记不再进入展示正文、
  字符统计和编辑差异，保留原始归档及去重标记。长正文统一为单套分段导航，支持跨预览
  继续读取、失败重试及 Unicode 阅读位置恢复，按钮使用低强调样式。
  连续 Agent 输出减少重复身份与来源，去除 `message` 等内部类型标题；连续工具调用和
  结果汇总为一条可展开短栏，详情按 call_id 将结果合并到对应调用下，保留调用顺序，
  工具名与命令/参数同行、结果使用引用块，去除 ID 与结果标题；不跨用户轮次或会话配对，
  无法配对的结果仍可独立查看。
  手机详情阅读时收为单行头部，保留正文位置。
  补充 502 后跨页签重试回归；手动关闭 PR 后线上 502 的根因仍待部署端请求与日志核查。

- 修复关闭 PR 后仍显示 awaiting_review：从 GitHub 原始响应显式校验完整 PR 事实，
  避免 SDK 生成模型遗漏 merge_commit_sha 导致对账失败。“已完成”列改名“已归档”，
  关闭且未合并的 PR 同列收纳，注明“已关闭 · 未合并”，保留交付绑定供重新打开后对账，
  不误报成功；归档查询与计数保持一致，启动时刷新旧阶段投影。
  GitHub 无事件 ID 的 cross-referenced 时间线使用引用来源身份与发生时间建立稳定键，
  修复 issue.timeline 同步异常；提交列表上限和线程缺少变更时间仅保留在来源明细，
  不再作为可通过重试恢复的告警。上述问题已本地复现并修复，尚不能归因最初的线上 502。

- 控制台详情根据任务、结果和交付事实显示具体原因与下一步条件，区分准备/校验重试、执行恢复、
  GitHub 写入失败和归档；旧任务未完成写入不会被新排队任务遮住，关闭 PR 保留重开与对账要求。
  不新增状态表或写入口，不暴露内部异常、路径和凭据。

- 修复控制台同步与阅读恢复：Worker 重连和归档发布统一锁顺序；同步批次失败或取消后回收全部任务；
  NUL 文本可见转义并记录来源信息，避免阻塞后续归档；来源缺口跨页及增量读取保留。
  临时缺少 Worker/会话单独记录为可恢复的不可用原因；失败清理遇到重复取消仍等待数据库线程退出。
  会话文件缺失/暂不支持按会话身份记录，重新读到该会话后可恢复；旧的临时限制重新扫描后清理，真实截断提示保留。
  同一会话的覆盖缺口跨页保留，只有从会话开头完整重读且全程可读后清除；扫描进度持久化并区分会话与 Flow 分页边界。
  跨页回归通过来源查询和后续同步 claim 验证覆盖状态与检查点，减少对内部存储结构的依赖。
  Worker 来源汇总使用主来源的最近成功时间，并优先显示当前连接错误，历史会话仍参与覆盖缺口判断。
  时间线刷新后重置线程回复分页，缓存中的分页错误切换页面后仍可重试。

- 控制台状态图标参考 macOS 窗口按钮配色：排队灰、执行蓝、待审黄、受阻红、完成绿；
  看板、侧栏、详情及来源同步状态共享色表，保持圆点形状和状态文字。

- 控制台创建/更新时间分行显示，移除“已加载”数量；修正会话头像、作者/来源文字与侧栏状态点对齐。

- 会话活动移除历史版本按钮及重复正文列表，改为按需展开/收起的“已编辑”文字提示，
  展示与上一内容版本的红删绿增 diff；未编辑、仅元信息变化及删除标记不误报。
  比较固定归档版本、使用完整文本并限制计算预算；后端一次返回完整 patch，前端使用
  react-diff-view 展示单栏行号与行内高亮，每次最多挂载 200 行，窗口切换无需重新请求。

- Web 控制台接入真实只读 API，移除生产 fixture：新增仓库、Flow 列表/详情、执行记录、
  时间线、历史版本和正文分页；owner Access 同时保护页面、静态资源和 API。
  按 flow_id 永久保存观察到的 GitHub/Flow 版本，删除只追加标记，早期交互明确标识；
  维护事务一致的当前状态投影，共用 Projects 阶段规则，时间线采用已提交快照和显式刷新。
  webhook、业务事实和 Worker 连接/session 事件排队来源同步；Worker 会话主动分页查询，
  保存展示正文及工具摘要/定位，持久检查点、幂等、重试和限流恢复不依赖全量定时扫描。
  前端保留有界窗口/缓存、正文续读、临时阅读锚点和失败重试；个人阅读状态推迟至 #88。
  Node 构建资源进入 wheel/sdist/serve 镜像，运行 serve 无需 Node；补充 PostgreSQL、HTTP、
  浏览器与安装包验证。真实 GitHub App 全来源回填、Access 登录/MFA 和目标部署仍待验收。

- 增加只读 Web 控制台前端预览：五列 Kanban、筛选搜索、独立详情、可折叠 Flow 导航，
  GitHub/Agent 混合活动样例支持下滑加载和末尾分界线刷新。当前仅使用本地 fixture，
  不修改或连接后端；接口、GitHub 聚合、鉴权托管需求记录在 GitHub #85。
  前端采用 React、TypeScript、Vite、Tailwind CSS 和按需 shadcn/ui 组件，保留已确认布局与交互；
  新增独立前端检查，Python/Docker 打包排除本机 npm 依赖和预览构建产物。
  正文统一为 16px，桌面/手机详情保持固定头部和独立内容滚动；查询合并为 GitHub 风格单框，
  支持组合条件、统一建议、输入法安全提交和 URL 恢复。长列表每窗口最多挂载 60 条，
  长正文/代码分段浏览，会话缓存有界淘汰并可回读旧历史，保留折叠、阅读段和键盘焦点。
  看板按窗口可用高度自适应，五列独立滚动、列标题固定，返回看板恢复各列位置与卡片焦点。
  修复手机导航折叠分组后的焦点回绕，收紧关键进展类型并独立状态展示目录；
  新增 Playwright 浏览器回归及 CI 检查，覆盖窗口化阅读、看板返回与缓存淘汰回读。
  修复虚拟列表尺寸测量期间强制同步渲染引发的 ResizeObserver 循环告警，
  浏览器回归同时检查 window error 事件与页面异常，防止行为断言通过却遗漏调度错误。

- 用户会话 API 改为 Cloudflare Access JWT 验签和单 owner 邮箱授权，删除共享 Bearer Token。
  Control 有界缓存/轮换公钥，取钥失败时保守拒绝；Worker/Webhook/metrics 认证保持独立。
  提供 GitHub 登录、MFA 和独立管理域名部署说明；真实 Access 环境验收仍待完成。

- Persistence 的业务 SQL 归 Flow/Delivery/Job/Worker 功能仓储，Store 显式持有各仓储实例；
  独立 Database 上下文提供共享连接、事务、时钟和共用锁，功能仓储只依赖该上下文。
  完整 schema 集中初始化；事件审计归 Webhook、drain 归 Worker，Projects/Webhook 使用统一入口。
  注入时钟覆盖创建和更新记录；Projects 局部更新字段有明确类型，事务退出后的功能对象拒绝继续使用。
  服务接收 Database 并自行创建所需仓储，业务调用使用 `self.flows`、`self.jobs` 等；
  Runtime 管理共享数据库的初始化和关闭。Store 的整组仓储入口用于 CLI 运维、live smoke 和测试。
  跨仓储事务使用 `repository.using(tx)` 显式绑定同一连接，普通实例保留自己的连接范围。
  Webhook 重放、生命周期辅助、CLI/live smoke 和测试装配同步迁移。
  Runtime 统一初始化工具、effects、结果应用与 conversation broker；服务删除仅用于初始化
  下游对象的仓储参数，并删除全部 51 个仓储构造参数及旧调用方的批量转发；
  Gateway 直接使用工具和结果应用。Webhook 在 receipt 事务内直接构造路由与控制服务，
  删除两者的 `using()` 及手工仓储重绑清单，通知和 hook 继续在提交后执行。
  删除被真实数据库回归覆盖的旧 RetryStore 内存测试，保留无失败任务时默认 INITIAL 的断言。
  跨表提交、锁顺序、数据库和持久消息合同保持现状。

- Control 内部直接依赖具体配置、仓储与服务，删除 12 个 Protocol 和 coordinator 的工具/结果转发；
  停止操作由 Gateway 持有的 StopStore 执行。API 显式接收 runtime，配置在实际入口构造；原始 socket 与接收泵连接
  分别表达传输和消息处理边界，派发授权、结果互斥、恢复及 ACK 规则保持现状。
  CLI 禁止 Uvicorn 覆盖 runtime 的日志配置，保留异常与查询参数脱敏和结构化 JSON 输出。
  控制服务端迁入 `app/controler`，按 `events/workers/workflow/review/reconciliation` 归组，
  根目录拥有 API、`ServerSettings` 和 `ServerRuntime`；内部导入及 Judge 进程入口同步迁移。

- GitHub 写入拒绝统一依据真实 HTTP 或未发送证据，GraphQL 部分 mutation 的合成状态码
  保留诊断用途，不据此清除写入不确定性。PR 创建回执唯一性规则由结果合同统一。
  启动恢复删除恒为零的计数；RevisionTask 直接拥有字段，CLI 控制端导入归对应命令。
  数据库、协议版本与任务 JSON/Schema 保持不变。
  逐项审查全部测试，删除无生产路径的异常与重复参数；补回 INITIAL 重试和 GraphQL 仓库改名覆盖，恢复夹具使用真实流程状态。
  常用和轻量依赖改为模块级导入；仅保留循环依赖、角色隔离及配置实例化入口，测试合并重复导入。

- 审查上下文的普通评论与 review 正文复用 `RemoteFeedback`，删除多来源 REST 讨论
  读取入口；每类单次读取 21 条并保留前 20 条，review 使用实际更新时间。空作者
  保留在批量中供上下文展示，持久反馈扫描继续跳过。文件和 inline 片段使用 SDK
  已有类型，明确处理文件可选字段的 Unset；完整线程仍使用 `ReviewThread`。

- GitHub 反馈读取统一 GraphQL：`fetch_threads`、`fetch_comments`、`fetch_reviews` 使用
  原生游标和可指定的批量大小，统一返回不可变 `Batch[T]`。thread 同请求携带首批评论及
  独立评论游标；持久扫描进度收归 control，删除旧 Page 类型和混合查询接口。
  评论事实改为嵌套 Batch，不读取旧评论列表或旧扫描状态；完整覆盖和 resolve 校验保留。

- GitHub 按 App、Installation、Repository、Issue、PullRequest、ReviewThread 和 Project/Item
  组织为不可变资源；查询返回新实例，已承载状态的更新返回确认字段改变的副本，使用标准序列化。
  控制层按持久身份绑定资源，分页上下文加工收归 control，删除 GitHub/Projects 协议和旧 client 入口；
  每种资源使用同一个模型承载事实与操作，删除平行的 Snapshot/Status 类型；列表和持久化恢复使用同类资源，
  私有父绑定及 SDK 认证不进入 JSON，worker 离线解析不加载 SDK。保留原 JSON 字段顺序、逐操作重试与响应丢失恢复。
  统一未知字段声明，PR 私有工厂直接生成资源；错误边界改为上下文管理器，删除操作回调与 lambda。
  原生客户端复制配置隔离写入重试，文件与讨论分页收归 PR 的异步迭代方法，review context 只保留审核加工；副作用复用已绑定资源，删除重复测试与替身查询转发。
  评论分页直接绑定 Issue/PR，review 反馈和线程单页请求由 PR 方法实现，删除独立转发函数与多余的纯模型延迟导入。
  资源、分页结果和错误类型集中由 `app.github` 导出；SDK 仅在实际构造时加载，包外导入统一使用公开入口。
  线程读取显式绑定持久 PR 身份，冻结上下文直接使用查询返回的资源，清除旧双模型的重复赋值。
  线程查询直接生成最终资源，根身份校验覆盖全部评论页并统一转换远端错误；去除集合回取和冗余可空分支，更新测试契约及命名。
  控制测试显式启用资源替身，删除全局自动安装、重复 App 操作接口及动态分派；原生 SDK 测试继续直接验证真实资源方法。
  评论、反馈页、ref、凭证、合并事件、Project 绑定配置与目标数据按概念归属移入 GitHub 包，统一导出错误和重试计时，删除旧 domain GitHub 模块及共用事实基类。

- Control 的批次 SQL 收回 ReviewStore；评论统一明确拒绝的判定，保留各自的事务授权。
  PR 身份核验及生命周期提交集中到 lifecycle，实时结果和后台恢复共用已有 ResultApplication
  及逐 job 互斥。保留现有数据库结构、消息协议和响应丢失后的只读恢复语义。

- RevisionTaskResult 直接拥有 batch_id 和 feedback_refs，删除未独立使用的 ReviewResult
  父类；字段约束、JSON wire、schema 和协议 v13 保持不变。

- Assignment 准备业务统一由 coordinator 完成，直接构造既有消息；签发后复查未启动状态、
  token/epoch、租约和 delivery。gateway 保留心跳、取消清理和发送前授权，读取重试与签发失败政策不变。

- CodingAgent start/resume 显式接收当前 Flow 目录，CLI 与进程目录保持一致；删除 context.cwd
  和未使用的 push_repository，VCS 只接收 push token。flow MCP 按当前 endpoint/token 配置，
  缺少 endpoint 时显式关闭，覆盖修订 resume 与 fallback。

- 编码审计以 jobs 的持久结果、digest、接收/应用时间及 revision invocations 为来源；停止
  写入 codex_runs，新库不再创建该表或索引。已有旧表和数据保留，外部 SQL 消费者需迁移；
  接收/应用时间不表示真实进程执行时间。

- 历史文件查找优先活动目录，找到即返回；移除重复文件报错、候选路径重复检查和 3 秒
  遍历计时，保留条目上限及打开文件时的访问校验。

- worker 历史查询只接受单个 session ID、cursor 和 limit，移除 SessionRef、HistoryCursor；
  control 负责 Flow/Attempt 归属和跨会话分页，每个 HTTP 页查询一个会话。旧游标返回 409，
  需重新加载；wire protocol 升至 v13，control/worker 须同步升级。

- worker 按 execution、transport、state 归组；同步模块引用与运维脚本，运行入口、消息协议和持久化格式不变。

- worker 进程内提供单任务 HTTP MCP，仅开放 open_pr；Codex 注入 URL 和临时 Bearer，移除 STDIO 子进程与 Unix socket 桥接，复用既有 PR 交付链。

- 历史查询消息分流、并发回复及连接结束清理归入 WorkerClient，删除 HistoryConnection；历史读取组件和 WebSocket 消息格式不变。

- WorkerSession 统一当前任务、持久化状态、结果归档/恢复与 Codex 历史查询；替换 WorkerJournal，保留既有 journal 格式和协议。

- 统一编码执行、结构化回复与任务结果的类型名称；保留首次/修订结果区分，序列化字段和执行行为不变。

- triage 作为 control 内的反馈批次前置判断，仅 REVISE 创建 worker job；删除独立 triage job、
  领取 token、本地任务恢复和结果契约。复用冻结批次、工作流事务与现有 coordinator；
  worker 不再执行 triage 或加载 bub/Judge。Judge 密钥迁到 serve；wire protocol 升至 v12，
  升级前排空旧 assignment、结果及 journal，再同步升级 serve/worker。共用安装依赖仍包含 bub。

- serve/worker 的配置类和进程级实例分别放入各自 config 模块，直接继承 BaseSettings，实例首次访问时创建；删除公共配置模块，启动入口继续显式传入 Runtime。

- 新增按 flow 查询 Codex 会话的 control API，通过现有 WebSocket 请求原 worker 按需读取历史；
  支持角色、工具调用关联、游标分页和独立 Bearer 认证，不新增会话队列或持久化。
  wire protocol 升至 v11，control/worker 需同步升级。持续接收器保证 control 准备任务、处理工具
  和应用结果期间仍可分流会话响应，避免已返回的历史被阻塞至查询超时。

- 按职责整理 domain/contracts/persistence/github/control/worker/telemetry 包，更新导入与部署入口；
  分离日志和指标，worker 启动不再间接加载数据库模块。CLI、数据库 schema 和网络协议保持不变。

- 精简内部结果应用与 CodeAgent 契约：仅按 job ID 应用持久结果，executor 负责严格解析
  原始 agent 输出；删除 AgentRun.output 与 SettleScheduler，统一插件异常隔离和重复配置字段。

- 修复公平领取时非候选 worker 替其他 worker 持锁造成的双空结果；候选无锁读取，
  仅锁请求方并复查 epoch、在线状态、空闲槽位及 drain/binding，增加确定性并发回归。

- WorkerGateway 的 stops 参数改为 execution_control，接口改为 WorkerExecutionControl，明确派发授权与停止控制职责。

- 未部署阶段统一到当前完整 schema、wire protocol v10 / journal v3；删除历史迁移、旧任务/effect
  与升级分支，交付结果字段改为 delivery_receipt，上下文共用当前 PR 模型。旧开发数据不自动转换；
  首次运行使用新数据库与 worker root。同版本恢复、重放、摘要和并发保护保留。

- 精简重复测试与 worker 替身，保留真实事务回滚覆盖；v9 回执兼容测试改用固定数据和摘要基准。

- review 标签更新与旧账本重放改为增量操作，保留用户标签；统一 PR 远端读取与交付回执类型，
  保持 v9 JSON、终态摘要和冻结上下文兼容。worker 显式要求持久 journal、身份及停止控制，
  tool caller 按执行传入；移除闲置 ReviewItem CRUD、webhook handler、sandbox/dispatch 接缝及重复 VCS 字段。

- 统一线程完整读取与持久分页的评论/回复 64 位 ID、线程解析和 GraphQL 游标校验；
  保留快照请求预算与分页片段的保守完整性，避免相同评论在不同读取路径产生字段漂移。

- 将反馈批次与租约恢复决策提取为纯规则；Store 保留并发 fencing 和原子写入，补充回执竞争与回滚测试。

- 将 INITIAL 交付校验提取为共享模块，解除 results/effects/lifecycle 循环依赖，并增加依赖边界回归检查。

- M5 F8：增加 systemd 示例、维护/冷备/轮换 runbook、10 条 Prometheus 告警及测试，
  提供隔离 PostgreSQL dump/restore 演练与完整性校验；复制 root 的活动恢复仍明确阻塞。

- M5 F7：增加零副本起步的 Kustomize base、独立 schema Job、RWOP worker PVC、内部 TLS
  和可选 Cloudflare overlay；新增有界 DB readiness 与 worker 本地探针，集群验收待环境。

- M5 F6：协议 v9 持久停止请求与 nonce 凭据、取消确认前保留 binding、丢失 ACK 重放、
  只读核对已发送 effects；持久 worker drain 允许原 Flow 收尾，补齐 SIGTERM 接线。

- M5 F5：增加字段白名单日志、独立 bearer 鉴权的内部指标和后台只读 PG 快照；采集故障
  保留旧值并暴露陈旧度，重放不重复累加持久执行统计。默认关闭 metrics。

- M5 F4：增加非 root serve/worker 镜像、TLS Compose 部署、可选 Cloudflare profile 与
  镜像构建/候选 digest 验证发布流程；本地无 Docker，实际构建及真实任务验收待 CI/环境。

- M5 F3：增加默认只读的真实闭环验收工具、显式测试 Issue 创建和结果未知保护，
  记录同一 Flow/PR 的修订 head 与归档事实；真实模型/GitHub 矩阵仍需运行环境。

- 修复 M5 Webhook 退避越过取消：同仓库按持久接收序号消费，阻塞项保留顺序。
- M5 F2：Webhook 在 202 前持久入库；业务转换与 inbox 完成同事务，支持重启重放、有限重试、
  blocked 诊断/重试、请求体限额及完成数据保留清理。旧 events 状态不明时保守阻塞。

- M4 收尾：PR 重开时持久退休已有反馈版本的强信号授权，超过单批上限、WAIT、空正文和重启
  不再绕过重新分诊；新反馈版本仍可正常授权修订。补齐 OPEN 轮询与限流退避跨重启回归。

- F9 返修：Projects 明确拒绝的建卡请求可恢复重试；已知归档结果等待通知时不再误标 Blocked。

- M4 F9：独立持久 Projects 状态投影，支持分页、响应丢失核对、版本竞争、退避及 CLI 诊断/重试，不阻塞归档释放。
  恢复验证覆盖已有归档卡片发现、人工恢复和跨重启 retry，复用原卡而不重复 add。

- M4 F8：可选组织 Projects v2 配置、只读目标校验、分页 item 读取及独立 add/Status API。
  阻塞返修：分页显式包含归档和非归档卡片，避免误判不存在后进入不确定建卡状态。

- 保留 CLOSED PR 的失联执行现场，重开前清理重新入队的旧任务，并保留查询期间到达的对账提示。

- F7 返修：永久准备失败也隔离旧领取者；耗尽保留根因；结果核验持久退避并遵守 Retry-After。

- M4 F7：尚未派发的只读 GitHub 准备支持持久有界重试，默认 5 次连续失败、15 分钟窗口；
  同事务保存退避与原 worker/token/epoch 条件重排，不消耗 revision_cycles。过期窗口不再读取，
  慢重试读取按剩余时间取消；成功后清预算。上下文/线程候选只在整轮成功后冻结，SDK 准备期读取
  不再叠加自动重试；CLI 显示准备诊断。签发凭据和模型执行保持既有失败语义。
  阻塞返修：执行中 flow.open_pr 的 ref 读取恢复 SDK 重试，持久准备/核验保留单次读取。


- M4 F6：未合并 PR 关闭或确认 head/base 漂移后暂挂原 delivery，保留 worker/repo binding；
  退休排队意图，旧结果/已发 effects 只收尾事实。生命周期 webhook 提前唤醒新鲜查询，
  重开须等待旧执行/结果收敛并核验原基线或冻结 worker 交付；反馈重新 triage，retry 不绕过暂挂。
  阻塞返修：CLOSED 缺少 journal 时保留原执行和结果入口，现场恢复后可重新打开 PR。

- M4 F5：持续扫描 PR Review 线程，包括已 resolved 线程内的新反馈；每次一个有界 GraphQL
  页，分别保存线程/评论 cursor，重启后续扫。页内容与进度原子提交，版本边界保护并发 webhook；
  人工状态只记录事实，不调用 reply/resolve/unresolve。缺失节点的扫描保持 incomplete。
  返修处理真实 SDK 的嵌套 NOT_FOUND，使缺失线程不再困住外层扫描。

- F4 阻塞返修：空正文不能挡住有效反馈；同正文的命令停用状态正确持久化。

- M4 F4：Issue/PR 评论和 Review 正文按有界页持久对账，页内容与 continuation 原子提交；
  周期复扫捕获编辑，查询前冻结版本序号避免覆盖新 webhook。旧命令不执行、不补造强信号授权，
  页面缺席不推断删除。`flow show` 展示各来源的进度、失败和下次重试。
  返修限制单批输入并自动推进积压，保留授权提交信号与排队编辑；命令编辑失效旧意见且允许后续恢复。

- M4 F3：持久 PR 对账补偿漏失的合并 webhook，复用同一合并事务和归档入口；保存检查
  deadline/成功时间/错误，支持重启、分页、有限并发和 Retry-After。旧快照不能回退新状态，
  历史终态 Flow 只记录合并事实；`flow show` 可查看对账诊断。
  返修关闭 PR 读取的 SDK 内部重试，保证限流 deadline 先持久化。

- M4 F2：lease、settle 与网络结果恢复分别调度，结果按有界页和固定并发恢复；持续新增结果
  不会阻止旧 pending 结果再次被扫描。保留同 job 的实时/恢复排他和原 worker fencing。
  新增结果恢复并发与批次配置，默认 4 / 64；shutdown 等待恢复池退出。

- M4 F1：同秒远端观察与迟到 webhook 的重复转换按版本历史核对；已出现过的转换及无法
  定序的多后继编辑保留待核对，不再在正文回退后复活旧反馈。新鲜观察可继续推进，较晚
  时间戳的真实编辑不受影响；覆盖重启、回滚、跨连接并发和删除终态。
  返修补齐观察跳过中间版本和直接 webhook 冲突后继的覆盖。

- 修复归档评论发送前的本地认证失败被误判为未知结果：恢复凭据后可重试原结果，已有不确定
  发送记录仍仅查回执。状态写入停用 SDK 内部重试，保留读取（含标签预检、只读 GraphQL）和 push token 签发的有限重试；
  resolve 成功后的确认查询失败保留待确认记录，持久恢复遵守 Retry-After 或限流重置时间。
  重试资格校验归回 control service，归档等待检查改为数据库存在性查询。
- M3 F3：清理核验后，对 Issue/PR 增量增加完成标签、移除 in-review 标签，并各发布稳定 marker
  的固定归档说明；保留用户与触发标签，不创建仓库 label。新增 `AGENTFLOW_DONE_LABEL` 及配置冲突校验。
- 归档 GitHub 回写复用冻结 ResultPlan 和 effect 回执：响应丢失先查询，部分成功只续跑缺失操作；
  永久错误保留 ACTIVE Flow、清理凭据和 binding。`flow retry` 仅重置原结果的明确失败回写，
  `flow show` 显示清理与回写进度；全部回写后才原子成功、释放 worker 并 ACK。
- F3 自动化覆盖 PostgreSQL、重启/回执恢复、幂等标签和评论、配置与插件异常；真实 App/worker
  的完整 M3 闭环待验收，记录见 `docs/plan/m3-archive-status.md`。

- 修复 M3 F2 的任务交接恢复：未冻结的归档领取不再阻断 serve 重启；冻结命令在 Started 丢失
  或 grace 到期时保留原 token，核对冻结身份后恢复执行/结果。重连前持久保存已完成的 executor 结果，
  拒绝未启动编码任务时保留 root/Flow 归属，过期编码队列项不再阻止归档 retry。
- M3 F2：协议 v8 的 ARCHIVE 冻结 Flow/attempt、原 worker/repo identity 和 delivery version，
  control 核验 removed/already_absent 凭据后，原子提交 job、Flow SUCCEEDED、binding 释放和结果应用。
- worker journal v2 保留任务间的 root/Flow 归属，删除前持久化校验标记；只清理受管 repo 与
  `.partial`，拒绝 symlink/路径逃逸。部分删除和删除后崩溃可在原 root 恢复，终态和丢失 ACK 只重放。
- MERGED Flow 在归档失败、断线和恢复超时后保留原绑定；未知旧 executor 阻塞清理。
  `flow retry` 仅重试 ACTIVE 且已结束的失败 ARCHIVE，合并后 cancel 拒绝释放资源；
  `flow show` 展示派生归档进度，active 列表排除 SUCCEEDED。旧协议/journal 须排空或人工核验。
- F2 已覆盖真实 Git/jj 目录、PostgreSQL 原子回滚、断线/ACK 重放与下一 Flow 复用；
  GitHub 标签、评论及完整 M3 验收留给 F3。

- M3 F1：merged webhook 去重、合并时间/SHA、delivery version、旧工作退休和 ARCHIVE 入队
  共用 PostgreSQL 事务；重复事件只推进一次，合法关联合并不受反馈 bot/触发 allowlist 过滤。
- 合并后的任务准备、派发、flow.open_pr 和 GitHub 写入检查 delivery；迟到 INITIAL/REVISION
  保留运行事实，旧结果不改回 OPEN、不将归档 Flow 置 FAILED、不派生修订或消费反馈。
- 已合并 PR 的编码/review 重试在恢复 Flow 前被拒绝，避免终态 Flow 卡在 ACTIVE 并占用
  Issue 的活跃名额；失败 ARCHIVE 按 F2 的原 worker/ACTIVE Flow 条件重试。
- 已派发的 GitHub 操作只查询回执，不重发；ARCHIVE 等待旧执行和未应用结果收尾。

- 文档状态核对（2026-09-08）：M2 F1–F4 已通过 PR #19–#22 合并，真实 GitHub App/Codex/bub
  验收仍待完成。同步架构、路线图、可视化和计划记录；合并与 CI 证据见 [M2 状态与待办](docs/architecture/README.md#m2-状态与待办)。
- 记录尚未修复的 Medium：远端已观察 A→B 后，迟到的重复 A→B webhook 可能排队，在同秒 B→A
  回退后重放旧内容；详见 [F4 已知问题](docs/plan/m2-review-resolution.md#同秒重复-webhook-重放medium未修复)。

- 修复线程审查边界：同秒远端刷新按 item/version 校验冻结基线，并在同一事务中继续处理已排队的编辑；
  标签和 reviewer 请求发送前再次检查待处理反馈，发现新输入时保存诊断并跳过通知。
- resolve effect 只保存所属线程的 inline 处理依据，避免多线程重复保存整个 PR 的反馈历史。
- M2 F4：类型化线程/comment 快照、独立 cursor 分页和共享请求/字节预算；原 review 线程合并回复
  addressed/deferred/可关联问题，PR conversation 说明引用精确来源及已核验提交。
- 先确认回复，再检查完整人类反馈覆盖、本地版本与当前 PR/head，resolve 后复读；新评论和编辑
  幂等入下一批，远端查询落后于同秒 webhook 时不覆盖新版本。addressed 依据与远端 resolved 分开持久保存。
- 线程回复和 resolve 复用持久 effect ledger，响应丢失、重启、取消和数据库提交失败不重复写入；
  权限/映射问题保留诊断，暂停 re-review。旧 pending revision plans 须先核对，wire protocol 保持 v7。
- F4 自动化使用真实 PostgreSQL 与 GitHub 替身；真实 GitHub App/Codex/bub 完整矩阵仍待验收。

- 修复已 push 修订遇到通知永久拒绝后无法恢复的问题：保留核验结果与成功回执，显式 retry 仅补发
  被明确拒绝的通知，不重跑修订或增加轮数；状态不明的通知仍禁止盲目重发。
- 修订准备阶段的 PR/ref/Issue GitHub 错误进入持久失败及显式重试路径；总时限触发 VCS 取消时
  回收并等待整个子进程组退出，避免与后续修订重叠。
- M2 F3：冻结修订的 Flow/attempt/batch、PR/branch/head 与 session generation，每轮签发临时单仓库
  push capability；revision prompt、resume 环境与初始 MCP broker 分离。
- Git/jj 修订独立核验 branch、clean tree、本地/远端 SHA；control 验证原 open PR、仓库与 fast-forward
  lineage，原子提交 session、delivery head、精确反馈与 job 终态。no-op、deferred/clarification 不触发 re-review。
- session 缺失或明确的执行前拒绝允许一次 start；journal 持久记录阶段和调用，超时/不确定执行不重跑。
  Started 与修订额度同事务计数；失败保留 worker binding，结果重放和 fallback 不重复计数。
- 协议升级到 v7，旧未确认结果和已开始但缺冻结 assignment 的修订须先核对；同步 serve/worker 升级。
  完整 PostgreSQL/Git/jj 自动化已覆盖；真实 GitHub/Codex 多轮 smoke 与 F4 thread resolve 仍待验收。
- M2 F2：bub 0.4.1 受控单次调用、无工具/插件/共享会话，配置与凭据只进入 worker 子进程；
  timeout、输出上限、严格 verdict/envelope 与失败分类均有自动化覆盖。
- control 冻结有界 Issue/PR/patch/讨论快照，绑定 head/base SHA 与 context digest；缺失/截断保守 wait。
- answer 直接发布已校验答案及来源，取消、旧 attempt 和变化的 PR 在发送前拦截；持久回执后精确消费，
  不再创建 ANSWER worker job 或二次调用模型。reason/open_points 和模型/adapter 信息随批次持久保存。
- 修复上下文冻结前重启被误判为旧任务，以及 Judge 输出超限后管道阻塞导致回收挂起的问题。
- 无效决策引用或摘要使 Flow 进入可重试失败状态；head/base 变化后 retry 重建上下文并保留旧批次审计。
- 上下文和 capability 准备期间续租，冻结与派发前校验任务所有权，防止过期分配派发或覆盖新任务。
- 协议升级至 v6：serve/worker 同步升级，旧 ANSWER 任务和未应用旧协议结果须先处理；真实 provider
  的语义 smoke 尚未执行，假模型端点验证的是 adapter 契约和控制流。
- M2 F1：反馈版本、settle deadline 和冻结批次持久化；事件交接、批次任务派生及结果消费原子提交。
- 执行中的新评论/编辑保留到下一批；wait 等待新反馈，Request Changes 经授权与 grace 合批后直达修订。
- 修订/答复只确认明确的 item/version，取消和 retry 保持批次所有权，addressed 不再冒充远端 resolved。
- 协议升级至 v5：serve/worker 同步升级；旧在途及仍可重试的失败 review job、未确认结果须先处理。
- 修复恢复超时留下排队任务、retry 选中历史失败，以及升级漏查可重试旧任务的问题。
- ANSWER 保留未决问题；approval/删除不唤醒 waiting；空 review 正文不再阻塞修订完成。
- 同秒乱序编辑持久暂存并按前序回放。
- 移除评论中 `@bot` 直达修订的规则；普通文本和代码示例统一进入 Judge，仅授权的 Request Changes 绕过 Judge。

- M5 F3 返修：没有 Issue 的观察返回未完成；统一进程预算覆盖数据库连接与外部命令。
- M5 F4 返修：修正 Codex 认证变量，网关动态解析 serve，smoke 边界断言立即失败。
- M5 F5 返修：reconcile 指标匹配调度资格，标准日志保留原级别与来源并继续脱敏。
- M5 F6 返修：准备取消无需不存在的 journal；历史 stop ACK 不受重绑影响；恢复取消中的 PR 身份与合并事实。
- M5 F7 返修：serve 的 DB/HTTP 不可用仅撤销就绪，不使用杀进程探针；worker 恢复执行时立即就绪。
- M5 F8 返修：恢复演练冻结 libpq 解析结果，Python 与 dump/restore 共用端口、密码文件与 TLS 设置。
