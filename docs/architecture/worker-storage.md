# Worker 需要持久化哪些数据？SQLite 适合存什么？

建议优先在文件句柄注册表上评估 SQLite。每次打开一个链接都要解析整张表，新增链接还要遍历来源并重写文件，成本随历史注册数增长。第二个候选是 Flow 执行记录和工作区清单，两者需要就同一次分配达成一致。以下按源码中的存储单元和增长方式统计；生产记录数、磁盘占用和延迟尚未实测。[文件句柄读写](../../app/worker/state/file_links.py) · [执行记录](../../app/worker/state/execution.py) · [工作区清单](../../app/worker/execution/workspaces.py)

## 单个 worker 的持久化清单

| 数据及数量口径 | 当前载体 | 重启后谁还需要它 |
|---|---|---|
| 根目录归属，每个 worker root 一份 | `.worker-id` | 启动时核对配置的 worker ID，防止另一个身份接管同一目录。旁边的 `.worker.lock` 用进程持有的文件锁互斥，文件存在本身不能证明 worker 在线。[根目录锁](../../app/worker/runtime.py) |
| 执行证据，每个保留的 Flow 一份当前记录 | `journals/flow-<id>.json` | 重连时按 Job ID、assignment token、状态、结果摘要和停止回执核对或重放。记录还保存执行 nonce、修订调用与 fallback 消耗情况、目标槽位和代次、根目录身份、归档任务及清理证据。普通结果 ACK 后仍要为下一轮保留绑定，成功归档并收到 ACK 后可移除。进程丢失后只有符合条件的归档清理能据此续跑。[记录模型](../../app/worker/state/record.py) · [恢复与回收](../../app/worker/state/execution.py) |
| 工作区库存，每个 root 一份清单，内含各仓库槽位和一个可选推理槽位 | `workspace-pool.json` | 上报库存、复用和释放时要核对仓库、路径、槽位 ID、代次、Flow 绑定、基线、目录设备号和 inode。释放操作另有 Job ID 和 token，防止重试误删已复用的目录。[槽位与释放逻辑](../../app/worker/execution/workspaces.py) |
| 文件句柄，每个已注册的不同来源一个条目 | `file-links.json` | 客户端用原句柄重新打开文件。worker 保存后端及其验证过的来源身份，跨 Job 保留，在原位置替换文件也不能让旧链接指向新文件。旧格式只有来源，没有后端字段。[注册与查询](../../app/worker/state/file_links.py) |
| 技能版本和安装记录，每个推理工作区一份版本映射，每个安装了技能的槽位一份链接记录 | `skill-versions.json`、`skill-links-<slot>.json`，以及技能快照和实际链接 | 复用固定版本、识别 worker 安装的链接、回收已无引用的快照。恢复时需要核对真实链接目标。[技能安装与回收](../../app/worker/execution/skills.py) |
| 会话历史，按后端和会话增长 | Amp 在 `amp-history/` 按会话保存 JSONL 和检查点；Codex 和 agy 读取原生会话文件 | 用于续读对话、分页和识别记录缺口。Amp 的检查点含大小、代次和完整性。agy 还只读其 CLI 的 SQLite 库定位工作目录，该库由 CLI 管理。Bub 当前不支持历史查询。[Amp](../../app/worker/amp/history.py) · [Codex](../../app/worker/codex/history.py) · [agy](../../app/worker/agy/history.py) · [Bub](../../app/worker/bub/__init__.py) |
| 仓库和执行现场，按仓库和槽位占用磁盘 | `repos/` 种子仓库、`workspaces/` 检出目录、`inference/` 推理目录 | 种子可从远端重新取得；活动工作区可能含未提交修改和本地 VCS 状态。修订与归档依赖原目录及其身份，单独恢复库存记录无法恢复这些内容。[目录管理](../../app/worker/execution/workspaces.py) |

控制端 PostgreSQL 持有 Flow、分配和交付的业务事实。worker 本地只保存执行和恢复所需的证据。连接上的消息身份、活跃进程、短期推送凭据以及健康探针的 PID 和时间戳都无需导入恢复库；其中 assignment token 用于匹配分配，需要随执行记录持久化。[控制端与工作端分工](overview.md) · [执行状态](../../app/worker/state/execution.py) · [健康探针](../../app/worker/health.py)

## 哪些操作值得改用 SQLite？

1. **按句柄查单条、按来源去重。** 用句柄做主键，为规范化后的来源身份建立唯一索引。注册时在同一事务内插入或取回已有句柄，可省掉当前的全表解析、扫描和重写。索引的来源等价规则应保留现有的跨后端去重语义，并接受没有 backend 的老记录。[现有去重逻辑](../../app/worker/state/file_links.py)
2. **把一次分配涉及的元数据一起提交。** 当前私有记录已经通过临时文件、fsync、原子替换及目录同步保护单文件写入。若把槽位和 journal 放进同一库，便能在一个短事务内检查目标代次并提交两处绑定，通过唯一约束保证同一 Flow 只占一个槽位。同样可以按状态找待确认结果；启动时仍须校验根目录身份和恢复证据。仅把每个 JSON 原样塞入一行，对现有按 Flow 定点读写的收益有限。[原子文件写入](../../app/worker/state/files.py) · [库存校验](../../app/worker/execution/workspaces.py) · [SQLite 事务保证](https://www.sqlite.org/transactional.html)
3. **给事务划清边界。** 检出、删目录、推送和控制端 ACK 都发生在数据库之外。归档仍需先记录释放意图，再核验实际目录并记录结果，使中途重启后能安全重试。保留 worker-root 进程锁。SQLite 同时只有一个写者；若启用 WAL，同机读写可并行，但部署需使用支持它的本地文件系统，备份也要覆盖未 checkpoint 的已提交数据。现阶段可继续让历史正文和工作区内容使用各自的文件格式。[释放与重试](../../app/worker/execution/workspaces.py) · [SQLite WAL](https://www.sqlite.org/wal.html)

## 文件句柄的本地小样本测量

在本机临时目录比较现有 `FileLinks` 和一个 SQLite 原型。每个来源只含一个合成路径，原型以 handle 为主键、序列化的 source 为唯一键，读取时解码 source。每种规模先填表，再交替查询已有句柄、注册一个新来源，共 31 轮；表中为耗时从小到大第 30 个值（P95，毫秒）。SQLite 3.50.4 使用 DELETE journal、FULL 同步，每次新增单独提交。

| 初始条目数 | JSON 查询 | SQLite 查询 | JSON 新增 | SQLite 新增 |
|---:|---:|---:|---:|---:|
| 100 | 0.132 | 0.042 | 0.410 | 0.402 |
| 10,000 | 8.626 | 0.112 | 17.729 | 1.024 |

100 条时，两种实现新增一条都约需 0.4 毫秒。到一万条时，全表重写的代价已很明显。这组数只衡量本机热缓存下的单进程操作；生产决策还需看实际句柄数量、来源结构、重复注册比例及磁盘延迟。

## 迁移与验证

若推进迁移，可先在根目录锁内导入句柄并逐一核对旧 ID 的解析结果。若随后迁移 journal 和库存，应复用已有解码、摘要及目录身份校验，覆盖旧 `assignment-journal.json` 和 `journals/current.json` 布局。在同一事务中提交记录与迁移版本，提交后只读新库，避免重启时导入过期 JSON。上线前应验证迁移中断重试、结果已写但未 ACK、槽位已释放但回执尚未送达三种场景，并保持现有私有文件权限。[旧布局扫描](../../app/worker/state/execution.py) · [私有文件写入](../../app/worker/state/files.py)
