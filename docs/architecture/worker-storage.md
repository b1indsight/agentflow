# Worker 需要持久化哪些数据？SQLite 适合存什么？

每个 worker 在自己的根目录使用一份私有数据库 `worker.sqlite3`。数据库有三张表。

| 表 | 保存内容 | 读写单位 |
|---|---|---|
| `kv` | worker ID、工作区库存、技能版本和安装记录 | 按原记录的相对路径取值。库存仍作为一个整体校验和替换，技能安装记录按槽位独立更新。 |
| `executions` | 原 Flow journal 的全部字段 | 以 `flow_id` 为主键。Job ID、状态、ACK、摘要、代次等各占一列，终态、停止回执、修订调用列表和工作区绑定等复合值各自存为 JSON。 |
| `file_links` | 文件句柄、注册后端和来源身份 | 以句柄为主键，按来源索引查重。旧链接继续使用原句柄，包括没有登记后端的旧格式。 |

三张表共享一次格式迁移。数据库的事务范围是单次本地状态更新，进程锁仍覆盖整个 worker root。[数据库与导入逻辑](../../app/worker/state/database.py)

## 单个 worker 的持久化清单

| 数据及数量口径 | 当前载体 | 重启后谁还需要它 |
|---|---|---|
| 根目录归属，每个 worker root 一份 | `kv` 的 `.worker-id` 键 | 启动时核对配置的 worker ID，防止另一个身份接管同一目录。旁边的 `.worker.lock` 用进程持有的文件锁互斥，文件存在本身不能证明 worker 在线。[根目录锁](../../app/worker/runtime.py) |
| 执行证据，每个保留的 Flow 一份当前记录 | `executions` 的一行 | 重连时按 Job ID、assignment token、状态、结果摘要和停止回执核对或重放。记录还保存执行 nonce、修订调用与 fallback 消耗情况、目标槽位和代次、根目录身份、归档任务及清理证据。普通结果 ACK 后仍要为下一轮保留绑定，成功归档并收到 ACK 后可移除。进程丢失后只有符合条件的归档清理能据此续跑。[记录模型](../../app/worker/state/record.py) · [恢复与回收](../../app/worker/state/execution.py) |
| 工作区库存，每个 root 一份清单，内含各仓库槽位和一个可选推理槽位 | `kv` 的 `workspace-pool.json` 键 | 上报库存、复用和释放时要核对仓库、路径、槽位 ID、代次、Flow 绑定、基线、目录设备号和 inode。释放操作另有 Job ID 和 token，防止重试误删已复用的目录。[槽位与释放逻辑](../../app/worker/execution/workspaces.py) |
| 文件句柄，每个已注册的不同来源一个条目 | `file_links` 的一行 | 客户端用原句柄重新打开文件。worker 保存后端及其验证过的来源身份，跨 Job 保留，在原位置替换文件也不能让旧链接指向新文件。旧格式只有来源，没有后端字段。[注册与查询](../../app/worker/state/file_links.py) |
| 技能版本和安装记录，每个推理工作区一份版本映射，每个安装了技能的槽位一份链接记录 | `kv` 中的版本和链接记录，磁盘上的技能快照和实际链接 | 复用固定版本、识别 worker 安装的链接、回收已无引用的快照。恢复时需要核对真实链接目标。[技能安装与回收](../../app/worker/execution/skills.py) |
| 会话历史，按后端和会话增长 | Amp 在 `amp-history/` 按会话保存 JSONL 和检查点；Codex 和 agy 读取原生会话文件 | 用于续读对话、分页和识别记录缺口。Amp 的检查点含大小、代次和完整性。agy 还只读其 CLI 的 SQLite 库定位工作目录，该库由 CLI 管理。Bub 当前不支持历史查询。[Amp](../../app/worker/amp/history.py) · [Codex](../../app/worker/codex/history.py) · [agy](../../app/worker/agy/history.py) · [Bub](../../app/worker/bub/__init__.py) |
| 仓库和执行现场，按仓库和槽位占用磁盘 | `repos/` 种子仓库、`workspaces/` 检出目录、`inference/` 推理目录 | 种子可从远端重新取得；活动工作区可能含未提交修改和本地 VCS 状态。修订与归档依赖原目录及其身份，单独恢复库存记录无法恢复这些内容。[目录管理](../../app/worker/execution/workspaces.py) |

控制端 PostgreSQL 持有 Flow、分配和交付的业务事实。worker 本地只保存执行和恢复所需的证据。连接上的消息身份、活跃进程、短期推送凭据以及健康探针的 PID 和时间戳都无需导入恢复库；其中 assignment token 用于匹配分配，需要随执行记录持久化。[控制端与工作端分工](overview.md) · [执行状态](../../app/worker/state/execution.py) · [健康探针](../../app/worker/health.py)

## SQLite 带来的变化

文件句柄查询只读一个条目。注册时在写事务内按来源查询，有匹配就返回原句柄，有新来源才插入行。并发注册沿用同一套去重规则，也保留了旧数据中指向相同来源的多个有效句柄。[读写实现](../../app/worker/state/file_links.py)

每个 Flow 可以独立读写、按状态查询或在成功归档并收到 ACK 后删除。启动恢复仍逐条校验身份和摘要。工作区库存保留原有分配与释放顺序，文件系统操作完成后再提交相应证据。这样，若删除目录后进程退出，重启仍有释放意图可供核对。SQLite 的单写者限制要求事务保持简短。[恢复](../../app/worker/state/execution.py) · [工作区释放](../../app/worker/execution/workspaces.py) · [SQLite 事务](https://www.sqlite.org/transactional.html)

## 文件句柄的本地小样本测量

本次迁移前，在本机临时目录比较旧 JSON 实现和一个 SQLite 原型。每个来源只含一个合成路径，原型以 handle 为主键、序列化的 source 为唯一键，读取时解码 source。每种规模先填表，再交替查询已有句柄、注册一个新来源，共 31 轮；表中为耗时从小到大第 30 个值（P95，毫秒）。SQLite 3.50.4 使用 DELETE journal、FULL 同步，每次新增单独提交。

| 初始条目数 | JSON 查询 | SQLite 查询 | JSON 新增 | SQLite 新增 |
|---:|---:|---:|---:|---:|
| 100 | 0.132 | 0.042 | 0.410 | 0.402 |
| 10,000 | 8.626 | 0.112 | 17.729 | 1.024 |

100 条时，两种实现新增一条都约需 0.4 毫秒。到一万条时，全表重写的代价已很明显。这组数只衡量本机热缓存下的单进程操作；生产延迟还取决于实际句柄数量、数据库连接开销、重复注册比例及磁盘。

## 迁移与验证

首次访问数据库时，worker 在一个事务内建表、导入旧文件并写入格式版本。导入会检查旧版及当前 journal 的 Flow 身份、摘要和根目录，保留未 ACK 的结果及停止回执。遇到冲突或事务中断，修复原因后可从原始文件重试。成功后旧文件作为迁移时的快照保留，后续读写以数据库为准。数据库含分配 token 和私有文件路径，创建权限为 0600。[导入实现](../../app/worker/state/database.py)

备份时可停 worker 后保存整个根目录，包含数据库、仓库和实际工作区。降级到只懂 JSON 的版本前需要恢复配套的升级前备份；升级后收到的执行和确认只存在于新库。[恢复与回收](../../app/worker/state/execution.py)
