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
