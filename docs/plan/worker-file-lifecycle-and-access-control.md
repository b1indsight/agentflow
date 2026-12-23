# Worker 本地文件的留存、工作区内的文件回收与路径权限

## 目标

Flow 结束或槽位复用后，已注册的共享件和已接收的副本仍留在各自的 Worker。默认保留整个工作区的仓库结构和工作成果，仅在安全释放后按文件或目录回收可再生成的内容。Worker 文件接口按调用者身份限制可见路径。

本方案覆盖编码任务的文件交付和 Worker 文件链接。保留现有 Agent 执行权限，不承诺阻止同一系统账户通过 shell 直接读取磁盘。网络策略、跨机器备份和持久文件的自动过期不在本次范围内。

## 验收示例

同一安装的两个仓库已配置从 A 到 B 的分享规则。Flow 41 在 A 创建内容为 `v1` 的报告，Flow 42 在 B，两个 Worker 均在线。以下是拟议行为。

```python
# Flow 41
ref = flow.register_file(path="out/report.txt")["file_ref"]
flow.share_file(file_ref=ref, target_flow_id=42)
Path("out/report.txt").write_text("v2")

# Flow 42, with ref passed in a message
first = Path(flow.read_file(file_ref=ref)["path"])
assert first.is_absolute() and not first.resolve().is_relative_to(Path.cwd().resolve())
assert first.read_text() == "v1"

# After Flow 41 is archived, build artifacts removed and Worker A restarted
second = Path(flow.read_file(file_ref=ref)["path"])
assert second != first and second.read_text() == first.read_text() == "v1"
```

- 目前读到的内容会随原件变化，源绑定释放后读取失败。改动后，重新注册才发布新版。接收仓库状态保持不变。42 结束并清理测试产物后，检查两份接收件仍存在，新任务无法通过文件接口打开旧路径。
- 换成未获授权的 43、42 的新 Attempt、已撤销的引用或指向其他工作区的符号链接，均返回 `file_not_found`，不返回路径、不生成副本。源 Worker 离线时仍返回 `worker_unavailable`。
- 将工作区预算设为 10 GiB，当前占用 13 GiB。已释放的甲含 2 GiB 编译产物目录和 1 GiB 测试临时文件，已释放的乙含 2 GiB 测试缓存目录。测试临时文件最近使用早于测试缓存。预期先删除甲的编译产物，再删除甲的测试临时文件，达到预算即停。即使编译产物最近刚使用，仍先清理它。交换两个测试产物的使用顺序并重启，预期第二步改为清理乙的测试缓存。
- 两个仓库都可继续使用，测试源码、夹具、未提交修改和未跟踪的手写文件保持原样。把预算降到低于受保护内容的总量，预期只报告剩余超额。若甲已被新代次领取，旧回收请求不得改动甲。

## 模块契约与行为

### 交付文件

[Worker 存储](../architecture/worker-storage.md)在 worker root 下新增与 workspaces 平级的 files/shared 和 files/received，按 Flow、Attempt 和随机文件 ID 隔离。目录权限 0700，文件权限 0600。Worker 文件服务负责文件和本地 SQLite 索引，保留原归属、类型、大小和文件身份。写入完整后才发布句柄，失败或中断只清理由本次操作创建且确定未发布的临时件。持久目录不计入工作区回收预算，需另行关注磁盘增长。

- `register_file(path) -> {file_ref}` 在有效绑定下读取最多 2 MiB 的普通文件并保存独立快照。同仓读取无需调用 share_file，因此注册时就保存。相同路径重新注册产生新引用。允许重新登记当前 Attempt 自己的接收件，不能借绝对路径登记任意本地文件。
- `share_file(file_ref, target_flow_id, revoke=False)` 仍由 Controller 管理授权。Controller 在新引用的 FileOwner 中标记快照，旧记录默认沿用绑定校验。源 Worker 按句柄及原归属读取快照，不再打开旧工作区。
- `read_file(file_ref) -> {path, size_bytes}` 返回接收方专属绝对路径。Controller 在取件前和返回前复核目标分配、安装、仓库规则、跨仓授权及目标 Attempt。新快照允许源正常归档和绑定释放，仍核对原仓库、安装及源 Attempt，拒绝已替换轮次或缺失归属。撤销阻止后续读取，无法收回已交付的字节。接收端发布前复核活动分配。
- 更新协议版本、MCP 提示和[跨 Worker 交付说明](cross-worker-file-delivery.md)。旧引用不追溯复制，已有 received 目录无法仅凭名称判断归属，升级时保护该目录及其内容，同一槽位的其他产物仍可参与回收。控制台私有句柄不转为共享引用。

### 回收

[FlowStore](../../app/persistence/flows.py) 的 release_flow_execution 仍是释放依据。Controller 在事务提交后通知对应 Worker，并在重连时补发可验证的释放记录。协议传递原 WorkspaceBinding 和释放后的代次，重复通知幂等。缺报、断线、单次 Job 结束和等待回复均不代表释放。

[RepositoryWorkspaces](../../app/worker/workspace/workspaces.py) 持久化槽位的代次和释放状态。释放和启动对账后，若受管工作区总占用超过 Worker 配置的字节预算（建议默认 20 GiB），跨已释放槽位选择候选。每次只处理一个文件或目录，重新核算占用，达到预算即停。

1. 先清理编译产物，如 Python 字节码和可确认的构建输出。其次清理测试运行生成的临时文件、测试缓存和覆盖率中间文件。测试源码、夹具、基准快照和交付报告不参与回收。
2. 每类内按文件或目录的最近使用时间从早到晚清理。Worker 按槽位、代次、相对路径和文件身份记录成功访问时间，结合文件系统可用的访问和修改时间取最新值。目录采用所含文件中最近的一次使用时间。未更新访问时间的文件系统上，Agent 直接读取只能近似估计。重启保留顺序，同时间按槽位和相对路径排序。
3. 只选择符合已知工具产物规则且被版本控制忽略的未跟踪内容。单凭目录名或忽略规则不足以判定。保留版本控制元数据、受跟踪文件、本地源码和配置、接收件及用途不明的内容。混合目录逐项筛选，只有全部内容都可回收且同属一类时才整目录清理。候选耗尽仍超额则报告差额，禁止扩大删除范围或清空工作区。

沿用仓库锁与目录身份核验，每次删除前复核代次、释放证明、进程退出、在途操作及候选身份和内容。排除准备中、仍有绑定、未确认停止、身份异常、非受管目录、种子和推理目录。不跟随链接或跨挂载。候选有变化时跳过并重新评估。中断重启后重新对账和筛选，禁止直接重放旧路径列表。回收不更改槽位身份、仓库基线或正常换代流程。同步更新[工作区生命周期](workspace-lifecycle-and-cleanup.md)和恢复走查。

### 路径可见度

依据[统一权限模型](unified-execution-permissions.md)，运行时按已验证的分配派生文件服务专用 RestrictedFileSystem。仅开放当前工作区和本轮接收目录，分享存储、其他工作区及 Worker 私有状态默认拒绝。接收写入由服务执行。控制台链接沿用独立所有者和会话范围，注册与取件均检查来源，不借控制台句柄绕过交付权限。

文件服务在注册、取件和返回路径前执行 resolve_file_access，读操作要求 read 或 write，写操作要求 write。校验请求路径与解析目标，保留目录描述符、禁止跟随链接和文件身份复核，拒绝越界、路径替换及失效分配。错误和工具状态不展示被拒路径。实现时在[走查目录](../feature-walkthroughs/README.md)补充以上验收步骤及行为测试链接。

## 取舍

- 继续引用原 inode 或使用硬链接会让修改影响已发布内容。快照增加磁盘开销，换来稳定版本。
- 仅移出目录仍会被源绑定校验拦截。单独标记新引用可避免扩大历史链接的权限。
- 按整个槽位回收会丢失仍有用的工作成果。无差别清理忽略文件还可能删除本地配置。按产物类别和文件级 LRU 清理需要额外扫描，空间不足时也可能无法降到预算以内。
- 隐藏提示中的路径无法约束文件调用。系统级沙箱还需逐一适配 Agent 和操作系统，本方案只约束 Worker 提供的访问入口。
