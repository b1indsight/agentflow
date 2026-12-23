# Worker 本地文件的留存、工作区内的文件回收与路径权限

## 目标

Flow 结束或槽位复用后，已注册的共享件和已接收的副本仍留在各自的 Worker。工作区由下一代任务复用时，在已有初始化流程中按文件或目录回收可再生成的内容。归档和空闲期间不主动清理。Worker 文件接口按调用者身份限制可见路径。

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

# After Flow 41 is archived, its slot reused by Flow 43 and Worker A restarted
second = Path(flow.read_file(file_ref=ref)["path"])
assert second != first and second.read_text() == first.read_text() == "v1"
```

- 重新注册才发布新版。接收仓库状态保持不变。42 结束且其槽位由下一代任务初始化后，检查两份接收件仍存在，新任务无法通过文件接口打开旧路径。
- 换成未获授权的 43、42 的新 Attempt、已撤销的引用或指向其他工作区的符号链接，均返回 `file_not_found`，不返回路径、不生成副本。源 Worker 离线时仍返回 `worker_unavailable`。
- 工作区总预算设为 10 GiB，当前占用 13 GiB。甲有 2 GiB 编译产物、1 GiB 较旧的测试临时文件和 2 GiB 较新的测试缓存。归档、重连、Worker 重启和等待下一次资源上报都不触发回收。只有甲由下一代任务初始化时，先回收甲的编译产物，再回收较旧的测试文件，达到预算即停。交换两份测试产物的最近使用时间，第二步应改为回收测试缓存。
- 乙即使已空闲且产物更旧，也要等乙自己被复用时才清理。若甲的候选不足，报告剩余超额，保留其他槽位和甲中不符合规则的忽略文件。同代次续办保留本地修改。拉取新基线失败或初始化授权失效时，不开始清理。

## 模块契约与行为

### 交付文件

[Worker 存储](../architecture/worker-storage.md)在 worker root 下新增与 workspaces 平级的 files/shared 和 files/received，按 Flow、Attempt 和随机文件 ID 隔离。目录权限 0700，文件权限 0600。Worker 文件服务负责文件和本地 SQLite 索引，保留原归属、类型、大小和文件身份。写入完整后才发布句柄，失败或中断只清理由本次操作创建且确定未发布的临时件。持久目录不计入工作区回收预算，需另行关注磁盘增长。

- `register_file(path) -> {file_ref}` 在有效绑定下读取最多 2 MiB 的普通文件并保存独立快照。同仓读取无需调用 share_file，因此注册时就保存。相同路径重新注册产生新引用。允许重新登记当前 Attempt 自己的接收件，不能借绝对路径登记任意本地文件。
- `share_file(file_ref, target_flow_id, revoke=False)` 仍由 Controller 管理授权。Controller 在新引用的 FileOwner 中标记快照，旧记录默认沿用绑定校验。源 Worker 按句柄及原归属读取快照，不再打开旧工作区。
- `read_file(file_ref) -> {path, size_bytes}` 返回接收方专属绝对路径。Controller 在取件前和返回前复核目标分配、安装、仓库规则、跨仓授权及目标 Attempt。新快照允许源正常归档和绑定释放，仍核对原仓库、安装及源 Attempt，拒绝已替换轮次或缺失归属。撤销阻止后续读取，无法收回已交付的字节。接收端发布前复核活动分配。
- 更新协议版本、MCP 提示和[跨 Worker 交付说明](cross-worker-file-delivery.md)。旧引用不追溯复制，已有 received 目录无法仅凭名称判断归属，升级时保护该目录及其内容，同一槽位的其他产物仍可参与回收。控制台私有句柄不转为共享引用。

### 回收

复用[工作区初始化](../../app/worker/workspace/workspaces.py)的 INITIAL 分配。Controller 继续按原有规则确认旧绑定释放并推进代次。移除本功能新增的 ReleasedWorkspaces 消息、释放清单查询、分页收发和定时回收任务，资源上报恢复原职责。ARCHIVE 和 SESSION_ARCHIVE 保持现状。

只有新代次接手已有槽位时触发回收。Worker 先确认旧进程已停止，在仓库锁内核对分配、目录和代次。取得新基线并复核授权后，在现有仓库清理阶段按旧代次的访问记录筛选产物。首次创建空槽位、同代次续办、重复提交已完成的初始化和仅补装技能都跳过。准备中断后按已有持久化阶段恢复，重新核验授权和磁盘状态，不重放旧删除列表。

保留 Worker 全部受管工作区共用的字节预算（默认 20 GiB）。统计所有槽位的占用，对其他槽位只读，不取得其他仓库的清理锁。仅当前复用槽位参与排序和删除。每次按成功删除的文件大小扣减占用，达到预算即停。常规换代仍由 [clean_repository](../../app/worker/workspace/vcs.py) 重置旧工作树，保留其原有的忽略文件保护。新增的选择性回收只处理下列可再生成的忽略文件。

1. 先清理编译产物，如 Python 字节码和可确认的构建输出。其次清理测试运行生成的临时文件、测试缓存和覆盖率中间文件。测试源码、夹具、基准快照和交付报告不参与回收。
2. 每类内按文件或目录的最近使用时间从早到晚清理。Worker 按槽位、代次、相对路径和文件身份记录成功访问时间，结合文件系统可用的访问和修改时间取最新值。目录采用所含文件中最近的一次使用时间。未更新访问时间的文件系统上，Agent 直接读取只能近似估计。重启保留顺序，同时间按槽位和相对路径排序。
3. 只选择符合已知工具产物规则且被版本控制忽略的未跟踪内容。单凭目录名或忽略规则不足以判定。保留版本控制元数据、受跟踪文件、本地源码和配置、接收件及用途不明的内容。混合目录逐项筛选，只有全部内容都可回收且同属一类时才整目录清理。候选耗尽仍超额则报告差额，禁止扩大删除范围或清空工作区。

每次删除前复核初始化授权、目录身份、Git 索引和候选内容。跳过身份异常、索引缺失或变化的候选，不跟随链接或跨挂载。部分删除失败仍计入已释放的字节。保留槽位根目录、仓库元数据和工作区外的交付目录。同步更新[工作区生命周期](workspace-lifecycle-and-cleanup.md)和恢复走查。

### 路径可见度

依据[统一权限模型](unified-execution-permissions.md)，运行时按已验证的分配派生文件服务专用 RestrictedFileSystem。仅开放当前工作区和本轮接收目录，分享存储、其他工作区及 Worker 私有状态默认拒绝。接收写入由服务执行。控制台链接沿用独立所有者和会话范围，注册与取件均检查来源，不借控制台句柄绕过交付权限。

文件服务在注册、取件和返回路径前执行 resolve_file_access，读操作要求 read 或 write，写操作要求 write。校验请求路径与解析目标，保留目录描述符、禁止跟随链接和文件身份复核，拒绝越界、路径替换及失效分配。错误和工具状态不展示被拒路径。实现时在[走查目录](../feature-walkthroughs/README.md)补充以上验收步骤及行为测试链接。

## 取舍

- 继续引用原 inode 或使用硬链接会让修改影响已发布内容。快照增加磁盘开销，换来稳定版本。
- 仅移出目录仍会被源绑定校验拦截。单独标记新引用可避免扩大历史链接的权限。
- 按整个槽位回收会丢失仍有用的工作成果。无差别清理忽略文件还可能删除本地配置。复用初始化省去专门的释放通知和后台扫描，代价是长期不复用的槽位会一直保留产物，初始化也可能增加耗时。
- 隐藏提示中的路径无法约束文件调用。系统级沙箱还需逐一适配 Agent 和操作系统，本方案只约束 Worker 提供的访问入口。
