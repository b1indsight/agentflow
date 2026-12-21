# F07 跨 Worker 文件交付

同一 GitHub App 安装下的编码 Agent 可以用引用交接报告、图片等非代码文件。同仓沿用现有规则，跨仓默认关闭，仅允许管理员放行的方向和源任务明确授权的目标轮次。采用方案 A，原件留在源 Worker，Controller 仅保存路由和授权元数据，按需转发当前字节。引用不保留工作区，也不承诺归档可用。代码仍走 PR。此次不增加通知、验收流程、命名空间改造或长期存储。

## 调用示例与预期结果

同一仓库的 Flow 41 和 42 分别绑定在线的 Worker A 和 B。A 的工作区中已有普通文件 `out/count.csv`，内容为 UTF-8 的 `n\n7\n`。[控制台文件链接](worker-file-links.md)继续供所有者使用。以下为同仓 MCP 调用，随机值仅作示例。

```python
# Flow 41 on Worker A
item = flow.register_file(path="out/count.csv")
# {"file_ref": "0123456789abcdef0123456789abcdef"}
flow.send_coding_command(flow_id=42, instruction=f"读取统计表 {item['file_ref']}")

# Flow 42 on Worker B
result = flow.read_file(file_ref="0123456789abcdef0123456789abcdef")
# {"path": "/srv/worker-b/received/job-x7p3/74b16c67498a484d986d527656ae0401", "size_bytes": 4}
received = Path(result["path"])
assert received.is_absolute()
assert not received.resolve().is_relative_to(Path.cwd().resolve())
assert received.read_bytes() == b"n\n7\n"
```

示例中 B 的 Worker 根目录为 `/srv/worker-b`，当前目录为 B 的仓库根目录。读取前后仓库状态应完全一致。接收方直接使用返回的绝对路径，不拼接工作区路径。接收件只供本次编码任务使用，任务结束后再次需要时须凭原引用重读。

指令只是传递引用的一种方式。即使 41 已在等用户回复，只要绑定有效、文件还在且 A 在线，42 就能读取。读取不投递指令、不启动 41 的 Agent、不增加其 Job 或 Attempt。A 离线时返回 `worker_unavailable`，恢复原绑定后可主动重试。若槽位已分给 43，即使路径和内容完全相同，旧引用也只能得到 `file_not_found`。

### 跨仓库示例

假设同一安装 1001 下，Flow 41 属于 `acme/backend`，Flow 42 和 43 属于 `acme/frontend`。管理员在 [Controller 配置](../../app/controler/config.py)中设置以下有向规则。未配置时列表为空，禁止跨仓。规则只匹配指定安装和完整仓库名，不支持通配、反向或传递授权。配置格式错误应在启动时报告。

```dotenv
AGENTFLOW_FILE_SHARE_RULES='[{"installation_id":1001,"source":"acme/backend","target":"acme/frontend"}]'
```

复用上例的四字节文件。仅配置规则或仅转发引用时，42 的读取仍返回 `file_not_found`。

```python
# Flow 41, acme/backend
item = flow.register_file(path="out/count.csv")
ref = item["file_ref"]
flow.share_file(file_ref=ref, target_flow_id=42)
# {"target_flow_id": 42, "target_attempt_id": 107, "granted": True}
flow.send_coding_command(flow_id=42, instruction=f"读取统计表 {ref}")

# Flow 42, acme/frontend, Attempt 107
result = flow.read_file(file_ref="0123456789abcdef0123456789abcdef")
assert result["size_bytes"] == 4
assert Path(result["path"]).read_bytes() == b"n\n7\n"

# Flow 41 revokes only this grant
flow.share_file(file_ref=ref, target_flow_id=42, revoke=True)
# {"target_flow_id": 42, "granted": False}
```

43 即使拿到相同引用也读不到文件。撤销后 42 的新读取返回 `file_not_found`，已经保存到本地的副本仍在。授权操作本身不发指令、不启动任务。读取仍取源文件的当前内容，授权有效期间原地更新也会对接收方可见。

## 接口与数据流

| 边界 | 契约 |
| --- | --- |
| [WorkerMCP](../../app/worker/execution/mcp.py) 与 Agent | 在 [allow_commands](../../app/contracts/protocol/tools.py) 下提供三个非完成工具。上例展示全部参数，拒绝额外字段。注册只接受本工作区相对路径，读取只接受符合 `FileId` 的 32 位小写十六进制引用。 |
| Worker → Controller | `flow.register_file(ExecutionIdentity, file_id) → file_ref` 和 `flow.read_file(ExecutionIdentity, file_ref) → content_base64`。身份由执行上下文注入。路径留在各自 Worker，正文仅在成功的读取回复中传输，失败仅返回安全错误码。 |
| Worker → Controller（跨仓授权） | `flow.share_file(ExecutionIdentity, file_ref, target_flow_id, revoke=False)`。目标 ID 为正整数。返回目标 Flow ID、授权状态，授予时同时返回实际绑定的 Attempt ID。Agent 不能指定安装、仓库或 Attempt。 |
| Controller → 源 Worker | 复用 [FileService](../../app/controler/workers/files.py) 的有界请求与 `worker.file_read`，为 Agent 查询携带预期的 `WorkspaceBinding`。源端必须匹配本地登记的绑定。沿用 `FileResult` 互斥的内容或错误、请求关联和超时处理。 |

### 登记与授权

1. 三个工具都沿用任务专属 Bearer 和当前 Session。Controller 扩展[现有编码工作区校验](../../app/controler/workers/flow/service.py)到所有文件工具请求，核对已启动的当前 Attempt、Job、assignment token、连接 epoch、租约、停止状态及未释放的 Worker、工作区和代次。拒绝恢复中或已失效的调用。Agent 无权指定源 Worker、所属 Flow 或代次。
2. A 从当前绑定取得工作区根目录。登记和读取都在防止工作区释放或复用的锁内重新验证目录身份、Flow、仓库、槽位和 generation，拒绝准备中的槽位。拒绝绝对路径、上跳、VCS 元数据、外部 URL 和附件后端。以根目录描述符逐级打开，禁止跟随任何一级符号链接，拒绝多硬链接文件。复用[本地文件检查](../../app/worker/transfer.py)，对实际打开的描述符检查普通文件、设备、inode 和大小，避免校验后重新按路径打开。
3. 复用 SQLite 的 `file_links` 表，把 Agent 用途、绑定和文件身份一起纳入来源及去重键。相同绑定和身份重试可复用句柄，换代必须产生新句柄。Controller 复用 `FileLinkStore` 的随机 link_id 作为 file_ref，在 `worker_file_links` 上增加可空的 Agent 归属信息（安装、仓库、Flow、Attempt、工作区、代次），与已认证的 worker_id 和 file_id 一起原子登记。归属从服务端当前分配推导，重复登记不得改绑旧记录。

### 跨仓授权与撤销

- 只有登记文件的源 Flow 当前有效的编码任务可以操作授权。Controller 从当前任务和 `FileOwner` 校验源安装、仓库、Flow、Attempt、Worker、槽位与代次。同仓其他任务或跨仓接收方持有引用也不能用它继续授权。
- 在同一事务内核对源、目标和授权记录。授予时按目标 ID 查当前未归档、非仅历史的 Flow，要求同安装、不同仓库且放行方向匹配。绑定目标当前 Attempt，无需目标 Worker 在线。无效引用、无权操作或目标不可用统一返回 `file_not_found`，不暴露目标详情。
- [FileLinkStore](../../app/persistence/console.py) 保留来源 `owner`，另建 `worker_file_grants` 表，以 `(link_id, target_flow_id)` 为唯一键，记录目标仓库和 Attempt，关联原链接。初始化与旧库升级均创建空表，不补发权限。重复授予同一轮幂等，目标重新开工后须由源任务重新授予。撤销仅按该链接和目标 Flow 删除记录，允许在规则关闭或目标归档后重复撤销，不影响其他接收方。
- 在发送回复前再次检查授权。撤销、换轮或源工作区失效后丢弃在途内容。管理员移除规则后，使用新配置的 Controller 拒绝读取。规则禁用期间记录保留，重新启用后仍有效的记录可恢复使用。所有 Controller 实例须同步部署相同配置。

### 按引用读取

1. Controller 只解析有完整 Agent 归属的记录。先比对调用方安装，再独立检查源 Flow 的仓库与登记仓库一致、当前 Attempt 和未释放的执行绑定仍匹配，拒绝归档或仅历史记录。同仓无需授权记录。跨仓必须同时满足当前方向规则和该引用对调用方仓库、Flow、Attempt 的精确授权。无需源 Job 活跃。未知、越权和失效引用统一返回 `file_not_found`，不向其他 Worker 探测。
2. 仅向登记的 Worker 发查询。源端按句柄取回文件身份，核对查询绑定、本地登记和当前工作区，再按登记时的约束读取。文件消失返回 `file_not_found`，设备或 inode 改变返回 `file_changed`，同一文件原地修改则交付当前内容。沿用[文件协议](../../app/contracts/files.py)的 2 MiB 原始字节上限，登记和读取均检查，超限返回 `file_too_large`。转发和接收都严格校验 Base64 和解码长度，异常回复为 `invalid_response`。
3. 同机也走该协议。等待远端回复必须在 Session 串行分发之外执行，等待期间不持有数据库事务或工作区锁。沿用并发限制、`query_busy`、`query_timeout` 和断线处理，丢弃旧连接或迟到的回复。发送前再查调用方、源绑定及跨仓权限，撤销后丢弃正文。Controller 不将正文写入数据库、日志、历史或缓存。
4. B 再次确认当前任务、工作区绑定和代次有效，在接收端 Worker 根目录的 `received/` 下使用本次编码任务独享的随机临时目录。目录位于所有仓库和工作区之外，目录权限为 `0700`，文件权限为 `0600`。基于目录描述符拒绝符号链接，独占创建随机文件，重复读取不覆盖，写入失败清理残件。Agent 不能指定写入路径。目录不可用时返回 `file_unreadable`，禁止回退到工作区。
5. `read_file` 仍只返回 `path` 和 `size_bytes`，其中 `path` 改为接收机绝对路径。路径只返回给当地调用方，Controller 的路由、授权和文件传输协议不变。接收目录跟随本次编码任务的 [WorkerMCP](../../app/worker/execution/mcp.py) 生命周期，关闭时等待在途写入退出，仅清理本次创建的目录。正常完成、暂停、取消和异常退出均执行清理，进程被强杀时不保证清理。既有工作区中的 `received/` 和用户文件保持原样。

### 兼容与取舍

工作区内的接收件会触发 Git 或 jj 的未提交改动检查。修改仓库忽略规则可能隐藏用户自己的文件。改用 Worker 管理的临时目录，无需变更忽略规则或放宽 PR 校验。`register_file` 仍只接受源工作区内的相对路径，不能直接登记接收件的绝对路径。

保留历史链接、Amp 附件和所有者鉴权的 `GET /api/files/{link_id}`，包括附件头、ETag、304 和空文件。旧记录归属为空，继续仅供控制台使用。新 Agent 记录仅走带绑定的查询，禁止用 HTTP 或缺少绑定的旧查询绕过校验。两类句柄不互认，无需回填历史归属。协议升级期间缺少支持时拒绝 Agent 请求，禁止回退到无绑定读取。

Controller 与 Worker 须同步升级至协议 v61。现有同仓调用参数和控制台 API 保持不变。

仅移除同仓校验会让同一安装下所有拿到引用的任务都能取件。只配置仓库方向也无法区分目标仓库的 42 和 43。逐文件、逐目标授权多一次调用和一条记录，换来单独撤销和按轮次隔离。该机制限制原引用的读取，不防止获授权者再次复制已经收到的内容。

直接传本机路径无法跨机，开放控制台链接给 Agent 又会暴露未授权的历史附件。集中上传副本可在 A 离线时取件，但需要额外的保存和清理机制。方案 A 接受源 Worker 和工作区的可用性限制。工具说明明确限定非代码用途，普通文件检查不判定内容是否为代码。

参见[组件职责](../architecture/components.md)、[Worker 存储](../architecture/worker-storage.md)、[操作演练](../feature-walkthroughs/README.md)和[行为测试](../../tests/test_file_delivery.py)。

## 测试计划

| 场景 | 验证点 |
| --- | --- |
| 跨仓交付 | 用两条 Session 执行跨仓示例。覆盖默认关闭、反向、不同安装、仅配置无授权、仅有引用、同仓非所有者尝试授权、接收方转授权和无关 Flow 43。拒绝时不得向源端取件。 |
| 授权生命周期 | 两个目标独立授权，重复授予与撤销，目标换轮后旧授权失效，显式重新授权后恢复。模拟发送前撤销、源端换代和规则关闭，确保无接收件。旧库升级后原同仓引用与控制台链接照常使用。 |
| 双 Worker | 通过两条真实 Session 执行示例，核对字节和路由，检查源 Flow 无新增作业、消息或状态变化，Controller 无正文落盘。 |
| 外部接收目录 | 同机、双 Worker 和跨仓读取均返回工作区外的绝对路径，校验内容、大小和权限。保留工作区内已有的同名目录、符号链接和未提交改动。无忽略规则的干净仓库读取后仍通过 Git 和 jj 清洁检查，并能继续完成 PR 交付。 |
| 接收件清理 | 两个并发任务分别取件，结束一个不影响另一个。覆盖完成、暂停、取消、写入失败和目录被替换，确认不越界写入或删除，不回退到工作区。 |
| 同机与重试 | 两个工作区共用一条连接，验证无死锁、重复登记稳定、重复读取不覆盖，接收目录为符号链接时拒绝写入。 |
| 离线与并发 | 登记后断线、在途断线、忙、超时和迟到回复均无残件，重连后原绑定可重读，旧连接不能完成新请求。 |
| 消失与复用 | 删除、替换、原地修改分别验证错误或新字节。覆盖释放、同槽换代、同路径重建、切换 Attempt 及读取途中复用，确保旧引用读不到新任务文件。 |
| 鉴权与路径 | 错误 Bearer、过期租约、旧 epoch、等待中撤销、跨安装或未经授权的跨仓、伪造句柄、控制台链接互用均拒绝。覆盖目录跳转、父目录替换、软硬链接、FIFO 和目录。 |
| 边界与兼容 | 空文件、二进制、恰好 2 MiB、超一字节、登记后增长、畸形或过长回复。跑通双向传输上限，并回归旧库升级、控制台所有者下载、历史媒体和缓存协商。 |
