# Worker 文件链接

## 目标与方案

Flow 所有者可以在会话旁查看 Worker 文件、播放历史录音或下载原件。Worker 登记文件时只发送随机句柄，控制端在用户读取时向原 Worker 请求字节。持有链接仍须通过所有者鉴权。控制端不保存文件副本，原 Worker 离线时无法重新读取。

Codex 历史按过滤后的公开内容计算单条大小。内嵌图片和录音通过文件链接单独读取，避免媒体载荷挤占历史页，或让一条短消息挡住后续对话。

## 使用

在已连接的 `WorkerRuntime` 所在事件循环中登记文件。登记需要等待控制端回复，不能在 Session 的串行回调中等待。

```python
from pathlib import Path

link = await runtime.register_file(Path("/path/to/report.txt"))
# /api/files/0123456789abcdef0123456789abcdef
```

按控制端的 HTTP(S) 源解析返回的相对地址。同一文件身份重复登记或在回复丢失后重试，得到同一链接。连接不可用时抛出 `FileFailure("worker_unavailable")`。

历史中的链接可附加 `#name=<编码后的文件名>`，供页签和下载命名。浏览器不会把片段发送给文件端点。**文件正文按原样返回**，登记者要确认所有者可以查看其中的路径、凭据及其他内容。

## 存储与接口

- [Worker 登记入口](../../app/worker/runtime.py)把本地文件或受支持的 Amp 附件交给对应后端。[本地 SQLite 注册表](../../app/worker/state/database.py)保存随机句柄、后端和来源。本地文件身份包含解析后的路径、设备和 inode。控制端的[文件路由表](../../app/persistence/console.py)只保存 `link_id → worker_id + file_id`，不依赖可回收的工作区。
- [文件协议](../../app/contracts/protocol/queries.py)通过已认证的 Session 处理登记和读取，与编码任务独立。[文件服务](../../app/controler/workers/files.py)只向登记时的 Worker 请求文件，旧连接、其他 Worker 或迟到的回复不能完成当前请求。
- [GET /api/files/{link_id}](../../app/controler/http/api.py)先校验所有者身份，再读取当前字节。成功时以 `application/octet-stream` 附件返回，允许空文件。响应使用 `no-store`、`nosniff` 和沙箱策略。若请求的 ETag 与当前内容摘要相同，返回 304。
- [Amp 私有附件](../../app/worker/agents/amp/__init__.py)只接受允许列表内的地址。Worker 使用自己的 Amp 身份按需下载，下载限时 5 秒，写入配额为文件上限加一个字节。成功、失败或取消后均清理临时副本。控制台沿用普通文件链接，无需接收 Amp 凭据或私有地址。

## 历史中的链接与媒体

[历史链接处理](../../app/worker/agents/history_links.py)只修改发送副本，保留原生历史、Amp 缓存和游标。它按 Markdown 语法识别用户和助手消息中的链接与图片，保留标签、标题及其他正文。会话相对路径按对应会话工作目录解析。代码示例和工具输出中的任意路径不会触发登记。

[Codex 读取器](../../app/worker/agents/codex/history.py)处理结构化媒体块时，按内容摘要将有效的图片和 WAV、MP3 录音保存到 Worker 私有的 `history-files/` 目录。重复读取复用已有文件。含上传图片引用的用户消息继续使用原图，避免重复展示。

- 音频只取公开消息和结构化工具结果中的 `input_audio.audio_url` 内嵌数据。校验媒体类型、Base64、文件格式和解码后大小，不访问外部 URL。
- Worker 只在自己记录的占位符位置写入登记成功的链接。混排时保留图文和音频顺序，工具结果保留类型和调用 ID。媒体损坏、超限或登记失败时保留 `[image]` 或 `[audio]`。普通 Markdown 链接登记失败时保留原地址。
- 每页最多选择 16 个不同目标，同时登记最多 4 个。读取历史与登记共享 25 秒预算。若替换会超出页或回复上限，跳过该处替换。已有归档可通过显式刷新重新读取，自动同步仍按游标增量进行。

## 边界与错误

| 限制对象 | 上限 | 计算方式与超限行为 |
| --- | --- | --- |
| Codex 单条有效内容 | 256 KiB | 过滤、脱敏后，合计公开文本、工具名和参数的 UTF-8 字节数。媒体只计占位符。超限返回 `history_limit`。 |
| Codex 单页扫描 | 8 MiB | 按原始 JSONL 字节计，包括媒体、忽略字段和压缩检查点。游标按原始偏移定位，未写完的尾行留待下次读取。 |
| 历史页与回复 | 条目合计 256 KiB，含协议头的回复 512 KiB | 按序列化大小计。当前页放不下的条目留到下一页，单独放不下的条目标记 `truncated`。详见[会话接口](../architecture/conversation-api.md)。 |
| 单个 Worker 文件 | **2 MiB（2,097,152 字节）** | 普通文件、历史媒体和 Amp 附件共用[文件上限](../../app/contracts/files.py)。按原始文件字节计，Base64 最长 2,796,204 个字符。预览与下载使用同一上限。 |
| 输入框上传图片 | 每张 1 MiB | 沿用[图片输入约束](../../app/contracts/input_images.py)，独立于文件读取。 |

只读取普通可读文件，拒绝 FIFO、设备、目录、最终路径被换成符号链接或设备及 inode 不匹配的文件。原地修改可以通过原链接读到，原子替换后须重新登记。Worker 最多读取上限加一个字节，以识别检查后增长的文件。控制端复核解码后的长度，浏览器按实际响应流计数，不能只依赖 `Content-Length`。

控制端同时最多处理 64 个文件查询，每个 Worker 连接最多 4 个。单次登记和文件查询各限时 10 秒。断开或替换连接会释放在途请求。登记映射随控制端数据库和 Worker 根目录保留，重启后可复用。删除原文件或清理派生媒体目录会使对应链接失效。

| HTTP 状态 | 原因 |
| --- | --- |
| 401 | 所有者鉴权失败 |
| 404 | 链接未知、本地登记丢失或文件已删除 |
| 409 | 文件身份已改变 |
| 413 | 文件超过 2 MiB，无法通过同一接口预览或下载 |
| 502 | 文件不可读或 Worker 回复无效 |
| 503 | Worker 离线、请求繁忙或数据库不可用 |
| 504 | 查询超时 |

## 控制台预览

点击会话中的文件链接或按 Enter 打开文件。详情区宽度达到 960 px 时，文件默认在会话右侧打开，每增加 480 px 可多显示一栏。窄屏切换到文件页签。各栏独立滚动，重复打开同一文件会选中已有页签。关闭页签或离开 Flow 时取消未完成的读取。

[文件查看器](../../app/controler/web/FileViewer.tsx)显示带原始行号的文本源码，支持静态文档预览和经解码校验的位图。点击消息或工具结果中的「音频」后可手动播放，默认不自动播放。浏览器无法解码时仍可下载已成功读取的文件。

打开的页签保留读取状态。重新打开或点击「重新读取」时，浏览器用 ETag 校验[页面内的预览缓存](../../app/controler/web/files.ts)。鉴权失败、文件替换或 Worker 离线时显示错误，不能用旧缓存冒充本次读取结果。查看器脚本加载或渲染失败只影响当前文件页签，会话、草稿和其他页签仍可使用。详见[控制台读取语义](../../app/controler/web/README.md)。

## 验收示例

在测试 rollout 中放入一条用户消息，依次包含「请听」、解码后恰好 2 MiB 的有效 WAV 和「结尾」，下一条助手回复为「收到」。从用户消息前的游标读取。

```python
page = await worker.read_history(HistoryQuery(session_id=session_id, cursor=cursor, limit=1))
following = await worker.read_history(HistoryQuery(session_id=session_id, cursor=page.next_cursor))
assert following.items[0].content.text == "收到"
```

- 第一页按顺序显示「请听」、音频链接和「结尾」。手动播放后下载，字节与原录音一致。重读同一游标得到相同链接，原 rollout 不变。用混合截图、录音和文字的工具结果复验顺序及调用 ID。见[历史附件测试](../../tests/test_history_file_links.py)。
- 在公开工具参数之前插入大段私有元数据。工具名和多字节参数合计恰好 256 KiB 时能读取，再增加一个有效字节返回 `history_limit`。见[内容边界测试](../../tests/test_conversation_history.py)。
- 分别读取恰好 2 MiB 的普通文件和 Amp 附件。普通文件原地增加一个字节后应返回 413。响应头缺失或低报长度时，浏览器仍须取消超限读取。见[文件接口测试](../../tests/test_file_links.py)和[响应流测试](../../app/controler/web/files.test.tsx)。
- 在桌面和手机上保留一段未发送的草稿，让首次打开的查看器脚本加载失败。应能关闭故障页签并回到原会话继续编辑。恢复脚本后刷新并重新打开文件。见[会话走查](../feature-walkthroughs/conversation.md)和[浏览器测试](../../app/controler/web/e2e/console.spec.ts)。

## 方案取舍与部署

只扣除媒体字符串的长度仍会把私有字段和 JSON 转义算进单条大小。按公开内容计量，并单独限制原始扫描量，可以保留相邻文字，也能约束读取成本。按摘要保存媒体会占用 Worker 磁盘，但可复用文件鉴权和下载接口，避免每次翻页都传输 Base64。

提高单文件上限会增加并发读取时的内存和带宽占用。文件协议字段和持久化结构保持不变。部署时先升级控制端，再升级 Worker，避免旧控制端拒收较大的文件回复。其他兼容要求见[升级说明](../operations/upgrade.md)。
