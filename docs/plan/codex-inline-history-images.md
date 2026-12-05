# Codex 工具结果截图：内联文件预览

**目标：** 控制台在原工具结果里显示 Codex 保存的截图，并继续同步后面的会话。已有历史可以从原始 rollout 恢复，无需重跑任务；用户上传图片、其他后端和普通文件链接行为不变。

## 1. 初始方案

### 验收示例

Flow 91 的 `custom_tool_call_output` 在同一条 280,418 字节的 JSONL 记录中内联了三张截图。现有 Worker 每页读取 50 条，到第 7 页返回 `history_limit`；诊断时仅在进程内放宽原始行阈值，保持响应页预算不变，可以读到第 333 条和文件尾。用等价 fixture 构造一条跨过 256 KiB 的工具输出，在截图后放一条可辨认的消息：

```text
rollout: tool_call("exec", call_id="img-1")
         tool_result(call_id="img-1", output=[text, png_a, png_b, png_c])
         assistant_message("after screenshot")
GET /api/flows/<id>/conversation?limit=50  # 沿 next_cursor 读到底
```

预期：工具调用与结果仍然配对；文字依旧按纯文本显示，三张图片按源顺序出现在同一个结果块里，点击可用现有文件页签打开；后面的 `after screenshot` 可读。以有权限的 owner 逐张读取文件，校验字节与原图一致，未登录或非 owner 不能读。用一张损坏的 PNG 或一张超过 512 KiB 的图替换其中一项：其余图片和后续消息仍显示，失败项留文字提示。桌面和手机都检查同一结果块内的图片比例、文件入口、失败回退及横向溢出。[会话走查](../feature-walkthroughs/conversation.md)

### 跨模块接口与行为

- **Codex 历史读取与文件后端。** 继续使用现有 8 MiB 原始扫描上限和 256 KiB 输出页预算；只为含结构化截图块的 `function_call_output` / `custom_tool_call_output` 增加大行投影。工具文本沿用脱敏与预览限制，普通超限行、压缩记录和未写完的尾行保持原有处理。只从原生工具结果的结构化 `input_image` 块取图，不从任意文本、Markdown 或 URL 抓取图片。
- **Worker 文件登记。** 复用现有私有文件句柄，保存 `session_id + 行字节位置 + 块序号 + 记录摘要`；不保存 Base64、文件副本或日志中的路径。读取文件时从匹配该会话和摘要的记录按需解码，校验 PNG／JPEG／WebP 签名和每张 512 KiB 上限；同一张图重复同步复用句柄。复用每页文件数量、并发和请求时限；图片失效或 Worker 离线时，保留原工具结果和已归档文字。
- **控制端与控制台。** 历史工具结果增加有界的 `content.images: [{file_id, name}]`，只传现有 `/api/files/<id>` 所用的随机 ID 和生成的文件名。归档放入现有活动元数据，字节继续走 owner 文件接口。控制台在原工具结果复用现有位图预览及文件页签，普通工具文本不做 Markdown 解释，只读历史仍不发起实时 Worker 文件请求。新字段需要按现有 wire 版本规则协调升级；显式刷新能重新投影原会话，不改原生游标、条目 ID 或工具匹配键。[会话架构](../architecture/conversation-api.md) · [已有文件通道](worker-file-links.md)

### 未采用的方案

- **直接把 Base64 带到对话页，或只调高页面限制。** 三张截图已经能撑满当前页面，且会把图片字节写入归档。短文件引用保留现有页面与权限边界，代价是查看原图仍要求原 Worker 和源记录可用。
- **为每张图复制一份长期缓存，或只留 `[image]`。** 原始 rollout 已经保存了可验证的字节，额外副本需要新的回收规则；单纯留占位符则失去用户要看的截图。

## 2. PR 变更时间线

### 已采用：只改 Worker，以 `view_image` 返回现有文件链接

用户将范围缩到转换这类工具回包：保留原调用配对，不随历史发送图片字节。沿用初始方案的本机原图、单图摘要和文件登记；不增加 `content.images`、不改控制台，不引入协议版本升级。

验收仍用跨越 256 KiB 的工具输出和后续 `after screenshots`。按 `limit=1` 先读原 `exec`，下一页应为同一 `call_id` 的 `tool_result`，`content.name` 为 `view_image`。正文是 `{"text":"…","files":[{"name":"image-1.png","url":"/api/files/…"}]}`。历史响应不含 Base64；用现有文件服务单独读取链接时才返回并校验原图。重复读取链接不变，后续消息可继续分页。无效图片保留占位，登记失败的 URL 为空；不从任意日志路径读图。见[验收测试](../../tests/test_history_file_links.py)和[会话架构](../architecture/conversation-api.md)。

### 已采用：截图引用由 Codex 驱动登记

审查后将截图引用的解释和登记移回 Codex 驱动。公共历史链接层继续使用现有文件登记入口和页预算，对截图只处理文件名和后端引用。沿用上面的验收示例；已有文件链接、回包和分页行为不变。见[会话架构](../architecture/conversation-api.md)。

### 已采用：保存 Worker 私有缓存，按普通文件登记

用户选择把截图保存在 Worker 数据目录，登记真实的本机路径，去掉截图专用的登记与读取。缓存按图片内容复用，随该 Worker 数据目录保留，不按请求或进程退出删除；运维清理缓存后，原链接按普通文件缺失处理。保留已有 `view_image` 回包和文件权限，不把缓存路径或图片字节放入历史响应。

沿用上面的超长工具回包验收，并发读同一页应拿到相同链接。若原 rollout 的一张图后来被替换，旧链接仍应打开缓存的原图；重新读取历史则返回新图的链接。不会为一份相同的图片重复保留副本。[会话架构](../architecture/conversation-api.md) · [会话走查](../feature-walkthroughs/conversation.md)

### 已采用：截图转换留在 Codex，恢复通用历史接口

用户要求把截图逻辑收回 Codex，去掉其他驱动不使用的 `attachments` 参数。Codex 内部保留条目与缓存文件的对应关系并组装 `view_image`；Worker 只提供原有登记入口，通用链接处理不解释截图格式。超长工具回包、共享的文件登记限额、分页和失败回退沿用前述验收。[会话架构](../architecture/conversation-api.md)
