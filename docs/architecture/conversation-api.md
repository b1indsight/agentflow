# 怎样按 Flow 查询会话

网页还能看到旧消息，直接查询却返回 Worker 离线，两者可以同时成立。`/activity` 读取控制端已经发布的活动。`GET /api/flows/{flow_id}/conversation` 通过原 Worker 读取源记录。后台[同步器](../../app/controler/console/sync.py)可以把公开记录发布到活动页，单次 GET 只读取数据。

## 配置与请求

在已通过 Cloudflare Access 的控制台会话中请求下列地址。控制端校验 Access 断言、应用身份和所有者邮箱。按[部署说明](../deployment/access.md)同时设置 `AGENTFLOW_ACCESS_ISSUER`、`AGENTFLOW_ACCESS_AUDIENCE` 与 `AGENTFLOW_ACCESS_OWNER_EMAIL`。三项均未设置时接口不可用。

```http
GET /api/flows/42/conversation?limit=1
```

替换示例中的 Flow ID。第一次省略 `cursor`。`limit` 默认为 100，取值 1 到 500。续读时原样提交上一页的 `next_cursor`，长度限制为 1 到 2048 个字符。[HTTP 路由](../../app/controler/http/api.py) · [响应字段](../../app/contracts/conversation.py)

以下示例展示一个工具调用。游标为占位符。要确认测试结果，还要找到同一 `call_id` 的工具回复。

```json
{
  "flow_id": 42,
  "items": [{
    "id": "019eac3b-a60c-7a93-a442-3718f660fc8c:1024",
    "attempt_id": 3, "session_id": "019eac3b-a60c-7a93-a442-3718f660fc8c", "session_generation": 0,
    "timestamp": null, "role": "assistant", "kind": "tool_call", "call_id": "call-1",
    "content": {"text": "", "name": "exec_command", "arguments": "{\"cmd\":\"pytest\"}"}, "truncated": false
  }],
  "sessions": [{
    "attempt_id": 3, "session_id": "019eac3b-a60c-7a93-a442-3718f660fc8c", "session_generation": 0,
    "status": "available", "starts_at_beginning": true, "reached_end": true
  }],
  "next_cursor": "<opaque-cursor>", "has_more": false, "unavailable_reason": null
}
```

## 谁找到原来的 Worker？

[ConversationService](../../app/controler/workers/conversation.py)按 Attempt 定位正式会话，选择对应的 Worker。[HistoryWindows](../../app/controler/workers/history.py)约束读取范围，查询代理经当前连接发出 `worker.history`。回复需要匹配原调用，还要通过条数、大小和游标检查。错误连接上的同名回复无法完成本次查询。

| 读取器 | 从哪里开始排查 |
| --- | --- |
| [Codex](../../app/worker/agents/codex/history.py) | 查执行时的 `CODEX_HOME`，依次核对活动与归档目录、元数据 ID 和完整 JSONL 行。末尾只写了一半时，保留游标等待写完。 |
| [Amp](../../app/worker/agents/amp/history.py) | 优先读工作端记录。旧会话需要导出回填时，检查执行者是否空闲和导出是否超时。 |
| [Antigravity](../../app/worker/agents/agy/history.py) | 按 `agy-<UUID>` 定位对应记录，先核对完整日志是否存在，再检查可用的精简日志。 |

一次读取只交付公开内容。未知块可能被替换为 `[masked]`，超长条目可能标记 `truncated`。保留这些标识，避免把截断的参数当作完整命令。

## 工具请求与回复

同一会话内按调用 ID 配对，一次请求对应一次返回。请求和回复可能分处两页，也可能与其他调用交错。缺少 ID 时不要按相邻位置猜测，更不能跨会话拼接。[历史读取](../../app/controler/workers/history.py)

## 分页与轮询

假设第一次开工在 A 上写了 `one`，第二次在 B 上写了 `two`。即使请求上限很大，读到 A 的结尾仍可能有下一页。用返回的游标继续，才能进入 B。B 后来写入 `tail` 时，从上次末尾继续应只看到新增记录。[双 Worker 测试](../../tests/test_conversation_proxy.py#L339)

1. 同时查看 `items`、`sessions` 和 `has_more`。扫描预算可能让一页没有展示项，仍应沿返回的游标继续。
2. 旧 Worker 离线或文件缺失时，记录对应会话的缺口。若还有后续会话，继续向后读。当前末尾 Worker 离线时保留位置，等待恢复。
3. `has_more=false` 表示本次读到了末尾。轮询时保留末尾游标。切换 Flow、替换源文件或改变会话代次后，旧游标可能失效。

## 错误与边界

首次查询得到空页时，先看 `unavailable_reason`。`no_worker` 表示还没有可用归属，`no_session` 表示尚无正式会话。等业务状态变化后再查首屏。[无会话与已释放绑定](../../tests/test_conversation_proxy.py#L311)

| HTTP | `detail` 或响应 | 如何处理 |
|---|---|---|
| 401 / 403 | `unauthorized` / `forbidden` | 重新登录或检查 owner、应用身份，避免原样反复请求。 |
| 404 / 422 | `flow_not_found` / FastAPI 参数校验详情 | 核对 ID、limit 和 cursor 长度。 |
| 409 | `cursor_invalid` / `flow_read_only` | 前者清空旧分页状态，从首屏重读；后者是只读历史 Flow，改读已经保存的活动。 |
| 502 | `history_unreadable`、`history_limit`、`invalid_response` | 分别检查源格式/权限、读取上限或 Worker 返回的页面；单纯增加重试次数不能修复坏文件。 |
| 503 | `conversation_api_disabled`、`access_keys_unavailable`、`database_unavailable`、`worker_unavailable`、`query_busy` | 配置缺失先修配置；依赖恢复或并发下降后可重试同页。 |
| 504 | `query_timeout` | 稍后用原游标重读；不必因此重开任务。 |

## 跨 Flow 的单轮只读查询

`flow.read_flow_history` 只看目标当前轮次，在首次编码中还可读取已观察到的会话。它会再次核对调用者和来源，并过滤工具内容。不要混用 HTTP、MCP 与派生任务的游标。[只读窗口及限制](../plan/early-session-and-cross-flow-history.md)

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_conversation_api.py tests/test_conversation_history.py tests/test_conversation_proxy.py
```

确认分页不会吞掉半行或重复前一页。错误的回复身份不能完成查询，旧 Worker 离线也不能掩盖后续会话。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/conversation-api.md)
