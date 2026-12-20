# 从一条 v58 消息判断对端确认了什么

抓到一条带 `ack_id` 的消息，先找到它指向的外层消息。若原消息是携带任务结果的心跳，收到 ACK 只能确认心跳被收到。清理本地结果前还要等对应的业务确认。

## 在本地解析一条纯 ACK

下面的消息确认外层 ID 为 32 个 `a` 的传输，自身 ID 是 32 个 `b`。纯 ACK 没有业务项，也不会引发下一轮 ACK。用 `uv run python` 在仓库根目录运行。

```python
import json
from app.contracts.protocol.messages import parse_server_message

frame = {
    "protocol_version": 58, "message_id": "b" * 32,
    "ack": True, "ack_id": "a" * 32, "connection_epoch": None,
    "control": None, "payload": [],
}
ack = parse_server_message(json.dumps(frame))
assert ack.ack_id == "a" * 32 and not ack.payload
```

## 排查重复请求时怎样对齐 ID

| 比较的对象 | 应该看什么 |
| --- | --- |
| 两次写入 | [外层消息](../../app/contracts/protocol/messages.py)的 `message_id` 和连接代际。重发可以重新封装。 |
| 一次调用和它的回复 | [业务项](../../app/contracts/protocol/common.py)的 `message_id` 与回复的 `reply_to`，还要核对方法和方向。 |
| 跨连接恢复的任务 | [执行身份](../../app/contracts/protocol/execution.py)、分配令牌和持久化的结果或停止回执。不能用新连接上的消息 ID 替代旧执行身份。 |

外层与业务项的消息 ID 都用 32 位小写十六进制串。每条消息最多携带 32 项，项 ID 不能重复。注册时先交换身份和恢复决定，等清单齐备并确认就绪，再派发新工作。

## 同一批里一项失败，其他项能执行吗？

先查失败发生在哪一层。方向错误、重复 ID 或固定消息结构损坏会导致整条消息无法通过解析。通过通用 Flow 请求解析后，某个工具仍可能因业务参数不合法收到 `invalid_request`。这个回复只属于该调用。

[Session 事件协议](session-event-architecture.md)给出双向查询示例和并发顺序。升级时分别检查线上协议版本和持久化回执的兼容性。历史回执能够读取，不能推断旧版本连接可以注册。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_protocol.py tests/test_receipts.py tests/test_payload_validation.py tests/test_stop_protocol.py
```

用解析失败、工具拒绝、终态重放和停止确认分别检查整条消息、单次调用与持久化执行记录的边界。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/unified-message-protocol.md)
