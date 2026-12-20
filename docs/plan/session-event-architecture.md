# Controller 与 Worker 的 Session 事件协议

一次历史查询已经发出，连接也收到了 ACK，为什么页面仍可能超时？排查时先区分三个动作。**ACK 确认控制消息已收到，查询回复交付给原调用方，任务结果还要经过业务接纳。** 它们各有自己的标识和完成条件。

本文描述仓库当前的 [v58 消息格式](../../app/contracts/protocol/common.py#L13)和双端共用的通信流程。查询只读历史的业务规则见[会话 API](../architecture/conversation-api.md)，任务结果的持久化规则见[Flow 账本](../architecture/flow-ledger.md)。

## 从一次查询看消息怎样往返

控制端要读取某个 Flow 的历史，先根据 Attempt 找到原 Worker，再向该 Worker 的当前连接发送 `worker.history`。Worker 只读请求指定的会话。跨轮次排序、切换 Worker 和外层游标都由控制端处理。[跨 Worker 测试](../../tests/test_conversation_proxy.py#L339)覆盖了旧 Worker 离线、新 Worker 离线，以及历史文件丢失三种结果。

下面的例子可以在仓库根目录用 `uv run python` 执行。它构造并解析两个方向的消息，无需启动服务。假设 Worker 无法读取历史，控制端应当能把失败准确地交给发起查询的调用方。

```python
from app.contracts.protocol.common import call_header, message_header, result_header
from app.contracts.protocol.messages import (
    ServerMessage, WorkerMessage, parse_server_message, parse_worker_message,
)
from app.contracts.protocol.queries import ConversationQuery, ConversationResult, HistoryArguments

call = ConversationQuery(
    **call_header(), method="worker.history",
    arguments=HistoryArguments(session_id="019eac3b-a60c-7a93-a442-3718f660fc8c"),
)
request = ServerMessage(**message_header("epoch-a"), control=None, payload=[call])
received = parse_server_message(request.model_dump_json()).payload[0]

reply = ConversationResult(
    **result_header(received.message_id), method="worker.history", error="history_unreadable",
)
response = WorkerMessage(**message_header("epoch-a"), control=None, payload=[reply])
result = parse_worker_message(response.model_dump_json()).payload[0]
assert result.reply_to == call.message_id
assert result.error == "history_unreadable" and result.page is None
```

这里的 `ServerMessage` 和 `WorkerMessage` 按**发送方**命名。控制端发送查询，Worker 返回结果。若将 `reply_to` 改成外层 `request.message_id`，消息仍有可能通过格式校验，但调度器找不到对应的查询。若同时提供 `page` 和 `error`，则会在[查询模型校验](../../app/contracts/protocol/queries.py)时失败。这两个错误发生在不同阶段。

## 读懂一条消息

[消息模型](../../app/contracts/protocol/messages.py#L179)要求显式传入所有公共字段，包括空数组和允许为空的字段。一个外层消息可以携带多个请求或回复。

| 字段 | 接收端如何使用 |
| --- | --- |
| `protocol_version` | 严格校验整数版本。字符串形式的版本号也会失败。 |
| 外层 `message_id` | 标识这次传输。控制消息的回执通过 `ack_id` 指向它。 |
| `connection_epoch` | 标识连接代际。首次注册和纯 ACK 使用空值。已建立连接上的业务消息必须带代际。 |
| `ack`、`ack_id` | 两者必须一致。纯 ACK 的 `control` 为空、`payload` 为 `[]`，不会触发下一次 ACK。 |
| `control` | 表示注册、注册决定、清单、心跳、推理取消或协议错误。普通业务消息使用空值。 |
| `payload` | 最多 32 项，同一消息内各项的 `message_id` 必须唯一。请求和回复按方向分别校验。 |

每个业务项另有 `type`、`message_id`、`method` 和 `reply_to`。请求用 `tool_call`，其 `reply_to` 为空。回复用 `tool_result`，沿用请求方法，`reply_to` 指向原请求项。重新封装一项时可以换外层消息 ID，重放同一次调用需要保留调用 ID。具体构造函数见[公共头部](../../app/contracts/protocol/common.py#L127)。

### 注册与心跳

1. Worker 用 `register` 声明身份、能力、工作区和恢复信息。首次注册不带旧连接的 ACK，也不能夹带业务请求。
2. 控制端用 `registered` 返回连接代际、心跳间隔、恢复决定和 `ready`。清单需要分页时，Worker 继续发送 `inventory`。收到注册 ACK 不能推断清单已齐或可以派发任务。
3. 已建立连接上，`heartbeat` 可以携带业务项。带执行身份的项必须匹配心跳的任务和分配令牌。心跳不能携带推送凭证续期请求。普通 `WorkerMessage` 可以把续期与文件登记放在同一批。

[Session](../../app/communication/session.py#L125)只为 `register`、`registered`、`heartbeat` 排队发送接收回执。回执可以随下一次写入捎带，也可以单独发送。其他控制消息的约束见[控制消息定义](../../app/contracts/protocol/messages.py#L243)。

## 连接与调度如何分工

| 模块 | 负责的决定 |
| --- | --- |
| [Gateway](../../app/communication/gateway.py) | 为每条连接装配回调、冻结路由、发布连接并驱动本地事件。同一对端替换连接时，先等待前任关闭，再确认候选仍是当前连接。 |
| [Session](../../app/communication/session.py) | 单个读循环接收消息，控制写入顺序、容量和截止时间，管理本地观察任务并在关闭时回收。 |
| [Dispatcher](../../app/communication/dispatch.py) | 按方法和方向选择请求回调，按调用 ID 关联回复，为整条消息确定执行顺序。 |
| [Reactions](../../app/communication/reactions.py) | 让存在共同依赖的消息按到达顺序执行，允许互不依赖的任务并行推进。 |

### 如何找到处理函数

连接建立时，各回调对象调用 `bind(routes)`。请求通过 `register(method, model, callback)` 精确注册，冻结后不能再改路由。排查特定方法时，从接收端的注册点开始。

- Worker 的[状态回调](../../app/worker/transport/state.py)处理执行、停止、恢复拒绝和工作区准备。[业务回调](../../app/worker/transport/business.py)处理历史、文件、模型目录和工作区差异查询。
- 控制端的[连接回调](../../app/controler/workers/callbacks.py)处理启动通知、结果和停止接纳。[Flow 路由](../../app/controler/workers/flow/routes.py)处理 `flow.open_pr`、历史读取、搜索等调用。
- 有固定协议模型的方法若参数损坏或方向错误，不能退回通用模型。注册了处理函数的方法也可能使用通用 `FlowToolRequest`。例如 `flow.open_pr` 的标题类型错误时，请求可以通过消息解析，随后由业务层向该调用返回 `invalid_request`，同批其他调用仍可处理。来自 Worker 的未知方法只有符合 Flow 调用结构时，才可进入返回 `INVALID_REQUEST` 的路径。接收端不会根据输入动态查找同名函数。[方法选择测试](../../tests/test_protocol.py#L248-L257)

回复接收器按调用动态登记。发送前调用 `expect_reply`，回复执行时再次检查接收器仍有效、方法一致、模型匹配。可选的 `on_reply` 先执行，成功后才调用 `deliver`。查询结束时移除接收器，迟到回复不能交给后续查询。[请求生命周期](../../app/communication/requests.py#L23)还要求发送成功，即使已读到回复，也不能把未完成的写入当作成功。

### 哪些操作可以同时运行

同一条消息的业务项依序运行。不同消息按调度键排队。共享任务、调用或清单更新键时，后到的消息等待前面的相关处理完成。业务数组为空的心跳不会仅因携带任务身份就获得任务调度键，可以在处理函数运行期间续租。例如，一条任务的停止请求不能越过该任务先到的消息，另一条任务仍可继续。注册、注册决定、协议错误以及校验错误回复需要等待整条连接上先前的处理结束。[调度规则](../../app/communication/dispatch.py#L236)和[并发测试](../../tests/test_session_events.py#L187)展示了这些约束。

读取与业务执行分开，处理函数可以通过原连接发起查询并等待回复。待处理消息或字节数达到上限时，读循环暂停，腾出空间后再继续。单条消息本身超限则报告 `SessionOverflow`。这样既限制了内存使用，也避免把短时积压误判为连接故障。[容量检查](../../app/communication/session.py#L474)

## 任务何时才算交付

以正常完成的编码任务为例，传输成功后还要完成以下步骤。

1. 控制端发送 `worker.execute`。Worker 报告启动，完成后用同一方法返回 `ExecuteResult`。控制端核对任务、分配令牌、原调用 ID 和终态 ID，再记录结果。
2. Worker 发出 `server.accept_result` 请求。控制端核对原结果，对尚未应用的当前结果执行应用逻辑。若任务已进入停止流程，需按停止状态处理。
3. 控制端返回 `AcceptResultResponse`，其中 `ResultAcceptance` 带有任务、分配令牌和最终状态。Worker 将回复与等待中的接纳请求、当前连接和本地执行记录核对后，才能完成这次交接。

若第二步后断线，排查时要分别核对控制端的结果记录和 Worker 本地待确认记录。已应用结果可以重放接纳回复，不能仅凭缺少回执就重新执行任务。参见[控制端结果接纳](../../app/controler/workers/callbacks.py#L468)、[Worker 确认](../../app/worker/transport/state.py#L413)和[断线恢复测试](../../tests/test_remote_e2e.py#L717)。

## 失败时先检查哪一层

| 现象 | 检查内容 |
| --- | --- |
| 握手遭拒 | 检查方向、版本、注册能力和恢复字段。首次注册使用严格解析，不能靠业务项的错误回复补救。 |
| 一批请求中只有一项格式错误 | 检查外层消息和每项的关联头是否都可信。满足条件时整批拒绝，每项按原方法和原 ID 收到固定校验错误。其他项也不能提前执行。 |
| 收到了回复，调用仍未完成 | 对照请求项 ID、方法、连接代际和接收器生命周期，再检查写入是否成功。 |
| 断线后仍有调用等待 | 检查连接关闭是否清理回复接收器和本地观察任务。连接替换失败时不会恢复已退役的旧连接。 |

[输入校验](../../app/contracts/validation.py#L49)只在错误位于业务项、且精简后的头部仍能通过校验时进入可关联拒绝路径。外层结构错误、无法识别调用身份或已包含错误对象的异常消息不会再生成一轮错误回复。拒绝的心跳批次不能产生 ACK、续租或业务副作用。

校验错误的 `error` 对象只有两个固定字段。不得附加输入、令牌、字段路径或校验器输出。[公开错误模型](../../app/contracts/protocol/common.py#L110)

```json
{"code":"validation_error","message":"message payload failed validation"}
```

## 如何验证

在[隔离的测试环境](../verification/README.md)中运行以下测试。配置测试数据库后才能覆盖租约、任务归属和跨 Worker 查询。

```sh
uv run pytest -q tests/test_protocol.py tests/test_payload_validation.py \
  tests/test_communication_session.py tests/test_communication_gateway.py \
  tests/test_session_events.py tests/test_conversation_proxy.py
```

重点检查三种结果。混合批次中合法的首项不会提前启动，下一条合法消息仍可执行。一个任务的处理被阻塞时，另一个任务仍能完成。连接替换后，旧回复不能结束新查询。[批次拒绝](../../tests/test_payload_validation.py#L59) · [执行顺序](../../tests/test_session_events.py#L187) · [查询关联](../../tests/test_conversation_proxy.py)

## 历史依据

[原设计和修订记录](https://github.com/b1indsight/agentflow/blob/0e5c3217adb5ca8b5d35fda2e49e444311459665/docs/plan/session-event-architecture.md)保留了 [PR #127](https://github.com/b1indsight/agentflow/pull/127) 的方案演变。对照当时的基线时，使用固定提交中的[未知方法参数与错误路径（S16）](https://github.com/b1indsight/agentflow/blob/086e68efe55403e2c7c66b23771e2db3cf78bcbd/tests/test_protocol.py#L185-L193)和[批次及纯 ACK 校验（S19）](https://github.com/b1indsight/agentflow/blob/086e68efe55403e2c7c66b23771e2db3cf78bcbd/tests/test_protocol.py#L299-L325)。
