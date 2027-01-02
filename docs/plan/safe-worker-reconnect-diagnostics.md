# Worker 重连失败时，怎样判断 WebSocket 升级是否完成？

[Issue #252](https://github.com/b1indsight/agentflow/issues/252) 中，Worker 持续更新健康文件，但一直显示离线。另起的探针收到 HTTP 101，只能说明那次探针完成了升级。原进程的[重试警告](../../app/worker/transport/client.py)把异常放进消息正文，[日志出口](../../app/telemetry/logging.py)按设计丢弃正文，运维人员只能看到 `application_log / unspecified`。

让每次准备重试的 Worker 输出一条可检索的警告，说明本次连接是否完成升级、异常类别及可用的数值错误码。保留原有重试策略。本次不推断事故根因，不改变注册、协议版本、健康文件或控制端恢复策略。

## 验收演示

沿用 [Worker 连接测试](../../tests/test_worker_client.py)的运行环境和[模拟连接](../../tests/fakes.py)，取 `client = runtime.transport`，分别用 JSON 和 text 捕获 `configure_logging("worker", format_name, output)` 的完整输出。以模拟时钟推进重试，按顺序让同一个客户端经历拒绝升级、升级后注册前失败、TCP 连接被拒绝。下面是拟议的调用示例，所有敏感值均为测试标记。

```python
denied = Response(
    403, "private-reason",
    Headers({"Location": "wss://private.invalid/path?token=private-query",
             "Set-Cookie": "session=private-cookie"}),
    b"private-body",
)
upgraded = ScriptedConnection()
attempts = iter([
    InvalidStatus(denied),
    upgraded,
    ConnectionRefusedError(errno.ECONNREFUSED, "private-socket-message"),
])

@asynccontextmanager
async def connect(*args, **kwargs):
    attempt = next(attempts, None)
    if attempt is None:
        raise asyncio.CancelledError
    if isinstance(attempt, Exception):
        raise attempt
    yield attempt

def build_callbacks(session, cleanup):
    raise SessionClosed("private-payload")

monkeypatch.setattr("app.worker.transport.client.connect", connect)
ws = WebSocketConfig("wss://private.invalid/ws", SecretStr("private-token"), 1, 30, 0)
with pytest.raises(asyncio.CancelledError):
    await client.run(ws=ws, build_callbacks=build_callbacks)
```

预期收到三条 `WARNING`，均为 `event=worker_reconnect_failed`。表中空缺的字段应省略。

| 本次尝试 | `reason_code` | `exception_type` | `http_status` | `errno` |
| --- | --- | --- | --- | --- |
| HTTP 拒绝升级 | `before_upgrade` | `InvalidStatus` | 403 | — |
| 101 后构建回调失败，尚未发送注册请求 | `after_upgrade` | `SessionClosed` | — | — |
| 下一次拨号失败 | `before_upgrade` | `ConnectionRefusedError` | — | 本机 `errno.ECONNREFUSED` 的整数值 |

- 检查两种格式的全部日志行，禁止出现任何 `private-` 标记、URL、请求或响应头名、Bearer 凭据、异常正文和报文。另用带敏感类名的未知异常、伪造的日志字段和布尔或字符串错误码验证过滤。拒绝升级时还要覆盖含敏感响应头的握手异常。
- 本例无抖动，等待依次为 1、1、2 秒。第二次在原有重置点之后失败。连续拨号失败应按原上限退避，保留原抖动与可中断等待。取消、主动停止和致命的 `WorkerStartupError` 不应新增重试或重试警告。

## 跨模块约定

- [WorkerTransportClient.run](../../app/worker/transport/client.py) 拥有每次尝试的阶段。每次拨号从 `before_upgrade` 开始，成功进入 `connect` 的异步上下文立即切换为 `after_upgrade`，覆盖身份头检查、会话建立、运行和退出。该阶段对[注册是否确认](../../app/worker/transport/state.py)不作判断。仅替换现有可重试异常分支中的格式化警告。外部传入的 transport 仍由调用者负责重连。
- Worker 识别实际异常类型，向日志层绑定固定事件、阶段、受控类别和可选整数，使用固定消息，不传异常对象、响应对象或 traceback。对 WebSocket 拒绝升级的 `InvalidStatus` 和依赖版本支持的代理拒绝异常 `InvalidProxyStatus` 读取 `response.status_code`，对 `OSError` 读取 `errno`。不解析异常字符串，不把成功升级的 101 当成后续失败的状态码。
- [日志出口](../../app/telemetry/logging.py)统一约束 JSON 和 text。仅该事件接受上述诊断字段。异常类别限定为 `InvalidStatus`、`InvalidProxyStatus`、`InvalidHandshake`、`gaierror`、`ConnectionRefusedError`、`ConnectionResetError`、`TimeoutError`、`SSLCertVerificationError`、`SSLError`、`OSError`、`SessionClosed`、`SessionTimeout`、`WorkerProtocolError`，其余用固定值 `unknown`。具体类别优先于基类。禁止用任意类名或附带异常覆盖该字段。HTTP 状态限 100–599，errno 保留有符号整数，两者均排除布尔值，缺失或无效则省略。
- 保持[组件依赖方向](../architecture/components.md)，日志层无需导入 Worker 或 WebSocket 类型。其他事件的异常记录和未标注日志的回退规则不变。实现时在[日志说明](../operations/observability.md)列出字段，并在[掉线恢复演练](../feature-walkthroughs/recovery.md)补充按阶段排查的示例和回归测试链接。

## 方案取舍

- 保持现有警告或只改消息措辞，脱敏后仍无法区分拨号、升级和会话失败。开放消息正文或直接记录异常可能带出 URL、认证头和服务端响应。固定类别会损失未知异常的细节，换来可核查的输出范围。
- 用 `connected`、连接 epoch 或退避时长推断阶段，会把升级后、注册确认前的失败误归为拨号失败。直接记录本次升级边界，无需新增注册状态或跨模块回调。
