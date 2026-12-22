# 连接级有界后台任务池

[Worker 查询和文件读取](../../app/worker/transport/business.py)、[控制端文件请求](../../app/controler/workers/files.py)和[推送凭据续签](../../app/controler/workers/credentials.py)各自维护后台任务、唤醒驱动并在断连时回收任务。将这套生命周期交给 `app/communication`，每条连接仍有各自独立的业务配额。保留协议、错误映射、权限判断和连接替换顺序。工具调用、执行任务、请求代理和 Session 的 watch 配额均在范围外。

## 验收示例

沿用[慢签名测试](../../tests/test_push_credential_renewal.py#L153)的真实连接驱动。两份分配已启动，第一份签名由事件阻塞，第二份可立即完成。下例展示重构前后应一致的行为。

```python
slow = renewal_message(first.id, first.assignment_token)
await socket.incoming.put(json.dumps(slow))
await entered.wait()

duplicate = renewal_message(first.id, first.assignment_token)
await socket.incoming.put(json.dumps(duplicate))
busy = await receive_item()
assert busy.reply_to == duplicate["payload"][0]["message_id"]
assert busy.error == "push credential renewal busy"

fast = renewal_message(second.id, second.assignment_token)
await socket.incoming.put(json.dumps(fast))
done = await receive_item()
assert done.reply_to == fast["payload"][0]["message_id"]
assert done.secret.repository == sibling.repo

with store.transaction() as tx:
    tx.lock_workflow(flow.id)
    tx.stops.request(flow.id)
session.wake()
assert (await receive_item()).method == "worker.stop"
release.set()
denied = await receive_item()
assert denied.reply_to == slow["payload"][0]["message_id"]
assert denied.secret is None and denied.error == "inactive coding assignment"
```

重复请求不得再次签名。慢任务期间，同连接的心跳、其他请求和停止通知仍可推进。另用事件控制以下时序，覆盖仅在压力下出现的差异。

- 分别占满下表中的池。下一次请求立即得到对应忙回复，不启动工作。已完成但驱动尚未取出的任务仍占名额和去重键。取出后可再次提交，其他池的名额始终可用。
- 让成功的读取或签名排在一次写入之后，等待发送锁期间撤销文件访问或变更分配范围。释放锁后只收到关联原请求的降级错误，不含文件内容或凭据。仍有效时只收到一次成功回复。
- 在大文件读取或签名期间断连并重连同一 Worker。旧任务取消并结束，旧结果不写入新连接。新连接可使用全部名额并为同一任务重新续签。单独取消一个请求时，验证其他并发请求仍可完成，区分请求取消和整条连接关闭。[文件请求回收](../../tests/test_file_proxy.py#L113)

## 跨模块接口与行为

在 `app/communication` 提供以下接口。类型草图中的 `T` 是端点定义的结果，包含回发所需的请求上下文。池只持有本连接的唤醒方法，不查询当前 Worker 路由。

```python
class ConnectionTaskPool[T]:
    def __init__(self, wake: Callable[[], None], *, limit: int) -> None: ...
    def try_start(
        self, work: Callable[[], Coroutine[Any, Any, T] | None], *,
        key: Hashable | None = None,
    ) -> Literal["started", "busy", "declined"]: ...
    def completed(self) -> Iterator[T]: ...
    async def aclose(self) -> None: ...

async def send_guarded(
    session: Session[Incoming, ServerMessageUnion], item: ServerPayload, *,
    is_current: WriteGuard, rejected: ServerPayload,
) -> None: ...
```

1. 端点在串行驱动内同步提交。池先检查容量和非空键冲突，忙时不调用工厂。通过后工厂才创建协程，或返回 `None` 拒绝准入。这样续签可在忙判断之后、创建任务之前同步核对范围。端点当场发送对应拒绝回复，不排队。池用 `asyncio.create_task` 跟踪获准工作。
2. 完成回调读取未取消任务的异常并调用 `Session.wake()`，不发送消息。[Dispatcher](../../app/communication/dispatch.py) 的原有 `before_wait` 回调逐个消费 `completed()`，按提交顺序检查本轮快照，跳过未完成项。每次仅移除即将交付的任务和键，再取结果。意外异常沿驱动传播，提前中断时其余任务仍可回收。
3. 端点负责封包和错误映射。普通回复沿用 `send` 或 `send_payload`。两类敏感成功回复共用 `send_guarded`，将同步或异步判断原样传给 [Session.send_payload](../../app/communication/session.py#L370)。Session 在发送锁内、进入传输前判断。仅当返回 `False` 时在原连接补发一次端点提供的错误。关闭、取消和写入异常沿原路径传播。
4. [Worker Runtime](../../app/worker/runtime.py) 和[控制端 Runtime](../../app/controler/runtime.py) 仍按连接创建回调。Worker 保留关闭检查、先查询再文件读取的交付顺序和后续工具处理。控制端保留文件回调及 [Flow 回调对续签的托管](../../app/controler/workers/flow/routes.py)。各自关闭时调用池的 `aclose()`，取消全部剩余任务，等待全部结束并清空记录，不再回发。

| 端点与独立配额 | 准入与忙回复 | 成功回复与失败处理 |
| --- | --- | --- |
| Worker `_queries` 共 2 个 | 历史查询只受容量限制。工作区差异、模型目录另查 `ready()`。历史和差异拒绝时返回 `query_busy`，目录返回空 `catalogs` | 一律用请求的 `connection_epoch` 构造单项 `WorkerMessage`，包括拒绝回复 |
| Worker `_file_reads` 4 个 | 满时返回 `query_busy`，不查 `ready()` | 发送时取 `session.epoch`，包括忙回复 |
| 控制端文件登记、读取、分享共 4 个 | 保留信封授权及各方法的结果类型，满时返回 `query_busy` | 仅成功的 `ReadFileCall` 由 `_still_authorized` 复核文件权限、分配和停止态，拒绝时返回 `file_not_found`。保留文件及数据库错误映射 |
| 控制端续签 `MAX_PAYLOAD_ITEMS` 个 | 先 `validate_active`，再按 `job_id` 去重及检查容量，冲突返回 `push credential renewal busy`。随后检查 `execute`、停止态及分配范围，拒绝时返回 `inactive coding assignment` | 签名的 `GitHubError` 映射为 `push credential unavailable`。成功时由 `_renewal_current` 复核停止态、分配令牌和原范围，拒绝时返回 `inactive coding assignment` |

移除 `_QueryPool` 及控制端两份任务表和重复的完成、清理逻辑。端点依赖通信层，通信层只使用标准库、已有协议和通信类型，遵守[包边界](../../tests/test_boundaries.py#L101)。无需协议迁移或兼容适配。实现时同步更新[架构表](../architecture/simplified-architecture-table.md)中连接循环、文件回调、续签和 Worker 查询的职责说明。[文件读取](../feature-walkthroughs/conversation.md)和[凭据续签](../feature-walkthroughs/continuation.md)的用户操作不变。

## 备选方案与取舍

- 保留三份实现会让异常消费、名额释放和断连清理继续分散，后续修正需要逐处核对。
- 每条连接共用一份配额或借用 Session watch 会让大文件读取挤占查询或其他观察任务的名额。
- 让池直接识别文件、分配和签名结果会把业务依赖引入通信层。选择由端点保留短小的交付循环和结果上下文，换取独立的封包策略，并让 Session 继续掌握实际写入时机。
