# Controller 持久化定时任务

让 Controller 重启后沿用上次的到期时间。只接入过期分配回收。保留其他循环、Flow 派发、Worker 协议和 Webhook 收件流程，独立于 PR #390。

## 现状和规模

[部署模板](../deployment/kubernetes.md)启用一个 serve，升级先停再启。Compose 只提供 PostgreSQL。CLI 启动一个 Uvicorn 服务，[FastAPI lifespan](../../app/controler/http/api.py) 启动 ServerRuntime，退出时等待 shutdown。按[启动代码](../../app/controler/runtime.py)计，常驻任务列表有 13 项，另有可选本地 Worker、指标和按需启动的评审推断。监听、收件和通知与周期工作并存，项目同步、核对、反馈和标签各有自己的调度语义。

[现有周期循环](../architecture/components.md)中，Flow 调度和结果恢复立即运行，分配回收和周期评审先等待，默认间隔 5 秒。各轮结束后重新计时，重启丢失进度。同步回收还可能阻塞事件循环。[配置](../../app/controler/config.py)中结果恢复、核对默认各并发 4，每批上限各 64。[Database](../../app/persistence/database.py) 的同步 psycopg 连接池每池 1 至 4 个连接。以上是部署和代码可验证的并发边界，线上峰值未知。

## 验收示例

拟在 Runtime 中注册，run 由现有后台任务列表托管。示例用可控时钟观察一次重启。

```python
scheduler = TaskScheduler(ScheduleStore(database))
scheduler.register("assignment-expiry", interval=5.0, handler=recover_assignments)
task = asyncio.create_task(scheduler.run())
```

- 12:00:00 首次启动，记录 12:00:05 UTC 到期。12:00:03 重启仍在 05 秒触发。旧循环会等到 08 秒。
- 若停机跨过多个周期，12:00:22 重启只补一次。回收阻塞至 30 秒期间，同名执行最多一次，另一个已到期的测试 Handler 能完成。回收结束后下次到期为 35 秒。
- 处理异常时记录任务名和异常，下一周期重试，其他任务继续。若业务已提交、进度尚未写回即崩溃，重启会重试，已回收的分配不会再次转移。

## 接口和责任

- Controller 的 TaskScheduler 提供 `register(name: str, *, interval: float, handler: Callable[[], Awaitable[None]])` 和异步 `run()`。启动前一次性注册，拒绝空名、重名、非正或非有限间隔及重复启动。运行期每个名字一个串行协程，独立等待和执行。互斥范围是部署约定的单个 Runtime，多副本不在保证内。
- 持久层 ScheduleStore 按稳定名称读或初始化到期时间，并在一轮正常返回或抛出业务异常后保存结束时间加间隔。PostgreSQL 新表只含 `name text primary key` 和 `next_run_at timestamptz not null`。沿用 v3 建库、增量升级和缺失检查，已有库先执行 schema 更新。用 UTC 时间比较到期点，长时间漏跑只执行一轮。改间隔保留当前到期点，下一轮用新间隔。未注册的行不执行，名称不可挪作其他用途。
- 读写失败按间隔退避并记录错误，读取失败时不派发，写入失败时先重试保存同一个到期点。取消不记作完成。调度状态与业务分开提交，允许重放，不承诺恰好一次。等待和调用 Handler 时不持有调度事务或连接。
- Runtime 用一次回收替换原 `_sweep_assignments` 循环，保留指标与告警。[AssignmentStore](../../app/persistence/assignments.py) 继续在原事务中按 Worker、Flow、Job 顺序锁定并复核状态。调度器不解释业务结果。今后 Webhook 可通过业务入口按目标调用同一处理逻辑，由业务层处理参数、并发幂等和收件事务，手动触发不移动周期进度。调度器不依赖 GitHub，也不要求网络请求。
- 同步数据库操作和整次同步回收通过 [asyncio.to_thread](https://docs.python.org/3/library/asyncio-task.html#asyncio.to_thread) 离开事件循环。沿用[消费端](../../app/controler/events/consumer.py)对线程工作的保护和等待方式。停机取消等待和异步处理，等待已开始的线程工作退出后传播取消，Runtime 汇合全部任务再关闭客户端和连接池。线程无法强行取消，停机时间受数据库操作约束。

## 验证与使用文档

用真实 PostgreSQL 覆盖新建、旧库升级、重复初始化、跨连接重建调度器、未到期重启与多次漏跑。用受控时钟和事件屏障验证示例、慢任务隔离、同名互斥、失败重试、取消及关闭顺序。扩展[恢复并发测试](../../tests/test_recovery_concurrency.py)，验证结果处理挂起时回收和评审仍推进，重放时业务状态及指标不重复。更新[组件说明](../architecture/components.md)和[恢复演练](../feature-walkthroughs/recovery.md)，记录注册方法、重启观察步骤、失败与幂等要求并链接验收测试。

## 方案取舍

- 继续使用 periodic 成本最低，但无法恢复到期时间。把持久化加入每个业务循环会重复实现恢复和异常处理。
- [APScheduler 3.x](https://apscheduler.readthedocs.io/en/3.x/userguide.html) 提供 AsyncIOScheduler、合并漏跑和并发上限。持久化 JobStore 要求可定位的函数和可序列化参数，需额外适配 Runtime 服务实例、作业更新与数据库存储。内存模式仍要另存进度。若需要日历规则或动态管理作业，值得重新评估。
- 采用 asyncio 独立协程和现有 PostgreSQL，沿用完成后计时，无需新增服务、分布式租约或常驻占用连接。代价是自行维护上述有限的恢复和取消语义。仅支持固定间隔。
