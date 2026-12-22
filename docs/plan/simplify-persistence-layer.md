# 精简持久层的领取与恢复查询

**目标**　让调度器在同一事务内复用已锁定的 Job 和 Flow，减少领取时的数据库往返。
让必须同步变化的过滤条件和更新围栏各有一处定义。保持调度结果、事务边界、公共仓储接口和历史数据兼容性不变。

## 方案

### 验收示例

在 PostgreSQL 中分别准备两个独立场景。Worker A 的当前连接代次为 e1，库存已就绪。
执行场景只有一个可用目录 X 和一条可首次绑定的 INITIAL Job。推理场景只有一个到期可派发、
尚未超时的推理请求，A 是首选 Worker。沿用[首次交付](../feature-walkthroughs/first-delivery.md)的领取入口。

```python
coding = store.assignments.assign_job("A", "token-1", "e1")
assert coding is not None and coding.workspace == "X"
assert coding.dispatch_authorized_at is None and coding.started_at is None
assert store.flows.verify(coding.required_flow_id) == {}

# In the independent inference scenario
infer = store.assignments.assign_job("A", "token-2", "e1", slot="infer")
assert infer is not None and infer.dispatch_authorized_at is not None
assert store.assignments.assign_job("A", "token-3", "e1", slot="infer") is None
```

在相同初始数据下对照成功领取的 SQL。只统计执行复查通过后、或推理选定 Worker 后按主键整行读取目标 Job 的语句，排除候选扫描、联合复查和更新回读。

| 路径 | 当前 | 预期 | 提交结果 |
| --- | --- | --- | --- |
| 执行 | 两次行锁读取和一次普通读取 | 一次行锁读取 | Job 进入 running，领取次数加一，绑定和执行槽代次一致，恢复等待并记录 JOB_CLAIMED |
| 推理 | 一次普通读取和一次行锁读取 | 一次行锁读取 | 领取次数加一，写入推理槽、任务和截止时间，保留执行槽和仓库绑定原状 |

推理另有选定 Worker 前的[取消检查](../../app/persistence/inference.py)。它在同一连接的嵌套事务中
先读再锁，返回的布尔值同时覆盖无需取消和未取得有效归属等情况。成功路径计入这一步后，
目标 Job 的普通读取从两次降至一次，行锁读取仍为两次。不能凭返回 False 推断已持有可用的锁定快照。

- 另一事务持有目标 Flow 锁时，执行路径跳过该候选。锁后资格失效时也不得绑定。若占槽更新未恰好命中一行，仍抛错并回滚 Job、绑定、Attempt 和账本写入。
- 分别覆盖有关联 Flow 和无 Flow 的推理。候选扫描后若已到领取时的截止时间，沿用超时结算，返回 `None`，不占槽。旧连接代次和受阻的 Flow 不能获得新领取。
- 恢复扫描混入已应用、只读和越过扫描上界的结果，确认按 ID 分页无遗漏且新结果留到下一轮。Webhook 被重新领取后，旧 token 的成功或失败回写均不能释放新租约。

### 跨模块接口与行为

[执行协调器](../../app/controler/workflow/coordinator.py)和[推理调度器](../../app/controler/workers/inference.py)
继续调用 `AssignmentStore.assign_job(..., slot=...) -> Job | None`。服务无需管理锁或传递数据库行。
[分配仓储](../../app/persistence/assignments.py)在同一连接上按 worker → Flow → job 加锁，
由两条路径把已经加锁的 Job 和适用的 Flow 交给共享领取逻辑，移除按 ID 再查和重复加锁。

- 执行保留 Flow 的 `FOR NO KEY UPDATE SKIP LOCKED`、锁后对同一 Job 和目录的联合复查、
  绑定冲突处理与编码后端固定。复用首次 Job 行锁返回值，保留缺行失败、queued 条件更新和槽位代次校验。
- 推理只用候选的稳定标识定位锁。在最终领取阶段，有 Flow 时先锁 Flow，无 Flow 时直接锁 Job。
  领取依据锁返回的最新 Job。保持原有取时点，尤其是等待锁之前的截止时间判断基准，
  保留取消、重试、后端选择和超时结算。拒收、准备失败、派发授权及停止确认仍各自校验所需证据。

[JobStore](../../app/persistence/jobs.py)的未应用结果上界和分页查询必须选取同一集合，
共享 running、可写、已接收且未应用的谓词，分别保留聚合、游标和排序。按 Flow 判断未决结果
另有当前 Attempt 和资源范围条件，保持独立。[WebhookStore](../../app/persistence/webhooks.py)
完成与失败更新共享清空租约字段及 delivery、processing、claim token 条件，分别保留成功回执、
退避和阻塞策略。沿用仓储内静态 SQL 片段和参数绑定。

短方法按调用契约筛选。共享领取逻辑直接消费锁定行，保留 `JobStore.get_job` 的历史类型解码。
[Store](../../app/persistence/store.py) 继续为 CLI、live smoke 和测试装配同一事务的仓储。
Review 的可空查询与强制归属校验、对账的 PR 与反馈来源、Worker 的默认行与目录投影、
停止意图的单条兼容读取与完整恢复扫描都有不同用途，保留这些入口和各自的返回、报错语义。

[FlowStore](../../app/persistence/flows.py) 继续独占状态写入，保持同状态事件写入、受保护的空操作、
归档事实以及 `verify` 的锁内回放和历史只读返回值。保留旧库绑定所需的 repo_identity 写入，
不改 schema、在线升级、持久化格式或依赖方向。按[边界检查](../../tests/test_boundaries.py)
禁止持久层依赖 app.controler、app.worker 或 githubkit。实施时同步修订
[架构表](../architecture/simplified-architecture-table.md)的重复读锁说明，解释保留联合复查的原因。

### 备选方案与取舍

- 保留按 ID 统一领取可把锁集中在一处，但执行分支在建立绑定前已经需要 Job 锁，重复往返仍在。
- 直接用推理扫描快照或删除执行复查会丢失并发更新后的事实。接受两条路径各自明确取得所需锁的少量重复。
- 删除 Store 或用统一仓储生成器替代短方法，会让调用方重建事务装配，或隐藏查询差异。仅收拢必须同步的 SQL，
  保留领域边界，避免把业务条件移入上层。
