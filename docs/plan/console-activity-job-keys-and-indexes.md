# Console activity 的 Job 键与索引

键名调整仅涉及结果、评审路由、验收和请求回执四类活动。新增记录只写新键，读取兼容新旧两种格式，旧行原样保留。保持已有活动版本、通知投递、验收和重试语义。仅预留 `job:{job_id}:history`，历史读写及 PR #392 均不在范围内。

## 验收示例

子 Flow 7 的 Attempt 3 有 Job 42 的成功结果及评审路由。创建方已收到该结果，另有一条未送达的结果阻止归档。在现有工作流锁内，创建方用 Job 91 的两个请求确认同一子 Flow。

```python
confirm_locked(tx, caller, child, 91, "a")
confirm_locked(tx, caller, child, 91, "a")
confirm_locked(tx, caller, child, 91, "b")
```

三次均返回 waiting 和 remaining=1。重试 a 返回原回执，b 有独立回执。若全部由新版写入，下列查询应分别得到 Job 42 的 result、review-routing、唯一 settled，以及 Job 91 的 confirmation:a 和 confirmation:b。Job 420 不匹配。

```sql
SELECT key FROM console_activity
WHERE flow_id = 7 AND attempt_id = 3
  AND (key LIKE 'job:42:%' OR key LIKE 'job:91:%')
ORDER BY version;
```

另一条通知激活后，新请求只验收剩余结果，满足既有归档条件时只归档及通知一次。切换 Attempt 后重放 a 仍报 attempt_changed。另用旧键保存 Job 42 的结果和请求 a 的回执，再由新版重放。旧行仍可读，重放不增加活动版本或通知数，只有新产生的验收和请求 b 使用新键。上面的前缀查询只展示新行，业务读取必须同时识别旧行。

## 键与模块契约

|旧键|新键|归属|
|---|---|---|
| `workflow_result:{id}` | `job:{id}:result` | 产生成功或失败结果的 Job |
| `review-routing:{id}` | `job:{id}:review-routing` | 声明评审的 Job |
| `settled:{id}` | `job:{id}:settled` | 已验收的结果 Job |
| `confirmation:{id}:{request_id}` | `job:{id}:confirmation:{request_id}` | 发起请求的 Job，行仍属于子 Flow 和子 Attempt |

- 活动契约统一定义四类键。工作流继续决定结果、路由、验收和归档，Observation.key 仍为字符串。保留完整请求后缀。保持 source、kind、metadata、通知事件 ID 和工具返回结构。confirmed、notification、scheduling 和 Flow 账本键不变。
- CompletionStore.finishes 按 Flow 和 Attempt 读取成功消息，用 metadata 中的 Job ID 校验两种完整结果键。保留版本顺序、旧计划回退和通知左连接中的收件人、目标 Attempt 与来源条件。失败、路由和回执不能冒充结果。按同一 Flow、Attempt 和结果 Job 用 EXISTS 检查两种 settled 键，避免关联放大。调度边升级识别两种结果声明，保留后续 claim 的版本判断。
- 请求回执按子 Flow 和两种完整键查找，随后校验 Attempt，保留 attempt_changed。不能用发起请求的 Job 推断子 Attempt。相同请求只重放原回执，不同请求独立处理。
- ActivityStore 在现有锁内检查两种键的归属和重复内容。摘要包含 key，在 NUL 转义前计算。重放时分别按旧键和新键生成匹配各自存储格式的摘要，新行仅存新键及其摘要。保留真实内容变化产生的版本。两种格式共存时，同一业务事实只处理一次，冲突回执显式报错。
- 控制台保留原始键、历史版本、链接与游标。业务读取按两种键定位同一对象，原始版本仍可回放。更新[账本说明](../architecture/flow-ledger.md)和[恢复流程](../feature-walkthroughs/recovery.md)中的相关说明。

## 索引选择

在新库初始化和已有库的增量更新中增加同一个非唯一 B-tree 全表组合索引。无需改写历史活动。

```sql
CREATE INDEX IF NOT EXISTS ix_console_activity_attempt_key
ON console_activity (flow_id, attempt_id, key text_pattern_ops);
```

|查询|定位方式|
|---|---|
|当前 Attempt 枚举结果|按 flow_id 和 attempt_id 定位，过滤来源、类型和完整键，按版本排序。规划器也可选用已有的 (flow_id,attempt_id,version) 索引。逐行从 metadata 取 Job ID 无法等同于常量点查。|
|已知 Attempt 和 Job|保留业务所需的来源校验。已知类型用新旧完整键等值匹配，包括 settled 关联。|
|指定 Attempt 的新键前缀|前缀含最后的冒号。通用预编译计划可能只将 LIKE 参数用作过滤器。需要范围定位时用 text_pattern_ops 的下界 `key ~>=~ 'job:42:'` 和上界 `key ~<~ 'job:42;'`，旧键另行匹配。|
|未指定 Attempt 的回执、对象和去重|复用 ix_console_digest 的 (flow_id,key) 前导列，按完整键查找。去重按各自键和摘要配对。|

所有来源都能按 Flow、Attempt 和键共用此索引，查询无需指定 source 即可使用。代价是每条活动都要维护索引，且枚举结果时仍需过滤其他来源。仅覆盖 workflow_result 的部分索引无法服务其他来源，因此不再单独创建。

省略 Attempt 的前缀搜索无法保证限定键范围，当前四类业务路径无需新增这种搜索。保留主键、三个业务唯一索引、按 Attempt 读取版本的索引、全表组合键索引和摘要索引。不新增 job_id 索引，也不按键施加唯一约束。

### 移除三个普通索引

新库不再创建下列索引。已有库在增量升级中清理当前 schema 下 console_activity 的这三个索引，兼容只存在其中一部分的情况。保留列和历史数据，重复启动无需再次执行 DDL。升级前排空写入，避免建索引和删除索引时阻塞活动发布。

|移除项|保留的行为|
|---|---|
| `ix_console_pending_agent` | 运行时没有按 awaiting_agent 过滤的路径。保留旧版离线迁移对该列的清理。|
| `ix_console_parent` | 先按对象选择快照内的最新版本，再按 parent_key 过滤，保留回复归属和分页顺序。|
| `ix_console_object` | 快照按兼容新旧键的对象标识和来源相关的更新时间排序。完整键的历史版本查询仍可使用摘要索引的前两列。|

### 合并每轮唯一的 Flow 事件索引

将 `ux_console_flow_attempt_start` 并入 `ux_console_flow_evidence`。同一事务中替换旧的同名索引，按 `(flow_id, attempt_id, kind)` 约束来源为 flow 的 attempt_started、archive、merge 和 archive_correction。每轮四种事件可以共存，每种只能写入一次。Flow 起点与归档 PR 各自的唯一性约束保持独立。

在仅有仓库定义的索引时，新库和升级库都应返回七行。再次初始化后名称集合不变。

```sql
SELECT indexname FROM pg_indexes
WHERE schemaname = current_schema() AND tablename = 'console_activity'
ORDER BY indexname;
```

对同一 Flow 中有多个版本的对象，比较升级前后的最新版本、版本分页、旧快照、回复列表和重复写入结果。保留原来的活动版本号和所有业务唯一性检查。

## 升级与取舍

不回填、不双写、不引入 schema 版本门禁。双写会产生两份活动，回填会改变旧对象身份。兼容方向是新版读旧数据，旧控制器无法识别新键。部署时先排空旧控制器，再由新版接管读写。产生新键后不能直接回退到只懂旧键的版本。保留旧 Worker 延迟上报和重试的兼容性。

## 实施后的验证

- 对真实业务 SQL 比较增加全表组合索引前后的 PostgreSQL EXPLAIN (ANALYZE, BUFFERS)。覆盖有无 source 条件、不同来源占比、多 Attempt、精确键、前缀、自定义和通用计划、无 Attempt 回执及完整验收关联。核对 Index Cond、过滤行数、读页、索引大小及写入成本。
- 覆盖新库和已有库索引安装、旧键与新键组合、同一事实两种键共存、失败与成功结果、并发确认、批量通知、缺失收件人、跨 Attempt 重试、旧计划、调度升级及控制台回放。确认旧行未改动，新写入无旧键，验收、结果和通知不重不漏。
