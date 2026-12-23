# Console activity 的 Job 键与索引

同一 Job 的结果、评审路由、验收和请求回执共享可检索的前缀。保持已有活动版本、通知投递、验收和重试语义。仅预留 `job:{job_id}:history`，历史读写及 PR #392 均不在范围内。

## 验收示例

子 Flow 7 的 Attempt 3 有 Job 42 的成功结果及评审路由。创建方已收到该结果，另有一条未送达的结果阻止归档。在现有工作流锁内，创建方用 Job 91 的两个请求确认同一子 Flow。

```python
confirm_locked(tx, caller, child, 91, "a")
confirm_locked(tx, caller, child, 91, "a")
confirm_locked(tx, caller, child, 91, "b")
```

三次均返回 waiting 和 remaining=1。重试 a 返回原回执，b 有独立回执。下列查询原先找不到这批活动，切换后应分别得到 Job 42 的 result、review-routing、唯一 settled，以及 Job 91 的 confirmation:a 和 confirmation:b。Job 420 不匹配。

```sql
SELECT key FROM console_activity
WHERE flow_id = 7 AND attempt_id = 3
  AND (key LIKE 'job:42:%' OR key LIKE 'job:91:%')
ORDER BY version;
```

另一条通知激活后，新请求只验收剩余结果，满足既有归档条件时只归档及通知一次。切换 Attempt 后重放 a 仍报 attempt_changed。迁移前发起、迁移后重放应得到同样结果，活动版本和通知数不因重放增加。

## 键与模块契约

|旧键|新键|归属|
|---|---|---|
| `workflow_result:{id}` | `job:{id}:result` | 产生成功或失败结果的 Job |
| `review-routing:{id}` | `job:{id}:review-routing` | 声明评审的 Job |
| `settled:{id}` | `job:{id}:settled` | 已验收的结果 Job |
| `confirmation:{id}:{request_id}` | `job:{id}:confirmation:{request_id}` | 发起请求的 Job，行仍属于子 Flow 和子 Attempt |

- 活动契约统一定义四类键。工作流继续决定结果、路由、验收和归档，Observation.key 仍为字符串。保留完整请求后缀。保持 source、kind、metadata、通知事件 ID 和工具返回结构。confirmed、notification、scheduling 和 Flow 账本键不变。
- CompletionStore.finishes 仅选当前 Attempt 的成功结果，按版本排序，按同一 Flow、Attempt 和结果 Job 精确关联 settled。保留通知左连接、创建方目标 Attempt、未送达结果和旧计划回退。失败、路由和回执不能冒充结果。回执先按 Flow 和完整键查，再检查 Attempt。保留 ActivityStore 跨 Attempt 的对象归属校验。
- 控制台对象、版本、父子引用及回放使用同一身份。切换时使旧键缓存失效并重新取快照，验证旧对象链接和历史游标能定位原版本。同步更新[账本说明](../architecture/flow-ledger.md)、[恢复流程](../feature-walkthroughs/recovery.md)及相关样例。

## 迁移与混合版本

采用受控停机切换。旧控制器只识别旧键，直接滚动发布会使其漏读结果和回执。切换前暂停入口、排空事务并停止所有旧控制器及写入进程，部署配置禁止旧实例重启。无法隔离旧进程时不执行迁移。Worker 仍经控制器提交，检查旧 Worker 的延迟结果和重复请求。

1. 备份并预检。新库直接建目标结构。已有库通过持久化 schema 版本门禁阻止旧版重新启动，新版在升级完成前拒绝提供服务。同步适配初始化、就绪检查及离线迁移入口。旧调度边清理在改名前同时识别两种结果声明，保留后续 claim 的版本判断。
2. 在独占写入的事务内，仅映射来源为 workflow_result 且完整匹配的旧键，按 Flow 同步关联引用。保留所有历史版本、时间、Attempt、正文和元数据。已迁移行跳过。两种键映射到同一对象、归属矛盾或无法安全解析时回滚并报告，禁止静默丢行或合并不同版本。
3. ActivityStore 的摘要包含键且在转义 NUL 前计算。为这四类活动保留旧键作为摘要输入，存储和查询统一用新键。同步处理摘要中的父键。保留原摘要，无需从转义后正文重建。验证旧数据和新写入重复提交都命中原有去重规则。
4. 建索引并核对逐 Flow 版本集合、结果与回执数、通知状态和调度边，再提交版本切换。重复升级无操作。失败保持停服并回滚。恢复写入前可恢复备份，恢复后禁止直接降级或用旧快照覆盖新增数据。

## 查询与取舍

- 新增非唯一 B-tree `(flow_id, attempt_id, key text_pattern_ops)`。已知 Attempt 的 Job 精确查询用等值，前缀包含末尾冒号。检查参数化 LIKE 的通用计划，必要时显式传入同排序语义的上下界。枚举全部结果仍需过滤当前 Attempt，不能假设按行 metadata 拼接的条件是常量点查。
- 无 Attempt 的完整键继续使用现有 (flow_id,key) 前导列。避免跨 Attempt 前缀扫描。确需枚举时按 Flow 的各 Attempt 分段查询并单独覆盖空 Attempt，不能从发起方 Job 推断子 Flow 的 Attempt。
- 保留主键、证据唯一约束、按版本分页、待处理、对象、摘要和父键索引。当前没有独立的 Job 索引需要删除。单列 job_id 无法覆盖回执请求维度，增加写入成本。按键唯一会破坏多版本活动。双写两套键会拆分去重身份并重复展示。

## 实施后的验证

在真实 PostgreSQL 上比较升级前后相同数据分布的 EXPLAIN (ANALYZE, BUFFERS)，覆盖完整键、前缀、带与不带 Attempt、预编译参数、验收关联及版本分页，核对 Index Cond、过滤行数和读页。用新库、旧库、冲突回滚、重复升级和混合版本启动验证门禁。覆盖并发确认、重复结果、失败、批量通知、缺失收件人、旧计划、调度恢复、控制台增量刷新和上述示例。
