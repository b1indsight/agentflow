# Webhook 持久接收

验签及请求体校验通过后，`/webhook` 在 PostgreSQL inbox 提交成功才返回 202。
默认请求体上限 25 MiB，可通过 `AGENTFLOW_WEBHOOK_MAX_BODY_BYTES`（1–100 MiB）调整。
相同 delivery/type/body 重投不重置进度；同 ID 不同内容返回 409，数据库写失败返回 503。
413 表示超过读取上限，400 表示缺少身份或非法 JSON。隧道配置仍只公开 `/webhook`。

收件提交后唤醒消费者即可返回。消费者提交后才定向唤醒 PR、CI 或讨论同步。若已显示 done 但业务结果尚未出现，可检查对应 `github_sync_state` 行的 `pending`、`next_at`、`cursor` 和 `failures`。只有 pending 为真时 next_at 才代表执行期限。启动及固定周期会主动读取 GitHub，丢失唤醒无需重投。

升级前停止旧版 Controller 和其他写入进程。数据库初始化会在事务内将 `reconcile_checks` 改名为 `github_sync_state`，保留游标、失败退避和提示版本。旧记录保守复查一次。两个表同时存在时初始化会拒绝继续，需先离线核对。旧版进程不能继续访问改名后的表。

消费者最多并发处理 4 条不同仓库的投递，每个执行单元一次领取一条。业务转换、events 去重和 inbox done 在同一事务内提交。失败回滚后退避，标签查询遇到 GitHub 限流时按 Retry-After 延后领取。
最多尝试 10 次，缺失/非法业务字段直接 blocked。消费者通过线程运行数据库工作，
通知回到事件循环；停机停止领取新投递，等待在途查询和数据库工作结束。进程崩溃后 60 秒 claim 到期可恢复。
插件通知是提交后的尽力操作，不保证跨崩溃执行；任务调度由轮询补偿。

在 control 配置环境运行：

```bash
uv run agentflow inbox status --limit 50
uv run agentflow inbox status --blocked --limit 50
uv run agentflow inbox retry DELIVERY_ID
```

默认按最近收件时间查看。加 `--blocked` 先筛选阻塞投递，再按收件序号从早到晚取指定条数。即使后续已有超过 500 条普通投递，也能查到仍需处理的旧记录。
status 仅显示身份、状态、次数、下次时间和错误类别，不输出事件正文。
retry 仅重置保留 payload 的 blocked 项，不复活 done、不抢占 processing。
先排查并修复错误，再 retry；字段错误需要核对源事件，不能修改已接收正文掩盖身份冲突。

Issue 标签触发遇到全局配额时，收件仍返回 202。消费端回滚创建，`inbox status` 显示 `state=blocked` 和 `error=FlowQuotaExceeded`。该 Issue 等待人工重放。其他 Issue 可以继续处理，创建 Flow 时仍受全局配额限制。运行 `agentflow flow quota` 核对用量。等待归档释放名额，或由管理员调整上限。确认原触发仍需执行后，运行 `agentflow inbox retry DELIVERY_ID`，再查状态和 Flow ID。重放时会重新检查额度。重复投递本身不会解除阻塞。见[拒绝与重放测试](../../tests/test_webhook_inbox.py)。

如果 `state=blocked` 且 `error=FlowQuotaIsolationError`，请检查[控制端写入事务隔离级别](../feature-walkthroughs/first-delivery.md#确认全局剩余名额)。修正为 READ COMMITTED 并更新连接池后，再显式重放原投递。

`LegacyDelivery` 表示 inbox 之前已存在 events 去重记录，无法证明旧业务是否完整执行。
自动重放会继续 blocked，必须人工核对 Flow/job/远端事实后单独修复；不要删除 events 强行
重试或生成新 delivery ID，否则可能重复触发业务。原有业务事件本身不会因升级主动重放。

清理任务在消费者启动时运行一次，之后每轮结束等 60 秒。空闲轮询和新投递不会提前触发清理。每轮先清空完成超过 7 天的 `events.payload`，再移除完成超过 90 天的收件身份和摘要。每步独立取最早到期的 500 项，跳过锁定行。积压需要多轮消化。已登记的业务去重身份继续保留，pending、processing 和 blocked 不自动清理。见[保留边界、批量清理与定时测试](../../tests/test_webhook_inbox.py)。

### 升级收件索引

升级时停止旧控制端和其他写入进程。首次启动会校验完成时间，建立未完成收件和历史清理索引后移除旧索引。大表需预留校验和建索引的锁定时间及新旧索引共存的磁盘空间。可在升级前检查异常行，不读取正文。

```sql
SELECT delivery_id, state, processed_at
FROM events
WHERE (state IS NOT DISTINCT FROM 'done') <> (processed_at IS NOT NULL);
```

预期返回零行。若 `ck_event_completion` 校验失败，初始化事务回滚。核实原始处理结果并修正不一致的记录后再启动，避免凭收件时间推断完成时间。

### 重投与消费顺序

数据库提交成功但 HTTP 响应丢失可安全重投。对从未收到的首次加标签事件，[定期扫描](../architecture/github-app.md)可凭 GitHub 时间线补建仍符合条件的开放 Issue。扫描只对仍有未完成收件的 Issue 暂缓补建，不会重放投递或解除收件阻塞。其他未送达事件仍需在 GitHub 核查补投。生产可用不代表真实业务闭环已验收，见 M5 F3。

同一仓库一次只处理一条投递。队首在退避或处理中时，后续投递仍会等待。进入 `blocked` 后，消费者保留原记录，暂缓同一 Issue 或 PR 编号的后续投递，按收件顺序处理其他编号。没有目标编号的阻塞记录不会拦住后续投递。

例如，Issue 7 的加标签投递阻塞后，针对它的 `/flow stop` 仍会等待，Issue 8 可以正常创建 Flow。重放 Issue 7 时，消费者先完成已领取的投递，再按原顺序处理加标签和停止命令，避免旧触发在停止后创建任务。不要删除阻塞记录。该保证不纠正上游乱序投递。

业务事务会根据事件类型生成一次类型化观测。控制台写入失败时，业务转换和收件确认也会回滚。排查 CI 延迟时请分别核对投递状态、交付 SHA 和远端当前提交。投递已完成只表示提示已处理，已有失败退避不会被提示覆盖。详见[评审链路](../architecture/review-loop.md)。
