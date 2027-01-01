# 持久化 Worker 技能同步

让控制端追踪执行型 Worker 真正完成的技能同步，保留现有的后台克隆、快照选择和固定规则。

## 验收示例

配置技能仓库并连接 Worker。派发执行前 Worker 收到来源，定向 Job 从 queued 转为 running。阻塞克隆时，已有快照仍可用，Job 不占执行槽。发布新版本后任务进入 done，克隆失败进入 failed。清空配置也等待回执。首次无配置不创建任务。

同仓库再次推送或切换配置时，只允许最新同步发布版本。重连时按当前设置重新领取未完成的任务，旧回执无效。见[恢复演练](../feature-walkthroughs/recovery.md)。

## 模块与兼容性

[控制端](../../app/controler/workers/skills.py)合并刷新通知，仅在发送前签发只读凭据。[存储层](../../app/persistence/worker_jobs.py)统一维护分配和回执，按 Worker 限制一个活跃同步。Worker 在后台操作结束后回复调用 ID 和有限错误码。升级 v3 数据库约束和索引，协议 v74 两端配套部署，保留既有快照和执行日志。见[存储架构](../architecture/worker-storage.md)和[升级步骤](../operations/upgrade.md)。

## 取舍

仅记录发送成功会掩盖克隆失败。等待克隆才派发会阻塞仍有可用快照的工作。采用独立回执，允许重连后重新克隆，不持久化凭据或重放 Worker 本地回执。
