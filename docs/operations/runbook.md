# 常驻运行与排障

首版为单 serve、固定 worker ID/root/HOME。部署入口见 [部署文档](../deployment/README.md)，
不新增部署 CLI；Cloudflare 只属于接入部署。生产环境完整恢复与 RPO/RTO 尚未验收。

## Flow 卡住时先看什么

先看控制台「执行记录」中的任务状态和错误码。排队或运行中的任务可能还在自动重试。
控制台只显示错误码，保留了多个阶段的错误时，优先显示结果校验错误，其次是准备错误。

| 错误码 | 排查方向 |
|---|---|
| `preparation_error` | 检查派发前读取 GitHub 的失败原因和重试时间。 |
| `verification_error` | 检查工作区基线、分支名或编码结果校验是否失败。 |
| `execution_error` | 检查 Worker 执行和后续处理。缺少阶段信息的历史错误也使用此码。 |

在能访问数据库的 control 环境运行 `agentflow flow show <id>`。分别检查准备错误、PR 与反馈来源的上次成功和下次检查时间、执行绑定及未完成的 GitHub 回写。内部执行错误留在详情和日志中，不会作为 GitHub 评论发布。

| 阶段 | 默认行为与配置 |
|---|---|
| 派发前读取 GitHub | 临时错误遵守 Retry-After，保留原 Worker 绑定。`AGENTFLOW_PREPARE_MAX_FAILURES` 默认 5，`AGENTFLOW_PREPARE_RETRY_WINDOW_SECONDS` 默认 900；重启不重置预算。这不覆盖凭据签发或 Worker 执行。 |
| 查询已追踪 PR | `AGENTFLOW_RECONCILE_INTERVAL_SECONDS` 默认 300；`AGENTFLOW_RECONCILE_BATCH_SIZE` 默认 64；`AGENTFLOW_RECONCILE_CONCURRENCY` 默认 4。补查不会补建漏失的 Issue 触发。 |
| 已接收结果等待确认 | `AGENTFLOW_RESULT_RECOVERY_CONCURRENCY` 默认 4（1–64），`AGENTFLOW_RESULT_RECOVERY_BATCH_SIZE` 默认 64（1–1000）。结果恢复与租约回收分别进行。 |

修复明确的失败后可运行 `agentflow flow retry <id>`。若修订已推送、只是通知被明确拒绝，只重试失败的通知，不重新编码；发送结果不明时先查远端回执，不盲目重发。已归档的 Flow 用 `agentflow flow resume <id>` 重新开工；无 PR 的调查可用 `agentflow flow finish <id> succeeded --summary '调查结论'` 结束。用 `agentflow flow history <id>` 查看同一 Flow 归档和重新开工前后的记录。

## 从积压定位到一次派发

在同一部署用只读数据库账号执行以下命令。先在 Worker 领取前后各留一份[快照](../feature-walkthroughs/system-snapshots.md)，检查每次命令的退出状态。采集失败会保留原文件。离线对照仅需两份文件。

```sh
agentflow snapshot take --output before.jsonl
# 等待一次领取
agentflow snapshot take --output after.jsonl
agentflow snapshot diff before.jsonl after.jsonl
```

对照输出末尾按 Flow 给出事实区间。假设 Flow 42 的区间为 `(1, 3]`，回到同一个数据库查看这段历史，并重建两个端点的状态。

```sh
agentflow flow trace 42 --after-version 1 --through-version 3
agentflow flow replay 42 --through-version 1
agentflow flow replay 42 --through-version 3
```

如果 v3 为 `job_claimed`，应能看到 `queued` 变为 `running`。区间两端相同表示没有新的账本事实，直接检查 Job 和 Worker 的字段变化。区间为空值时先检查部署、采集顺序和历史范围。重放只读，不会重发任务。省略截止版本可核对当前行，`differences` 列出偏差字段。参见[联合测试](../../tests/test_snapshots.py)。

开启[链路追踪](../architecture/components.md#一次派发的耗时在哪里查)后，先按部署、`agentflow.flow_id=42`、`agentflow.version=3`、`agentflow.committed=true` 查 `agentflow.transition`。再按 Job 和 Attempt 找到派发与执行记录。领取先于派发，二者共用 Flow 的 `trace_id`，可分别从各自的根 Span 查看耗时。采样、导出故障和事务回滚都可能影响查询结果，业务结论以账本为准。

## Linux systemd（手动更新）

先按直接进程文档安装固定 commit 的 `/opt/agentflow/.venv`，worker 另外安装同镜像版本的
Git、jj、Codex 并确保 service PATH 可见；模型认证使用 `CODEX_API_KEY` 或预置受限 HOME。
两个非登录系统账号 `agentflow-control` / `agentflow-worker` 分别拥有 control 与 worker-1 数据目录。
`/etc/agentflow/{serve,worker-1}.env` 由 root 拥有、0600，systemd 读取后传给对应进程。
App 私钥仅 control 可读；worker env 不得放 DB URL、App key 或 tunnel 凭据。

```sh
sudo install -d -o agentflow-control -g agentflow-control -m 0700 /var/lib/agentflow/control
sudo install -d -o agentflow-worker -g agentflow-worker -m 0700 /var/lib/agentflow/worker-1/root /var/lib/agentflow/worker-1/home
sudo install -m 0644 deploy/systemd/agentflow-serve.service deploy/systemd/agentflow-worker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now agentflow-serve agentflow-worker
sudo journalctl -u agentflow-serve -u agentflow-worker --since '10 minutes ago'
```

账号、依赖和私密 env 应先创建，命令不生成凭据。工作目录必须存在；只启动一个 serve unit。
worker token/ID/WSS/CA 与现有 [worker 配置](../deployment/docker.md) 同义；serve 设置私有监听地址。
跨主机经内部 TLS 网关连接，公网仍只放行 webhook；勿为方便而公开 worker/metrics 路由。
unit 的 cgroup 在超时后会清理子进程，但强杀不是应用层 stop receipt，仍需遵守恢复 fence。
Worker 更新命令不操作 systemd；服务停止和启动由操作者分别执行，原地更新不变更执行路径。
systemd 实际主机验收尚未执行。

## Worker 显式自更新

正式 uv Git 安装在原入口执行 `agentflow worker --update`，自动查询并更新当前包及依赖，
通过新进程版本、CLI 和依赖核验后退出。人工完成既有任务和确认、正常停止共享安装的全部 Worker，
更新成功后使用原启动方式重启；源码检出不执行此更新命令。
保持原登录用户、HOME、ID、root、journal 和认证；若使用系统服务，先人工停止并禁用自动重启。
CLI 的安装目录锁拒绝与本版 Worker 并发更新，但旧版本进程和手工包管理器仍须人工停止。
不操作服务、不创建版本目录或独立环境，失败可能部分改变现有依赖；保持停止并修复原环境。

没有后台发布检查、自动空闲切换或暂停接单协议。操作步骤见
[Worker 更新部署](../deployment/worker-update.md)。Server 更新仍按
[Server 更新](../deployment/server-update.md)的普通预检、停旧和启新流程执行，不等待 Worker 更新。

## Server Webhook 更新

独立更新器监听仓库 Images 完成事件，验签后写主机本地文件队列，由单消费者部署。
它不使用业务 inbox 或宿主机数据库连接。先查 `image_event.py status` 和 operation.json；
failed 可重投或 retry，running/停旧后的 incomplete 直接按原镜像续作，不删文件解锁。
已 Ready 不重复停启，队列损坏、目标 UID/配置冲突须明确处置；不回滚或强删。
首次端口、TLS、secret、状态目录和命令见 [Server 更新](../deployment/server-update.md)。

## 日常与故障操作

先保存时间、部署 commit/digest、delivery/Flow/job/worker ID、停止/恢复边界，避免记录 token/正文。
用 `agentflow workers`、`agentflow inbox status` 及 [日志指标](observability.md) 确认状态；
用 `agentflow --help` 查看现有 flow 查询命令。不要直接改数据库状态或清 journal 解锁。

没有控制台时，在 control 环境用 `agentflow flow create OWNER/REPO --installation-id N --content-file PATH` 提交任务；`--content-file -` 从标准输入读取，也可改用 `--content TEXT`。已有 Issue 则改用 `--issue-number N`，不要同时提供内容。可选组织 Projects 的状态与重试命令见 [GitHub App 接入](../architecture/github-app.md)。

| 场景 | 操作与继续条件 |
| --- | --- |
| worker 短断连 | 保留原进程/root，等待相同身份恢复与结果 ACK；不能并起相同 ID |
| worker 旧进程未知 | drain 并隔离旧机器/Pod；持有 binding，直到有可验证停止证明 |
| DB 暂停/连接失败 | 停新入口并恢复 DB；确认快照新鲜、inbox 和结果恢复后再接入 |
| 重复 webhook | 查相同 delivery；仅已确认可重试的 blocked 使用 `agentflow inbox retry DELIVERY` |
| ACK 丢失 | 保留 terminal journal，让相同身份重连重放；不重新执行模型来补 ACK |
| SIGTERM/SIGKILL | 检查进程/cgroup、journal、未应用结果和 stop 状态；重启不等于释放成功 |
| 归档失败 | 分别核对合并事实、原执行的停止回执和控制端通知。保留绑定和 root，勿删除卷 |
| GitHub 比备份更新 | 保持派发关闭，按 [恢复边界](backup-restore.md) 做只读远端核对 |

停止/排空详见 [cancel/drain](cancel-drain.md)。K8s 不强制删 Pod；Docker 不删数据卷。
升级、凭据变更分别见 [升级](upgrade.md)、[轮换](credentials.md)。

<a id="alerts"></a>
## 告警

Prometheus 加载 `deploy/monitoring/alerts.yml`，job 名必须为 `agentflow` 和 `agentflow-backup`。
服务 scrape 使用独立 bearer 文件、私有网络，参见观测文档；Alertmanager 接收方由部署者配置。
告警没有自动发通知，也没有自动执行 retry/cancel/释放 binding。

`AgentFlowIssueRepair` 在最近 10 分钟内有补建或检查失败时告警。按 `outcome` 区分结果，在控制端结构化日志里按 `repository`、`issue_number` 定位。仓库列表查询失败时可能没有 Issue 编号。

- `recovered` 对应 `issue_flow_recovered`，用 `flow_id` 核对新任务并排查原投递，避免重复触发。
- `failed` 对应 `issue_repair_failed`，检查异常类别、GitHub App 权限、限流和 Flow 配额。扫描会在下一轮重试。若收件箱有阻塞，先按[收件恢复流程](webhook-inbox.md)处理。

规则：inbox 最老 >5m、blocked>0；queued 且无 online/busy worker 持续 2m；结果恢复/归档 >10m；
采集快照 >60s 或从未成功；服务不可 scrape；备份失败、成功距今 >26h、监控缺失。
除无 worker 为 2m，其余持续 1m 触发。阈值是示例，不是 SLA；长模型任务应调整。
`archive_pending_age_seconds` 只包含活动且仍绑定 Flow 的最新非成功 archive job。
旧的 archive/reconcile 历史年龄指标不用于这些告警。online/busy 是登记事实，不能证明能接新 Flow；
draining worker、容量不足和长期 busy 需结合 queued 年龄人工检查。

备份管理方通过内部 textfile exporter 提供两个 gauge（成功时间为 UTC Unix 秒）：
`agentflow_backup_last_success_timestamp_seconds`、`agentflow_backup_last_run_success`（0/1）。
仅完整生产备份验证成功后原子更新成功时间；失败只设 last_run_success=0，保留旧成功时间。
fixture 脚本不会发布这些值。exporter job 设为 `agentflow-backup`；未接入会产生 Missing 告警。
缺数据不能解释为零积压；先排查 Unavailable/SnapshotStale/BackupMissing，再看业务数值。
当前示例按一个部署编写；多部署需加入 deployment 标签并改按部署检测缺失。

本地或 CI 用固定 Prometheus 3.5.1：`promtool check rules deploy/monitoring/alerts.yml`，
`promtool test rules deploy/monitoring/alerts.test.yml`。覆盖触发、持续时间、恢复和无数据。
依据：[官方规则测试](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/)。
