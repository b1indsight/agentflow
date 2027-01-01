# 队列长度没变时，怎样找出被领取的作业？

在控制端用同一部署的两份快照对照。即使新排队的作业刚好补上空位，也能从 Job ID 找到原作业、领取它的 Worker 和受影响的 Flow。

## 在领取前后各采集一次

使用已配置 `AGENTFLOW_DATABASE_URL` 的控制端环境。数据库需要完成当前版本的初始化或升级，采集账号只需读取权限。选一个仅自己可访问的目录，使用两个不同的文件名。

```sh
agentflow snapshot take --output before.jsonl
# 等待目标 Worker 领取作业
agentflow snapshot take --output after.jsonl
```

每次采集在一个可重复读的只读事务里分批读取所有仓库，包含已归档和历史只读的 Flow。采集中途发生的领取会在下一份快照体现。文件按 `0600` 创建，写完才在同一目录原子替换目标。数据库不兼容、超过 120 秒的采集预算或写入失败时命令以非零状态退出，原文件仍在。先检查命令退出状态，避免误用旧文件。

快照保留仓库名、实体标识和业务状态。任务、评审正文、结果载荷、令牌、本地路径和错误原文不在[导出白名单](../../app/snapshot_rows.py)内。文件仍含内部信息，按运维数据保管。它不能恢复数据库或工作目录。

## 离线查变化

两份文件可复制到另一台已安装相同版本 AgentFlow 的机器上。对照无需连接数据库、Worker 或 GitHub。

```sh
agentflow snapshot diff before.jsonl after.jsonl
```

输出为 JSONL。先按 `entity` 和 `key` 找实体，查看 `change` 和 `fields` 中的 `before`、`after`，再按 `flow_ids` 找末尾对应的事实区间。没有变化时标准输出为空，退出码为零。若 Flow 42 的创建事实为 v1，v2 为展示记录，Job 81 在 v3 被领取，应看到以下结果。

- `flows` 的 42 和 `jobs` 的 81 均由 `queued` 变为 `running`。查看 `flow_executions` 的绑定和 `workers` 的当前作业，按 Worker 标识与工作区 ID 联合定位。旧绑定中不符合当前工作区 ID 格式的值会转为带 `legacy-` 前缀的稳定摘要。
- Flow 42 的区间为 `(1, 3]`。在同一来源的账本里，用 `after_version=1`、`through_version=3` 回查。活动头 `activity_version` 还会统计展示记录，单独推进时不会产生差异。
- 若领取后又重新排队，状态相同也可能有 `fact_version` 变化。若只有 Job 或 Attempt 变化，区间可能为 `(3, 3]`，表示期间没有新事实。端点缺失或版本倒退时 `interval` 为 `null`，检查文件顺序和历史证据，切勿补猜版本。

还可以检查等待关系、配额、租约过期、停止请求、Webhook 收件、结果应用与副作用、评审、通知、定时任务、GitHub 同步和项目投影。[对照](../../app/snapshots.py)只反映两个时点的差异，无法补全所有中间过程。

按[运维手册](../operations/runbook.md#从积压定位到一次派发)将这两个版本直接传给 `flow trace` 和 `flow replay`。使用同一个数据库账号和部署。三个读取命令只需要数据库连接配置，连接时每个地址的超时为 10 秒。

## 判断数据是否可用

- 查看首行的采集时间与来源。Worker 的 `last_seen_at` 表示控制端最后收到报告的时间，纯心跳刷新不产生变化。离线或缺报时 `reported_generation` 可为 `null`，工作区记录消失时标为 `unknown`，不能据此删除工作区。Worker 本机和 GitHub 实时状态均未知。
- 版本、部署、范围、字段、键顺序、唯一性、尾行数量或 SHA-256 校验失败时，命令非零退出且不输出部分差异。重新取得同一来源的完整文件。校验值能发现损坏，来源可信度仍取决于文件保管和传输方式。
- 部署指纹使用数据库、schema、Flow 表标识及 PostgreSQL 集群标识。若账号无权读取集群标识，则改用连接主机和端口。保持两次采集的访问权限和连接入口一致，跨部署或重建数据库后重新采集基线。

## 在独立测试库复测

设置 `AGENTFLOW_TEST_DATABASE_URL` 指向可创建临时 schema 的测试库，在仓库根目录运行以下命令。

```sh
uv run pytest -q tests/test_snapshots.py
uv run python -m benchmarks.snapshots --archives 50000 --samples 50
```

[基准脚本](../../benchmarks/snapshots.py)在临时 schema 中为每个归档 Flow 建一轮 Attempt 和一个完成的 Job，保留表触发器和索引。它预热一个活动工作区，分别在空闲时和采集事务内计时同一作业的领取，再重新排队。输出包含 CLI 启动到文件发布的总耗时、子进程峰值 RSS、文件字节数以及领取耗时的中位数和 P95。测试数据不含生产环境的长账本、外部服务延迟或大正文。
