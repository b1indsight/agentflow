# 同一仓库为什么有的 Flow 能并行，有的要排队？

Worker A 有两个仓库工作区，分别处理 CSV 日期和导出编码。第三个 Flow 即使读到同一份仓库，也必须等到有独立目录可用。一个 Flow 内的写入仍按原绑定串行处理。

## 先数可用目录

[Worker 配置](../../app/worker/config.py)中的 `AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT` 默认为 2，按 Worker 和仓库分别计算。A 上另一个仓库独立计数，Worker B 也有自己的上限。默认推理目录不占仓库额度，不能拿来执行编码。

| 场景 | 控制端可以做什么 |
| --- | --- |
| 只有扩容需求，还未收到目录清单 | 请求准备工作区，等待登记。需求本身不能授权派发。 |
| 目录已登记 | 核对执行能力、连接、限额和绑定后竞争占用。成功的一方取得具体工作区和代次。 |
| 两个 Flow 运行中，把额度调到 1 | 保留两个已有绑定。等占用降到新额度以下才能接纳新的绑定。 |
| 第一个任务发送心跳 | 只续对应 Job 的租约，不延长第二项任务的租约。 |

<a id="11-2026-11-11删除-workspace-状态以绑定和执行事实判断占用"></a>

## 怎样判断目录已经可用

查[库存与分配](../../app/persistence/workers.py)里的 Worker ID、工作区和代次，再对照当前绑定、执行与停止记录。断线重连后晚到的库存页不能覆盖已经成功的占用。旧代次的请求即使路径相同，也不能操作当前目录。

例如 A 的第一个任务收到停止请求，连接 ACK 先到。此时仍要核对分配令牌和停止结果，确认旧写入已经结束。具体交接见[工作区生命周期](workspace-lifecycle-and-cleanup.md)。

<a id="8-升级与交付限制"></a>

## 调整配额和升级

维护时先暂停新任务，让现有绑定收尾。核对控制端和 Worker 的协议版本，重连后检查注册是否就绪、清单是否收齐。不要为了降低配额手动删除占用中的目录。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_workspace_claims.py tests/test_workspace_provision.py tests/test_workspace_dispatch.py
```

让两个请求竞争同一目录，再检查晚到清单、调低配额和单项续租。每个目录同时只能有一个有效占用者。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/worker-workspace-concurrency.md)
