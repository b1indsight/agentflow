# 换了磁盘，Worker 怎样接着交付原来的结果？

Worker 已推送 CSV 修改，结果还没得到确认。现在要把数据迁到另一块盘。迁移成功的标志是原任务的结果得到确认，原工作区仍能继续修订，编码只执行一次。

## 停机后再复制

1. 按[维护走查](../feature-walkthroughs/recovery.md)暂停接单。记录 Worker ID、绑定的 Flow、工作区编号和代次。停用自动拉起，确认旧 Worker 和代理子进程都已停止。
2. 冷复制完整的 [Worker 根目录](../architecture/worker-storage.md)，包括本地数据库、执行记录、仓库和未提交内容。保留权限与链接，检查目录外的绝对路径、Git worktree 引用和凭证配置。原目录锁无法阻止另一份副本同时启动。
3. 只启动新实例，沿用原来的认证身份。挂载路径、设备号或 inode 可以改变。确认注册清单、推理目录、工作区代次和本地修改。若身份或目录核对失败，停机检查副本，保留原数据。
4. 对照原 Job 和结果摘要，等控制端确认。恢复不要求手改 SQLite，也不要新建一个同名任务重做推送。

## 为什么重启后还有停止请求

[进程检查](../../app/worker/agents/process_identity.py)按执行 nonce 读取 PID、进程组和启动时间。仅重启系统不会自动生成停止回执。

| 本地观察 | Worker 的处理 |
| --- | --- |
| 原进程组不存在，或确认组长 PID 已重用 | 可以继续确认停止。 |
| 探测进程组时收到 `PermissionError` | 按该组已不归本 Worker 管理处理。这不能证明旧主机没有进程，迁移前仍需停机。 |
| 无进程记录、进程仍在或探测后读不到启动时间 | 保留工作区，暂不提交停止回执。 |

[连接层](../../app/worker/transport/state.py)保持心跳，按 1 至 30 秒退避重试。其他工作区仍可交付。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_worker_runtime.py tests/test_worker_sqlite.py tests/test_workspace_inventory.py tests/test_remote_e2e.py tests/test_stop_protocol.py
```

核对同一根目录的互斥、重启后重放的结果和停止回执。测试无法代替对旧机器和外部挂载的现场检查。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/worker-restart-machine-id-check.md)
