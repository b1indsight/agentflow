# 编码还没结束，另一个 Flow 能读到什么？

Flow 42 正在修改 CSV 导出。另一个任务需要知道它选择了哪一个时区。发起查询的编码任务必须仍在执行，目标也必须属于同一安装和仓库。仅知道编号不能取得会话内容。

## 什么时候可以读

| 目标的进度 | 可见内容 |
| --- | --- |
| 已分配目录，尚无会话标识 | 返回 `no_session`。不要根据目录名猜测会话。 |
| 首轮 Codex 已报告 `server.session_started`，尚未提交终态 | `flow.read_flow_history` 可以读取当前绑定下已观察到的会话。日志可能还在增长。 |
| 会话已正式确认 | 可以按正式会话读取。控制台可以跨轮展示，派生任务使用当前正式会话。 |

提前观察仅供这条只读查询使用。不能据此续写会话、认定交付完成或把临时会话加入[控制台历史](../architecture/conversation-api.md)。

## 怎样续读

在编码代理中调用 `flow.read_flow_history`，首次参数如下。

```json
{"flow_id": 42}
```

需要更早的内容时，把返回的 `older_cursor` 用于向前翻页。检查新内容时使用 `next_cursor`。游标对应一份具体的历史来源。切换 Attempt 或会话后，收到 `cursor_invalid` 就从首次查询重新定位，避免把两次开工的对话拼在一起。

[控制端](../../app/controler/workers/history.py)根据目标绑定定位 Worker，以 `read_only=true` 查询 `worker.history`，筛选可见项并限制工具细节。读取不能触发文件登记或补写导出记录。等待发送期间调用方可能已停止，目标也可能换了会话。交付前还要复核权限和来源，即使原 Worker 已经发回完整一页。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_flow_history.py tests/test_lossy_flow_fork.py tests/test_conversation_proxy.py
```

重点观察首轮退出前的可见范围，以及回复排队期间撤销调用资格、替换目标绑定时，原页面是否仍会泄露。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/early-session-and-cross-flow-history.md)
