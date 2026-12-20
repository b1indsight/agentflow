# 镜像已经构建成功，服务为什么还在运行旧版本？

构建、排队和切换各有自己的完成条件。先确认要更新的是控制端还是运行编码任务的 Worker。它们使用不同入口，升级其中一个不会自动替换另一个。

## 控制端从哪一步继续

1. **确认事件。** [接收器](../../scripts/server_update/image_event.py)在 `POST /webhook` 使用 `AGENTFLOW_UPDATE_WEBHOOK_SECRET` 验证签名。检查 `workflow_run` 是否对应 `b1indsight/agentflow` 的 `images.yml`、`main` 分支上的 push，以及已完成且成功的运行。
2. **查队列。** 用运行 ID 和尝试次数定位记录。202 表示事件已被接受。相同键却带来不同 SHA 时返回 409，应先核对构建。锁或存储暂时不可用时检查 503 的原因，再重投同一事件。
3. **查目标镜像。** 例如 A 已经固定到镜像摘要，随后 B 才排队。先核对 A 的实际切换状态，继续处理已固定的目标。不能在重试中把 A 换成最新标签指向的 B。
4. **查切换。** [更新程序](../../scripts/server_update/update-agentflow-server.py)用候选版本和临时数据库做预检。[列检查](../../scripts/server_update/column-check.py)发现删列时会阻止替换。若切换响应丢失，先读取实际镜像和就绪状态，避免重启已就绪的目标。

实际操作前按[控制端更新手册](../deployment/server-update.md)确认部署权限、备份和恢复办法。不要用生产 Webhook 试跑示例。

## Worker 怎样生效

在已有正式安装的机器上，`agentflow worker --update` 执行一次更新后退出。该路径无需启动 Worker 连接控制端，也不会替你重启运行中的进程。按 [Worker 更新手册](../deployment/worker-update.md)安排停机与重启，随后核对注册版本、原工作区和未交付结果。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_update_publication.py tests/test_image_event.py tests/test_image_update.py tests/test_worker_cli.py
```

这些测试使用隔离的发布和部署环境。检查重复投递、删列、切换响应丢失和更新命令退出行为。线上镜像与服务健康仍需部署者单独核对。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/server-auto-update.md)
