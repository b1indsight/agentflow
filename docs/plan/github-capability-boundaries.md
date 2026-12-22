# GitHub 返回的结果，什么时候足以支持下一步？

## 目标与范围

修订 CSV 导出时，控制端读到 PR #17 的提交 A。准备回复评论时，作者已经推送了 B。保存 A 有助于追踪当时的判断，但任何依赖最新提交的操作都要重新检查目标。这里说明 GitHub 客户端、存储和工作流各自能保证什么。安装与授权见 [GitHub App 接入](../architecture/github-app.md)。

## 一次读取能证明什么

| 问题 | 负责读取的模块 | 需要保留的事实 |
| --- | --- | --- |
| 用哪个身份访问哪个仓库 | [安装](../../app/github/apps.py)、[仓库](../../app/github/repositories.py) | 安装与仓库身份、实际读取的引用和完整 SHA。不能只比较展示名称。 |
| PR 能否继续交付 | [拉取请求](../../app/github/models/pull_requests.py) | PR 编号、状态、目标分支与当前 head。状态变化后重新判断。 |
| 线程里的讨论读完了吗 | [评审线程](../../app/github/models/threads.py) | 外层线程页和内层评论页各自的进度。当前页为空也要检查是否还有下一页。 |
| 项目字段是否已更新 | [Projects](../../app/github/projects.py) | 项目、条目与字段的实际标识，以及读取到的值。 |

把返回值当作当次观察的快照。字段未查询、查询失败和明确读到空值的含义不同。保存局部结果时，不能用未观察的字段清空已有资源。GraphQL 响应即使包含部分数据，也要检查错误和分页完整性。

例如，旧 PR 回执可能只保存了编号、分支、状态和提交。读取未保存的 `merged_at` 会引发 `AttributeError`，显式保存了 `"merged_at": null` 才会读到 `None`。要判断此刻能否继续修订，重新读取 PR 和分支。参见[两种回执的对照测试](../../tests/test_github_client.py#L300-L315)。

## 请求发出后连接中断

1. 查找这次操作的目标和已保存的执行记录。例如，回复用原评论和标记定位，开 PR 用仓库和分支定位。
2. 重新读取远端。已找到对应结果就补记，无法确定时保留待核对状态。限流时遵守重试时间。
3. 仍需写入时，再检查当前 Attempt 和授权。只修改需要变更的内容，例如按名称增删标签，保留用户添加的其他标签。

[工作流副作用](../../app/controler/workflow/effects.py)负责把远端观察与本地意图对应起来。一次 HTTP 重试成功，也不能替代这一步。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_github_client.py tests/test_github_projects.py tests/test_resource_persistence.py tests/test_review_threads.py
```

检查局部快照是否保住旧字段，分页失败是否留下缺口，以及仅删除指定标签时其他标签是否保持原样。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/github-capability-boundaries.md)
