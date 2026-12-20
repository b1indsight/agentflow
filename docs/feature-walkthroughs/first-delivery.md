# 第一次交付，怎样确认需求做对了？

用一个有 CSV 导出功能的测试仓库走一遍。你需要能登录控制台的所有者账号、已授权该仓库的 GitHub App，以及[配置好编码工具的 Worker](../deployment/README.md)。创建任务可能真的推送分支和打开 PR。请使用测试数据。

## 亲自创建一次

在控制台新建 Flow，选择仓库，直接填写以下正文。如果已经用 Issue 触发了同一项工作，打开已有 Flow 即可。

> 请增加可选的 `export_date` 列。默认关闭，旧 CSV 的列名、顺序和内容保持不变。开启时在末尾增加一列，先把记录时间换算成 UTC，再按 `YYYY-MM-DD` 导出。请覆盖跨午夜和关闭选项两种情况，在 PR 中说明验证命令。

记下返回的 Flow ID。在详情确认仓库和任务正文。排队期间可以离开页面。需要调试创建请求时，在浏览器网络面板查看 `POST /api/flows` 的响应。201 和返回的 ID 说明已创建任务。[创建逻辑](../../app/controler/workflow/creation.py)

## 从任务详情辨认是否开工

| 你看到的情况 | 接下来检查 |
| --- | --- |
| 仍在排队 | Worker 是否在线、允许执行且有合适的工作区。 |
| 已运行，暂时看不到编码消息 | 可能正在准备仓库、命名分支或选择技能。检查最近一次活动。 |
| 已有提交，尚无 PR | 核对远端分支与控制端结果应用。先排除请求已成功但回复丢失。 |
| 页面出现待答问题 | 读清楚缺少的决定，在原任务补充要求。 |

## 路径一：有明确改动，需要你审阅

从当前交付链接打开 PR。先记下最新提交，再独立计算预期日期。下面的命令只在本机换算时间。

```sh
python3 - <<'PY'
from datetime import datetime, timezone
instant = datetime.fromisoformat("2026-03-01T00:30:00+02:00")
day = instant.astimezone(timezone.utc).date().isoformat()
assert day == "2026-02-28"
print(day)
PY
```

在 PR 对应版本上，用同一条记录跑实际导出。开启时最后一列应是 `2026-02-28`。如果得到三月一日，检查代码是否在转换时区前就截取了日期。关闭时将整份输出与旧版比较，检查是否意外多了空列。

## 路径二：还缺一个人的决定

若 Agent 问「没有时间戳的记录怎么办」，先确认产品预期，再在[会话](conversation.md)里回复，例如「保留记录，日期列留空」。回到原任务检查是否出现后续执行、对应的空值测试和更新后的交付。无需为同一个问题反复创建任务。

## 怎样交接

交给下一位评审者时，附上 Flow ID、PR 链接、检查过的 SHA 和两种导出结果。若卡在输入，写清待决定的问题。若执行中断，先看[恢复走查](recovery.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_workflow_transactions.py tests/test_flow_tools.py tests/test_remote_e2e.py
```

自动化用例核对任务入队、交付回执与重连。CSV 是验收示例，实际列值仍要在目标仓库验证。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/first-delivery.md)
