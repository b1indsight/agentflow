# 在同一张 PR 上完成一次答疑和一次修订

接着[首次交付](first-delivery.md)的 CSV 示例。先打开当前 PR，记下来源分支和顶端 SHA。以下步骤会发布真实评论，请只在获准使用的测试 PR 上操作。

## 先问现有行为

在 PR 会话中问「请只解释，输入 `2026-01-01T02:15:00+00:00` 时，日期列取哪一天？请指出时区转换位置。」

等这次答疑完成。核对回复指向的实现是否先转 UTC，日期是否为一月一日。在没有其他人推送的情况下，顶端 SHA 应保持不变。仅看到提交没变，仍需确认答案已经发布且能从代码中验证。

## 再提出一项可验证的修改

确认产品要求已经改为允许仓库配置时区。在 Files changed 找到原来的日期转换行，写下「增加仓库时区配置，未配置时沿用 UTC。洛杉矶时区下，这条记录应落到上一年。请补测试。」提交评审，避免把意见留在草稿中。

用有 IANA 时区数据的 Python 环境核算同一瞬间。

```sh
python3 - <<'PY'
from datetime import datetime
from zoneinfo import ZoneInfo
instant = datetime.fromisoformat("2026-01-01T02:15:00+00:00")
for zone, expected in [("UTC", "2026-01-01"), ("America/Los_Angeles", "2025-12-31")]:
    day = instant.astimezone(ZoneInfo(zone)).date().isoformat()
    assert day == expected
    print(zone, day)
PY
```

回到原 PR，确认配置真的传入导出逻辑，实际测试覆盖默认和指定时区。比较新旧 SHA，再看行内回复是否对应最新意见。若开发者在期间改过同一段代码，还要核对最新 diff。

## 评论已经发送，为什么还没看到改动？

- **没有进入批次**。检查评审是否提交、作者是否有权限、Webhook 是否收到。紧挨着的评论可能合成同一批。
- **已判断为答疑或等待**。看现有答复与待补信息。普通讨论可能需要进一步明确修改意图。
- **正在修订**。确认当前 PR 仍开放，Worker 仍绑定该轮任务。先前的提交不能证明新要求已处理。

## 如何判断一条意见确实处理完了？

将评论版本、最新提交和验证结果放在一起核对。暂缓项应该有原因。若旧版本处理完成后你又编辑了评论，旧回复不能自动覆盖新要求。看不到预期的线程回复时也检查 PR 总结区。[评审处理规则](../architecture/review-loop.md)

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_review_batches.py tests/test_revision_delivery.py tests/test_thread_recovery.py
```

核对版本冻结和回复恢复。若 GitHub 已保存回复而连接中断，恢复时应识别原回复，避免重复发送。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/review.md)
