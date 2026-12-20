# 一条评审意见怎样变成修订

评审者在 PR 下问「为什么按 UTC 导出？」随后又编辑为「请改成按账户时区导出」。两次内容可能共用一个 GitHub 评论 ID。要判断第二个要求有没有被处理，必须同时看内容版本、批次和交付提交。

## 先确认控制端收到了哪个版本

[Webhook](github-app.md)提供及时通知，[后台对账](../../app/controler/reconciliation/feedback.py)补读遗漏的评论、评审和线程。慢速读取到的旧页面不能覆盖后来收到的编辑或删除。线程下的评论有独立游标，扫描没有完成时要保留进度。

以默认静默窗口为例，普通评论在 12:00:00 入库。12:00:30 时服务重启，截止时间仍在数据库里。到 12:01:16，如果没有新输入且本轮仍可处理，扫描可以领取这一批。重复投递同一版本不应产生第二份修订。[批次测试](../../tests/test_review_batches.py)

## 谁决定是否改代码

有资格的评审者本人提交 Request Changes 可能提供直接修订的授权。单独提及机器人、普通讨论或从历史分页找回的文字不能凭空获得这种授权。若只有一个空评审，仍要等有正文的意见到齐。[批次决策](../../app/domain/review_policy.py)

| 判断 | 接下来能看到什么 |
| --- | --- |
| `answer` | 在原工作区查证，控制端发布答案。无需靠空提交证明答复。 |
| `revise` | 达到置信度要求后进入编码，交付时核验原基线和新提交。 |
| `wait` 或置信度不足 | 保留原因和未消费的版本，等待补充信息。 |
| `ignore` | 消费当前批次中的精确版本，后续编辑仍能触发新判断。 |

控制台补充要求另有自己的输入记录。发现任务未继续时，分别检查消息是否保存、是否已经安排对应 Job，以及是否有未完成的旧执行。[会话走查](../feature-walkthroughs/conversation.md)

## 如何核对回复和线程

先比对结果中的 `item_id`、`version` 和 `comment_id`。已处理项附说明，暂缓项附原因。能唯一定位根评论的行内意见可以回到原线程；普通评论和评审正文在 PR 会话中汇总。需要用户决定的问题由 `input_request` 表达。

发送回复和解决线程是两个动作。只有完整、对应的人工反馈都得到处理时，才有依据解决线程。若评审者在编码期间又编辑了评论，旧结果不能代表新版本。[解决规则](../../app/controler/review/resolution.py) · [线程恢复](../../tests/test_thread_recovery.py)

## 迟迟没有更新时

按[控制端配置](../../app/controler/config.py)检查静默窗口、评审提交宽限、扫描间隔和判定阈值。默认分别为 75 秒、15 秒、5 秒和 0.6。窗口结束仅代表可以检查，推理资源、当前交付状态和运行中的工作仍会影响派发。

若 PR 已关闭或合并，先核对[当前轮次](../plan/flow-attempt-lifecycle.md)。若外部写入结果不明，先读远端已有回复和本地回执，再判断能否重试。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_review_batches.py tests/test_control_triage.py tests/test_review_resolution.py tests/test_reconcile_feedback.py
```

修改评论、重复投递和事务回滚应当分别可见。重点检查旧版本不会消费新内容，且重复处理不会再创建一项修订。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/architecture/review-loop.md)
