# 读懂会话，再给当前任务补充要求

同一个 Flow 可以先后在两台 Worker 上运行。打开旧消息时，你读的是当时的记录。发送补充要求时，请先核对当前开工轮次和仓库，确保现在处理的仍是那项需求。

## 一、在「会话」里还原当时发生了什么

从 Flow 详情进入「会话」，找到「请新增 CSV 日期列」这条输入。沿时间线分别找用户消息、Agent 说明、工具调用和工具结果。工具调用只能证明发出了请求，测试是否成功要看对应回复、退出状态和交付说明。

### 实例：刷新之前和之后各看什么

第一次打开时，记下最后一条完整消息和当时的提交。若 Agent 正在执行测试，稍后刷新，查看是否出现与调用匹配的结果。网页显示的是[已经发布的活动](../../app/controler/console/sync.py)。Worker 暂时离线时，旧记录仍可能可见。

### 文件打不开时怎样保住草稿

点击消息里的文件链接，查看页签中的提示。切回「会话」可以继续编辑，单个文件出错时不必关闭整个任务。

| 页签提示 | 操作 |
| --- | --- |
| 文件读取失败 | 在当前页签内重试读取。 |
| 文件查看器打开失败 | 关闭出错的页签或切回会话。需要刷新页面时，先复制未发送的草稿，刷新后重新打开文件链接。 |

[脚本加载失败与草稿保留](../../app/controler/web/e2e/console.spec.ts#L6535-L6564) · [单个文件渲染失败](../../app/controler/web/e2e/console.spec.ts#L7471-L7502)

## 二、把补充要求送给这一轮执行

在「与 Agent 交流」里输入「缺少时间戳时保留记录，日期列留空」，点击发送或按 `Ctrl+Enter`。出现「消息已记录」后，先在会话里确认只有一次输入，再查看是否已派发后续工作。原任务可能还在收尾，消息保存与执行启动之间可以有间隔。

请求使用 `POST /api/flows/{id}/agent-tasks` 和本次 `request_id`。如果浏览器没有收到响应，先重新读取会话，核对[输入记录](../../app/persistence/activity.py#L580)。重复点击可能产生不同的请求 ID。

## 三、网页缺一段时，按原会话核对

在有权限的环境中，用 `GET /api/flows/42/conversation?limit=1` 读一个示例任务。首次省略游标，下一次原样传回 `next_cursor`。

| 收到什么 | 怎么继续 |
| --- | --- |
| 旧会话 `reached_end=true`，整页 `has_more=true` | 继续翻页，下一次可进入新会话。 |
| 旧 Worker 离线，当前 Worker 在线 | 标出旧页缺口，继续读后面的会话。 |
| 当前 Worker 离线或查询繁忙 | 等待恢复后重试原页。 |
| `cursor_invalid` | 清掉本次分页结果，从第一页重新读取。 |

先检查[双 Worker 用例](../../tests/test_conversation_proxy.py#L339)和[接口错误表](../architecture/conversation-api.md)。只为取回消息时，无需重启编码。

## 四、从已有会话创建独立 Flow

让正在编码的 Agent 使用 `fork_flow`。源任务须在同一仓库、同一安装下，有可读的当前会话、工作区绑定和可用的推理执行者。仅给 `flow_id` 时取到最新用户或助手正文。用 `through` 定位原文，或用 `through_item_id` 指定条目，二者选一。

例如，希望新任务只包含日期列设计，不含后来的时区改动，就把截点放在设计确认的消息上。核对新 Flow 的正文和范围。摘要可能遗漏细节，关键样例应明确保留。旧轮次的条目不能作为当前轮次截点。

## 五、在另一个 Flow 编码期间查看进度

仅需查看进度时，让同仓正在编码的 Agent 调用 `read_flow_history`。它读取目标当前轮次，可在符合条件时看到尚未正式确认的首轮会话。工具状态只表明读到了什么，不能证明进程仍然存活。[跨 Flow 查询示例](../plan/early-session-and-cross-flow-history.md)

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_conversation_proxy.py tests/test_conversation_e2e.py tests/test_flow_history.py tests/test_lossy_flow_fork.py
```

重点看旧会话缺失、跨轮次截点与游标失效。已保存的活动、实时读取和新建 Flow 的摘要应分别核验。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/conversation.md)
