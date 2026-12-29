# Job 结束后自动续读打开的会话

## 目标

用户停留在 Flow 的「会话」页签时，Job 成功或失败后都能自动看到后续记录，无需点击刷新。保留已读内容、阅读位置和未发送的草稿。只更新当前打开的普通会话，沿用现有分页和后台同步机制。

## 方案

### 验收演示

打开 `/console/#flow/42/conversation`，读到末页，记下 `next_cursor=C` 和 `snapshot=605`。在输入框留下草稿。让活动接口在下一次续读时返回一条新回复，向页面已有的 SSE 连接发送以下事件。

```js
events.dispatchEvent(
  new MessageEvent("flow.job.finished.v2", {
    data: JSON.stringify({
      flow_id: 42,
      payload: { job_id: 71, kind: "coding", state: "done", status: null },
    }),
  }),
);
```

当前页面只处理列表和状态，末页不会自动续读。预期在现有两秒合并窗口结束后，页面请求 `GET /api/flows/42/activity?cursor=C&since=605&limit=20`，在原有记录后显示新回复，草稿保持不变。向上阅读时不强制跳到底部。

- 若首次返回空页且 Worker 仍在同步，下一次续读返回的新回复也应自动显示，且只出现一次。换成 `failed` 时同样能读到失败记录。
- 同一窗口内连续完成多个 Job，只触发一次续读。收到其他 Flow 的完成通知、单独的状态或详情通知时，不触发会话续读。等待期间切到另一条 Flow，不能用旧通知刷新新会话。
- 读取失败时保留正文和现有重试入口。手动刷新仍可请求来源同步。

### 跨模块契约与行为

- [SSE 订阅](../../app/controler/web/api.ts) 在现有 `subscribeFlowEvents` 参数中增加 `onJobFinished: (flowId: number) => void`。沿用同一条连接和原有列表、状态处理，仅对 `flow.job.finished.v2` 通知调用方，无需 `payload.status`。服务端事件和 HTTP 契约不变。
- [App](../../app/controler/web/App.tsx) 按当前 Flow 和会话页签筛选通知，复用列表和详情的两秒合并窗口。会话刷新独立于列表是否已加载和详情版本是否变化。浏览器后台暂缓请求，恢复可见后核对目标再读取。离开会话丢弃待处理通知，隐藏缓存和只读历史不参与。
- [会话读取](../../app/controler/web/useConversation.ts) 接收按 Flow 隔离的完成通知，复用 `tail` 读取最新已提交的一页，不传 `refresh=true` 或固定快照。已有读取进行中时合并为一次待续读，避免中断翻页和手动刷新。更多内容沿用现有视口预取。
- [后台同步](../architecture/conversation-api.md) 可能晚于完成通知。若已读到末页且响应中 `worker` 来源仍为 `pending` 或 `syncing`，间隔两秒最多再读两次，每次使用最新游标。同步结束、读取失败或离开会话时停止补读。超出该窗口才入库的记录仍需后续刷新才能看到。

实现时同步更新[控制台读取说明](../../app/controler/web/README.md)和[会话走查](../feature-walkthroughs/conversation.md)，链接覆盖上述场景的浏览器回归用例。

### 未采用的方案

- 保持现状会让停在末页的用户持续看到旧内容。只在详情变化时续读也会遗漏没有 Flow 状态快照的 Job 结果。
- 每次通知都调用「刷新当前视图」会额外请求来源同步，仍无法保证异步写入已完成。按来源状态有限补读可以覆盖短暂延迟，同时避免在 Worker 长时间不可用时持续轮询。
