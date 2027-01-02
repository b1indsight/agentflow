# 侧栏新任务追加到所属阶段末尾

任务转入一个阶段时，原来排在这个阶段的任务应保持相对顺序。例如，进行中的 #42 变为受阻时，应停在已受阻的 #41 下方。这样 #41 可以留在原位，用户只需跟着 #42 看它移到哪里。

## 验收演示

沿用[侧栏动画用例](../../app/controler/web/e2e/console.spec.ts#L603)和[模拟数据](../../app/controler/web/e2e/fixtures.ts#L387)，在桌面和手机上打开[任务详情](../feature-walkthroughs/first-delivery.md#L135)。以下示例展示预期行为。

```ts
let current = flowItem({ id: 42, title: "Build" });
await mockFlows(page, () => [
  current,
  { ...blockedFlow, id: 41, title: "Blocked" },
  flowItem({ id: 40, title: "Review", phase: "review", lifecycle: "review" }),
]);
await page.goto("/#flow/42/overview");
await openWorkspaceActions(page);
const titles = ui.inbox.locator(".flow-tab-title");
await expect(titles).toHaveText(["Blocked", "Review", "Build"]);

current = {
  ...current,
  phase: "blocked",
  lifecycle: "blocked",
  state_version: current.state_version + 1,
};
await page.evaluate(() => window.dispatchEvent(new Event("online")));
await expect(titles).toHaveText(["Blocked", "Build", "Review"]);
```

目前 #42 会排在 #41 前面，带动 #41 下移。预期 #42 从第三行滑到第二行，保持选中，#41 的纵向位置不变，只有 #40 需要下移让位。再次收到相同列表或只更新标题时，三行都留在原位。

- 如果 #42 紧跟在 #41 下方，转入受阻后仍在同一行，只更新状态立方体。快速连续转入不同阶段且位置变化时，仍从当前可见位置滑向最新位置。开启减少动态效果时直接显示结果。
- 如果「已归档」已有任务，归档 #42 后将它排在这些任务之后。折叠状态保持不变，展开时能看到新顺序。若 #42 再回到 Inbox，将它追加到目标阶段末尾，列表中只出现一次。

## 排序规则和职责

[详情侧栏](../../app/controler/web/App.tsx#L585)按受阻、待审核、进行中、待处理的先后顺序组成 Inbox，已归档单独排列。每个阶段分别维护当前已加载任务的显示顺序。

- 首次显示沿用列表返回的 ID 降序。之后保留仍在同一阶段的任务顺序，移除已离开的任务。新建、转入和翻页加载的任务追加在该阶段已加载任务之后。同一次更新中有多个新条目时，沿用它们在传入列表中的相对顺序。
- 详情更新、实时事件和后台重新读取列表都遵循同一规则。只切换当前任务时保留顺序。重新打开页面或切换筛选条件后按新列表初始化，无需跨会话保存。
- [看板和侧栏共享的列表](../../app/controler/web/App.tsx#L2325)继续提供任务内容、阶段、计数和分页游标。侧栏只决定显示顺序，沿用[现有动画](../../app/controler/web/App.tsx#L752)、窗口化渲染和滚动行为。看板排序、服务端接口和[模块职责](../architecture/components.md)保持不变。实现时同步更新[控制台说明](../../app/controler/web/README.md#L86)和首次交付演示。

## 其他方案

- 将同阶段任务改为 ID 升序只对新编号有效。较早创建的任务转入时，仍可能插到已有任务前面。
- 直接删除共享列表插入时的排序会影响看板。后台刷新还会按服务端顺序重建各列，刚追加的任务可能再次跳到前面。把顺序保留在侧栏的代价是需要在侧栏打开期间记录已加载任务的位置。
