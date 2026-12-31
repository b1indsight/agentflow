# 详情侧栏只保留 Inbox 和已归档

打开 Flow 详情时，用户可以从一份连续的 Inbox 列表里先看到受阻和待审核的任务，再看进行中和待处理的任务。每个任务只出现一次，状态变化时仍能看清它移到了哪里。看板列顺序、任务调度和归档规则保持不变。

## 验收演示

在[控制台浏览器用例](../../app/controler/web/e2e/console.spec.ts)中使用[现有模拟数据](../../app/controler/web/e2e/fixtures.ts)，让任务编号顺序与状态优先级不同。以下为拟议演示。

```ts
let selected = flowItem({ id: 42, title: "Build" });
await mockFlows(page, () => [
  flowItem({ id: 45, title: "Queue", phase: "queued", lifecycle: "queued" }),
  flowItem({ id: 44, title: "Run" }),
  flowItem({ id: 43, title: "Review", phase: "review", lifecycle: "review" }),
  selected,
  { ...blockedFlow, id: 41, title: "Blocked" },
  { ...archivedFlow, id: 40, title: "Done" },
]);
await page.goto("/#flow/42/overview");
await openWorkspaceActions(page);
```

当前的 Inbox 只收录待审核和受阻任务，两项也各自出现在阶段分组中。预期侧栏只有两个可折叠的标题。Inbox 计数为 5，依次显示 #41、#43、#44、#42、#45，阶段间没有小标题、分隔线或额外留白。已归档计数为 1，默认折叠，展开后只显示 #40。

```ts
selected = {
  ...selected,
  phase: "blocked",
  lifecycle: "blocked",
  state_version: selected.state_version + 1,
};
await page.evaluate(() => window.dispatchEvent(new Event("online")));
```

刷新后，选中的 #42 从第四行滑到第一行，立方体由蓝变红并停止旋转，标题和选中底色随行移动。#41、#43、#44 同步下移，#45 不动，计数不变。恢复执行后 #42 滑回第四行。归档 #42 后，Inbox 和已归档的计数分别变为 4 和 2。

在桌面和手机侧栏还应能观察到以下行为。

- 滑动中再次变更状态时，从画面中的当前位置转向新位置。同一位置只更新状态指示。启用减少动态效果时直接显示最终位置和颜色。
- 展开已归档时，两个列表间的可见任务仍可滑动。折叠或滚出视野的目标不会留下悬浮行。新进入 Inbox 的任务保留淡入效果，原有任务滚回视野时不会闪烁。
- 筛选后计数包含未加载的匹配任务。某阶段加载失败时保留已有行并显示该阶段的重试入口。重试或加载更多后，新增行排入对应位置。所有未归档阶段都确认无结果时，才显示 Inbox 为空。

## 数据与交互边界

[Web 控制台](../../app/controler/web/README.md)继续按阶段读取分页、总数和实时更新。[详情侧栏](../../app/controler/web/App.tsx)根据这些结果组织导航，Inbox 按受阻、待审核、进行中、待处理排列，同阶段沿用 Flow ID 降序。保留 Inbox 的仓库和编号、选中态、详情页签、移动端点击收起和现有折叠偏好。移除重复条目和四个独立阶段的折叠入口。筛选、窗口化渲染和分页仍使用现有接口。

侧栏按同一 Flow 的阶段变化和可见位置决定滑动，不再依赖任务行从原分组卸载。沿用约 320 毫秒的滑动时长和立方体动效。仅刷新内容时不重启动画。保留[现有模块边界](../architecture/components.md)，无需修改服务端协议、共享阶段定义或持久化数据。实现时同步更新控制台说明和[首次交付演示](../feature-walkthroughs/first-delivery.md)。

## 取舍

- 仅隐藏阶段标题会留下重复任务和独立的折叠区域，也无法保证单个 Inbox 的计数与列表一致。
- 直接调整[共享阶段顺序](../../app/controler/web/phases.ts)会同时改变看板列顺序。将优先级限定在侧栏，可以保留看板布局。代价是原来的跨组动画还需支持同一列表内换位。
