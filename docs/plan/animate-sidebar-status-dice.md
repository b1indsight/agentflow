# 侧栏任务状态骰子

在 [Flow 详情侧栏](../../app/controler/web/App.tsx#L584)和 Inbox 中，任务名前的骰子六面都显示该任务[现有的状态图标](../../app/controler/web/styles.css#L200)，即按阶段着色的实心圆。进行中时骰子缓慢翻转，约 8 秒一圈。离开进行中时，骰子停在一面朝前的位置，居中显示更新后的状态图标。

## 验收演示

![侧栏骰子在进行中缓慢翻转，待审核时停在黄色状态图标上，恢复执行后继续翻转](sidebar-status-dice.gif)

上图使用模拟任务录制。前 4 秒为执行中，接着 2 秒为待审核，最后 2 秒恢复执行。

打开[首次交付流程](../feature-walkthroughs/first-delivery.md)中的任务详情，展开侧栏和 Inbox。在[控制台浏览器用例](../../app/controler/web/e2e/console.spec.ts#L547)的模拟数据环境里，依次更新同一个 Flow，每次等侧栏同步后观察。

```ts
await update({ phase: "running", lifecycle: "running" });
await update({ phase: "running", lifecycle: "finalizing" });
await update({ phase: "review", lifecycle: "review" });
await update({ phase: "running", lifecycle: "running" });
```

1. 执行和收尾时，骰子持续翻转，每个可见面上都是蓝色进行中图标。选中其他任务后，原任务仍在转。
2. 转入待审核时，六面同步换成黄色待审核图标。Inbox 和待审核组中的骰子都停稳，刷新后保持静止。待处理、受阻、已归档任务也保持静止，分别显示灰色、红色、绿色状态图标。
3. 恢复执行后，六面同步换回蓝色进行中图标，骰子重新转动。系统开启减少动态效果时，骰子静止，正面仍显示当前状态图标。
4. 在桌面和手机侧栏检查长标题、悬停和选中状态。旋转时图标不被裁切，标题不随动画移动，任务按钮的可访问名称和点击行为保持不变。

## 状态来源和范围

沿用[现有阶段定义](../../app/controler/web/types.ts#L3)和[阶段色与图标尺寸约定](../STYLE_GUIDE.md)。仅在侧栏任务行使用 CSS 立体旋转，由当前阶段决定是否播放。收尾沿用进行中阶段。无需更改接口、事件订阅或任务生命周期。看板、详情状态栏和其他位置保留原有标记。

## 取舍

六面共用当前状态图标，避免翻转时露出其他阶段的标记。各面用细边线和轻微的底色明暗差表现立体感，图标本身保持原有阶段色。骰面不绘制数字或骰子点数。
