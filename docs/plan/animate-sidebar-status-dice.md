# 侧栏任务状态立方体

[Flow 详情侧栏](../../app/controler/web/App.tsx#L582)和 Inbox 用透明的圆角立方体表示任务状态。所有棱线沿用同一种阶段色，面上没有填色或圆点。从侧上方约 45° 俯视，进行中时立方体像陀螺一样绕固定竖轴水平自转，约 8 秒一圈。其他阶段保持静止。

## 验收演示

![蓝色线框立方体像陀螺一样旋转，待审核时变黄并停稳，恢复执行后再次旋转](sidebar-status-dice.gif)

上图使用模拟任务录制。前 4 秒为执行中，接着 2 秒为待审核，最后 2 秒恢复执行。

打开[首次交付流程](../feature-walkthroughs/first-delivery.md)中的任务详情，展开侧栏和 Inbox。在[控制台浏览器用例](../../app/controler/web/e2e/console.spec.ts#L547)的模拟数据环境里，依次更新同一个 Flow，每次等侧栏同步后观察。

```ts
await update({ phase: "running", lifecycle: "running" });
await update({ phase: "running", lifecycle: "finalizing" });
await update({ phase: "review", lifecycle: "review" });
await update({ phase: "running", lifecycle: "running" });
```

1. 执行和收尾时，蓝色立方体持续自转。选中其他任务后，原任务仍在转。
2. 转入待审核时，Inbox 和待审核组中的立方体都变为黄色并停稳，刷新后保持静止。待处理、受阻、已归档任务分别显示静止的灰色、红色、绿色轮廓。
3. 恢复执行后，轮廓变回蓝色并重新转动。系统开启减少动态效果时，立方体静止，轮廓仍沿用当前阶段色。
4. 在桌面和手机侧栏检查长标题、悬停和选中状态。旋转时图标不被裁切，标题不随动画移动，任务按钮的可访问名称和点击行为保持不变。

## 状态来源和范围

沿用[现有阶段定义](../../app/controler/web/types.ts#L3)和[阶段色与图标尺寸约定](../STYLE_GUIDE.md)。仅在侧栏任务行使用 CSS 立体旋转，由当前阶段决定是否播放。收尾沿用进行中阶段。无需更改接口、事件订阅或任务生命周期。看板、详情状态栏和其他位置保留原有标记。

## 取舍

透明的面让侧栏底色和选中状态透出来。隐藏背面的棱线，避免小图标里的轮廓交叠。旋转和静止时保持相同的俯视角，顶面始终朝上。
