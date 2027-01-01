# 设置页沿用详情布局，用侧栏切换设置

在设置页更改字体时，用户可以从侧栏直接打开「显示字体」，无需滚过两组模型和所有 Worker。右侧只显示当前子菜单的内容，切回模型时还能继续编辑未保存的选择。沿用[详情页的布局与交互约定](../STYLE_GUIDE.md)，保留现有设置入口、权限和保存范围。

## 页面布局

桌面默认展开设置侧栏。下图以「模型设置」为例，箭头表示选中行，实际界面使用整行浅雾蓝底和强调色文字。

```text
返回  新建  设置  刷新  收起 │ 设置 / 模型设置
────────────────────────────┼──────────────────────────────────
→ 模型设置                  │ Code agent 模型          刷新目录
  Worker 与编码后端         │ Codex 模型             推理强度
  Skill 仓库                │ …
  显示字体                  │ 工具模型                 刷新目录
                            │ …
                            │          重新读取设置   保存设置
```

- 左栏沿用详情侧栏的浅底、宽度和折叠样式。顶部操作沿用已有图标、提示和可访问名称。设置侧栏独立收起和展开，不改任务侧栏偏好。四个固定选项无需拖动调宽、任务搜索、Inbox 或归档列表。
- 右侧固定一行 38px 的浅蓝灰顶栏，显示「设置 / 当前子菜单」。下方白色正文独立滚动，最大宽度 890px，左右内边距桌面 42px、紧凑布局 25px、手机 18px。沿用 1100px 和 760px 断点。使用 16px 分组标题、直角控件和单条细分割线，去掉随正文滚动的大标题和重复外框。
- 手机顶栏保留「切换设置」入口和当前标题。打开后用带遮罩的侧栏呈现操作和四项菜单。Tab 在打开的导航内循环，Esc 或点遮罩关闭并还原入口焦点。选项激活后关闭导航、聚焦当前标题并从正文顶部开始。表单改为单列，长 Worker 名称和错误消息换行。

## 验收演示

以下是拟议的桌面演示，使用[设置页浏览器用例](../../app/controler/web/e2e/settings.spec.ts)已有的模拟服务和控件定位方式。

```ts
const state = await server(page);
await page.goto("/console/?q=repo%3Aagentflow#settings");
await codex(page).selectOption("gpt-6.1-sol");
const menu = page.getByRole("navigation", { name: "设置分类" });
await menu.getByRole("button", { name: "显示字体" }).click();
await page.getByLabel("正文字体").fill("Georgia, serif");
await expect(codex(page)).toBeHidden();
await menu.getByRole("button", { name: "模型设置" }).click();
await expect(codex(page)).toHaveValue("gpt-6.1-sol");
await menu.getByRole("button", { name: "显示字体" }).click();
await expect(page.getByLabel("正文字体")).toHaveValue("Georgia, serif");
expect(state.puts).toHaveLength(0);
await expect(page).toHaveURL(/q=repo%3Aagentflow#settings$/);
```

目前四类设置纵向排列。预期在 1440px 宽度下只有选中项对应的表单可见并可通过键盘进入。切换不触发读取、保存或字体应用。点击「保存字体」后，当前浏览器使用新字体，模型仍有未保存修改。

在 390px 宽度下，从「切换设置」进入「Worker 与编码后端」，确认遮罩关闭、标题更新、焦点进入标题且页面无横向溢出。切到「Skill 仓库」再返回，未提交的 Worker 选择仍在。另以模型保存返回 409 为例，切走再回来应保留草稿、冲突提示及保存锁定，仍须重新读取核对，不能重发写入。

## 页面职责与兼容性

- [App](../../app/controler/web/App.tsx) 继续管理 `#settings`、工作空间操作、刷新信号和返回看板。保留 `SettingsPage` 的 `active`、`actions`、`refresh` 和 `onBack` 接口。进入设置默认选中「模型设置」。切换子菜单仅改变页内选择，保留查询参数，浏览器后退仍回到进入设置前的页面。
- [SettingsPage](../../app/controler/web/SettingsPage.tsx) 管理当前分类和导航开合。侧栏为具名导航，当前按钮用 `aria-current` 标记。设置页打开期间保持各表单挂载，隐藏未选中的面板并将其移出焦点路径。显式刷新仍按[当前读取约定](../../app/controler/web/README.md)更新各组，保留当前分类。离开设置沿用既有草稿生命周期。
- 「模型设置」内保留 Code agent 和工具模型两个同级分组，共用保存、版本和冲突处理。目录刷新仍只更新选项。Worker 逐台保存，[Skill 仓库](../feature-walkthroughs/workspace-skills.md)单独保存，字体仅保存在当前浏览器。每项的错误和重试留在对应表单。
- 复用[工作区样式](../../app/controler/web/styles.css)和既有焦点工具。设置不依赖任务列表、会话实例或 Flow 详情请求。沿用[控制台与服务端的职责边界](../architecture/README.md)，无需新增 API、数据迁移或设置子路由。实现时同步更新控制台说明、设置操作演示及相关浏览器用例，保留看板和详情往返验证。

## 方案取舍

- 页内锚点能缩短跳转距离，但多组保存按钮仍会同时出现，不能让每个子菜单只展示自己的操作。
- 将两类模型拆成独立菜单会让用户在保存时看不到另一组即将提交的修改。保留一个模型菜单，接受手机上仍需滚动浏览两组模型。
- 按需挂载当前表单会丢失未提交的字体输入，并可能触发 Worker 重新读取。保留原有首次读取成本，切换时无需重新加载。页内选择不写入网址，因此暂不支持分享指向某个子菜单的链接。
