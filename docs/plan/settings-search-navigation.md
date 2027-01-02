# 从设置页左上角搜索并跳到设置项

在「模型设置」里想改代码字体时，点左上角的放大镜，输入「代码字体」并按回车。页面自动切到「显示字体」，光标落在「代码字体」输入框。切回模型时，之前没保存的选择还在。

## 搜索与跳转

- 在设置侧栏顶部的操作区旁加「搜索设置」按钮，沿用[控制台样式](../STYLE_GUIDE.md)。手机先点「切换设置」打开侧栏。点放大镜后，焦点进入搜索框。
- 按分类名和设置项名称匹配，忽略首尾空白和英文大小写。结果带上所属分类，覆盖模型和推理强度、已加载的 Worker、Skill 仓库、正文和代码字体。只搜索当前页面可用的名称，不搜索输入值或未加载的数据。
- 输入时只更新候选。点击结果或用方向键和回车确认，默认选中首项。中文输入法确认候选字时不跳转。选中分类时聚焦标题，选中设置项时自动滚到并聚焦对应控件。手机同时收起侧栏。
- 没有匹配时提示「未找到设置项」，回车保持原位。按 Esc 关闭搜索并回到放大镜，保留当前分类和滚动位置。目标若已禁用，定位到所在分组并保留禁用状态。

## 验收示例

以下演示复用[设置页浏览器用例](../../app/controler/web/e2e/settings.spec.ts)的模拟服务和辅助函数，在 1440px 和 390px 下各执行一次。当前设置页没有「搜索设置」入口，只能手动切换分类。

```ts
const state = await server(page);
await page.goto("/console/?q=repo%3Aagentflow#settings");
await codex(page).selectOption("gpt-6.1-sol");
const reads = state.reads.length;
await openSettingsRail(page);
await ui.button("搜索设置").click();
const search = page.getByRole("searchbox", { name: "搜索设置" });
await search.fill("代码字体");
await search.press("Enter");
await expect(page.getByLabel("代码字体")).toBeFocused();
await expect(page.getByLabel("代码字体")).toBeInViewport();
await expect(page).toHaveURL(/\?q=repo%3Aagentflow#settings$/);
await selectCategory(page, "模型设置");
await expect(codex(page)).toHaveValue("gpt-6.1-sol");
expect(state.reads).toHaveLength(reads);
expect(state.puts).toHaveLength(0);
```

预期手机导航关闭后焦点仍在代码字体输入框。再搜「字体」，点「正文字体」应定位到另一个输入框。搜不存在的名称并取消，确认原有草稿和焦点恢复正常。

## 模块职责与兼容性

- [SettingsWorkspace](../../app/controler/web/SettingsWorkspace.tsx) 负责入口、候选和跳转，沿用分类切换与[手机侧栏焦点管理](../../app/controler/web/focus.ts)。手动选分类仍从顶部开始。搜索选中字段时，在目标面板可见后完成定位，同分类内也能跳转，标题不能抢走焦点。
- 各编辑器继续提供控件的关联标签或可访问名称。搜索从已挂载的设置面板读取这些名称，包含暂时隐藏的分类。编辑器仍独立管理草稿、冲突和保存，不维护第二份字段清单。
- [App](../../app/controler/web/App.tsx) 保留现有路由和任务搜索。设置搜索不改 URL、看板查询或历史记录，不触发刷新、保存或字体应用。沿用[控制台与服务端的职责边界](../architecture/README.md)，无需更改组件对外参数、服务端接口或存储格式。实现时更新[控制台说明](../../app/controler/web/README.md)和[设置操作示例](../feature-walkthroughs/README.md#切换设置分类并保留草稿)。

## 取舍

只过滤侧栏的四个分类无法定位到「代码字体」这样的具体字段。直接复用任务搜索会把关键词当成 Flow 查询。设置页单独处理搜索，可以保留原有看板筛选条件，代价是搜索结果只覆盖已挂载的设置内容。
