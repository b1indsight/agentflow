# 文件预览中的 Mermaid 流程图

在 Flow 详情里打开文件后，用户可以点「预览」查看流程图，再点「查看源码」核对原文。范围包括 Markdown 文件里的 `mermaid` 围栏代码块和独立的 `.mmd`、`.mermaid` 文件。会话正文、工具输出和差异视图维持原样。

## 1. 初始方案

### 验收示例（预期，尚未运行）

按[会话中的文件查看流程](../feature-walkthroughs/conversation.md)，从 Worker 消息打开内容如下的 `review.md`，点击工具栏的「预览」。

````markdown
## Review

```mermaid
flowchart LR
    A[Submit] --> B{Approved?}
    B -->|Yes| C[Merge]
    B -->|No| A
```

Check the decision before merging.
````

现在预览显示代码。预期标题与末段之间显示从 Submit 到 Approved? 的箭头，Yes 指向 Merge，No 返回 Submit。把围栏内的内容单独保存为 `review.mmd` 或 `review.mermaid` 时，同一按钮应显示相同的图。切回源码保留原文、缩进和行号，切换时不重新读取文件。

再添加一个内容为 `flowchart LR A --> [` 的错误图块。只有该块提示无法预览并保留可复制的源码，第一张图和后文仍可阅读。用[仓库架构图](../architecture/simplified-architecture-table.md)检查中文标签和分支，窄屏下宽图在栏内滚动，不撑宽页面。

### 模块边界与行为

- [文件查看器](../../app/controler/web/FileViewer.tsx)沿用根据文件名识别格式、默认查看源码的规则。非空独立文件增加 `mermaid` 预览格式。Markdown 只在文件预览中将标注为 `mermaid` 的代码块交给同一个 `MermaidPreview({ text }: { text: string })` 组件。普通代码块沿用[共用渲染逻辑](../../app/controler/web/activity.tsx)。
- 组件按需加载随控制台打包的 Mermaid，支持 `flowchart` 和 `graph`。在隔离环境中生成静态 SVG，以图片显示。生成和显示期间均禁止图内脚本、跳转和外部资源请求，图内配置不得放宽限制。语法错误、超出渲染预算或加载失败时就地展示提示和源码。切换文件或重新读取后，旧结果不得覆盖新内容。
- 沿用[控制台的文件读取与缓存约定](../../app/controler/web/README.md)，保留鉴权、512 KiB 上限和现有内容安全策略。Worker 与控制端接口不变，无需迁移历史文件。实施时在控制台说明中补充渲染边界，在会话走查中补充上述示例和对应的浏览器回归测试。

### 取舍

继续高亮源码无法直接看出分支走向。远程渲染会把文件内容发给第三方，也让预览依赖外部服务。选择浏览器本地按需渲染，代价是首次查看图表需要加载额外的前端资源。静态图片保留流程关系，放弃图内交互，以符合现有只读预览约定。

## 2. PR 变更记录

### 001 — 接入文件预览并适配控制台样式（已实施）

- 验收补充：矩形节点沿用直角和浅雾蓝底色，标签用正文前景色与字体，箭头用强调色。窄屏可聚焦图表后用方向键横向滚动。见[会话走查](../feature-walkthroughs/conversation.md)。
- [文件查看器](../../app/controler/web/FileViewer.tsx)只为文件预览启用流程图。[预览组件](../../app/controler/web/MermaidPreview.tsx)从控制台读取主题，在图表接近可见区时启动[浏览器渲染任务](../../app/controler/web/mermaid.worker.ts)。图表生成失败或超出[渲染限制](../../app/controler/web/README.md)时保留源码和复制入口。
- 采用 Pele 的 Mermaid 流程图模块，在独立 Web Worker 中生成静态 SVG。这样可以终止超时布局，图表无需接触页面 DOM。支持范围限于该模块能解析的流程图语法，其他图种保留源码。宽图保持原始字号，用户可滚动查看超出栏宽的部分。
