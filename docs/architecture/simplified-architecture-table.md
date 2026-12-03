# AgentFlow 架构简化评估

基线为 [48c63109](https://github.com/b1indsight/agentflow/tree/48c63109)。优先考虑两处涉及资源释放的实现：文件 RPC 在控制端和工作端各维护一套后台任务，原生编码器在两条进程执行路径中各自处理输出和取消。前者的约束已经一致，适合先做；后者的终止策略有差异，适合分步处理。

## 哪些职责可以收拢

按预计维护收益排序。“验证”列列出实施该项修改时应对照的行为。依据是当前实现和调用方，未对提案做原型或性能测量。[Workflow 的简化标准](https://github.com/b1indsight/skills/blob/3995b729c6761152997c20f6655fd5347bdb9a27/plan-first-workflow/references/review-gate.md#deslopify-the-outgoing-change)

| 范围与调用路径 | 当前维护成本 | 建议及兼容条件 | 怎样验证 |
|---|---|---|---|
| **文件 RPC · 跨端内部设计**。[控制端会话](../../app/controler/runtime.py#L165)绑定[文件登记](../../app/controler/workers/files.py#L83)，[工作端会话](../../app/worker/runtime.py#L571)绑定[文件读取](../../app/worker/transport/files.py#L25)。 | 两端各维护一个任务集合。第四个任务占满容量，后续请求返回 `query_busy`。任务完成会唤醒会话，由串行驱动发送结果；断线还要取消并等待全部任务。改动其中一个时，需要在另一端逐项核对。 | 将任务集合、唤醒、取出已完成结果和关闭操作交给通信层的同一个对象，每个会话独立持有实例。登记鉴权、读取文件、消息封装和错误码仍由各端负责。继续在驱动中发回复，保留容量限制和会话关闭时的清理顺序。 | 对两端分别挂起四项操作，验证第五项被拒、完成后容量恢复。关闭连接时验证旧结果不能发到新连接，慢文件操作期间作业仍能推进。[慢 I/O 与断连](../../tests/test_file_links.py#L151) · [代理背压](../../tests/test_file_proxy.py#L119) |
| **原生编码器 · 分步收拢进程 I/O**。[Codex 执行](../../app/worker/codex/__init__.py#L223)自行读管道；[Amp](../../app/worker/amp/__init__.py#L257) 和 [Agy](../../app/worker/agy/__init__.py#L207) 使用[共用执行器](../../app/worker/execution/cli_process.py#L44)。 | 双管道并发读取、空闲计时、输出超限后的排空，以及取消期间等待清理，在两条路径上分别维护。Codex 立即发 KILL；共用执行器先给进程 TERM 宽限期。直接替换会改变取消时序。 | 先共用有界读取和排空操作，再分别验证两种终止顺序。Codex 继续从已捕获的 stdout 恢复线程 ID，从最后消息文件读取答案；Amp 可流式消费 stdout。进程组和临时凭据的生命周期应覆盖清理完成的时刻。 | 分别让 stdout、stderr 超限，核对已有会话 ID 和失败类型；取消后检查子进程已结束，再检查凭据目录被删除。对 Amp 再测流式输出与超时。[Codex 回归](../../tests/test_codex_driver.py#L231) · [Amp 管道测试](../../tests/test_amp_driver.py#L381) |
| **GitHub 资源 · 模型内部约束**。[首轮准备](../../app/controler/workflow/initial.py#L97)读取仓库，[修订准备](../../app/controler/workflow/revisions.py#L83)读取评审线程。 | [Repository](../../app/github/repositories.py#L67)、[Issue](../../app/github/issues.py#L168)、[PullRequest](../../app/github/pull_requests.py#L114)、[ProjectItem](../../app/github/projects.py#L213) 和 [ReviewThread](../../app/github/review_threads.py#L94) 各自检查 Pydantic 的已赋值字段集合，防止把未加载的远端事实当成默认值。 | 在已有的[未观测字段定义](../../app/github/_fields.py)旁集中属性访问判断。保持各资源的错误提示、绑定对象与校验规则，尤其要区分显式读到的 `null` 和未返回的字段。 | 同一字段分别用缺省、显式空值和实际值构造，核对读取结果与异常，再比对持久化 JSON 的字段顺序。[部分 PR 与序列化回归](../../tests/test_github_client.py#L368) |
| **新建 Flow · 局部界面状态**。[创建对话框](../../app/controler/web/CreateFlow.tsx#L54)通过 [getFlowTargets](../../app/controler/web/api.ts#L248)读取目标仓库。 | 每次成功读取后，组件分别更新 `next`、`more`、`loaded`。[服务端](../../app/controler/console/api.py#L111)从同一个后续游标生成 `next_cursor` 和 `has_more`。数量为零的中间页也可能有下一页。 | 用一个可区分“尚未加载／已加载到末页／有后续游标”的分页值驱动按钮与提示。保留在途请求和错误状态，使重新加载失败时仍能显示旧清单、保留选择并用原方式重试。HTTP 响应字段可保持兼容。 | 走过空首页、空中间页和空末页，检查发出的游标、重试按钮和已选仓库。现有[浏览器用例](../../app/controler/web/e2e/console.spec.ts#L6731)已构造这些路径。 |
| **控制台 HTTP 错误 · 局部实现**。[通用 JSON 请求](../../app/controler/web/api.ts#L29)与[文件预览读取](../../app/controler/web/files.ts#L86)都向调用方抛出 `ApiError`。 | 两处分别解析失败响应的 `detail`，代理返回空响应或非 JSON 时用 HTTP 状态回退。错误格式变动要同步两处。 | 共用失败响应到 `ApiError` 的转换。成功分支各自保留 JSON 解码或文件字节流读取；文件分支先处理 ETag 命中的 304，再进入通用失败处理。 | 两条路径分别返回带 `detail` 的错误和无正文的 503，核对提示与状态码；文件路径另测 304、取消与 512 KiB 上限。[文件读取测试](../../app/controler/web/files.test.tsx#L41) · [API 测试](../../app/controler/web/api.test.tsx) |

## 全库检查范围

以基线的受版本控制文件为清单，扫描 Python 定义、前端模块、脚本入口及部署配置，再沿候选项检查调用方和测试。`app/` 包含 176 个 Python 文件、45 个 TS/TSX 文件、2 个 CSS 和 2 个 HTML 文件，上述计数包括包入口、前端测试与构建配置。另查阅了 9 个脚本、22 个部署文件和 4 个 CI 工作流。测试与夹具用于核对行为，锁文件、字体、忽略目录中的生成物不计作实现。

| 实现范围 | 职责与边界 | 本轮判断 |
|---|---|---|
| [CLI、发布信息与冒烟入口](../../app/cli.py)、[插件](../../app/plugins)、[遥测](../../app/telemetry) | 启动服务和管理命令、注册扩展、输出日志与指标。 | 启动接线与业务操作有不同调用方。 |
| [控制端](../../app/controler)的 API、runtime、console、events、workflow、workers、review、reconciliation | 接收用户与 GitHub 事件，协调作业、外部效果及后台核对，把确认结果写回数据库。 | 文件登记任务可与工作端共用。作业回执和 GitHub 操作回执分别参与恢复。[结果应用](../../app/controler/workflow/results.py) |
| [协议](../../app/contracts)、[领域策略](../../app/domain)、[通信](../../app/communication)、[推理](../../app/inference) | 协议校验入站数据，领域策略判断状态转换，会话负责消息与请求关联，推理适配器执行推理请求。 | 文件任务生命周期适合放在通信层，文件语义留给端点。 |
| [数据库及具体仓储](../../app/persistence) | 保存 Flow、开工轮次、作业、租约、交付与控制台投影。 | 拒收分配和准备失败都需核对当前轮次，但拒收还要证明已授权派发，准备失败涉及重试预算；两者已有共用的锁定步骤。[分配事务](../../app/persistence/assignments.py#L575) |
| [GitHub 资源与 API](../../app/github) | 绑定安装与仓库身份，区分部分读取和完整读取，处理外部请求。 | 五类资源的未观测字段判断可收拢。 |
| [工作端](../../app/worker)的 runtime、state、transport、execution 和 Codex、Amp、Agy、Bub 后端 | 维护本机工作区、会话和作业记录，启动编码器，回传结果。 | 文件任务与进程 I/O 见上表。各后端的会话标识和历史格式决定了各自的解析路径。 |
| [Web 控制台](../../app/controler/web) | 将服务端投影、会话历史和文件预览呈现给用户，管理请求、滚动与焦点。 | 优先收拢目标分页状态和失败响应解码。文件字节上限与 JSON 响应的解码契约各自保留。 |
| [构建、迁移、更新和冒烟脚本](../../scripts)、[部署配置](../../deploy)、[CI](../../.github/workflows)、[镜像](../../Dockerfile)及[本地 Compose](../../compose.yaml) | 构建制品、升级与恢复数据库，部署服务并验证目标环境。 | 本轮未找到调用方和运行约束均相同、值得跨部署环境合并的实现。 |
