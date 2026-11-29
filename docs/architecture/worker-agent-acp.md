# Worker 接入多家编码 agent，应该复用 ACP 吗？

**建议复用 ACP v1 作为 Worker 调用外部 agent 的协议，保留 AgentFlow 自己的作业与交付契约。** Codex、Amp、Claude Code 和 Google Antigravity CLI 都已有可用的 ACP 入口。自定义线协议仍需为这四种实现分别翻译会话、事件和错误，厂商升级后也要自己维护。采用 ACP，Python Worker 可以复用现成 SDK 收发消息。直接维护厂商驱动的优势是能使用 CLI 独有的功能，例如 Codex 的结果 Schema。这类差异可以保留在个别驱动里。[ACP 注册表探测](https://github.com/agentclientprotocol/registry/blob/cb1ae677f995987a76f1116129096576e19d39d7/.protocol-matrix/snapshots/2026-11-28.md) · [ACP Python SDK](https://agentclientprotocol.github.io/python-sdk/)

## 四种 agent 的接入依据

| 编码 agent | 可复用的 ACP 入口 | 对 AgentFlow 的实际影响 |
|---|---|---|
| Codex | `@agentclientprotocol/codex-acp` 2.12.1 是 ACP 项目维护的适配器，底层运行 Codex App Server。 | 多个会话可共享进程，支持流式工具事件、权限请求和 HTTP MCP。普通 prompt 没有传入本轮结果 Schema。现有 `codex exec --output-schema` 路径适合继续承担无人值守交付，并作为 ACP 路径的对照。[适配器](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/README.md) · [prompt 参数](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpClient.ts#L1541-L1578) · [现有驱动](../../app/worker/execution/codex.py#L208-L223) |
| Amp | 社区维护的 `amp-acp` 0.13.0 默认包装已安装、已登录的 Amp CLI，可传入 HTTP MCP。本地模式每个 ACP 会话复用一个 Amp 进程。 | 同一会话的普通输入排队，插话依赖适配器的取消模式。已有 Worker 直接用 `threads continue` 续接原生线程。迁移前要验证旧线程和历史归属、取消后的进程清理，以及固定版本的 Amp CLI 与适配器配合。可先保留原生驱动。[社区适配器与取消语义](https://github.com/tao12345666333/amp-acp/blob/v0.13.0/README.md#native-cancel-then-prompt-steering) · [现有调用](../../app/worker/execution/amp_agent.py#L435-L469) |
| Claude Code | `@agentclientprotocol/claude-agent-acp` 0.113.0 基于 Anthropic 的 Claude Agent SDK，注册表列出的作者包括 Anthropic、Zed 和 JetBrains。 | 适配器支持图片、工具审批、HTTP MCP 和会话恢复。组织策略可能禁止客户端注入 MCP，此时会话仍可建立。应实测本轮 Flow 工具可调用。若必须在生成时约束 JSON，Claude 原生 CLI 有 `--json-schema`，这项能力要与 ACP 普通 prompt 分开验证。[适配器说明](https://github.com/agentclientprotocol/claude-agent-acp/blob/v0.113.0/README.md) · [v1 能力声明](https://github.com/agentclientprotocol/claude-agent-acp/blob/v0.113.0/src/v1/acp-agent.ts#L1979-L2000) · [作者记录](https://github.com/agentclientprotocol/registry/blob/cb1ae677f995987a76f1116129096576e19d39d7/claude-acp/agent.json) · [Claude CLI 参数](https://code.claude.com/docs/en/cli-reference) |
| Google Antigravity CLI | Google 原生提供 `agy acp`。注册表探测的 CLI 版本为 1.5.2，可通过 stdio 直连。 | 支持续接和回放、工具审批、图片与回合内追加指令。对于 Worker 传入的本地 HTTP MCP，Google 文档要求启动为 `agy acp --process-per-session`。无人值守 Worker 应使用 Gemini API key 或 Google Cloud 项目凭据。个人订阅 OAuth 的适用范围见下节。[Google ACP 入口](https://antigravity.google/docs/cli/acp) · [会话、认证与启动参数](https://antigravity.google/docs/ide/extensions/acp/) · [Flow MCP 地址](../../app/worker/transport/mcp.py#L63-L70) |

**证据边界。** ACP 注册表在 2026-11-28 对上述四个版本的 v1 `initialize` 均探测成功，四者都声明支持加载、列举和恢复会话。该环境里 Amp 和 Claude 的 `session/new` 成功，Codex 和 Antigravity 返回 `auth_required`。这些结果验证了共用握手的可行性。本次没有用四家账号端到端执行同一个 Flow，带凭据调用工具、旧会话修订和交付成功率仍待验证。[逐后端探测结果](https://github.com/agentclientprotocol/registry/blob/cb1ae677f995987a76f1116129096576e19d39d7/.protocol-matrix/snapshots/2026-11-28.json)

## agy 能像当前的 codex exec 一样按作业运行吗？

可以。Worker 现在为每轮作业在指定工作区启动一次 `codex exec`。Antigravity 对应的入口是 `agy -p`，用默认 agent 执行一条任务，输出结果后退出。每个 Flow 可以有自己的工作区、进程和会话 ID。这个用法无需启动 ACP 服务或定义角色。[Codex 驱动](../../app/worker/execution/codex.py) · [Google 无界面运行说明](https://antigravity.google/docs/cli/headless/)

```sh
# 首轮，schema_path 指向本轮作业的 JSON Schema 文件
agy -p "修复失败的测试" --output-format stream-json --json-schema "$schema_path"

# 修订，conversation_id 取自该 Flow 首轮输出
agy --conversation "$conversation_id" -p "根据评审意见修订" \
  --output-format stream-json --json-schema "$revision_schema_path"
```

驱动可从首条 `init` 事件保存 `conversation_id`，用 `step_update` 展示进度，最后检查 `result.status` 并读取 `result.structured_output`。并行作业修订时要传各自的 ID；`-c` 会选最近的会话。[输出格式与 Schema](https://antigravity.google/docs/cli/headless/) · [续接参数](https://antigravity.google/docs/cli/reference/)

AgentFlow 目前只注册了 Codex 和 Amp。接入原生 agy 需要新增驱动来解析这些事件，并为每轮配置 Flow 的 HTTP MCP 地址和授权头，再由现有执行器核验工具回执与推送结果。agy 支持工作区级 MCP 配置，作业凭据应随作业注入，避免提交到仓库。后台队列仍应使用 Gemini API key 或 Google Cloud 项目凭据；个人订阅 OAuth 的使用限制同样适用于这种调用方式。本次依据 CLI 文档核对，尚未用 agy 跑通完整 Flow。[Worker 驱动注册](../../app/worker/runtime.py) · [交付核验](../../app/worker/execution/executor.py) · [Google MCP 配置](https://antigravity.google/docs/mcp?tab=cli) · [后台认证说明](https://github.com/google-antigravity/antigravity-cli/issues/1493#issuecomment-6814901159)

### 这对正在跑的 Worker 有什么影响？

现有编码作业默认运行 `codex exec`，也可选 Amp。两条驱动都没有调用 Antigravity，因此这些作业不会扣 Google 的 Antigravity 配额，也不会触发前述 Google 账号限制。Codex 的用量取决于它自己的登录方式。`codex exec` 默认复用 CLI 登录，OpenAI 对自动化首选 API key，也说明了受信任 runner 如何使用 ChatGPT 账号，并明确该账号认证流程不适用于公开或开源仓库。AgentFlow 仓库是公开的；给它跑无人值守 Codex 作业时，应采用 API key 方案。[仓库可见性](https://github.com/b1indsight/agentflow) · [Worker 配置](../../app/worker/config.py#L31) · [驱动注册](../../app/worker/runtime.py#L203-L210) · [OpenAI 自动化认证说明](https://developers.openai.com/codex/noninteractive/#authenticate-in-automation)

**人在控制台逐条提问、看结果、决定下一步，是前台交互。** 对 agy 的个人订阅认证，Google 维护者明确允许用户通过自制 ACP 界面亲自发起提示并监督会话。agent 在这一轮里自行读文件、改代码或跑测试，也无需用户逐次批准工具调用。维护者也允许个人固定脚本直接调用 `agy -p`。[Google 对交互客户端、工具审批和脚本的说明](https://github.com/google-antigravity/antigravity-cli/issues/1493#issuecomment-6814901159)

**现有 Issue → PR 流程还包含 Worker 自己发起的回合。** 例如，用户在控制台追加要求后，AgentFlow 先登记输入，等可以派发时再安排修订。首轮交付校验失败时，Worker 还能自行写出纠正提示并续接 agent，即使用户没有再发消息。这是把整条现有流程接到 agy 时按后台队列评估的依据。Google 的答复没有单独评估 AgentFlow；按维护者给出的边界，这条队列应使用 Gemini API key 或 Google Cloud 项目凭据。该判断与用户是否一直看着页面、子进程是否在终端前台运行无关。[控制台追加任务](../feature-walkthroughs/continuation.md) · [自动纠正与续接](../../app/worker/execution/executor.py#L218-L239) · [Google 对后台队列认证的说明](https://github.com/google-antigravity/antigravity-cli/issues/1493#issuecomment-6814901159)

## `agy acp --agent <自定义 agent>` 怎么用？

`agy acp` 启动一个供 ACP 客户端通过 stdin/stdout 调用的服务。`--agent` 选择这个服务为会话使用的主 agent。尖括号是占位符，实际传入 Antigravity 已发现的 agent 名称，例如 `agy acp --agent repo-reviewer`。模型在会话的 Model 选项里另选，每轮任务正文由客户端通过 `session/prompt` 发送。[Google ACP 命令与会话选项](https://antigravity.google/docs/ide/extensions/acp/)

例如，要定义一个专门检查补丁的主 agent，在项目的 `.agents/agents/repo-reviewer/agent.md` 写入以下内容。文件头声明名称和可用工具，正文描述这个角色每次审查都应遵循的指令。[项目级 agent 的发现规则](https://antigravity.google/docs/cli/commands/agents) · [定义字段](https://antigravity.google/docs/subagents?tab=cli)

```markdown
---
name: repo-reviewer
description: Review changed code for correctness.
mainAgent: true
tools: [view_file, grep_search]
---
Review the supplied patch for behavior changes. Cite the affected file and line for each finding.
```

在该项目的交互式 CLI 中用 `/agents` 确认能看到 `repo-reviewer`。让 ACP 客户端以该项目为工作目录启动 `agy`，参数列表填 `["acp", "--agent", "repo-reviewer"]`，再从客户端发送要审查的补丁。**AgentFlow 使用默认 Antigravity agent 时可以省略 `--agent`**，任务指令照常通过 prompt 发送。若需传入 Flow 的 HTTP MCP，启动参数用 `["acp", "--process-per-session"]`。自制 ACP 客户端与通过 `--agent` 选择自定义角色是两个独立选择，下节的配额对照涉及后者。[ACP 客户端配置和参数](https://antigravity.google/docs/ide/extensions/acp/) · [主 agent 与子 agent](https://antigravity.google/docs/subagents?tab=cli)

## Antigravity 使用 ACP 会多耗 token 或触发风控吗？

截至 2026-11-29，Google 项目维护者说明，在允许的个人交互用法中，同一订阅、同一模型、默认 agent 通过官方 `agy acp` 与交互式 CLI 使用相同配额池和 token 权重。一次任务实际消耗多少仍取决于模型处理的内容。新会话首轮要处理系统提示、工具定义和工作区上下文，缓存输入的配额权重较低。因此，反复新建会话可能比在已有会话里继续更快耗尽配额。[ACP 计量答复](https://github.com/google-antigravity/antigravity-cli/issues/1493#issuecomment-6814901159) · [缓存和配额权重说明](https://github.com/google-antigravity/antigravity-cli/issues/1411#issuecomment-6681347816)

**角色会改变模型收到的指令，配额扣多少还取决于 Google 对请求的分类。** 例如，默认 agent 收到“请审查这个补丁”就能执行一次审查。选择 `--agent repo-reviewer` 则让审查指令和工具配置适用于整个会话。指令长度和工具调用会影响实际 token 数。Google 另外把自定义 agent 的请求按较高权重扣订阅配额。如果只需要长期遵守一套审查规则，维护者建议把规则写进 `AGENTS.md` 或 `GEMINI.md`，继续使用默认 agent。[角色定义](https://antigravity.google/docs/subagents) · [维护者对计量规则的说明](https://github.com/google-antigravity/antigravity-cli/issues/1890#issuecomment-7228660501)

以公开的 Gemini 4 Neon 对照为例，同一个无工具自定义 agent 在 CLI 1.5.16 和 1.5.17 的输入分别为 740 和 737 token，输出分别为 2,441 和 3,066 token。两次都没有调用工具。报告者将输入和输出按各自成本折算后，测得新版每单位用量扣掉的订阅配额约为旧版的四倍，默认 agent 的对照没有这个变化。维护者确认较高权重是有意设置的，未说明选择该权重的理由。这个比值只描述该实验的配额计量，不能用来预测其他模型的 token 数或 API 账单。[原始对照数据](https://github.com/google-antigravity/antigravity-cli/issues/1890) · [维护者答复](https://github.com/google-antigravity/antigravity-cli/issues/1890#issuecomment-7228660501)

**AgentFlow 的账号风险取决于谁在驱动会话。** 维护者明确允许人直接发出提示并监督的交互式 ACP 客户端，包括自制界面。个人订阅 OAuth（含 Pro、Ultra）用于第三方后台 Worker、自动生成提示的 agent 或作业队列，则可能触发限流或账号停用。使用个人单账号也在这一限制内。AgentFlow 的后台试点应使用 `gemini-api-key` 或 Google Cloud 的 `agent-platform` 认证，按对应 API 或项目的配额与计费评估成本。本次查证依据是公开规则和对照报告，未使用付费账户实测，也没有可据此估算封号概率的数据。[项目维护者对后台 Worker 的答复](https://github.com/google-antigravity/antigravity-cli/issues/1493#issuecomment-6814901159) · [Google 附加条款第 6 条](https://antigravity.google/terms) · [ACP 认证方式](https://antigravity.google/docs/ide/extensions/acp/)

## 同一个编码任务，原生 Codex 与 codex-acp 怎么选？

**建议无人值守的 Issue → PR 任务继续默认使用现有 Codex 驱动。需要在执行中查看修改、批准命令或调整指令时，优先试用 `codex-acp`。** 值得让 Worker 支持 ACP 作为可选接入方式，现阶段不宜全面替换。两条路径都调用 Codex。下面比较的是客户端能看见什么、能控制什么，以及 Worker 怎么确认交付。编码质量、耗时和费用还缺少同任务、同模型的对照数据。[Worker 交付核验](../../app/worker/execution/executor.py#L252-L291) · [codex-acp 功能说明](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/README.md#features)

对照对象是仓库镜像中的 `codex exec`（Codex CLI 0.153.4）和 `@agentclientprotocol/codex-acp` v2.12.1。后者是启动 Codex App Server 的 ACP agent，发布时配套 Codex 0.172.0。以下聚焦它对 ACP v1 客户端实际暴露的能力。[Worker 镜像](../../Dockerfile#L35) · [上游发布记录](https://github.com/agentclientprotocol/codex-acp/releases/tag/v2.12.1) · [适配器入口说明](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/README.md#readme)

| 任务场景 | 今天使用 AgentFlow 的体验 | 换成 codex-acp 能得到什么 |
|---|---|---|
| 想知道当前在改哪个文件，或让 agent 暂停改动、先跑测试 | 控制台展示采集到的会话活动，Worker 可分页读原生记录。运行中追加的指令先登记，待可以派发时再进入作业。[会话读取](conversation-api.md) · [追加输入](../feature-walkthroughs/continuation.md) | 客户端可实时接收回答片段、命令输出、文件修改和计划更新。v1 客户端还能协商 `_session/steering` 扩展，向正在运行的普通回合追加指令。要让网页用户得到这个体验，AgentFlow 还需把更新送到控制台，并区分「已登记」和「本回合已接收」。其他 ACP agent 需要单独检查扩展能力。[事件支持](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/README.md#features) · [回合内追加指令](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/docs/steering.md) |
| 某条命令需要人批准 | 编码作业在操作者启用的隔离环境中以全访问模式运行。首轮 agent 调用 `flow.request_user_input` 可以交还整个作业，控制台没有给当前 Codex 命令逐项放行的入口。[启动参数](../../app/worker/execution/codex.py#L93-L119) · [Flow 工具](../../app/worker/transport/mcp.py#L129-L143) | 可以按会话选择沙箱和审批策略，由客户端回应具体工具调用的权限请求。有人值守时可在执行点批准或拒绝。后台批处理则需要明确由谁应答、无人应答时如何收尾，否则任务可能一直等待。[会话选项](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/docs/session-options.md) · [权限策略](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/docs/permission-profiles.md) |
| 带截图修复问题，再在原线程处理评审 | 已支持传图、选择模型和推理强度、恢复指定线程，以及按游标读取历史。[Codex 调用](../../app/worker/execution/codex.py#L195-L223) · [历史查询](conversation-api.md) | 也支持这些输入和会话恢复，并提供结构化上下文、会话选项和历史回放。它使用 Codex 线程 ID，接入后仍要实测旧线程可读、分页不重不漏，以及恢复时能换成本次作业的授权。单为传图或续聊，迁移收益有限。[能力声明](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpServer.ts#L883-L921) · [线程标识](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpClient.ts#L1709) |
| 后台开 PR，或修订后准确回报处理了哪些评论 | 驱动按任务传入 `--output-schema` 并读取独立的最终回答文件。执行器校验业务字段，首轮还核对推送的 SHA 和 Flow 工具回执。即使 CLI 成功退出，缺少证据也会失败。[驱动参数](../../app/worker/execution/codex.py#L220-L223) · [首轮校验](../../app/worker/execution/executor.py#L267-L291) · [修订结果](../../app/worker/execution/executor.py#L350-L391) | v2.12.1 支持带请求头的 HTTP MCP，因而可以连本轮 Flow 工具。但普通 `sendPrompt` 没有把调用方的结果 Schema 传给 Codex。直接替换会失去生成时的约束，还需从事件中还原最终回答。`end_turn` 后仍应由现有执行器验证 JSON、VCS 和工具回执。[HTTP MCP 转换](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/McpServerConfig.ts#L109-L122) · [普通 prompt 参数](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpClient.ts#L1541-L1578) |

## 两个会话怎样同时运行？

**一个 `codex-acp` 实例可以同时服务多个独立会话。** 以 v2.12.1 的 ACP v1 路径为例，客户端保持一条 stdio 连接，适配器启动并复用一个 `codex app-server` 子进程。客户端两次调用 `session/new`，适配器分别用传入的工作目录和 MCP 配置创建 Codex thread，把各自的 `thread.id` 作为 `sessionId` 返回，并按 ID 保存会话状态。[启动与连接](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/index.ts#L64-L101) · [创建线程](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpClient.ts#L985-L1009) · [登记会话](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpServer.ts#L1696-L1702)

假设 A 在修改登录页，B 在补 API 测试。客户端发出 A 的 `session/prompt` 后，可以在它返回前就发送 B 的请求。

| 此时发生什么 | 适配器怎样处理 |
|---|---|
| A、B 各发第一条指令 | 等待队列按 `sessionId` 建立，A 和 B 可以各自发出 `turn/start`。同一会话 A 的第二个普通 v1 prompt 才需要等待 A 的前一个 prompt 释放队列位置。要在 A 当前回合中途改指令，可以用上文的 steering 扩展。[按会话排队](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpServer.ts#L4913-L4935) · [v1 prompt 入口](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpServer.ts#L5400-L5423) |
| 两边的输出交错，B 先完成 | 会话通知各自按序处理，向客户端发送的 `session/update` 带有会话 ID。每个 prompt 等待对应 `(threadId, turnId)` 的完成通知。B 完成只结束 B 的请求，A 的旧回合即使迟到也不会结束 A 的当前请求。[通知队列](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpClient.ts#L1514-L1538) · [更新消息](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/ACPSessionConnection.ts#L482-L488) · [双会话乱序完成测试](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/__tests__/CodexACPAgent/CodexAcpClient.test.ts#L1782-L1805) |
| 两边仍在运行，用户取消 A | `session/cancel(A)` 找到 A 的活动请求，撤销它待答的交互，并按 A 的线程和回合发送 `turn/interrupt`。B 可以继续。如果共享的 App Server 进程崩溃，两个会话都可能受影响。上游另有双会话崩溃后的历史恢复测试。[取消入口](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpServer.ts#L6278-L6311) · [定向中断](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/CodexAcpServer.ts#L5012-L5018) · [共享进程恢复测试](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/__tests__/app-server-recovery/recovery.test.ts#L796-L820) |

**AgentFlow 已能让两个 Flow 同时编码。** 当前 Worker 按 `flow_id` 保存执行状态，为可运行的作业启动独立异步任务。Codex 驱动每次调用各起一个 `codex exec` 子进程，使用本轮的工作目录、凭据环境和最终结果文件。同一 Worker 对每个仓库的工作区数量默认上限为 2，并拒绝两个仍可能写入的执行占用同一工作区。若改为复用 ACP 连接，仍要把各 Flow 分配到各自的目录，并把事件与取消路由到对应会话。两个 ACP 会话即使对话互不干扰，传入相同的 `cwd` 仍会修改同一份文件。[分派与占用检查](../../app/worker/runtime.py#L250-L282) · [异步执行](../../app/worker/execution/lifecycle.py#L121-L131) · [Codex 子进程](../../app/worker/execution/codex.py#L212-L234) · [工作区上限](../../app/worker/config.py#L30) · [并发与单独停止测试](../../tests/test_workspace_dispatch.py#L123-L161)

## 迁移范围建议

先在现有 `CodingAgent` 接口下实现一个 ACP 客户端，用同一套代码试接 **Claude Code 和 Antigravity**。这能同时检验 SDK 适配器和厂商原生服务，两个新增后端都有直接收益。共用握手、会话创建、prompt、更新和取消。每个后端保留启动命令、认证和能力配置，按握手结果启用可选方法，单独判断 steering 等扩展。Codex 和 Amp 暂时沿用原生驱动，遇到标准接口表达不了的必要功能时，再针对该功能评估原生调用的维护成本。[Worker 驱动接口](../../app/worker/coding_agent.py#L65-L119) · [ACP 能力协商](https://agentclientprotocol.com/protocol/v1/initialization)

试点应让两个新后端各完成一次开 PR 和一次旧线程修订。核对每个会话使用分配给它的工作目录和本轮 MCP 授权，审批和取消能结束对应请求，历史可以恢复，最终 JSON、远端 SHA 和工具回执均能通过现有执行器校验。缺少必需工具或认证时，应在执行前报告具体缺项。已经执行过的回合遇到断连，沿用 Flow 的恢复与核验规则，避免换驱动重跑同一份工作。[作业授权](../../app/worker/execution/executor.py#L185-L193) · [交付核验](../../app/worker/execution/executor.py#L252-L291) · [修订恢复](../../app/worker/execution/executor.py#L350-L378)

改变无人值守作业的默认驱动之前，值得让两条路径在相同模型、任务和权限下完成首轮交付和一次评审修订。验收时核对推送 SHA 与 PR 回执是否一致、修订能否续接旧线程并返回有效的逐项结果，再模拟推送后断连和运行中取消，分别检查是否重复执行、是否遗留子进程。还应比较结构化输出不合格而需要纠正的次数和完成耗时。现有交付与进程清理测试可作为对照，ACP 路径达到相同要求后再决定是否切换默认值。[首轮与纠正测试](../../tests/test_worker_executor.py) · [修订恢复](../../tests/test_revision_recovery.py) · [空闲超时与清理](../../tests/test_worker_idle.py)

本次核对运行了上游 v2.12.1 的消息事件和回合内追加指令测试，22 项通过。这些测试使用模拟的 Codex 事件，验证客户端收到的消息，不衡量真实模型的任务成功率。[消息事件测试](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/__tests__/CodexACPAgent/agent-message-events.test.ts) · [追加指令测试](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/src/__tests__/CodexACPAgent/steer-events.test.ts)

## 标准 ACP agent 能直接接入吗？

**当前不能直接接入。** 这里的 ACP 指 Agent Client Protocol v1。要让第三方 ACP agent 执行编码任务，Worker 需要充当 ACP **客户端**。将 `AGENTFLOW_CODING_AGENT` 设为 `acp` 会在配置校验时失败。可选的 `codex` 和 `amp` 各自启动原生 CLI。`CodingAgent` 是 Worker 进程内的 Python 接口，注入实现也需要满足编码后端的名称校验。[Worker 配置](../../app/worker/config.py#L17-L35) · [运行时选择](../../app/worker/runtime.py#L165-L174) · [内置驱动](../../app/worker/runtime.py#L199-L210) · [ACP v1 协议总览](https://agentclientprotocol.com/protocol/v1/overview)

## 一轮编码如何执行

| 环节 | 当前 Worker | 标准 ACP v1 |
|---|---|---|
| 启动与握手 | 每轮启动 CLI。Codex 把提示放进 `codex exec … --json` 的参数，stdin 指向空设备。Amp 使用 `--execute --stream-json`，把提示文本写到 stdin。两种 JSON 输出都由专用解析器读取。[Codex 命令](../../app/worker/execution/codex.py#L93-L135) · [Codex 管道](../../app/worker/execution/codex.py#L220-L232) · [Amp 命令](../../app/worker/execution/amp_agent.py#L450-L471) | 使用标准 stdio 传输时，双方通过 stdin/stdout 交换按行分隔的 JSON-RPC 2.0 请求、响应和通知。客户端先发 `initialize`，核对协议版本和能力，按需完成认证。[传输](https://agentclientprotocol.com/protocol/v1/transports) · [初始化](https://agentclientprotocol.com/protocol/v1/initialization) |
| 建立与恢复会话 | `start` 同时开始第一轮。Codex 从 `thread.started` 取 ID，后续用 `exec resume`。Amp 从初始化事件取线程 ID，后续用 `threads continue`。[Codex 驱动](../../app/worker/execution/codex.py#L195-L207) · [Amp 事件](../../app/worker/execution/amp_agent.py#L148-L189) | `session/new` 接收工作目录和 `mcpServers`，先返回 `sessionId`，之后才发 `session/prompt`。跨连接续接取决于 agent 声明的能力，如 `session/load` 可恢复并回放历史，支持 `session/resume` 时可直接续接。[会话规范](https://agentclientprotocol.com/protocol/v1/session-setup) |
| 过程与结果 | Codex 从 `-o` 指定的文件读取最终回答，Amp 从匹配当前线程的 `result` 事件取回答。上层得到 `CodingExecutionResult`，包含会话 ID、最终文本、退出码和失败信息。[Codex 输出](../../app/worker/execution/codex.py#L304-L313) · [Amp 输出](../../app/worker/execution/amp_agent.py#L179-L203) · [结果类型](../../app/domain/models.py#L364-L374) | `session/prompt` 可以携带文本、图片等内容块，图片取决于协商能力。回答片段和工具活动通过 `session/update` 推送，原请求以 `stopReason` 收尾。适配器需从本轮消息更新提取最终回答，并分别处理结束原因与 RPC 错误。[回合规范](https://agentclientprotocol.com/protocol/v1/prompt-turn) · [能力协商](https://agentclientprotocol.com/protocol/v1/initialization) |
| 权限与取消 | 原生驱动要求操作者启用可信主机执行并声明隔离方式，取消或超时时由驱动清理子进程。[隔离配置](../../app/worker/config.py#L49-L55) · [驱动清理](coding-backend-gaps.md) | 执行中 agent 可反向调用 `session/request_permission`，客户端需按授权策略应答后工具才能继续。客户端可选地提供文件系统和终端能力。取消运行中的回合用 `session/cancel`，原 prompt 随后应以 `cancelled` 结束。[回合与取消](https://agentclientprotocol.com/protocol/v1/prompt-turn) · [客户端能力](https://agentclientprotocol.com/protocol/v1/initialization) |

## 接入 AgentFlow 还差哪些工作

1. **增加 ACP 客户端驱动并注册后端。** 可在 `CodingAgent.start/resume` 下完成握手、收发双向消息和事件转换，沿用现有超时与输出上限。作为新的编码后端，还要让 Worker 配置、Worker 向服务端发出的注册消息和数据库约束接受它，并处理目前按 Codex/Amp 选择模型的逻辑。Worker 与服务端之间的 WebSocket 仍承担作业分派。[驱动接口](../../app/worker/coding_agent.py#L65-L95) · [注册消息](../../app/contracts/protocol.py#L816-L831) · [数据库约束](../../app/persistence/schema.py#L158) · [模型选择](../../app/controler/workflow/coordinator.py#L152-L156)
2. **保存会话归属，让修订与历史查询找到同一个 agent。** 例如 ACP 规范使用的 `sess_789xyz` 会被当前历史查询的 UUID 格式校验拒绝。即使 agent 返回 UUID，Worker 也会把没有 `T-` 前缀的 ID 路由到 Codex。需要保存 AgentFlow 会话与后端、原生 ID 的对应关系，并把 ACP 更新映射到分页历史。跨作业修订还需验证该 agent 能恢复原会话。只有能确认旧会话在执行前已被拒绝，才可考虑在新会话重试。[历史查询契约](../../app/contracts/conversation.py#L10-L28) · [历史路由](../../app/worker/runtime.py#L285-L302) · [修订回退条件](../../app/worker/execution/executor.py#L352-L378) · [ACP 会话恢复](https://agentclientprotocol.com/protocol/v1/session-setup)
3. **接通 Flow 工具并保留交付核验。** 首轮任务把带临时令牌的本地 HTTP MCP 服务交给 agent，提供 `flow.open_pr` 和 `flow.request_user_input` 等工具。ACP 客户端可在新建或恢复会话时通过 `mcpServers` 传入本轮服务地址和授权。直接使用该 HTTP 端点需要 agent 声明 `mcpCapabilities.http`，仅支持 stdio MCP 的 agent 需要转接。即使收到 `stopReason: end_turn`，执行器仍需验证最终 JSON 的 `summary` 和 `vcs_backend_used`、实际 VCS 状态以及完成工具的回执，才能判定首轮交付成功。[Flow MCP](../../app/worker/transport/mcp.py#L118-L153) · [本轮授权](../../app/worker/execution/executor.py#L185-L193) · [首轮核验](../../app/worker/execution/executor.py#L267-L291) · [ACP 的 MCP 配置](https://agentclientprotocol.com/protocol/v1/session-setup)
