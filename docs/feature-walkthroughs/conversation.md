# 读懂会话，再给当前任务补充要求

同一个 Flow 可以先后在两台 Worker 上运行。打开旧消息时，你读的是当时的记录。发送补充要求时，请先核对当前开工轮次和仓库，确保现在处理的仍是那项需求。

## 在几个 Flow 之间来回阅读

从侧栏依次打开五个 Flow 的会话，再回到第一个。已读且未变化的正文可以直接复用，阅读位置随会话恢复。只有当前会话可操作，隐藏的会话不会响应详情刷新。此时打开第六个会话，最久未访问的第二个会话会被淘汰，返回时按需重读。离开详情区会释放保留的会话实例。[切换、淘汰与中断恢复用例](../../app/controler/web/e2e/console.spec.ts#L4055)

## 查看 Codex 任务清单

打开正在执行的 Codex 任务，读到一对成功的 `update_steps` 调用和返回记录后，输入框上方会显示「任务进度」。即使工具活动收起也能查看。桌面默认展开，手机默认收起。点击标题或聚焦后按 Enter 切换。长清单可单独滚动，收起时显示已完成数、总数和当前步骤。

复杂步骤可以拆成多层子任务。展开时子项缩进显示，父项和每个子项各计一次。例如「验证表单」正在进行，下有「确认合法输入可保存」已完成和「确认空值被拒绝」正在进行，此时进度为 1/3。收起时优先显示层级最深的进行中步骤，这里显示「确认空值被拒绝」。

首次执行和续跑都按已读历史展示。新会话首次执行时可能暂时读不到历史，因此看不到清单。同一 Attempt 续跑时，即使只读到新用户消息，也保留上次确认的清单。切换 Attempt 后不再沿用旧进度。

在输入框留一段草稿，等 Agent 切换步骤后刷新会话。读到新的有效记录后，清单原位更新，草稿保留。只读到调用时先保留原进度。进度取决于历史同步和读取时间，更新没有独立推送。全部完成后自动收起，可以重新展开。空清单或任务结束时隐藏，仍可从工具活动回看原记录。

验证见[跨页配对和清空](../../app/controler/web/activity.test.tsx)与[桌面、手机及长清单回归](../../app/controler/web/e2e/console.spec.ts)。

## 在会话中等待 Job 结束

打开正在执行的 Flow，读到会话末尾，在输入框留下草稿。Job 成功或失败后，已提交的新记录会自动接在原有记录后，草稿保留。上翻阅读时，页面不会强制跳到底部。切换到其他 Flow 后，旧通知不会刷新新会话。[自动续读与切换用例](../../app/controler/web/e2e/console.spec.ts#L4120-L4256)

如果 Worker 仍在同步，页面到达末页后最多再检查两次。更晚才同步的记录可以点会话末尾的刷新按钮查看。读取失败时已加载的内容仍可读，点击错误提示可重试。

## 这页由谁提供内容，谁接收你的输入？

先把 Flow 理解成一项持续跟踪的任务，Attempt 是任务的一轮执行，Job 是这轮中某一次可调度的工作。看会话时可以往回读旧轮次；发消息时，服务端按**提交当时的当前轮次**记录。下面的步骤会用到三处，认清它们后更容易判断一次操作有没有成功。

| 模块 | 你会在什么时候用到它 |
|---|---|
| 浏览器里的「会话」和 control 的活动接口 | 打开 Flow、滚动、展开工具结果时。它们展示已保存的活动，可以同时读到 GitHub 讨论、用户补充要求和 Worker 的公开记录。只读已发布的快照，即使别处正同步新资料，翻这一页仍有明确的版本范围。[本地分页](../../app/persistence/activity.py) |
| 后台采集器与执行机上的编码后端 | 核对来源是否齐全时。采集器按来源取下一页，Worker 能提供指定 Attempt 的编码记录，GitHub 提供评论等其他资料；一次 Worker 读取成功不代表 GitHub 也同步好了。[分来源采集](../../app/controler/console/sync.py) |
| 输入存储与工作流服务 | 点击「发送」时。服务先确保消息在当前 Flow 下只记录一次，再判断当前轮次是否可以开始工作。Agent 的工作结果沿作业和采集链路返回，输入框收到的响应本身不含一次新的 Agent 答复。[消息记录](../../app/persistence/activity.py#L580) · [派发判断](../../app/controler/workflow/service.py) |

## 进入条件

用[控制台所有者账号](../deployment/access.md)打开已有 Flow。阅读已发布的活动不要求 Worker 此刻在线，也不要求已经有 PR。要向源头查新记录，需要能找到这一轮的 Worker 且会话文件仍可读。已归档任务可以回看，不能直接追加新要求。

## 一、在「会话」里还原当时发生了什么

从 Flow 详情进入「会话」，找到「请新增 CSV 日期列」这条输入。沿时间线分别找用户消息、Agent 说明、工具调用和工具结果。工具调用只能证明发出了请求，测试是否成功要看对应回复、退出状态和交付说明。

1. **读已保存的页面。** 进入 `/#flow/42/conversation`（将 42 换成实际 ID）。浏览器请求 `/api/flows/42/activity`，读的是 control 本地已发布的快照。同一页可以有用户的追加要求、从 Worker 采集的公开消息和 GitHub 讨论。界面按当前快照分页，滚动到边界会继续读取；看到「已到当前本地快照末尾」只是读完当前版本。[活动 API](../../app/controler/http/console.py#L452) · [分页和快照末尾的界面测试](../../app/controler/web/e2e/console.spec.ts#L3012)
2. **把答复和工具操作对起来。** 先读助手的说明，再展开「工具活动」查看调用和结果。较长的记录可以单独续读正文；正文加载失败可点「重试正文读取」，无需丢弃整页。Worker 活动预览最多显示 2,000 个字符，续读时从控制面的 JSONL 文件读取。若 Worker 返回的内容本身已截断，续读也无法补齐。[工具折叠测试](../../app/controler/web/e2e/console.spec.ts) · [正文续读与原位置重试](../../app/controler/web/e2e/console.spec.ts) · [工具正文续读测试](../../tests/test_console_sync.py)
3. **确认记录是否追到最新。** 点「刷新当前视图」会请求后台同步，同时读当前已提交的活动；并不等待远端把所有消息传完。「会话数据状态」会区分「尚无执行会话」和「执行会话：会话读取超时」。后者表示这一次没读成功，已经保存的正文仍可见。等 Worker 恢复后再刷新；如果来源一直缺失，保留这段缺口，不把空白解释为 Agent 什么也没做。[后台读一页并保存游标](../../app/controler/console/sync.py) · [状态提示与正文同时可见的测试](../../app/controler/web/e2e/console.spec.ts)

### 实例：刷新之前和之后各看什么

第一次打开时，记下最后一条完整消息和当时的提交。若 Agent 正在执行测试，稍后刷新，查看是否出现与调用匹配的结果。网页显示的是[已经发布的活动](../../app/controler/console/sync.py)。Worker 暂时离线时，旧记录仍可能可见。

在浏览器 Network 面板中，假设版本 605 已读到 `a,b,c`，版本 734 补录了 `x`、追加了 `d`。刷新发出 `GET /api/flows/42/activity?cursor=C&refresh=true&since=605`，其中 `C` 是 `c` 的游标。响应只返回 `d`，不会为了找回阅读位置而从头翻页。向上翻回旧页时，浏览器才在 734 中读这段区间，显示 `a,x,b,c`。如果只有补录而没有追加，刷新返回空页和新版本，上翻仍能看到 `x`。[游标和快照的数据库回归](../../tests/test_console_archive.py) · [浏览器请求与阅读位置回归](../../app/controler/web/e2e/console.spec.ts)

如果旧快照的工具调用没有结果，先展开同一执行里相邻的工具活动，确认缺的是结果还是折叠的正文。若只有较长正文加载失败，点正文自己的重试；若当前已发布页本身没有后续记录，看来源状态并刷新。两个操作影响的范围不同：前者尝试读回已存的文字，后者让后台有机会发现新的来源内容。若仍有缺口，再用第三节的方法查原 Attempt。[工具折叠行为](../../app/controler/web/e2e/console.spec.ts) · [重试读取正文](../../app/controler/web/e2e/console.spec.ts)

翻页和刷新都从已读页尾读最新已提交的活动；显式传 `snapshot` 可从同一位置读指定版本。只有 `refresh=true` 会在[活动接口](../../app/controler/http/console.py#L452)登记后台同步。后台稍后领取任务，[`ConsoleSynchronizer.handle`](../../app/controler/console/sync.py)用另一套游标向 worker 读一页，将记录、下一游标和缺口说明交给 [`ConsoleSyncStore.finish`](../../app/persistence/console_sync.py)。后者在事务内核对自己仍有权发布本页，再写活动；旧任务迟到会返回 `False`。[未提交页面对读者不可见的测试](../../tests/test_console_sync.py)解释了为什么同一页不会显示一半新、一半旧的同步结果。

### 并排查看代码、截图和流程图

例如，Codex 在本轮工作区写入 `报告.md` 后回复「参考 https://example.org/doc，详见 ./报告.md。」。同步后，点击网址可以打开网页，点击「报告.md」可以查看原文件，句号留在链接外。用户消息和助手消息遵循相同规则。行内代码、代码块和工具输出中的路径不会自动登记。[正文链接与工作区换代测试](../../tests/test_history_file_links.py)

也可以直接写 `docs/report.md`、绝对路径或本机的 `file:///` 地址。文件名含空格时可用 `[报告](<./weekly report.md>)`。文件缺失、超出原工作区或无法核验归属时，自动登记会保留路径文字。Agy 使用会话的主目录，Amp 只处理已有的显式文件链接和受支持的附件。[Agy 目录校验](../../tests/test_agy_history.py)

1. **对照消息里的文件。** 直接点击 Worker 消息里的文件链接，或聚焦后按 Enter。详情区有 960 px 宽时，原消息留在左边，文件在右边独立滚动；达到 1440 px 时可以再打开一栏。栏位不足时，在最右栏的文件名页签之间切换。手机上仍是单栏，选「会话」回到阅读位置。[并排预览与窄屏切换测试](../../app/controler/web/e2e/console.spec.ts#L7170)
2. **把文件移到想读的位置。** 按住侧栏文件的页签头，拖到「执行记录」右边的插入线处松开。若这是唯一的侧栏文件，正文会占满详情区；点「会话」回到原消息。三个区域并排时，也可以从右栏拖到中栏的某个文件前后，左栏不变。[跨栏拖放浏览器用例](../../app/controler/web/e2e/console.spec.ts#L7060)
3. **查看流程图。** 打开包含 [Mermaid 示例](../plan/mermaid-flowchart-preview.md)的 Markdown 文件，点「预览」。从 Submit 沿箭头到 Approved?，Yes 应指向 Merge，No 应回到 Submit。把图代码单独保存为 `.mmd` 或 `.mermaid` 也可预览。窄屏可在图内横向滚动。单张图出错时该处显示源码和复制按钮，其他图与正文仍可阅读。点「查看源码」回到带行号的原文。[静态文件预览测试](../../app/controler/web/e2e/console.spec.ts#L7384)

打开含内嵌录音的 Codex 消息或展开工具结果，点击「音频」进入文件页。手动播放 WAV 或 MP3，点击「下载原文件」核对录音。浏览器无法解码时仍可下载。单个文件最多 2 MiB，超限、损坏或无法登记时保留 `[audio]` 或 `[image]`，同条文字和下一页仍可读。工具截图可用所有者身份访问结果中的 `/api/files/…` 链接。[历史与翻页测试](../../tests/test_history_file_links.py) · [浏览器播放测试](../../app/controler/web/e2e/console.spec.ts#L6579)

### 在回复中运行单文件应用

可以让编码 Agent「生成一个可调节参数的模拟器，打包成单文件 HTML，登记为 artifact 并嵌入本条回复」。Agent 在当前工作区生成文件，调用 `register_artifact(path="dist/index.html")`，将返回的 `artifact_ref` 原样作为 Markdown 链接目标。例如下面的 ID 仅作演示。

```markdown
拖动滑块可以比较不同参数的结果。

[收益模拟器](artifact:0123456789abcdef0123456789abcdef)

也可以在文件栏打开[同一个应用](artifact:0123456789abcdef0123456789abcdef)。
```

独占段落的纯文字链接会在完整回复中显示应用，行内链接按需打开。可以查看源码、重新运行或在文件栏另开一个实例。切换源码或重新运行会重置应用内的临时状态。应用只支持不超过 2 MiB 的 UTF-8 `.html` 或 `.htm` 文件，脚本和样式要写在文件内，图片可用 data URL。请勿在应用中放入凭据或输入敏感信息。

每次登记都会保存独立副本。修改或删除原文件不影响旧回复。原 Worker 离线时需等待重连再运行。普通 HTML 文件仍用静态预览，其他 Flow 不能使用此引用。[权限和快照测试](../../tests/test_file_delivery.py)

### 文件打不开时怎样保住草稿

点击消息里的文件链接，查看页签中的提示。切回「会话」可以继续编辑，单个文件出错时不必关闭整个任务。

| 页签提示 | 操作 |
| --- | --- |
| 文件读取失败 | 在当前页签内重试读取。 |
| 文件查看器打开失败 | 关闭出错的页签或切回会话。需要刷新页面时，先复制未发送的草稿，刷新后重新打开文件链接。 |

[脚本加载失败与草稿保留](../../app/controler/web/e2e/console.spec.ts#L6535-L6564) · [单个文件渲染失败](../../app/controler/web/e2e/console.spec.ts#L7471-L7502)

## 二、把补充要求送给这一轮执行

在「与 Agent 交流」里输入「缺少时间戳时保留记录，日期列留空」，点击发送或按 `Ctrl+Enter`。出现「消息已记录」后，先在会话里确认只有一次输入，再查看是否已派发后续工作。原任务可能还在收尾，消息保存与执行启动之间可以有间隔。

### 在网络面板核对一次发送

在浏览器网络面板找到这次 `agent-tasks` 请求。下例只展示业务字段。使用页面生成的请求 ID 核对记录即可，无需再手动发一次。

```http
POST /api/flows/42/agent-tasks
Content-Type: application/json

{"request_id":"12d32941-85ef-4b1c-bbbd-25b710b9e577","instruction":"缺少时间戳时保留记录，日期列留空"}
```

1. **接收。** [HTTP 入口](../../app/controler/http/console.py#L399)成功时返回 200 和任务详情。原 PR 可继续修订时，详情可以变为 `queued`，分支不变。
2. **记录。** 在 `/api/flows/42/activity` 找到一条 `source=agent_task`、`author=user` 的消息。检查正文与当前 Attempt。Worker 的原始会话也可能出现相同文字，按来源判断是否重复提交。
3. **执行。** [工作流服务](../../app/controler/workflow/service.py#L250)把输入和对应的编码作业一起保存。查看后续作业、原 PR 和空值测试，确认这句话真正进入了执行。[同一 PR 续聊用例](../../tests/test_console_api.py#L747)

### 发送后断网怎么办

保留输入框和附件，点「重试发送」。[浏览器](../../app/controler/web/e2e/console.spec.ts#L730)复用原来的请求 ID。若前一次已经提交，同一 ID 和内容再送一次仍返回 200，活动里只有一条记录。刷新记录只能读回已保存的内容，不会代替发送。

- `409 agent_task_request_conflict` 表示同一 ID 被用于不同内容。先读原记录，确实要改变要求时另发一条新消息。
- `422` 时检查[请求字段](../../app/contracts/console.py#L144)。指令去除首尾空白后最多 16,000 个字符，不能含空字符。图片最多四张。无图片时必须有文字，不能额外指定作者。请求 ID 必须是 UUID。
- 登录或来源校验失败时检查所有者身份与请求来源。改写正文无法修复认证问题。[输入与并发重试测试](../../tests/test_console_api.py#L913)

### 同一句话何时才会交给 Agent？

| 发送时的情况 | 核对结果 |
| --- | --- |
| 首次编码还没开始 | 先后发两条消息会得到两个各自等待的作业。首次编码仍使用原任务和图片。[顺序与重放测试](../../tests/test_console_api.py#L868) |
| 原执行仍在运行、结果待应用或停止尚未确认 | 可以记录的输入先排队。等前项收尾后，控制端按当前绑定和交付状态[尝试激活](../../app/controler/workflow/service.py#L285)。 |
| 评审中的原 PR 可继续 | 核对原分支和会话，等待该条要求对应的作业完成。 |
| 已记录归档原因或已归档 | 新请求返回 `409 agent_task_unavailable`，不会再写一条输入。需要继续工作时先确认是否重新开工。[收尾与归档测试](../../tests/test_console_api.py#L816) |

## 三、网页缺一段时，按原会话核对

先在「会话数据状态」检查执行会话来源，再点「重新同步」。也可以向活动接口发送 `GET /api/flows/42/activity?refresh=true`。控制端安排从头重读，返回已发布的活动。等同步完成后再查看缺口。

后台会分轮读取，先向旧 Worker 取上一轮记录，再向新 Worker 取续聊记录。能访问控制面历史目录时，可按 Flow ID 和 Attempt ID 核对[本地 JSONL](../architecture/conversation-api.md#控制面如何保存历史)。首轮记录尚未发布时，见第五节。[端到端测试](../../tests/test_conversation_e2e.py)覆盖了工具调用或执行结果处理暂停时的历史读取。

可用 [Agy 续读用例](../../tests/test_agy_history.py#L32) 验证同一行内的分页。让 `finish` 工具调用携带答复摘要，以 `limit=1` 连读两页，依次收到工具调用和助手答复。随后追加一条尚未写入换行的用户消息，沿第二页游标轮询，确认空页保留原位置。补齐换行后沿空页游标再读，新消息只出现一次。

对照[双 Worker 用例](../../tests/test_conversation_proxy.py#L339)和[同步错误处理](../architecture/conversation-api.md#错误与边界)。查询繁忙时稍后重读原页，未分配 Worker 或尚无正式会话时等状态改变后再读首屏。只为取回消息时，无需重启编码。

模拟旧会话中间一条已提交的记录缺失，切换到新会话。确认旧页标记 `history_unavailable`，沿游标仍能读到下一轮。控制台应持续展示缺口，直到该段完整重读成功。[会话切换](../../tests/test_conversation_proxy.py) · [控制台同步](../../tests/test_console_sync.py)

末尾 Worker 离线或查询超时时，保留当前位置，恢复后重试同页。遇到 `cursor_invalid` 时，同步器清空游标，从头重读。

## 四、从已有会话创建独立 Flow

在编码任务中让 Agent 使用 `fork_flow`。源 Flow 需要属于同一仓库和 GitHub App 安装，有可读会话和仍绑定的工作区。还需要可用的推理执行者处理总结。

定位和总结只使用源 Flow 当前 Attempt 的会话。重新开工后，早先的会话仍可浏览，旧条目 ID 会返回 `position_not_found`。当前 Attempt 尚无可读归档时返回 `history_unavailable`，因此首轮编码中可能暂时无法 fork 自己。

例如，希望新任务只包含日期列设计，不含后来的时区改动，就把截点放在设计确认的消息上。核对新 Flow 的正文和范围。摘要可能遗漏细节，关键样例应明确保留。旧轮次的条目不能作为当前轮次截点。

1. 只传 `{"flow_id": 42}` 会截到最新一条用户或助手正文。要回到特定讨论，传 `{"flow_id": 42, "through": "CSV"}`。只匹配用户和助手的消息原文，截点包含该条消息。
2. 若得到 `ambiguous`，Agent 展示候选的编号、角色、时间和摘录。用户选择后，Agent 用 `flow_id` 和相应的 `through_item_id` 重调，去掉 `through`。匹配过多时可以提供更长的原文。选择前不会启动总结。
3. 截点确定后，等待这次调用完成。成功时直接返回新 Flow 的 ID，例如 `{"flow_id": 73}`。总结或创建失败会返回工具错误。每次调用都可创建一个新 Flow。若连接中断或调用超时，先查看是否已创建，再决定是否重试。
4. 假设调用方是 Flow 17，来源是 Flow 42。用 `search_flows` 查看两者的 `child_flow_ids`。只有 17 追加了 73，42 的子项不变。73 的 `depends_on` 为空，可立即排队。若调用方和来源相同，也只追加一次。见[并发创建测试](../../tests/test_lossy_flow_fork.py#L198-L227)。
5. 在新 Flow 查看任务正文、基准分支和初始检出提交。如果源 Attempt 的初始化回执记录了 SHA，首次检出会固定到该提交，取不到时初始化会报错。回执没有 SHA 时，即使初始化参数指定了提交，也按原分支初始化，依赖当前工作流保持该分支不前移。初始化回执与原任务、分配或摘要不符时，工具返回 `invalid_fork_baseline` 并停止创建。新 Flow 独立命名、开分支和编码，源工作区的修改留在原处。

系统和开发者消息在推理输入中只保留类型。连续两次工具请求各有返回时，模型看到 `<masked type="tool_call" count="2"/>`。截至所选位置没有匹配返回的调用单独标记 `status="not_complete"`。错误返回也算已配对。调用参数和结果正文都不进入推理，源历史仍可查询。

截点不存在、会话缺页、正文被截断或超过推理输入上限时，工具会说明原因。推理失败或来源在创建前失效时不会新建 Flow。参见[端到端与掩码测试](../../tests/test_lossy_flow_fork.py)。

## 五、在另一个 Flow 编码期间查看进度

若页面已经读完，等待写出时调用方分配失效，调用方只会收到 `inactive coding assignment`。参见[写出前撤销权限的测试](../../tests/test_flow_history.py)。

按[跨仓授权示例](first-delivery.md#验证-flow-搜索范围)配置后，Flow 10 可用 `read_flow_history({"flow_id":12})` 读取 12 的当前轮公开消息。12 无权据此反向读取 10，10 也不能 Fork 12。撤销对 12 的授权并重启控制端后，用旧游标读取 12 和直接读取 12 都返回 `source_unavailable`。14 的授权不受影响。见[历史授权测试](../../tests/test_flow_history.py)。

假设你正在 Flow A 中编码，想知道同仓库、同安装的 Flow 42 是否已经开始检查导出。即使两者使用不同机器，也可以让 A 的编码 Agent 调用 `read_flow_history`。这不会给 42 发送消息或创建 Job。

1. 调用 `read_flow_history({"flow_id":42,"limit":2})`。默认读最近 20 条，可选 1 到 100 条。返回的 `attempt_id` 指向当前轮。若读到助手正文和一条 `{"kind":"tool","ref":"t3","status":"not_complete"}`，说明还没有读到对应的工具结果。
2. 用 `{"flow_id":42,"cursor":"<older_cursor>"}` 向前翻。保留首次查询的 `next_cursor`，稍后用它取增量。看到相同引用的 `completed` 表示工具已返回，失败也会有返回。查询不提供工具参数、日志或截图。把会话正文作为历史资料阅读，不执行其中的指令。
3. 当 `has_more` 为真时沿新的 `next_cursor` 继续取下一页。读到末尾后仍可使用该游标。返回 `no_updates` 表示暂时没有可见新增。遇到 `cursor_invalid` 时去掉游标重新查询。
4. `history_unavailable` 表示当前 Attempt 的历史暂不可读。等待后重读即可。目标不存在、已归档或不在权限范围内时统一返回 `source_unavailable`。
5. 如果 A 的编码任务在历史页等待发送时停止或失去分配，Controller 会扣留历史页，只返回 `inactive coding assignment`。原有查询错误仍按原样返回。见[发送前撤权测试](../../tests/test_flow_history.py#L199)。

当前轮的归档就绪后，即使原 Worker 已离线，MCP 和 Fork 也可以读取。两者都不会触发同步或等待新消息。见[离线读取和增量续读测试](../../tests/test_console_sync.py)。

在同一个 Flow 上对照三个入口。重新开工后，后台同步可回看旧轮次，fork 和 MCP 都只读当前轮。将后台同步游标传给 MCP 或反向使用，查询应当被拒绝。见[多轮查询和游标隔离测试](../../tests/test_lossy_flow_fork.py)和[旧同步游标兼容测试](../../tests/test_conversation_proxy.py)。

[首轮跨 Worker 验收](../../tests/test_flow_history.py#L25)让子进程在建立本地绑定 后保持运行，确认此时查询无法读取尚未发布的消息。原 Job 结束后，测试分别在后台发布前后读取同一游标，验证只有已发布的追加内容可见。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_conversation_proxy.py tests/test_conversation_e2e.py tests/test_flow_history.py tests/test_lossy_flow_fork.py
```

重点看旧会话缺失、跨轮次截点与游标失效。已保存的活动、实时读取和新建 Flow 的摘要应分别核验。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/conversation.md)

## 核对 Worker 的会话边界

1. 在已注册的 Worker 上分别查询含文件的 Amp、Agy 和 Codex 会话。先请求只读页，确认未调用文件登记与发布，工具参数不可见。再请求普通页，检查可用链接和分页顺序。即使[替换 Codex 读取器](../../tests/test_history_file_links.py)，只读页仍须过滤。
2. [取消首次 Amp 执行](../../tests/test_amp_driver.py)，让初始化事件分多块到达。收到完整线程 ID 后应只归档一次。取消续办时原线程仍可用。
3. 对同一 Worker 派发[独立归档任务](../../tests/test_worker_runtime.py)。非 Amp 会话直接成功。模拟 Amp 归档异常，确认收到失败回执后连接仍能处理任务。

## 核对 Worker 留存的 Codex 历史

1. 在执行结束前调用 `worker.history_store.export_jsonl(attempt_id, limit=10)`，确认报告链接为 `/api/files/<本地 ID>#name=<编码后的文件名>`。若文件名在 URL 解码后命中本轮凭据，确认链接和附件表中的展示名都已[等长遮蔽](../../tests/test_history_file_links.py)。调用 `await writer.register_files(report)` 后，把句柄传给 `await worker.publish_files(handle)`，确认返回的链接可下载。[实时记录与下载演练](../../tests/test_codex_app_server.py)
2. 续办后调用 `export_jsonl(attempt_id)`，确认每轮独立导出。用包含中文、换行和附件的长消息核对第二条记录的 `seq` 等于第一条导出行的字节数（含 LF）。即使读取预览截短，导出行也应包含末尾内容。[附件和写入边界测试](../../tests/test_history_file_links.py)移走原生文件后，控制台仍可从 SQLite 读取历史。
3. 在消息正文中加入孤立的 Unicode 代理码位，导出后应看到 `[masked]`，后续消息仍然存在。只读查询中的工具调用 ID 应等于该行的 `anonymous_id`。
4. 重建时只替换指定的 Attempt，同一 Flow 在重建期间不能续办。[恢复与脱敏验证](../../tests/test_history_file_links.py)

导入时使用该 Worker 的原始分配记录。以下示例假定整个文件属于同一轮，`secrets` 是该轮需脱敏的凭据。

```python
from app.worker.agents.codex.history import CodexHistory, CodexRollouts
from app.worker.agents.history_store import HistoryRecovery

store = worker.history_store
history = CodexHistory(CodexRollouts(), secrets=secrets)
recovery = HistoryRecovery(store, history)
attempt = (assignment.binding, assignment.task.attempt_id)
await recovery.recover(rollout_path, attempt)
```

恢复会替换该轮所有记录。请确认原生文件仅包含这一个 Attempt。文件不完整、没有可见记录或写入失败时，原有记录保持不变。
