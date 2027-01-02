# 第一次交付，怎样确认需求做对了？

用一个有 CSV 导出功能的测试仓库走一遍。你需要能登录控制台的所有者账号、已授权该仓库的 GitHub App，以及[配置好编码工具的 Worker](../deployment/README.md)。创建任务可能真的推送分支和打开 PR。请使用测试数据。

先到控制端运行 `agentflow workers`，确认测试机在线、有空闲容量并允许执行所选编码工具。若之前为验证连接设置了 `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`，先按[部署指南](../deployment/README.md#2-启动-serve-和-worker)完成机器隔离和工具认证。仅上线无法验证编码能否成功。

从测试仓库导出一份关闭日期列的 CSV，留作对照。记录原有列名、顺序和一条跨日记录。后面两次导出使用同一批数据。

## 按页查看 Flow

假设未归档的 Flow 是 105、103、101，104 已归档。第一条命令显示 105 和 103，标准错误提示第二条命令。第二条只显示 101，不再提示续读。

```sh
uv run agentflow flows --active --limit 2
uv run agentflow flows --active --limit 2 --before-id 103
```

去掉 `--active` 后，第一页会包含 104，续读时应传 `--before-id 104`。列表只显示当前 Attempt 的 PR 和修订次数。重新开工后若当前轮没有 PR，显示 `-`，即使旧轮次已经创建过 PR。[分页与重新开工测试](../../tests/test_flow_listing.py)

脚本可逐页读取标准输出，取末行方括号内的 ID 作为下一页的排他上界，直到返回行数小于页大小或收到空页。每页按查询时的状态筛选，新建的更大 ID 留到刷新首页时查看。

## 用账本核对首次交付

在首次派发前和 PR 交付后分别[采集快照](system-snapshots.md)。按差异中的 Flow 区间运行 [trace 和 replay](../operations/runbook.md#从积压定位到一次派发)。查看 `delivery_applied` 的轮次和 Job。启用采样时，对应的已提交状态变更 Span 应挂在该 Job 的 `result.apply` 下。[回执丢失测试](../../tests/test_remote_e2e.py)还验证了补传不会产生第二次交付。

## 验证首次绑定的优先级

让两台机器各留一个名额，确保两项工作都更适合第一台。暂停工作区领取，先提交非代码调研，再提交部署。等到两项定级后，先让第二台机器领取。调研应落到第二台，部署使用第一台。重新准备相同队列，交换轮询顺序，结果应一致。

只留一个名额，在两项之间加入独立 Ask。无论推理槽是否可用，部署都应先拿到工作区。每次释放后再提交一项部署。调研落选 15 次后应先于第 16 项部署绑定，基础值仍为 `research`。见[资源调度测试](../../tests/test_resource_placement.py)和[并发领取测试](../../tests/test_workspace_claims.py)。

## 验证 Flow 搜索范围

假设同一 GitHub App 安装下，Flow 10、11 在 `acme/app`，12、14、15 在 `acme/lib`。默认从 10 调用 `search_flows(q="repo:acme/lib")` 应得到空页和零计数。同名仓库在其他安装下的任务也不可见。

在控制端配置以下规则并重启。若只允许读取 12，把列表改为 `[12]`。同一个调用方的多条规则合并生效。

```dotenv
AGENTFLOW_FLOW_READ_RULES='[{"caller_flow_id":10,"target_flow_ids":[12,14]}]'
```

从 10 再次搜索，设 `limit=1`，第一页返回 14，沿 `next_cursor` 翻页得到 12，阶段计数合计为 2。即使 15 是 12 的子任务或依赖，也不能从关联字段看到它。从 11 搜索仍为空。移除 12 并重启后，旧搜索游标返回 `cursor_invalid`，从第一页重新查询只得到 14。见[授权范围测试](../../tests/test_flow_search.py)和[历史读取走查](conversation.md#五在另一个-flow-编码期间查看进度)。

## 按 Flow 追踪执行

在控制端和 Worker 上设置 `AGENTFLOW_LOG_FORMAT=json`，分别把日志收集到 `serve.jsonl` 和 `worker.jsonl`。创建 Flow 并等待 Worker 启动。将下例的 41 换成任务详情中的 Job 编号。

```sh
trace=$(jq -r 'select(.job_id == 41 and .event == "job_started") | .trace_id' worker.jsonl | head -n 1)
jq -r --arg id "$trace" 'select(.trace_id == $id) | [.timestamp, .attempt_id, .job_id, .role, .event, .reason_code] | @tsv' serve.jsonl worker.jsonl | sort
```

查到的 `job_dispatched` 表示控制端已授权派发，`job_started` 表示 Worker 启动任务，`job_result` 表示结果已提交。看 `reason_code` 判断成功或失败。默认文本日志可以直接搜索 `trace_id=<值>`。[开启 OpenTelemetry](../architecture/components.md#一次派发的耗时在哪里查)后，用相同的 `trace_id` 查找两端的 Span，再按 `span_id` 定位具体操作。

归档并等待工作区释放后，[重新开工](../../tests/test_flow_states.py)。用相同的 `trace_id` 查询，可以看到两轮不同的 `attempt_id`。每个[子 Flow](../../tests/test_flow_starts.py)有独立的追踪 ID。需要排查重连时，继续核对[补传记录](recovery.md)。

## 判断首次启动卡在哪里

有启动依赖时，先等上游成功并通过基线验证。提交“在 Linux x86_64 上使用 CUDA 训练，至少需要 12 GiB 显存”。当集群具备推理和资源上报能力时，`assessing_resources` 表示还在评估。等待期间重启调度服务，同一轮推理应复用原有 Job。临时故障或无效输出最多补评一次，已确认的分类或资源约束应当保留。遇到限流时，在服务指定的重试间隔内重启控制端，确认补评没有提前执行。结果落库后自动继续选机。查看 `scheduling.tier`、`degraded` 和 `scores`。若只有 macOS 和无 GPU 的 Linux 机器，Flow 应等待。接入一台符合平台要求且只剩 4 GiB 显存的 CUDA 机器，它也可领取。任务中的资源数值仅供估计等级，不保证下限。再提交一个同等级 Flow。若预留后余量不足，应看到 `resources_pending`。收到覆盖前一次执行且有可用资源的快照后，第二个 Flow 可领取。若推理误判导致排队，可在首次绑定前点击「重试」，确认新 INITIAL 的 `payload.placement` 使用重新读取的内容和新评估，评估期间不能重复提交。若任务来自 Issue，在不手动重试的情况下，评估开始后编辑正文，确认 ASK 和编码仍使用评估时的内容。若 Issue 过长导致评估请求超出 Ask 上限，确认首次选机使用降级结果，原始正文仍然完整。见[多机调度测试](../../tests/test_resource_placement.py)。

创建后查看 Flow 详情或 `search_flows`。有 `start_wait` 时先核对上游和基线。放行后，[领取服务](../../app/controler/workflow/job_scheduling.py)和详情查询使用[同一调度策略](../../app/domain/scheduling/policy.py)。`scheduling.state` 为 `ready` 表示有可领取的工作区，`waiting` 表示暂时等待，`unschedulable` 表示需要恢复或修改配置。没有待调度作业时该字段为空。按[双仓库示例](../plan/worker-concurrency-and-workspace-quotas.md)验证一个仓库满额时另一个仍可执行。见[领取测试](../../tests/test_workspace_claims.py)。

按[跨仓库示例](../plan/worker-wide-execution-limit.md#验收示例)在一台 Worker 上为 6 个仓库各准备 2 个目录。默认配置下，保持前 5 个仓库的 10 个 Job 运行，第 6 个仓库的首项应显示 `waiting / worker_full`。让一个 Job 结束本轮，下一轮调度即可领取第 11 项。见[跨仓库领取测试](../../tests/test_workspace_claims.py)。

在同一台 Worker 分配两个不同目录，同时运行 Amp 和 Codex。分别核对两条 Flow 的模型、工作目录和Attempt ID。在 Worker 本地核对各轮绑定，查看另一条 Flow 时不应看到该轮的记录或用量。完成后检查本地执行表，每次调用只追加一条明细。见[并发隔离测试](../../tests/test_workspace_inventory.py)和[存储演练](recovery.md#核对本地升级与结果确认)。

## 确认全局剩余名额

在控制端运行 `agentflow flow quota`。若显示 `unarchived=19 limit=20`，所有用户、Agent、仓库和 Worker 合计还能创建或重开一个任务。等待依赖、排队、运行、等待输入、评审、阻塞和收尾都占名额。管理员可用 `agentflow flow quota --limit 30` 设置正整数上限。降低上限不会中断已有任务。

在测试环境让两个不同仓库同时提交任务。核对只有一方拿到新 ID，另一方收到 HTTP 409 和 `flow_quota_exceeded`。控制台会保留输入，CLI 非零退出，Agent 的 `create_flow` 和 `fork_flow` 返回相同错误码。[Issue 标签触发](../operations/webhook-inbox.md)需另查收件箱。等任务真正归档且用量低于上限后手动再试。见[多入口竞争测试](../../tests/test_console_api.py)和[跨事务回滚测试](../../tests/test_workflow_transactions.py)。

如果提示 `flow_quota_requires_read_committed`，即使额度充足也无法创建或重开。用 Controller 或管理 CLI 实际使用的数据库连接执行 `SHOW transaction_isolation`，确认写入事务采用 `read committed`。修正连接配置并更新连接池后再试。提高额度或归档任务无法修复隔离级别错误。见[旧快照回归测试](../../tests/test_workflow_transactions.py)。

## 提前创建有前置依赖的 Flow

用 A 调用 `create_flow` 创建等待依赖的 B。核对 B 创建活动的作者为 A。即使等待期间取消再恢复，首次放行时的 INITIAL 和随后编码任务仍引用 A 发起时的 Attempt。首次启动后再重新开工不会自动沿用 A。用控制台创建时，作者为登录用户的 `user:<sub>`。见[延迟启动测试](../../tests/test_flow_starts.py)和[用户创建测试](../../tests/test_console_api.py)。

在 A 的首次编码中，让 Agent 分别用 `create_flow` 从 `main` 创建日期列 B 和时区配置 C。拿到两个 ID 后，立即调用 `create_flow(task_content="按配置时区导出日期", base_branch="main", depends_on=[b, c])`。这里的 `b`、`c` 代表上两次返回的整数 ID。省略分支时默认用 A 的工作分支。

1. 用 `search_flows(q=str(d))` 找到 ID 等于 D 的条目。A 的子项包含 B、C、D。B、C 可并行。D 保持排队，详情和搜索按传入顺序显示整数 ID，此时不占工作区。若传入 `depends_on=[str(b), c]`，请求会被拒绝，A 的子项不变。见[输入校验测试](../../tests/test_flow_starts.py#L252-L275)。
2. 打开 D 的详情，只合入 C。再次搜索时，`start_wait.pending` 应只剩 B，无需等下一轮调度。用 [ConsoleStore(database) 独立读取](../../tests/test_flow_starts.py#L74-L84)，列表和详情应得到相同结果。B 执行失败时，详情随 B 的通知更新，列表和搜索的 `blocked` 也会列出 B。B 恢复执行后重新出现在 `pending` 中。打开 PR、通过检查或关闭未合并的 PR 都不能替代合并。
3. 合入 B 后，控制端检查 `main`。若 `baseline.reason` 为 `missing_merge`，核对 `missing_flow_ids` 列出的交付是否已进入该分支。用户自行处理合并，调度器只读取证据。验证通过后 `start_wait` 为空，D 自动排入初始化队列。重启控制端，检查 D 仍只有一个 INITIAL。检查首次检出能读到两项改动。
4. 另起一组任务，在 B、C 完成前再建 F 只依赖 B，G 依赖 D、F。暂停调度循环，完成 B 和 C。反复查看列表、详情和 MCP 搜索，D、F 都显示正在核验，G 仍等待 D、F。读取等待原因不会请求 GitHub 或创建作业。恢复调度且共同基线可用时，D、F 同轮启动，G 仍无初始化作业。等 D、F 都成功后，G 自动进入下一轮候选。见[同轮选取与异常环隔离测试](../../tests/test_flow_starts.py#L278-L363)。

[远程 MCP 创建和查询](../../tests/test_remote_e2e.py) · [放行与异常恢复](../../tests/test_flow_starts.py) · [冷启动和旧缓存的检出](../../tests/test_worker_workspaces.py)

## 亲自创建一次

如果已经用 Issue 触发了同一项工作，打开已有 Flow 即可。否则在控制台点「新建 Flow」，选择目标仓库，在正文中填写下面的要求，核对基准分支后提交。

> 请增加可选的 `export_date` 列。默认关闭，旧 CSV 的列名、顺序和内容保持不变。开启时在末尾增加一列，先把记录时间换算成 UTC，再按 `YYYY-MM-DD` 导出。请用 `2026-03-01T00:30:00+02:00` 验证结果为 `2026-02-28`。请覆盖跨午夜和关闭选项两种情况，在 PR 中说明验证命令。

记下返回的 Flow ID。在详情确认仓库和任务正文。排队期间可以离开页面。需要调试创建请求时，在浏览器网络面板查看 `POST /api/flows` 的响应。201 和返回的 ID 说明已创建任务。[创建逻辑](../../app/controler/workflow/creation.py)

### 如果没有看到创建结果

- **项目不在列表里。** 检查安装授权和当前筛选条件。列表可继续读取时点「读取更多项目」，读取失败时先重试列表请求，保留已写的正文。
- **提交后网络中断。** 先回看板按仓库与创建时间找任务。两次直接提交即使正文相同也可能建立两个 Flow。若走 Issue 入口，已有活动任务会使重复创建返回 `flow_conflict`。[浏览器断线用例](../../app/controler/web/e2e/console.spec.ts#L6385)
- **从 Issue 触发却没有卡片。** 查标签、加标签的人和对应的 GitHub 投递。确认[事件映射与授权](../../app/controler/github_sync/triggers.py)接受该操作后，再查[收件箱](../operations/webhook-inbox.md)。给 App 写权限不会替用户取得触发资格。

### 联调时直接检查创建请求

下面的请求和页面创建二选一。它会真实创建任务。若已提交，只在浏览器网络面板检查原响应，或直接读取该 ID 的详情。

在已登录、同源的控制台页面打开浏览器开发者工具，替换仓库和安装 ID（可在页面选择目标时，从 `/api/flow-targets` 的响应 `items` 中读取这一对值）。整个代码块只执行一次；不要在已经点过提交后为了取得 ID 再运行。代码保留服务端的错误正文，方便区分输入校验和仓库访问问题。

```javascript
const target = { repo: "your-org/csv-sandbox", installation_id: 42 };
const request = {
  ...target,
  task_content: "在 CSV 末尾添加可选 export_date 列，默认输出不变。" +
    "按 UTC 输出 YYYY-MM-DD；用 2026-03-01T00:30:00+02:00 验证得到 2026-02-28。" +
    "请测试开启和关闭两种情况，并在 PR 里写明测试命令。",
};
const created = await fetch("/api/flows", {
  method: "POST", headers: { "Content-Type": "application/json" },
  body: JSON.stringify(request),
});
if (created.status !== 201) throw new Error(`${created.status}: ${await created.text()}`);
const { id } = await created.json();
async function inspectDelivery() {
  const r = await fetch(`/api/flows/${id}`);
  if (!r.ok) throw new Error(`${r.status}: ${await r.text()}`);
  const { current_attempt_id, phase, action, pr_url, next_condition } = await r.json();
  console.table({ id, current_attempt_id, phase, action, pr_url, next_condition });
}
await inspectDelivery();
```

正常时你会收到 `201` 和新的 Flow ID。创建成功说明控制端接受了正文；重新运行最后一行只会读取详情，可在稍后确认 worker 是否已经开工。刚创建的直接任务没有 Issue 链接；在 worker 领取前看见 `queued`、没有 PR，是预期结果。如果仓库已经归档，重新选一个可写的测试目标。如果收到输入校验错误，检查自己有没有同时传 `issue_number` 和 `task_content`：服务只接受其一，附件也要求直接正文。正文上限为 32 KiB，按 UTF-8 字节算，中文字符不能按一个字节估算。[请求约束](../../app/contracts/console.py#L100)和[直接创建测试](../../tests/test_console_api.py)分别说明了这两道边界。

## 从任务详情辨认是否开工

展开任务侧栏的 Inbox。受阻任务排在最前面，接着是待审核、进行中和待处理。首次加载时，同一阶段的任务按 Flow ID 从大到小排列。刚创建的 Flow 如果还在排队，会出现在待处理任务末尾，立方体轮廓为灰色。执行和收尾时立方体变蓝并旋转。归档后，任务移到默认折叠的「已归档」末尾。

让受阻、待审核和进行中的任务同时出现在视野内。当选中的进行中任务受阻时，立方体变红并停稳，整行连同选中底色一起滑到受阻任务末尾。原有受阻任务留在原位，待审核任务下移让位。后台刷新后顺序不变。恢复执行后，任务移到进行中任务末尾，立方体变蓝并再次旋转。开启减少动态效果时，任务直接换位，立方体保持静止。[桌面和手机回归用例](../../app/controler/web/e2e/console.spec.ts#L603)

| 你看到的情况 | 接下来检查 |
| --- | --- |
| 仍在排队 | Worker 是否在线、允许执行且有合适的工作区。 |
| 已运行，暂时看不到编码消息 | 可能正在准备仓库、命名分支或选择技能。检查最近一次活动。 |
| 已有提交，尚无 PR | 核对远端分支与控制端结果应用。先排除请求已成功但回复丢失。 |
| 页面出现待答问题 | 读清楚缺少的决定，在原任务补充要求。 |

在详情里同时记下 Flow ID 和 `current_attempt_id`。同一个任务重新开工后仍用原链接，当前轮的分支和 PR 却可能已改变。按下列顺序查作业，就能看出执行停在哪里。

1. [创建事务](../../app/controler/workflow/creation.py#L18)保存任务、首个 Attempt 与 `INITIAL`。控制台先[复查仓库和 Issue](../../app/controler/http/console.py#L324)，归档仓库无法作为新目标。
2. [工作区分配](../../app/persistence/assignments.py#L193)要找到符合能力和仓库要求的空闲目录。Worker 在 `INITIAL` 检出基线并链接常驻技能。此时可能还没有编码会话。
3. 初始化完成后，控制端读取 Issue 的完整内容或创建时保存的正文，排入只读的 [ASK](../../app/controler/workflow/attempts.py#L64)。已有分支可以沿用原名。没有可选技能且无须命名时，Worker 可以跳过模型调用。
4. `CODING` 才负责修改与测试。控制端[检查派发授权](../../app/controler/workers/callbacks.py#L300)，Worker [核对分配](../../app/worker/transport/state.py#L366)后再启动代理。补充消息有自己的排队记录，见[会话走查](conversation.md#同一句话何时才会交给-agent)。

## 验证 Codex 的本地任务清单

用支持动态工具的 Codex 新建编码任务，要求它用 `update_steps` 分步跟踪复现、修复和验证。每次调用都传完整清单。完成第一步时，工具返回的 `done` 应为 1，`total` 为 3。传入非法状态会被拒绝，重发上一份有效清单会得到 `changed: false`。打开[会话输入框上方的任务清单](conversation.md#查看-codex-任务清单)核对。

在同一 Attempt 发送“继续修复”。在本轮输入的上下文中核对 `Current attempt checklist` 包含全部三步和当前状态。原样重发应返回 `changed: false`。提交 `{"steps":[]}` 后再续跑，上下文应包含空数组。新 Attempt 不继承这些步骤。

恢复旧线程时，没注册过该工具的线程仍可继续工作，但没有该清单。工具不影响代码交付条件。[启动、纠错和续跑用例](../../tests/test_codex_app_server.py)

## 路径一：有明确改动，需要你审阅

从当前交付链接打开 PR。先记下最新提交，再独立计算预期日期。下面的命令只在本机换算时间。

```sh
python3 - <<'PY'
from datetime import datetime, timezone
instant = datetime.fromisoformat("2026-03-01T00:30:00+02:00")
day = instant.astimezone(timezone.utc).date().isoformat()
assert day == "2026-02-28"
print(day)
PY
```

在 PR 对应版本上，用同一条记录跑实际导出。开启时最后一列应是 `2026-02-28`。如果得到三月一日，检查代码是否在转换时区前就截取了日期。关闭时将整份输出与旧版比较，检查是否意外多了空列。

### 分支已经推送，却没有 PR

合并进行中发起交付时，Worker 会等合并结果序列化后再核对推送。参见[合并和交付并发测试](../../tests/test_worker_tools.py)。

如果首次交付被限流，先查看错误中的重试信息。重试会重新核对推送并发起新请求。成功后再次调用时，相同提交复用回执，提交变化则拒绝交付。参见[交付重试测试](../../tests/test_worker_tools.py)和[断线重发测试](../../tests/test_worker_client.py)。已有 PR 的编码回合不再提供交付和搜索，见[分配切换测试](../../tests/test_worker_runtime.py)。

先核对仓库、来源分支、目标分支与远端 SHA。工具接纳 `flow.open_pr` 时，[控制端](../../app/controler/workers/flow/service.py#L274)保存标题、正文和核对过的提交，返回的准备回执还没有 PR 号。等 Worker 交回匹配的终态，[首轮结果处理](../../app/controler/workflow/initial.py)才安排创建或认领 PR。

若请求在 GitHub 已执行，响应却丢了，[恢复流程](../../app/controler/workflow/effects.py)先按仓库和分支查已有 PR。手动再开一张会干扰核对。[端到端测试](../../tests/test_remote_e2e.py#L353)同时检查工具回执、PR 和远端提交。

如果推送被拒绝，保留本地提交。修改工作流时先核对[安装方是否批准 Workflows 写入](../architecture/github-app.md#a2-注册与最小权限)，再核对推送凭据是否仍有效。续期只适用于有效的原分配，不能借此恢复已停止的任务。不要把凭据粘到会话里。

## 路径二：还缺一个人的决定

若 Agent 问「没有时间戳的记录怎么办」，先确认产品预期，再在[会话](conversation.md)里回复，例如「保留记录，日期列留空」。回到原任务检查是否出现后续执行、对应的空值测试和更新后的交付。无需为同一个问题反复创建任务。

在还没有 PR 时，`review` 也可能表示等待人答复。对照[等待输入与归档用例](../../tests/test_remote_e2e.py#L447)，补答后应能追踪到同一轮的续聊，选择结束任务则不应凭空出现 PR。

如果详情显示的是同名分支冲突，处理方式不同。保留别人的分支，先查远端来源和本次准备错误。首次准备遇到重名时，不应自动认领、删除或强推这个分支。

## 怎样交接

| 接手的人 | 应收到的信息 | 接下来做什么 |
| --- | --- | --- |
| 评审者 | Flow、Attempt、PR、实际检查的 SHA、开关两种输出和测试命令 | [在同一张 PR 核对答疑和修订](review.md)。 |
| 需求方 | 原问题、当前是否已有 PR、不同选择会怎样影响日期或空值 | 在原会话给出可测试的预期。 |
| 值班人员 | Worker、Job、最后一次成功的操作和未确认的结果 | [核对执行和恢复进度](recovery.md)，先保留原目录。 |

## 如何验证

首次编码无需新增 Worker 配置。Worker 收到任务后，为本次调用绑定工作目录和权限。默认策略保留各后端的原生命令和工具限制。[CLI 权限测试](../../tests/test_execution_permissions.py#L145)让编码、只读准备、独立 Ask 和恢复并发复用同一个 Agent，分别在 Codex、Amp 和 Agy 上核对每次启动的目录和权限，并确认进程执行了测试平台返回的替身命令。

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_workflow_transactions.py tests/test_flow_tools.py tests/test_remote_e2e.py
```

自动化用例核对任务入队、交付回执与重连。CSV 是验收示例，实际列值仍要在目标仓库验证。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/first-delivery.md)

## 无 PR 时交付结果

参照[示例](../plan/result-notifications-and-flow-wakeup.md)，在最终 JSON 中返回 `"finish":{"message":"等待核对结果","notify":[]}` 和 `"input_request":null`。控制台显示消息与摘要，运行槽位释放，原会话和工作区保留。无待办则等待，有排队任务则继续。已有 open_pr 回执时必须返回 `"finish":null`。旧客户端须移除 request_user_input 调用。[初轮和续轮测试](../../tests/test_remote_e2e.py)

## 跨 Worker 验收无 PR 报告

A 用 `create_flow` 创建 B，设置 `notify=["flow:42"]`（假设 A 的 ID 是 42）。B 注册报告文件，把引用放入最终 JSON 的 `finish.message`，用 `notify: null` 继承接收人。A 收到报告后用 `read_file` 读取。若统计包含了表头，A 用 `send_coding_command` 要求重新统计，并再次指定 A 为接收人。

B 沿用会话交付第二份报告。A 核对并留存所需文件后调用 `confirm_completion(flow_id=88)`（假设 B 的 ID 是 88）。两次结果均已进入 A 的执行轮次且 B 空闲时，回执为 `{"flow_id":88,"status":"archived","remaining":0}`。核对 B 的归档摘要为第二次结果。归档后工作区可能被清理。见[双 Worker 文件交付和验收测试](../../tests/test_file_delivery.py)。

## 唤醒目标分支的评审 Flow

A 推送工作分支 `feat/export` 后调用 `flow.create_flow(task_content="修复 CSV 转义", base_branch="feat/export", notify=[])`。B 推送修订，调用 `flow.open_pr(title="fix: escape CSV", body="Handle embedded quotes.")`，以 `finish=null` 交付。B 进入待审时，检查 GitHub 上的默认评审请求和 B 活动中的入队状态。即使 CI 尚未结束，A 也应收到含 PR 链接、分支和完整提交 ID 的一次审阅任务。A 忙时先排队，B 无需再发送指令。

让 A 在 B 提交 PR 后继续推送，分别在评审请求入队前和投递前推进目标分支。只要目标分支仍存在，仓库、分支名和来源提交仍匹配，PR 记录的基线落后不会阻断评审。改投其他分支、删除目标或更换来源提交时，旧请求不得投递。

首次调用时传入 `review_recipients=["flow:123","user:alice"]`，改为只请求同仓第三方和用户。可单选。传入 `[]` 关闭新增请求，省略或 null 保留默认行为。用户活动只对已验证的控制台所有者发布。配置 `AGENTFLOW_REVIEWER_LOGINS='{"user:alice":"alice-gh"}'` 后，GitHub 还会请求对应账号。未映射时不推断登录名。评审通知不赋予合并权限。参见[跨 Worker 验收](../../tests/test_pr_notifications.py)。

### 调度循环等待

将唯一合格 Worker 的仓库配额设为一。让 Flow 41 创建同仓库子任务 42，确认 42 已入队，41 用 `{"message":"等待核对","notify":[],"wait_for":[42]}` 作为 finish 结束本轮。仅在确实必须等到所有列出任务的结果时声明。声明不更改通知接收人。

41 保留目录且已无其他工作时，打开 42，检查循环等待标记、等待时长、Worker、目录、配额和指向 41 的链接。活动应仅增加一条报警。省略声明或另有可扩容 Worker 时，排队再久也不报警。见[行为测试](../../tests/test_scheduling_blocks.py)和[恢复步骤](recovery.md#解除调度循环等待)。

## 验证本地合并检查

使用 Git 2.38 或更高版本，让目标分支和工作分支修改同一行并分别推送。[首次交付](../../tests/test_worker_tools.py)时，代理通过 open_pr 收到冲突提示，修复后重试，回执绑定修复后的提交。[已有 PR 的修订](../../tests/test_revision_delivery.py)在收尾时恢复原编码会话。核对提示中 Source 和 Target 分别对应工作分支与目标分支的名称和提交 SHA，冲突列表包含相关路径、Git 冲突类型及描述。两种情况都只提示一次。

代理应先核对两端最新提交，在本地复现冲突并确认完整文件列表。若冲突已消失，说明情况后继续交付。若仍有冲突，逐项对照共同祖先以来的两侧改动和提交历史，确认双方意图。意图不清或无法安全兼顾时，暂停并提问。修复后运行相关测试，确认与最新目标分支能干净合并，再普通推送并汇报结果。

检查在 Worker 本地完成，不生成额外的 Flow 活动。无新提交时跳过。旧版 Git 不支持试合并或目标分支不可用时，继续原交付流程，不能据此认定没有冲突。

## 验证 Issue 中的隐藏内容

在测试 Issue 标题的两个汉字之间插入零宽空格，正文加入一条 HTML 注释。加标签后，核对任务中的汉字连续、注释消失、普通段落仍分行。如果标题和正文都没有可读内容，准备阶段会报告错误，任务不会交给 Worker。对照[任务输入测试](../../tests/test_github_text.py)。
