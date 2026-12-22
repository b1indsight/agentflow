# 按当前 Attempt 的工作分支授权合并 PR

编码 Agent 可以审阅并主动选择一张指向自己工作分支的同仓 PR。Controller 从当前编码分配确定唯一目标，按审阅过的提交请求 GitHub 合并并核验结果。Agent 也可以不合并。没有定时合并、父子关系、指定审批人、分支命名约定或通信权限变更。

## 方案

在 [main 的 88be7917](https://github.com/b1indsight/agentflow/commit/88be7917c6ee983c16cf83f95fd97b80b9ead582) 上，[Flow 工具](../../app/controler/workers/flow/routes.py#L64)能开本 Flow 的交付 PR，[GitHub 客户端](../../app/github/models/pull_requests.py)能按来源分支找 PR、按编号读取事实，[对账](../../app/controler/github_sync/pull_requests.py)能发现已合并的 PR。尚无按目标分支列出候选、让 Agent 选择版本并执行合并的工具。[委派提案](../architecture/derivable-flows.md)中的验收也不执行合并。

**授权边界**　多个 Flow 可共用一个 GitHub App。Controller 在写前复查目标、用完整来源 SHA 请求合并，写后重新核验落点。最后一次读取后仍可能改投。发现落点异常就报告风险、保留证据并停止同步，不能靠事后检查阻止已经发生的写入。

### 验收示例

模拟仓库 `octo/demo` 的默认分支为 `main`。Flow 42 的当前 Attempt 已推送工作分支 `feat/export`，远端和干净的本地都在 B。它自己的 PR #10 从这里指向 `main`。另一个无父子关系的 Flow从同仓 `fix/csv` 提交 #31，指向 `feat/export`。两个 Flow 共用有多个分支写权限的 App，仓库要求的检查均已通过。B、H、M 在示例中代表完整提交 ID。

```python
page = await mcp.call_tool("list_merge_candidates", {})
# items: [{number: 31, base_ref: "feat/export", base_sha: B,
#          head_ref: "fix/csv", head_sha: H, ...}], next_cursor: null
pr = await mcp.call_tool("inspect_merge_candidate", {"number": 31})
# Review the fetched B...H diff and checks. Stop here to decline.
args = {"number": 31, "expected_head_sha": pr["head_sha"],
        "expected_base_sha": pr["base_sha"], "snapshot": pr["snapshot"]}
result = await mcp.call_tool("merge_pr", args)
# {state: "merged", number: 31, base_ref: "feat/export", head_sha: H,
#  merge_sha: M, target_sha: M, sync: "updated", ...}
again = await mcp.call_tool("merge_pr", args)
# Same verified merge M. No second GitHub write.
```

只查看或放弃时写请求数为零。成功时仅 #31 合入，工作分支包含 M，#10 仍开放，`main` 不动，Flow 42 可继续编码。首次编码尚无 #10 时也可操作，之后仍可正常调用 `open_pr` 交付自己的工作。下列场景各自从独立数据开始。

| 改变条件 | 期望的可观察结果 |
| --- | --- |
| 直接传 #10、他人分支、同名前缀或大小写不同的分支、fork 的同名来源、其他仓库、已删来源或伪造目标 | 列表不暴露越界 PR。按编号查看和合并同样受限，不产生写请求。即使工作分支碰巧等于默认分支也拒绝。 |
| 答疑任务、旧 Attempt、租约到期、换连接、停止、归档、绑定缺失或重名归属不清，包括在远端读取期间失效 | 拒绝调用，未发送的意图失效。旧凭据不能通过回放读取结果或触发新写入。 |
| 看过 H 后推送 H2、目标前移、改投其他分支或复用其他 PR 的快照 | 写前发现变化即返回 `stale`，要求重新查看。最后一次读取后换头由 GitHub 的 SHA 条件拒绝。 |
| 工作分支被删，PR 被改投默认分支，或目标改成同 SHA 的他人分支 | 写前发现时合并请求数为零。若最后一次读取后发生改投且 GitHub 已合并，返回 `unknown` 和 `target_mismatch` 详情，跳过同步，不重试或自动回滚。 |
| 草稿、已关闭、冲突、CI 未满足、缺审查、权限不足或必须走合并队列 | 给出不可合并的原因，不能报告成功、替代审批、开启自动合并或改用推送。条件恢复后由 Agent 再决定。 |
| 两次并发调用、写后超时、Controller 重启、响应丢失后换请求 ID | 至多一次未决写入。查询远端已合并且证据匹配才确认 M。读到仍开放或证据不全时返回 `unknown`，不重发。已由别人合入同一版本时返回 `already_merged`，不冒认执行者。 |
| 合并后本地出现修改、未跟踪文件、未推送提交、冲突或拉取失败 | 仍报告远端 M 和 `sync: "manual"`、原因与恢复指引。文件内容、暂存区、本地提交及工作分支不丢。再次同步不再合并。 |

### 跨模块接口与行为

#### 谁能选择哪张 PR

- [Worker MCP](../../app/worker/execution/mcp.py)、各编码后端工具清单和提示同时向首次编码及已有 PR 的 `purpose="code"` 修订开放三个普通工具。沿用[当前分配调用](../../app/worker/execution/lifecycle.py#L289)传递 `ExecutionIdentity`，由连接提供 Worker 和 epoch。新增独立的[协议请求和结果](../../app/contracts/protocol/tools.py)及 Controller 路由。禁止额外参数。它们不占用完成工具，不改变 `open_pr` 回执或 `request_user_input` 语义。完成时与合并互斥，完成后停止新合并。
- Controller 对列表、详情、写入、重放均从数据库核对[有效来源](../../app/controler/workers/flow/service.py#L75)。要求已开始、未交结果的运行中 CODING 作业，目的为 code，令牌、Worker、连接代次、未过期租约和在用工作区代次一致，Flow 仍接收编码，无停止请求且作业属于当前 Attempt。[分配查询](../../app/persistence/assignments.py#L434)之外显式检查租约。只接受已准备的 [delivery](../../app/domain/attempts.py#L21)，状态为 NONE 或 OPEN。已开 PR 时也核实自身交付仍开放、来源绑定未变。
- 仓库和安装取自 Flow。唯一允许的目标 D 取自当前 Attempt 的 `delivery.branch`，不能用 `delivery.base_branch`、Flow 起点、本地分支或命名推断。核实同仓没有其他当前有效 Attempt 同时绑定 D。重新读取[仓库及精确 ref](../../app/github/repositories.py)，检查仓库未归档、D 存在且不同于默认分支。PR 的 base 和 head 仓库身份都必须等于当前仓库，base.ref 与 D 原样逐字相等，拒绝缺字段、别名、模糊匹配和自身交付 PR。调用者不能选择仓库、安装、Flow、目标或权限。无需来源对应某个 Flow。远端读取后、返回数据前再查一次授权。

#### Agent 如何审阅具体版本

- `list_merge_candidates(cursor?) → {items, next_cursor}`。Controller 按 open 和 base=D 有界分页查询 GitHub，再逐项校验范围，返回编号、链接、标题、两端分支和 SHA、草稿及检查摘要。游标只用于同一范围翻页。列表可能过时，不能据此授权。
- `inspect_merge_candidate(number) → {number, url, title, repo, base_ref, base_sha, head_ref, head_sha, draft, checks, mergeability, snapshot?, outcome?}`。允许从已知编号直查。Controller 重新读取 PR、两端 ref 和对应 H 的检查，核对一致后签发有效期 30 分钟的快照，绑定当前分配、Attempt、安装、仓库、PR 身份、两端 ref 和完整 SHA。快照只关联观察结果，每次使用都要重新鉴权。有未决记录或已合并时返回核验结果，不签发可写快照。
- Worker 从已验证的 origin 只读获取目标和 `refs/pull/<number>/head`，核对对象 ID 与 B、H 完全一致。提示 Agent 查看 `git log B..H`、`git diff B...H` 和检查结果，jj 共置仓库使用同一 Git 对象库。无需切分支或运行 PR 代码。缺对象、历史不完整、与此前选择的版本不同就停止并重新核对。版本绑定可阻止静默替换，无法证明 Agent 理解了差异。

#### 写入条件与 GitHub 的限制

1. `merge_pr(number, expected_head_sha, expected_base_sha, snapshot)` 必须显式选择完整版本。Controller 核对快照和当前分配，紧贴写入重新读取仓库、默认分支、PR、两端 ref、草稿和检查状态。要求仍开放、未合并、可合并、版本和目标一致。检查失败、待定或读不完整时停止。没有配置检查与查询失败分开处理。GitHub 仍裁决必需审查、CI、规则和保护，绝不授予例外。
2. [REST 合并](https://docs.github.com/en/rest/pulls/pulls#merge-a-pull-request)的 `sha` 和 [GraphQL](https://docs.github.com/en/graphql/reference/pulls#mergepullrequestinput) 的 `expectedHeadOid` 都只约束 H。最后一次 GET 和 PUT 之间可以改投，即使两个分支指向相同提交也能合错。数据库锁、事后核验和[限定仓库的令牌](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app)都不能封住这个窗口。
3. Controller 在一次 GitHub 查询中读取仓库默认分支、D 的精确 ref、PR 身份、两端 SHA 与检查状态。随后在发送事务中复核分配和绑定，拒绝遗漏或变化。使用现有安装身份，不申请管理写权限或规则豁免。既有 [Worker 推送凭据](../architecture/github-app.md)的隔离不在本项内。
4. 只用 Controller 的安装身份调用一次 `PUT /repos/{owner}/{repo}/pulls/{number}/merge`，带 `sha=H`，关闭 SDK 写重试，按 merge、squash、rebase 顺序选择仓库允许的第一种方式。不能同步合并则停止，不排队、不改保护、不直接写 ref。B 是写前审阅基线，GitHub 没有原子 base SHA 条件。同一 D 在途前移时须核对实际落点并报告变化，不能声称精确锁定 B。

#### Controller 如何确认这次写入

- 增加独立的持久合并记录，保存请求 ID、Flow、Attempt、Job、安装、仓库和 PR 身份、D/B、来源 ref/H、状态、时间、GitHub 请求标识和核验证据，不保存令牌。相同请求 ID 改参数报冲突。按仓库身份和 PR 唯一占用未决写入，跨请求、作业和进程生效。先鉴权并匹配原意图，再区分只读核验和新写入。前者允许 D 已因合并前移、来源分支已删除，但仍须从 PR 证明原始身份和 H。后者必须满足全部写前条件。相同版本共用结果，其他版本不能越过未决记录。
- `prepared → sending → verified | rejected | unknown`。在远端读取后，用短事务锁定并重查当前授权、工作分支归属、交付版本和请求，只有成功取得发送权的调用能提交 `sending` 并立即发送。网络调用不持数据库锁。发送前发现停止就放弃。发送后撤销不能召回在途请求，只允许 Controller 补记远端事实，禁止继续写、让失效 Worker 同步或把结果应用给新 Attempt。
- 明确未执行的拒绝可在条件恢复、重新查看后另行发起。超时、断线、5xx、响应矛盾、进程在 `sending` 崩溃都按可能已执行处理。重连或重启后通过查看详情或重复调用只读对账。即便换快照或请求 ID，也不能靠等待超时或一次 open 读取消除不确定性。始终无法确认时保留记录并提示人工核查，不能自动解锁重试。
- 对成功响应、已合并状态和未决写入都重新读取 PR、目标 ref 和提交历史。要求同仓同 PR、同 D 和 H、closed、merged、合并时间和实际合并 SHA M，若写响应有 SHA 也必须相符。验证目标 tip 等于或包含 M，且保留 B 的历史。不能用预合并测试 SHA、HTTP 200 或本地历史单独推断成功。证据缺失或不符时保留差异并告警，禁止自动回滚或同步。合并前就已改头或改目标的 PR 不得按原请求记成功。
- 返回 `{state, number, base_ref, head_sha, merge_sha?, target_sha?, reason?, sync}`。远端状态为 `merged | already_merged | stale | blocked | unknown`，目标异常时 `unknown` 的原因包含预期和观察到的目标。未证实执行者时只报告观察到的合并。Worker 另附本地状态 `updated | current | manual | skipped`。失效或越界请求只返回工具错误。

#### 本地同步与原有交付

Worker 在允许写前检查本地能否安全同步，有未保存改动或分叉就先提示 Agent 保留并处理。收到已核验结果后再次确认分配、工作区、origin 和 D 未变，只拉取 D 并校验返回的目标 SHA。仅在工作区干净、无进行中的 VCS 操作、无覆盖文件风险且能从原位置快进时更新。Git 要求当前分支为 D，仅做快进。jj 要求书签唯一、无冲突、工作副本在该书签或其空子提交，保留原有提交，只快进对应书签并对齐工作副本。共置仓库按本轮选定后端操作一次。

若本地已包含 M，先核对远端再报告状态。远端又前移、本地超前、分叉、脏文件或受保留路径可能被覆盖时，报告本地和远端 SHA、M 及原因，指引先保存工作、重新 fetch 和比较历史，再由 Agent 处理整合。禁止清理、硬重置、自动 stash、强推或重写未发布提交。复查同步可通过已核验回执完成。未对齐前不能把旧本地头当作交付，允许暂停保留工作。

合并记录不写入调用方的 [DeliveryReceipt](../../app/domain/delivery_models.py)，不改冻结的编码基线，不伪造新增提交。沿用 [VCS 验证](../../app/worker/workspace/vcs.py)、[首次交付](../feature-walkthroughs/first-delivery.md)和[后续修订](../feature-walkthroughs/continuation.md)，最终交付必须包含已核验的 M，并符合原有本地、远端和祖先校验。若 #31 属于其他 Flow，由既有 webhook 和对账按其自身 PR 归档，不直接切换任一 Flow 的状态。

#### 兼容与验证

新增消息使用[协议版本 55](../../app/contracts/protocol/common.py)，Controller 和 Worker 配套升级。新库和[已有 v3 库](../../app/persistence/database.py)均增加合并记录。保留历史工具回执、任务及结果格式，不从旧回执补造合并授权。参见 [GitHub 边界](../architecture/github-app.md)、[Flow 工具](../architecture/derivable-flows.md)及交付走查。

用模拟 GitHub、隔离的 PostgreSQL 和本地临时 Git/jj 仓库验证上表。覆盖工具可见性、伪造协议直调、分页、完整 SHA 比对、写前失效和写后停止、最后一刻改投同 SHA 的分支、跨进程竞争及断线恢复。断言请求体、实际写次数、各分支 tip、持久记录、文件内容及后续交付。复用[工具](../../tests/test_flow_search.py)、[客户端](../../tests/test_github_client.py)、[工作区](../../tests/test_vcs.py)和[交付](../../tests/test_remote_e2e.py)测试边界。禁止向真实 PR 发送合并请求。

### 未采用的方案

- 继续只等人工合并，或 CI 变绿后自动合并，都无法表达 Agent 审阅某一版后主动选择的时机。
- 根据父子关系、分支前缀、指定 reviewer 或来源 Flow 的完成状态授权，会误放改投的 PR，也会排除符合目标条件的外部贡献者。
- 要求合并身份只能更新单一分支会阻止共用 App 的其他 Flow 更新各自分支。接受写前检查与实际合并间仍可能改投的风险，并在写后核验。
- 由 Worker 本地合并再推送或用更新 ref 代替 PR 合并，无法保证 GitHub 的 PR 规则和检查语义。把合并当作完成工具还会阻止 Agent 继续编码和交付。

## 时间线

### 2026-12-19 · 已确认采用两个工具，简化重试和同步

用户要求按 Flow 查询，Agent 自行审阅和同步。以下约定替代上面的候选列表、强制审阅快照、自动同步和交付约束。合并权限从调用方看，来源 Flow 的身份不授予合并权。

```python
info = await mcp.call_tool("get_flow_info", {"flow_id": 73})
# repo=octo/demo, branch=fix/csv, base_branch=feat/export, pr_number=31,
# head_sha=H, base_sha=B, can_merge=True
# Fetch and verify B and H, then review git diff B...H and CI.
result = await mcp.call_tool("merge_pr", {"pr_number": 31, "expected_head_sha": H})
# state=merged, merge_sha=M, target_sha=M. Local files are untouched.
```

- 查询同仓同安装的指定 Flow。尚未开 PR 时仍返回已有分支信息和拒绝原因。已知 PR 和审阅版本可直接合并，即使来源没有关联 Flow。查询结果过期不构成授权。
- Controller 以执行时当前 Attempt 的工作分支和 GitHub 实时状态为准。H 改变、目标错误、工作分支被删后改投默认分支、授权失效或规则不满足时不写。目标分支名必须匹配，同一分支可以前移，返回发送前的基线和观察到的落点。保留最后一次校验后改投的限制。
- 只持久化按仓库和 PR 排他的写入记录。查询和观察到外部合并不占用写入。明确拒绝后可重新决定，超时或进程退出后再次调用只核验，不重发。没有后台恢复，合并记录不约束其他交付。
- Worker 不修改本地仓库。Agent 保存修改后自行获取、比较并安全整合远端提交。未核实的结果停止操作。Controller 与 Worker 配套升级，删除旧工具及其参数。

### 2026-12-19 · 两个工具已接通

[协议 v56](../../app/contracts/protocol/tools.py) 已替换 v55 的三个入口，旧参数会被拒绝。[合并写入表](../../app/persistence/merges.py) 取代审阅快照和交付检查。已有试用库升级时保留可能发出的请求。提交发送记录后、发出请求前若中断，同一 PR 也可能需要人工核实。选择保守地停止重发，避免在无法确认执行结果时重复写入。具体操作见[合并走查](../feature-walkthroughs/continuation.md#合并指向工作分支的-pr)。

### 2026-12-19 · 按读写职责拆分入口

沿用两个 MCP 工具的参数和返回字段。用户指出只读查询与合并应有独立入口。协议 v57 分别使用 `flow.get_flow_info` 和 `flow.merge_pr`，Controller 与 Worker 配套升级，删除 v56 的联合请求和返回类型。

- 调用方分支归属不明确时，已授权的同仓查询仍展示来源 Flow 信息并报告 `can_merge=false`，直接合并被拒绝。失效分配仍不得查询。
- 查询不占用交付锁，慢查询不妨碍暂停。查询超时只报告查询失败。合并继续独占交付锁并独立鉴权，两个入口不能互换请求和响应。

已按上述约定接通[查询](../../app/controler/workers/flow/info.py)和[合并](../../app/controler/workers/flow/merges.py)。旧协议会在解析时被拒绝，Worker 与 Controller 需同时升级。查询在远端读取前后核对分配和资料是否仍有效，不产生合并凭据。写入前的独立鉴权、版本检查和防重记录继续生效。

### 2026-12-19 · 合入历史查询后的授权检查

合入主分支后，两端使用协议 v58。针对审查发现的排队期间撤权问题，Controller 在发送[历史页](../feature-walkthroughs/conversation.md#五在另一个-flow-编码期间查看进度)前再次核对调用方分配。数据库复核期间同一连接的后续写入需等待。Worker 只允许明确指定的完成工具进入交付流程，未接入处理器的工具会被拒绝。请求类型由协议层统一维护，查询和合并仍分别鉴权。
