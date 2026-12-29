# 后端测试代码净减少至少 10%，保留独立的回归场景

以 [PR 分支起点](https://github.com/b1indsight/agentflow/tree/f5d0fa5b77620650a67e7b531ec05d40181787b9/tests) 为基线，统计整个 `tests/` 目录下受版本控制的 Python 文件。测试、夹具、替身和辅助函数一起计入，新增代码抵扣删除量。前端、生产代码和文档不参与计算。

## 怎样验收 10%

按整个目录验收，不给单个文件分摊删减指标。两项都要满足 `交付行数 × 10 ≤ 基线行数 × 9`。按上述固定基线计算，交付上限如下。

| 统计范围 | 至少净减 | 最多保留 |
| --- | ---: | ---: |
| Python 文件总行数 | 5,243 行 | 47,180 行 |
| 扣除空行和纯注释行 | 4,498 行 | 40,473 行 |

在仓库根目录用下面的示例对比基线和待交付提交。每行依次输出提交、总行数和去掉空行与纯注释后的行数。

```sh
for revision in f5d0fa5b77620650a67e7b531ec05d40181787b9 HEAD; do
    printf '%s' "$revision"
    for pattern in '^' '^[[:space:]]*[^[:space:]#]'; do
        git grep -c -E "$pattern" "$revision" -- 'tests/*.py' |
            awk -F: '{sum += $NF} END {printf " %d", sum}'
    done
    printf '\n'
done
```

逐项核对被删除或合并的用例，给出保留同一行为的测试名和参数，或说明对应行为为何已经退出当前契约。禁止通过搬出目录、改成数据文件、挤成单行、删除必要说明或跳过用例达标。参数化可以减少源代码，即使收集到的用例数不变也有效。若仍有缺口，继续核查其他重复场景，独有的失败路径必须保留。

## 怎样合并测试，又能定位是哪一步出了错？

同一次 `flow.open_pr` 调用，第一次读取远端分支失败，第二次读取成功。随后 Worker 重发原请求。测试里两次出现「远端一共读取了两次」，能删掉一个吗？

要看检查发生在什么时候。第一次检查限制了 SDK 的重试次数，第二次检查证明控制端复用了已有回执。如果只检查最后的总数，就分不清请求是在重试时发出的，还是在重放时多发的。[完整场景](../../tests/test_flow_tools.py#L169-L215)保留了这两个观察点。

## 按职责合并测试

文件按被验证的操作归组。只有入口、触发条件和预期结果都相同，才把重复用例收成一个。相同准备步骤可以共用，不同的失败时机仍要能单独复现。

### 精简哪些用例

仅删几个旧协议版本或缩小参数组合，减少的主要是运行次数。要减少源代码，先按业务操作归组，找出哪些测试反复搭建同一状态、发送同一组消息或校验同一组结果。复用已有夹具，每例仍拥有独立的可写状态。

| 范围 | 优先合并 | 仍须独立触发和观察 |
| --- | --- | --- |
| [工作区领取](../../tests/test_workspace_claims.py)、[归档恢复](../../tests/test_archive_recovery.py)与停止 | 多次注册 Worker、上报目录、排队、领取和构造停止回执的准备过程 | 租约到期前后、旧连接迟到、错误令牌、并发领取和后继任务不被释放 |
| [Worker 连接](../../tests/test_worker_client.py)、执行与驱动 | 相同连接和执行记录的准备、消息收发、SQLite 读取计数 | 首次发送与重连重放、取消时机、零次读取和只读目标记录一次 |
| [控制台](../../tests/test_console_api.py)、[会话与附件](../../tests/test_history_file_links.py) | 同类请求的准备与响应断言、实时记录和恢复导入共用的预期输出 | 各路由授权顺序、拒绝后未写入、两种历史来源各自的读取、脱敏和截断边界 |
| [GitHub 反馈](../../tests/test_github_feedback.py)、[对账](../../tests/test_reconcile_feedback.py)与评审 | 同类远端页面、评论、游标和变更数据，按输入区别参数化 | 内外层游标、迟到页面、删除和编辑、页面与进度同时回滚 |
| [修订恢复](../../tests/test_revision_recovery.py)、交付与[工作流事务](../../tests/test_workflow_transactions.py) | 复用相同的初始交付、任务领取与结果入库步骤，移除对同一成功路径的重复演练 | 提交前中断、提交后丢失确认、重启重放和外部副作用次数 |

例如，[工作区领取测试](../../tests/test_workspace_claims.py)里，派发租约和旧库存上报都从已领取任务开始，可以共用准备步骤。验证没有库存时不能领取的用例必须从空库存开始。共用夹具不能提前完成被验证的操作，也不能从生产实现推导预期值。

### 精简重复输入，修复无法识别回归的断言

以下场景用于确定合并和保留的边界。单字段校验每次只改变目标条件，格式差异在校验模块直接测试，避免为同一结果反复创建任务、写数据库和调用 Git。

| 场景 | 可以合并的部分 | 必须保留的检查 |
| --- | --- | --- |
| [Worker 消息](../../tests/test_protocol.py) | 固定的旧整数版本和上一版本都触发版本不匹配。旧浮点版本与当前版本的浮点写法都触发类型错误。停止请求有无 `flow_id` 时，漏传 `request_id` 的错误相同。 | 保留相邻新旧版本、当前版本的浮点和字符串形式。停止请求保留两种合法身份、缺失与空请求编号、非法分配身份和消息方向。历史回执继续由[持久化解码测试](../../tests/test_receipts.py)覆盖。 |
| [首次编码与命名](../../tests/test_coordinator.py) | 四种任务前缀均由测试直接返回 `feat/remove-login`，无法验证模型如何生成分支名。保留含作用域和破坏性变更标记的 `feat(auth)!: remove login` 走完整流程。 | 原文传给 Ask，答复前不能派发编码，答复后标题和分支一致，分支通过 Git 检查。长度上限、近似保留前缀等输入交给[命名规则](../../app/domain/branches.py)直接验证。数据库仍覆盖成功、非法标题、非法分支、任务失败、取消、写入中断回滚和重放。 |
| [首轮编码失败](../../tests/test_coordinator.py) | [失败处理](../../app/controler/workflow/initial.py)在读取交付记录前就生成诊断。将每条诊断与一种 PR 状态配对，选同一条诊断在有、无 PR 时各运行一次。 | 保留工作区、推送、两种执行超时、缺少阶段或详情的示例。核对错误正文、活动显示、Flow 阻塞和没有 GitHub 副作用。已请求开 PR 后失败仍单独验证。 |
| [Worker 配置](../../tests/test_config.py) | 显式传入 `true` 与默认值相同，即使环境变量被忽略也会通过。改为检查默认开启和显式关闭，凭据拒绝只在专门的凭据用例中验证。 | 保留大小写混用、空值不能掩盖凭据、错误消息与子进程环境不泄漏凭据。[运行时测试](../../tests/test_worker_runtime.py)继续检查旧隔离设置不能恢复已关闭的推理权限。 |

### 行为验收示例

在[协议测试](../../tests/test_protocol.py)中，用同一条有效消息分别改变确认标记的类型和字段配对。现有输入在传入 `1` 或 `"true"` 时还缺少 `ack_id`。如果解析器开始把它们转换成布尔值，配对检查仍会报错，原测试就发现不了类型约束被放宽。

```python
payload = [call("server.execution_started", IDENTITY)]
ack_id = "c" * 32
messages.parse_worker_message(json.dumps(message(payload, ack=True, ack_id=ack_id)))
for value in (1, "true"):
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message(payload, ack=value, ack_id=ack_id)))
```

第一条消息应通过，后两条应在 `ack` 字段被拒绝。另用布尔值检查缺少确认编号和多传确认编号。验收时若临时允许类型转换，两个类型用例都应失败。

对照[首次交付走查](../feature-walkthroughs/first-delivery.md)，在真实 PostgreSQL 事务中让标题写入中断。重试前应看不到标题、交付记录或结果应用时间。再次应用同一答复后，编码任务使用答复中的分支，命名任务仍只有一项。精简前后按上表核对场景归属，数据库执行次数应减少。

### 检查边界与取舍

[消息解析器](../../app/contracts/protocol/messages.py)负责当前协议，[协调器的结果处理](../../app/controler/workflow/results.py)负责应用命名结果，[Worker 配置](../../app/worker/config.py)负责读取环境变量。沿用[现有模块边界](../architecture/components.md#包依赖边界)，不改接口、状态转换、存储格式或用户操作流程。

[GitHub 架构检查](../../tests/test_github_architecture.py)和[包边界检查](../../tests/test_boundaries.py)都禁止 GitHub 客户端依赖控制端、持久层和领域层。将这三项检查归到包边界测试，同时覆盖 `TYPE_CHECKING` 内的导入。其他包的类型依赖规则保持原样。直接删除整个架构测试会丢失 Webhook、调度器和同步服务的调用限制，这些检查继续保留。

只按报错文本去重会把不同阶段的失败混在一起。将所有输入都放在数据库里重放，又会让格式测试依赖完整的任务环境。如果以后 PR 状态参与诊断选择，应为受影响的组合恢复独立测试。

### 重试和重放为什么要分别检查

读取分支时，HTTP 状态决定是否重试，成功响应中的 SHA 长度影响[分支解析](../../app/github/repositories.py)。两项判断发生在不同阶段，因此用两组输入覆盖它们。

| 首次响应 | 重试成功后 | 重放同一调用后 |
| --- | --- | --- |
| 503 | 等待一次，保存完整的 40 位 SHA 和工具回执 | 返回同一结果，远端读取总数仍为两次 |
| 429 | 等待一次，保存完整的 64 位 SHA 和工具回执 | 仍关联原请求，回复有新的消息 ID，远端读取总数仍为两次 |

如果以后重试策略依赖 SHA 格式，应恢复交叉组合。远端持续限流时没有成功回执，另用[限流测试](../../tests/test_flow_tools.py#L217)检查调用方拿到的重试信息。

### 全套测试的归属

| 遇到的问题 | 从哪个测试开始 | 关键判断 |
| --- | --- | --- |
| 工具调用成功，终态消息却缺失回执 | [消息协议](../../tests/test_protocol.py#L497) | 准备完成和已开 PR 两种回执都能随消息往返。历史入库格式另查[持久化回执](../../tests/test_receipts.py)。 |
| 添加标签覆盖了用户标签 | [GitHub 客户端](../../tests/test_github_client.py#L655) | 使用增量请求。删除返回 404 时还要确认目标可见、标签确实不存在。 |
| 续读评论时漏掉下一条线程 | [GitHub 反馈读取](../../tests/test_github_feedback.py#L172) | 内层评论和外层线程分别使用自己的游标，续读后原页保持不变。 |
| 迟到的页面覆盖了更新的 Webhook | [反馈对账](../../tests/test_reconcile_feedback.py#L160) | 分别验证普通评论和线程评论。写入失败时数据与进度一起回滚，重启后从[已提交的位置](../../tests/test_reconcile_feedback.py#L538)继续。 |
| 判断完成后重复派发修订 | [评审决策](../../tests/test_control_triage.py#L225) | 批次更新和任务创建一起提交。中断后重试只能生成一项工作。 |
| PR 重开后旧评审又触发编码 | [PR 生命周期](../../tests/test_pr_lifecycle.py#L579) | 失效的评审信号跨批次、跨重启仍保持失效。 |
| 重启后提前核验结果 | [修订恢复](../../tests/test_revision_recovery.py#L783) | 保留远端给出的等待期限。结果核验与派发前准备分别计数。 |
| 会话翻页漏记录或读错 Worker | [单会话读取](../../tests/test_conversation_history.py#L539)与[跨 Worker 查询](../../tests/test_conversation_proxy.py#L339) | 读取器检查游标和字节预算，控制端根据每轮任务的归属选择 Worker。 |
| 旧执行器还在写文件，新任务就接管了目录 | [工作区交接](../../tests/test_workspace_inventory.py#L581) | 必须等待旧写入停止。仅缺结果或停止回执时，单独判断是否可以交接。 |
| 控制端升级后同一任务跑了两次 | [远程执行](../../tests/test_remote_e2e.py#L845) | 原 Worker 重连，原任务只完成一次。 |

### Worker 与模型输出

启动和续聊共用工作区准备，但命令行参数不同。[Amp 驱动测试](../../tests/test_amp_driver.py#L145)检查实际启动命令。续聊沿用原线程，不能把新的模型或推理强度传给已有线程。[非法线程 ID](../../tests/test_amp_driver.py#L362)必须在启动子进程之前被拒绝。

[交付结果](../../tests/test_revision_delivery.py)和 [Worker 启动](../../tests/test_worker_executor.py)分别检查业务模型与交给代理的文件。即使两处都出现 `input_request`，仍要区分字段是否必须出现和字段值是否允许为空。

## 流程与隔离

共享可写数据库或远端会让结果取决于执行顺序。数据库测试逐例建立独立 schema，连接关闭后再核对[账本](../architecture/flow-ledger.md)。需要写入仓库时使用隔离副本，工作区交接仍实际执行 Git 和 jj。外部代理、远端失败和等待时间可以在对应边界模拟。

纯输入校验不应为了复用数据而启动服务。反过来，[创建失败时的事务回滚](../../tests/test_workflow_transactions.py)和[多个 Flow 的并发恢复](../../tests/test_recovery_concurrency.py)必须观察真实提交结果。前端组件、浏览器、部署和在线测试继续使用各自的运行环境。

## 如何验证

按[本地验证说明](../verification/README.md)配置独立的 `AGENTFLOW_TEST_DATABASE_URL`。不配置时，数据库场景会跳过。以下命令从仓库根目录运行。

```sh
uv run pytest --collect-only -q
uv run pytest -q -rs \
  tests/test_flow_tools.py::test_open_pr_ref_recovers_within_the_same_tool_call \
  tests/test_reconcile_feedback.py::test_page_and_cursor_commit_atomically \
  tests/test_reconcile_feedback.py::test_slow_same_second_page_cannot_overwrite_webhook
uv run pytest -q -rs
```

第二条命令分别检查两种远端响应、两类页面的事务回滚，以及两类页面在评论被修改或删除后的表现。检查收集清单时，把原用例对应到新文件、测试名和参数。仅对比总数无法发现同名函数覆盖或不同场景被误合并。

## 从用户看到的异常追到测试

以「旧 Worker 离线，为什么还能看到新消息」为例。

1. 在[会话走查](../feature-walkthroughs/conversation.md)中区分当前页为空和历史有缺口。
2. 对照[会话 API](../architecture/conversation-api.md)，检查缺口、游标和末尾 Worker 的可用性。
3. 在[跨 Worker 测试](../../tests/test_conversation_proxy.py)里分别让旧端和末端离线。如果只有单条请求失败，再看[消息往返示例](session-event-architecture.md)与[历史读取器](../../tests/test_conversation_history.py)。

查其他问题时，可以从[交付图](../architecture/diagram.html)确定负责状态的组件，再用上表定位测试。

## 历史依据

[配套文档的重写范围](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/test-consolidation.md#配套文档的重写范围) · [原始需求](https://ampcode.com/threads/T-01a1ced6-76ec-73e7-bdd4-bf05dcbb0875) · [早期测试精简方案](https://github.com/b1indsight/agentflow/blob/7af2bbe2fc5af827487857f18803dbc8f272c6c1/docs/plan/test-consolidation.md) · [重写前的场景与取舍](https://github.com/b1indsight/agentflow/blob/e92739300d2ce60c563393cd024546b79f3d9d9e/docs/plan/test-consolidation.md)
