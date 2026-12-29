# 复用测试设施，移除多余中间层，后端测试代码净减少至少 10%

用已有夹具、数据构造函数和测试替身替换重复实现，删除只转发调用、没有独立职责的测试中间层。去掉没有调用方的模拟行为和从未变化的选项，单个场景专用的替身只实现该场景需要的行为。

保留空行、注释以及覆盖实际行为的测试用例、参数组合和断言。只删除以下生产类中仅供测试调用的入口及其专属测试。HTTP 中间件和前端不在调整范围内。

- ReconcileStore 移除 seed、due、feedback_seed 和 feedback_due。测试用 discover 和 upcoming 验证调度器实际使用的来源和时间边界。
- WorkerRuntime 移除 _serve_connection 和 _run_connections。启动检查走 run，单连接测试由夹具持有目录锁和执行生命周期。
- JobStore 移除 `complete_persisted_result`。[优先级重试测试](../../tests/test_resource_placement.py#L681)等用例通过[共享夹具](../../tests/flow_fixtures.py#L78)在同一事务中调用 `lock_assignment` 和 `complete_locked_result`。锁定顺序和提交条件由生产代码维护，用例核对提交结果。
- Store 移除 `database_url`、`connection`、`now`、`lock_workflow` 和 `lock_job`。测试通过 `store.database` 访问数据库，事务内通过 `tx.database` 获取连接和加锁，沿用当前事务。

## 怎样验收 10%

以 [PR 分支起点](https://github.com/b1indsight/agentflow/tree/f5d0fa5b77620650a67e7b531ec05d40181787b9/tests) 为基线，统计 `tests/` 下所有受版本控制的 Python 文件。夹具、替身和辅助函数都计入，新增代码抵扣删除量。

| 统计项 | 固定基线 | 交付要求 |
| --- | ---: | --- |
| 总行数 | 52,423 | 最多 47,180 行，净减至少 5,243 行 |
| 空行 | 6,389 | 全部保留 |
| 纯注释行 | 1,063 | 全部保留 |
| 行尾注释 | 107 | 保留文字及其对应的代码 |
| 扣除空行和纯注释后的行数 | 44,971 | 最多 39,728 行 |

行尾注释所在行已计入代码行。若增加空行或纯注释，代码还需等量精简，确保总行数仍达标。

### 复核净减量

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

### 核对空行和注释

按文件用 `str.splitlines()` 逐行检查空行，用 Python `tokenize` 识别整行和行尾注释，按原文和出现次数比对。复用代码时让说明跟随对应的行为。审查差异时逐处确认原有分隔和说明都在，不能靠在别处补空行、复制注释来抵消删除。

交付时按复用的设施或移除的中间层列出对应调用点与净减行数。改排版、压缩语句、把代码搬出统计范围或减少测试场景都不计入。若完成上述清理仍未达标，报告实际净减量和缺口，不放宽约束。

## 复用哪些测试设施

优先从重复搭建相同初始状态的地方入手。复用前核对默认参数、事务边界、调用时机和清理责任。每例独立创建可写对象。

| 现有设施 | 可替代的重复准备 | 必须保留的差异 |
| --- | --- | --- |
| [Flow 夹具](../../tests/conftest.py#L251-L296)和[任务操作](../../tests/flow_fixtures.py#L26-L55) | 创建相同 Issue、已交付的 PR、队列任务和单次数据库查询 | 另一个 Flow 的身份、跨语句事务、回滚与重放 |
| [工作区夹具](../../tests/workspace_fixtures.py) | 注册普通 Worker、上报默认目录或单个仓库目录 | 多目录、不同执行上限、旧连接和迟到的库存上报 |
| [协议消息](../../tests/wire.py)和[连接替身](../../tests/fakes.py) | 构造合法分配、注册消息和可控的收发序列 | 原始非法报文、纯 ACK、断线时机和消息顺序 |
| [GitHub 测试设施](../../tests/github.py) | 构造分页、评论和线程，记录 SDK 调用 | 缺失字段、嵌套游标、重试策略和请求次数 |

### 同一个 Issue 只描述一次

[控制台归属测试](../../tests/test_console_attribution.py#L37-L55)需要两个不同的 Flow。已有 `issue_flow` 夹具创建仓库 `owner/repo` 中关联 Issue 7 的 Flow，安装编号为 42。测试直接接收这个夹具，另行创建关联 Issue 8 的 Flow。

```python
def test_foreign_worker_attempt_cannot_publish_or_advance_checkpoint(store, activity, issue_flow):
    foreign = store.flows.create_flow("owner/repo", 8, 42)
    attempt = store.attempts.get_current_attempt(foreign)
    assert attempt is not None
    sql_exec(store, "UPDATE console_sync SET pending=(source='worker' AND flow_id=%s)", (issue_flow.id,))
    ...
```

把 Issue 8 的 Attempt 交给 Issue 7 的同步任务时，仍应拒绝发布。活动页保持原样，游标为空，领取令牌不变。若场景本身要观察创建前后的变化，就不能让夹具提前创建 Flow。

### 去掉只转发调用的中间层

[Worker 客户端测试](../../tests/test_worker_client.py#L48-L60)中的 `_tool_executor()` 只返回 `StubExecutor(_call_open_pr)`。两个调用点都能直接构造[现有执行器替身](../../tests/fakes.py#L308-L331)，每次仍得到独立的执行器。

```python
owner = WorkerExecution(
    worker_id="worker-1", executor=StubExecutor(_call_open_pr), state=journal
)
```

在[重连场景](../../tests/test_worker_client.py#L555-L604)中，断线前尚未发送、已经发送但回复丢失两种情况都要运行。重连后只发送原请求一次，等待方收到交付结果，日志记录确认。

[心跳失败场景](../../tests/test_worker_client.py#L425-L443)保留外层 Mock 和故障注入。等待工具回复时连接中断，租约仍在，原调用仍待完成。`_call_open_pr` 负责发起工具调用并核对回执，不能随转发函数一起删除。

### 哪些中间层有独立职责

[停止协议的分配构造函数](../../tests/test_stop_protocol.py#L61-L65)固定了任务、分支和无推送凭据的条件，多个场景都依赖这些设置。展开它会在调用点重复写入相同的参数。[GitHub 反馈适配器](../../tests/test_github_feedback.py#L23-L32)还核对安装编号和 SDK 自动重试设置。这两类帮助函数继续保留。

沿用[现有模块边界](../architecture/components.md#包依赖边界)。测试直接调用已有设施，不另建统一转发层，不从生产实现推导预期值。原有消息契约、存储格式和用户操作流程不变。

## 复用准备步骤后，怎样定位是哪一步出了错？

同一次 `flow.open_pr` 调用，第一次读取远端分支失败，第二次读取成功。随后 Worker 重发原请求。测试里两次出现「远端一共读取了两次」，能删掉一个吗？

要看检查发生在什么时候。第一次检查限制了 SDK 的重试次数，第二次检查证明控制端复用了已有回执。如果只检查最后的总数，就分不清请求是在重试时发出的，还是在重放时多发的。[完整场景](../../tests/test_flow_tools.py#L169-L215)保留了这两个观察点。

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

共享可写数据库或远端会让结果取决于执行顺序。[数据库夹具](../../tests/conftest.py#L187-L216)在普通用例开始前重置共享 schema，需要单独建表的用例使用独立 schema。保留现有的[账本](../architecture/flow-ledger.md)核对。需要写入仓库时使用隔离副本，工作区交接仍实际执行 Git 和 jj。外部代理、远端失败和等待时间可以在对应边界模拟。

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

第二条命令分别检查两种远端响应、两类页面的事务回滚，以及两类页面在评论被修改或删除后的表现。对比基线与交付提交的完整 pytest 收集清单，逐项核对测试名和参数，确保没有新增跳过或预期失败。再核对原有断言和触发条件，尤其是故障注入前后的观察点。

## 从用户看到的异常追到测试

以「旧 Worker 离线，为什么还能看到新消息」为例。

1. 在[会话走查](../feature-walkthroughs/conversation.md)中区分当前页为空和历史有缺口。
2. 对照[会话 API](../architecture/conversation-api.md)，检查缺口、游标和末尾 Worker 的可用性。
3. 在[跨 Worker 测试](../../tests/test_conversation_proxy.py)里分别让旧端和末端离线。如果只有单条请求失败，再看[消息往返示例](session-event-architecture.md)与[历史读取器](../../tests/test_conversation_history.py)。

查其他问题时，可以从[交付图](../architecture/diagram.html)确定负责状态的组件，再用上表定位测试。

## 历史依据

[配套文档的重写范围](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/test-consolidation.md#配套文档的重写范围) · [原始需求](https://ampcode.com/threads/T-01a1ced6-76ec-73e7-bdd4-bf05dcbb0875) · [早期测试精简方案](https://github.com/b1indsight/agentflow/blob/7af2bbe2fc5af827487857f18803dbc8f272c6c1/docs/plan/test-consolidation.md) · [重写前的场景与取舍](https://github.com/b1indsight/agentflow/blob/e92739300d2ce60c563393cd024546b79f3d9d9e/docs/plan/test-consolidation.md)
