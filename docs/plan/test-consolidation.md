# 整体测试整理

[原始需求](https://ampcode.com/threads/T-01a1ced6-76ec-73e7-bdd4-bf05dcbb0875) · [测试精简的基准、验收示例与取舍](https://github.com/b1indsight/agentflow/blob/7af2bbe2fc5af827487857f18803dbc8f272c6c1/docs/plan/test-consolidation.md#2026-12-18精简-python-测试并将全量耗时减半提案)

## 目标与范围

将重复准备和独有断言移到能观察同一行为的现有场景。只调整测试和验证记录，保持产品接口、运行依赖、数据库结构、CI 选例和默认运行方式不变。仅当入口、触发条件和预期结果一致时才合并。不同故障窗口可以共享准备流程，仍需能单独定位失败。

## 按职责合并测试

维护者应能在同一个测试模块里看到一次操作的成功、重试和失败条件。先处理两组有重复准备或跨测试文件依赖的场景。

- 将 [ref 临时故障恢复](../../tests/test_flow_tool_ref_retry.py)并入 [Flow 工具](../../tests/test_flow_tools.py)，复用新调用的构造过程。保留真实 SDK 重试和数据库回执。HTTP 状态影响重试，成功响应的 SHA 长度影响[分支解析](../../app/github/repositories.py)，两者分阶段生效。用两组具名输入代替四组交叉组合，分别覆盖两种状态和两种长度。
- 将[评审线程分页](../../tests/test_github_thread_pages.py)并入 [GitHub 反馈读取](../../tests/test_github_feedback.py)。同一页的评论 ID 和游标成对核对。翻页前后分别检查原页，防止续读改写旧数据。同步调整[对账测试](../../tests/test_reconcile_threads.py)使用的页面样例，保持对账与 API 读取分开验证。

### 验收示例

在[独立测试数据库](../verification/README.md)上，模拟首次读取分支收到 503 后返回 40 位 SHA，或收到 429 后返回 64 位 SHA。两组输入各自执行以下调用，重放沿用原调用 ID。

```python
first = await service.execute(request, worker_id="worker-a", connection_epoch="epoch")
replay = await service.execute(request, worker_id="worker-a", connection_epoch="epoch")
assert first.result is not None and replay.result == first.result
assert len(calls) == 2
```

首次调用应等待一次、读取两次并持久化完整 SHA 和回执，重放不再读取远端。重试耗尽后仍须返回可重试的限流错误。对于含两个线程的反馈页，续读第一条线程的评论必须使用该线程的游标，读取下一批线程必须使用外层游标。重复节点、无效游标、超限和空节点仍需分别报错。

### 接口与取舍

[GitHub 接入](../architecture/github-app.md)和[账本](../architecture/flow-ledger.md)的职责、协议与持久化均保持不变。更新受影响的测试导入和现行入口，移除旧测试文件。按文件大小合并会把远端读取和对账状态混在一起。仅按断言文本去重会漏掉重放多发请求、翻页改写原页这类回归，因此保留跨阶段检查。成对选例放弃了另外两种组合，若重试逻辑开始依赖 SHA 格式，应恢复组合覆盖。

## Worker 与模型输出

| 整理对象 | 承接场景与预期 |
| --- | --- |
| Amp 模型选项与工作区准备的组合 | [Amp 驱动](../../tests/test_amp_driver.py)分别为启动、续聊准备一次完整工作区。启动传入指定模型和推理强度，续聊忽略这两项覆盖。无推理强度时，单独检查默认模式与显式模型互斥。缺失线程的诊断、非法 ID、主机信任各自验证，后两项必须在启动进程前拒绝。 |
| 默认续聊和 JSON 解析 | [原生推理](../../tests/test_native_inference.py)检查默认 Amp 续聊不传模式、模型或强度。文件和内存 schema 共用严格 JSON 解析路径，每种输入都保留成功、失败和文件归属检查。 |
| 单独构造推送凭证 | [GitHub 签发](../../tests/test_github_client.py)用模拟的 GitHub 响应取得限定仓库的凭证。调用方能读取原令牌，打印对象和序列化 JSON 都不能包含令牌。 |
| 直接读取模型 schema | [交付结果校验](../../tests/test_revision_delivery.py)核对模型必填字段为 `summary`、`addressed`、`deferred`，拒绝多余字段。另在 [Worker 启动](../../tests/test_worker_executor.py)时读取实际交给代理的文件，其中可空的 `input_request` 也必须出现。 |
| 模拟 Git 成功和 jj 不可用 | [Worker 凭证过期后续跑](../../tests/test_worker_executor.py)通过本地 Git 推送和 MCP 交付验证发现的后端、分支、提交、远端和回执 SHA。保留新提交与初始基线及未完成提交不同的断言。 |

例如，同一个 Amp 线程续聊时，即使请求显式给出模型和强度，命令仍以 `threads continue` 和原线程 ID 开头，且不包含 `--mode`、`--model` 或 `--effort`。若错误地保留任一覆盖，续聊场景应失败。仅测试参数构造函数无法验证实际传给进程的命令。

## 流程与隔离

- [初始交付](../../tests/conftest.py)、修订和结果恢复共享真实 PostgreSQL 准备流程。工具回执、结果提交、应用和 ACK 分阶段验证。保留事务回滚、并发领取、跨 Flow 隔离、过期授权、迟到结果和[账本核验](../architecture/flow-ledger.md)。
- [双端执行](../../tests/test_remote_e2e.py)使用实际运行时、仓储、工作区和通信流程。仅在外部 GitHub、编码代理、时钟、并发暂停与故障边界替换依赖。保留断线重连、进程重启、停止回执、归档后迟到合并及重复通知的独立场景。
- [本地验证](../verification/README.md)使用独立数据库、Git 和 jj。通过临时故障确认关键断言能发现回归。仅增加并行度或跳过测试不能减少重复工作，共享可写数据库或远端还会引入执行顺序依赖。

按执行成本拆分纯输入校验与需要真实服务的断言。保留原有的生产接口、部署检查和默认选例方式。以下场景由同一组测试承接。

| 合并的场景 | 保留的验证 |
| --- | --- |
| [设置和创建请求](../../tests/test_console_api.py)、[分支命名](../../tests/test_coordinator.py) | 模型、工具模型和分支格式分别校验。HTTP 仍连续验证拒绝后版本不变、合法写入和旧版本冲突，任务执行仍验证命名失败不会派发编码。 |
| [创建事务](../../tests/test_workflow_transactions.py)、[结果恢复](../../tests/test_recovery_concurrency.py) | Issue 和直接任务首次入队失败都回滚 Flow 和 Attempt。同一结果只应用一次，阻塞时另一条 Flow 能完成。 |
| [评审路由](../../tests/test_review_batches.py)、[GitHub 分页](../../tests/test_github_client.py)、[工具调用](../../tests/test_flow_tools.py) | 区分提及、授权和评审动作。文件和评论分别核对分页参数及完整内容。错误参数和过期分配返回各自的错误，且都不能预留调用。 |
| [Worker 根目录和推理](../../tests/test_worker_runtime.py)、[历史读取](../../tests/test_conversation_e2e.py) | 同目录互斥、不同目录独立及重启身份检查在一次交接中验证。连续推理检查覆盖值不会污染默认值。各后端保留真实读取路径，执行阶段分别阻塞，慢导出独立验证。 |

修订交付、远端执行和首次编码复用已提交的仓库内容，写入前复制本地仓库与远端并重定向 origin。只读答复从尚未配置机器人身份的副本开始，继续验证答复没有改写 Git 配置。工作区交接仍实际执行 Git 和 jj 操作。数据库仅复用管理连接，逐例建独立模式，应用连接关闭后再核验账本。

安装测试按发行包排除项准备文件。重复的命令行脚本通过当前解释器启动，仍使用真实管道和进程组。涉及真实 MCP 请求的测试保留网络收发，只缩短服务器轮询和退出等待。镜像更新复用进程内的列检查入口，保持真实 PostgreSQL 权限和候选 DDL 检查。
