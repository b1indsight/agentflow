# Codex App Server 迁移清单

`codex` 后端已直接切换到 `codex app-server`（每次执行单独启动一个 stdio 进程），取代原有 `codex exec` 驱动；历史试点期留下的 `codex-app-server` 数据库记录、环境配置与协议载荷会在升级和入口校验时自动归并到 `codex`。以下按建议实施顺序排列，完成验收后再勾选。

## 已完成的基础能力

- [x] 直接以 `codex app-server` 取代旧 `codex exec` 作为 `codex` 后端实现，自动迁移并兼容旧 `codex-app-server` 记录、配置、模型设置与滚动升级消息；收拢为单一 `codex` 后端后，[创建子任务](../../app/controler/workers/flow/service.py)继续按模型亲和自动路由对应后端。
- [x] 对齐原 CLI 执行与诊断能力（[app_server.py](../../app/worker/agents/codex/app_server.py)、[codex/__init__.py](../../app/worker/agents/codex/__init__.py)）：支持新建、恢复（含沿用首轮模型/推理强度）、图片、模型、推理强度、输出 Schema、按次授权 MCP、进程组取消回收、管道溢出保会话、敏感信息脱敏、错误 `stderr` 回传，以及在 `initialize` 屏蔽冗余流式 delta 通知。
- [x] 区分启动失败、轮次已提交后断线和最终结果丢失；仅在 `turn/start` 发送前可证明未执行时有限重试一次，已提交后断线保留会话 ID 且不盲目重跑。
- [x] 将 [Worker 镜像](../../Dockerfile)的 Codex 默认版本从 0.153.4 升至 0.178.0。

## P0 · 扩大试用前验证稳定性

- [ ] 在 Linux amd64 构建 Worker 镜像，确认实际版本。用 10 个全新 `CODEX_HOME` 各跑 8 路并发，再用同一目录复跑，检查 SQLite 初始化错误和残留进程。
- [ ] 验证是否需要单进程预热。若仍有初始化竞争，在接收并发任务前完成一次握手，验证失败时能明确报告原因。
- [ ] 补做数小时运行和 Worker 重启回归，核对每次交付只执行一次。

### P0 验收方案与本机结果

扩大试用前要分别回答两个问题：共享目录冷启动能否稳定完成，以及中断后同一次交付是否只生效一次。握手压测不发送模型请求，交付由独立的 Worker 回归验证。

#### 并发验收示例

[脚本](../../scripts/smoke/codex_startup.py)仅依赖 Python 3.11+ 标准库。本机可运行 `python3 scripts/smoke/codex_startup.py`。在 Linux amd64 上用同一脚本验证镜像：

```sh
docker build --platform linux/amd64 --target worker -t agentflow-worker:p0 .
docker run --rm --init --platform linux/amd64 --entrypoint sh \
  -v "$PWD/scripts/smoke/codex_startup.py:/probe.py:ro" agentflow-worker:p0 \
  -ec 'uname -m && codex --version && python3 /probe.py'
```

对照实验在上面的 `/probe.py` 后追加 ` --prewarm`，另取 10 个新目录各串行握手一次，再各跑 8 路。脚本默认在用户主目录创建临时目录，可用 `CODEX_PROBE_ROOT` 指向已有可写目录。结束时自动清理。SIGINT 或 SIGTERM 会等待当前批次收尾。每轮按进程统计，未出现的错误类别省略；发现锁、SQLite 诊断、技能安装失败、握手或退出异常、清理前残留时返回非零。

预期镜像报告 `x86_64` 和 `codex-cli 0.178.0`。逐个测试 10 个空目录，每个目录同时启动 8 个独立进程，共享该目录作为 `CODEX_HOME`。完成冷启动轮后，按原顺序复用全部目录。每路等待 `initialize` 成功，发送 `initialized`，再检查 `thread/start` 返回的线程 ID。

每轮预期 80/80 成功。分别统计超时、协议错误、SQLite 锁或初始化诊断、异常退出及退出后仍存活的进程组。即使 RPC 成功也检查 stderr。记录强制清理前的残留，清理后复查。原始压测禁用重试，以免掩盖首次失败。本机结果单列，镜像验收以容器内实测为准。

#### 预热决策和职责

[驱动](../../app/worker/agents/codex/app_server.py)负责握手、提交边界与进程回收。若复现锁竞争，用同样规模的新目录验证现有提交前一次重试能否消除失败。无竞争或重试充分时保留现状，避免每次启动增加进程。若仍因竞争失败，由 Worker 在接单前为共享目录串行调用一次驱动握手，失败时停止接单并报告脱敏后的阶段和原因。覆盖成功顺序、失败阻断和进程清理，再复测两轮。保持任务协议与持久化格式不变。

#### 重启与长跑验收

沿用 [Worker 存储](../architecture/worker-storage.md) 和[恢复流程](../feature-walkthroughs/recovery.md)。在隔离工作区用可控的 stdio 服务记录每个任务的提交次数，独立记录交付副作用。由执行生命周期管理恢复，控制端按原分配核实结果。

| 注入时点 | 预期观察 |
| --- | --- |
| 首次握手退出，或连续两次退出 | 最多启动两次，分别提交一次或零次 |
| 收到 `turn/start` 后断线，尚未返回结果 | 保留 `session_id`，报告中断，不自动再提交 |
| 执行中断开 Worker 连接并重连 | 重新绑定存活的执行器，提交计数不增加 |
| 结果落盘后、确认前重启 Worker | 重放结果，确认后再次重启无待处理结果，交付仅生效一次 |
| 执行中取消或停止并重启 Worker | 原进程组退出，无迟到交付 |

计划连续运行至少 3 小时，循环上述场景和正常任务，每轮核对任务 ID、会话、提交、确认、实际交付次数及残留进程。重放消息可能多次到达，须在交付落点计数。记录运行时长、完成轮数和首个异常。短测、模拟断线和真实进程重启分开报告，未满足整项条件时保留未勾选状态。

#### 本机结果（2026-12-22）

macOS arm64、Python 3.12、`codex-cli 0.178.0`，未重试。下表按启动进程计数，残留列按进程组计数，从主进程退出开始计时。另用继承 stdout 并休眠 2 秒的子进程验证，该组被识别为残留，未误计为主进程超时。

| 阶段 | 握手成功 | SQLite 锁 | stderr 有输出 | 退出后 1 秒仍在 | 清理后仍在 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 冷启动 | 80/80 | 0 | 23 | 22 | 0 |
| 同目录复跑 | 80/80 | 0 | 0 | 18 | 0 |
| 另一批目录单进程预热 | 10/10 | 0 | 0 | 9 | 0 |
| 预热后并发 | 80/80 | 0 | 0 | 22 | 0 |

四组均无超时、协议错误、异常退出或 SQLite 初始化错误。冷启动有 22 路报告 `failed to install system skills`，涉及共享技能目录操作，另 1 路提示 `state db backfill is running`。握手成功不会触发驱动重试。预热对照组未观察到此错误，尚未验证技能可用性。没有复现需要重试的 SQLite 竞争，暂不改变 Worker 启动流程。目标镜像需复查技能安装，再决定是否为此预热。

另在 Python 3.11.17 下用相对路径设置 `CODEX_PROBE_ROOT`，冷、热两轮均为 80/80，无 SQLite 锁。冷启动有 38 路技能安装报错、3 路回填提示。清理前分别残留 25、14 个进程组，清理后均为 0。

三次运行均因发现残留等问题返回 1。抽样检查发现 Codex 退出后同组仍有 Git 和 git-remote-https 进程，串行启动也有残留。脚本用 SIGTERM、必要时 SIGKILL 回收并复查。不能据此认定原生退出已无残留。本机无 Docker，仅核对了 Dockerfile 的 amd64 限制和版本默认值。

[驱动测试](../../tests/test_codex_app_server.py)用真实子进程模拟 stdio 服务，记录收到的每次提交，验证表中重试、断线、恢复和停止路径。重连通过重新绑定执行器模拟，重启通过从同一磁盘重建 WorkerExecution 模拟。[交付测试](../../tests/test_result_recovery.py)在 PostgreSQL 上重放确认前的结果，模拟 GitHub 仅创建一次 PR，确认后再次重启无待重放结果。上述故障相关的 15 个用例连续 5 轮通过。尚未进行真实容器重启或 3 小时长跑。

#### 长跑复验

在安装项目开发依赖的独立检出中，将 `AGENTFLOW_TEST_DATABASE_URL` 指向隔离的 PostgreSQL 测试库。用 Bash 执行，任一用例失败即停，确认输出没有跳过用例：

```bash
set -e
: "${AGENTFLOW_TEST_DATABASE_URL:?set an isolated test database}"
start=$SECONDS
round=0
while (( SECONDS - start < 10800 )); do
  round=$((round + 1))
  echo "round=$round elapsed=$((SECONDS - start))"
  env -u GH_TOKEN uv run pytest --no-testmon -q -rs tests/test_codex_app_server.py \
    tests/test_result_recovery.py tests/test_worker_idle.py tests/test_worker_recovery.py
done
```

此循环验证驱动与恢复逻辑。目标环境另需在隔离测试仓库用真实 Worker 连续运行至少 3 小时，按表中时点切断连接、停止与重启容器，核对控制端记录和远端 PR、评论，检查容器内进程组。镜像握手脚本不会触发交付。

## P1 · 支持执行中交互和工具扩展

- [ ] 用 `developerInstructions` 分离平台规则与用户需求，验证新建和恢复时均使用当前规则。
- [ ] 为 `baseInstructions` 提供可选覆盖，未配置时保留 Codex 原有基础指令。
- [ ] 试点 `dynamicTools`，按任务注册允许使用的工具，恢复时重新核对授权。
- [ ] 处理 `item/tool/call`，复用 Worker 的鉴权和去重逻辑，覆盖工具失败、超时和取消。
- [ ] 用 `turn/steer` 追加输入。验证与轮次结束同时发生时不丢失、不重复，明确区分已记录、已送达和[排队](../feature-walkthroughs/conversation.md)。
- [ ] 用 `turn/interrupt` 请求停止，收到终态后核实进程退出，超时保留强制回收。
- [ ] 将 `item/agentMessage/delta` 传到控制台，断线后用已保存的消息补齐，避免重复显示。
- [ ] 实时展示命令、工具与文件修改的开始、进度和结果，沿用敏感信息过滤。

## P2 · 权限、会话与原生查询

- [ ] 验证 Hooks 对命令、补丁及 MCP 参数的拦截和修改范围，记录超时行为，保留沙箱和服务端鉴权。
- [ ] 接入人工审批，覆盖审批人身份、权限范围、超时、拒绝及断线重连。
- [ ] 用 `thread/read`、`thread/turns/list` 和 `thread/items/list` 对照[现有历史读取](../../app/worker/agents/codex/history.py)，验证旧会话、游标、工具结果和附件。
- [ ] 用 `thread/tokenUsage/updated` 对照[现有用量统计](../../app/worker/agents/codex/history.py)，检查恢复后累计值不重复。
- [ ] 用 `account/rateLimits/read` 查询支持的账户额度，区分未知额度和零剩余额度。
- [ ] 用 `model/list` 对照 CLI 模型目录，检查分页、可见性和推理强度。
- [ ] 评估 `thread/fork` 与 Flow 摘要分叉的适用范围，验证截点、工作区和依赖关系。
- [ ] 接入 `thread/compact/start`，验证压缩完成后可继续执行和恢复会话。

## P3 · 可选架构调整

- [ ] 测量常驻进程的启动收益与资源占用，验证跨任务凭据、工具权限、工作目录隔离及崩溃恢复。
- [ ] 评估独立 ACP 后端，列出标准协议和 Codex 专有功能的差异。

协议字段以所用版本生成的 Schema 为准。参考 [App Server 协议](https://learn.chatgpt.com/zh-Hans/docs/app-server)、[Hooks](https://learn.chatgpt.com/docs/hooks) 和 [ACP](https://agentclientprotocol.com/protocol/v1/overview)。
