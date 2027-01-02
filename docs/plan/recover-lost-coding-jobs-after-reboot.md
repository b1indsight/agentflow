# 手动重试主机重启后丢失的编码任务

原 Worker 带着只有 `started` 的 journal 重连，且无法恢复原执行器时，允许用户在 Flow 详情中点「重试」，或使用现有的 `agentflow flow retry`。一次明确确认最多产生一个后继 Job。重连、超时和停止回执本身都不发起重试。

本次只处理当前 Attempt 的编码任务。沿用原工作区绑定和正常重试逻辑。保留已有结果重放、取消和归档路径，不增加独立恢复命令、结果导入、强制释放或自动重试。[结果应用竞态](https://github.com/b1indsight/agentflow/issues/10)和[取消入口](https://github.com/b1indsight/agentflow/issues/108)另行处理。

## 验收示例（拟议）

Flow 42 的编码 Job 87 已写下启动记录和执行 nonce。主机重启后，用相同 Worker ID、根目录和工作区恢复连接。原执行器已丢失，没有终态和停止回执。当前[控制台](../../app/controler/web/App.tsx)在运行中不显示重试，[重试服务](../../app/controler/workflow/service.py)也会忽略运行中的请求或拒绝待确认的停止。

1. 离线时提示等待原 Worker 重连。注册清单核对完成后，详情显示「Worker 已在线，无法确认任务 #87 的原执行」，提供「重试」。恢复超时已经触发停止请求时，同一入口仍可用。
2. 点击后展示原 Job、Worker、分支和 PR，提醒检查工作区、远端提交、PR 和在途写入。用户确认旧执行已无法写入，且没有需要先处理的交付结果，再提交。关闭确认框不改变任务。命令行等价操作如下。

```bash
agentflow flow show 42
agentflow flow retry 42 --confirm-lost-job 87
# Job 87 的重试请求已受理，等待原 Worker 确认停止。
```

3. 等待停止期间不派发新任务。原 Worker 核实并保存停止回执，控制端接纳后按这次手动请求在同一 Attempt 和绑定上排入一个新 Job。若原停止早已确认且仍可重试，直接使用已有确认。保留原任务、分支及已有 PR 的反馈上下文。
4. 重复点击、重复提交同一命令或重放旧回执，都不会产生第二个后继。若原执行仍活跃、结果已到达或证据冲突，则说明原因并阻止重复编码。此时普通断线续接、结果重放或停止对账照常进行。

## 跨模块契约

### 只允许重试已核实的原分配

[重连对账](../../app/controler/workers/recovery.py)在当前连接的完整清单中确认原分配报告 `state=started`、`executor_active=false`，且没有终态。已有停止请求时也核实这项报告。持久化层将该观测限定到当前连接、Attempt、Job、分配令牌和工作区代次。断线、换连接、收到活心跳或结果后旧观测失效。缺报、注册未完、其他任务和仅租约过期均不满足条件。

[控制台投影](../../app/persistence/console_schema.py)向详情提供可确认的原 Job ID 和等待进度。沿用[重试 API](../../app/controler/http/console.py)，在 [RetryRequest](../../app/contracts/console.py) 中增加可选的 `confirm_lost_job`。控制台确认与 [CLI](../../app/cli.py) 选项都交给 `ControlService.retry(flow, *, confirm_lost_job: int | None = None)`。普通重试保留原语义，空请求不能授权丢失执行的特殊处理。过期页面提交的 Job ID 不能作用于新任务。区分已受理、已排队和未变更，避免 CLI 在没有重试时报告成功。

### 手动请求只结清指定 Job

- 工作流在锁内核对当前分配、绑定和重试资格。已有结果交给[原结果流程](../../app/controler/workflow/results.py)。有未结算的外部写入、交付冲突、取消或归档意图时禁止新编码。用户负责核实外部环境和未登记的远端写入，系统保留原有交付基线检查。单独的中断日志不能证明旧执行已停止。
- 用原分配身份记录唯一手动请求、操作者、确认时间、停止请求和后继 Job。若尚未超时，复用执行未知时的阻塞转换和[停止请求](../../app/persistence/stops.py)。若已超时，关联已有请求。控制端先提交手动意图，再等待停止证据，不持锁等待网络。
- 优先使用[原进程组探测和停止回执](../../app/worker/execution/lifecycle.py)。仅缺少进程记录且用户已明确核实旧环境隔离时，控制端把本次确认交给当前连接上对应的停止操作，关联原 stop ID、分配、工作区及代次。[Worker](../../app/worker/transport/state.py) 再核实原存储、journal、nonce、无执行器且无终态，才用原 nonce 保存真实回执并走原 ACK。已在轮询的停止也能接收确认。连接替换后未消费的确认失效。发现活进程、读取错误、缺失 nonce 或身份不符时保留绑定，不能代写停止成功。
- [停止确认](../../app/controler/workers/completion.py)后由工作流消费对应的手动请求。重新核对原任务、结果、停止、交付和绑定，复用正常失败重试的排队逻辑。旧 Job 以失败结清，清除原 Job 占用，保留同一 Flow 的绑定。后继分配使用新 Job ID 和新令牌。请求结清和后继入队原子提交。控制端重启可继续处理已确认且未消费的请求。并发普通重试不能绕过该检查或多排一次。迟到的旧消息只能按原身份拒绝或补 ACK。

## 兼容性和验证

控制端增量保存重连观测和手动请求。旧记录默认没有重试授权。补充确认需要两端协调升级，保留现有 SQLite、停止回执和结果摘要。实施时更新[组件说明](../architecture/components.md)、[恢复演练](../feature-walkthroughs/recovery.md)、[停止手册](../operations/cancel-drain.md)和[升级说明](../operations/upgrade.md)。

- 使用真实临时 SQLite 写入 `started` 后丢弃内存执行器，重建同身份 Worker。固定时钟和进程探测，模拟 GitHub。分别覆盖超时前、停止已发出和停止已确认。未手动确认时始终零次重派，确认后至多一次。
- 验证控制台和 CLI 使用同一资格判断。覆盖缺少进程记录、活进程、证据不全、重复提交、确认丢失、控制端重启及新旧连接交替。验证旧心跳、结果和停止回执不影响新 Job。
- 在手动请求与停止确认之间注入结果或取消，验证不会重跑。回归[正常续接](../../tests/test_worker_client.py)、[结果重放](../../tests/test_worker_recovery.py)、[停止重放](../../tests/test_stop_protocol.py)和[普通重试](../../tests/test_console_api.py)。

## 取舍

重连就重跑可能重复推送。直接跳过停止确认会让旧进程和新任务同时写入工作区。只显示按钮仍会被后端拒绝。将一次明确的手动请求绑定到原分配，允许用户在停止尚未完成时发起重试，同时保留 Worker 对执行记录的最终核验。
