# 每个 Attempt 固定一个 coding agent

创建 Flow 或对已归档 Flow 重新开工时可以选 `codex`、`amp` 或 `agy`。同一 worker 进程可服务选择不同 agent 的 Attempt。重试、断线恢复和评审修订都保留本轮选择；不迁移原生会话，不改变推理请求的路由。

## 1. 初始方案

### 验收示例（预期行为，尚未执行）

一台测试 worker 默认使用 Codex，已授权且能运行 Codex 和 Amp。以下为控制台 API 请求示例：

```http
POST /api/flows
{"repo":"example/demo","installation_id":7,"task_content":"Add CSV export","coding_agent":"amp"}

POST /api/flows/42/retry
{}

POST /api/flows/42/resume
{"expected_attempt_id":101,"coding_agent":"codex"}
```

假设创建返回 Flow 42、Attempt 101。首轮用 Amp；当作业符合重试条件时，重试仍用 Amp；收到评审时只将本轮会话交给 Amp。归档并释放后，最后一个请求创建新 Attempt，使用 Codex，从新会话开始，无需重启 worker。两个 Attempt 在详情里分别显示自己的 agent。另建未指定 agent 的 Flow，验证它采用 worker 默认值，不受前一轮选择影响。

### 跨模块约定

- 控制台在创建和重新开工入口提供可选 agent；对应请求接受 `coding_agent`。重试和修订没有改选入口。保留重新开工已有的归档、释放和 `expected_attempt_id` 校验。
- `Attempt.coding_agent` 是唯一持久化选择。显式选择随创建事务保存；未选时（包括自动建单），在首次派发编码任务前原子写入所选 worker 的默认值。写入后不可覆盖，重连或默认配置变更不影响本轮。历史上已执行过但尚未记录 agent 的 Attempt，只在有可靠记录时补齐；无法判定时阻止继续编码并说明原因，不把已有会话交给猜测的后端。
- worker 注册时保留默认 agent，同时声明允许执行的 coding agent。多 agent 由 worker 显式启用；仅安装 CLI 不扩大授权。调度在现有仓库、槽位和归属约束内匹配能力，没有匹配的 worker 时说明等待原因，不回退到其他 agent。旧 worker 只视为支持其默认 agent，不向它发送它不认识的协议字段。
- 服务端按 Attempt 的 agent 选择 model/effort，派发时带上已固定的 agent。worker 按任务选用本地适配器，启动前校验授权；不修改进程默认值。若本地无法启动选中的 CLI，报告该 agent 的错误，不换后端。并发验收应在同一 worker 上交错执行 Amp、Codex 两轮并检查各自的适配器、模型参数和会话归属。
- 实现时同步更新[组件说明](../architecture/components.md)与[续办任务说明](../feature-walkthroughs/continuation.md)。

### 放弃的做法

不在每次 Job 派发时重新读取 worker 默认值：否则重启后连同一 Attempt 的修订都可能换后端。不让重试携带覆盖值：换 agent 需要新 Attempt，以免把旧原生会话传给另一个 CLI。

## 2. 方案修订记录

### 001（待确认）：控制台按 worker 设置默认 coding agent

- **入口与保存：** 设置页按 `worker_id` 展示每台编码 worker 的默认 agent。可选择该 worker 已授权的 agent，或选「使用 worker 启动配置」清除覆盖。通过现有设置 API 在服务端按稳定的 `worker_id` 保存；刷新页面、服务重启和 worker 重连均保留设置。修改一台不覆盖其他 worker，不改变推理配置。
- **解析顺序：** 新 Attempt 显式指定的 agent 优先。未指定时，在首次编码派发前读取所选 worker 的控制台默认值；未设置才用该 worker 上报的启动默认值。一旦写入 Attempt，重试、修订和断线恢复只用已固定的值。修改设置无需重启 worker，也不会更改已固定的 Attempt。
- **授权边界：** 服务端拒绝保存 worker 未授权的 agent，保留原设置。如果后来撤销授权，控制台标出该值不可用，派发时说明原因，不静默换 agent。
- **验收示例：** A、B 的启动默认均为 Codex。只把 A 设为 Amp；不指定 agent 的新 Attempt 分配给 A 得到 Amp，分配给 B 仍得到 Codex。在 A 上显式选 Codex 也得到 Codex。清除 A 的设置后，下一轮未指定的 Attempt 用 Codex，之前已固定为 Amp 的 Attempt 重试仍用 Amp。

### 002：按已确认的 001 实现

控制台默认值随稳定的 worker 身份保存。领取首个编码作业与固定 Attempt 的 agent 在同一个事务中完成；未授权的 worker 不会预配该仓库或领取作业。编码作业使用固定 agent 的模型配置，历史会话归属不明确的旧 Attempt 不再派发编码任务。使用方法见[续办任务](../feature-walkthroughs/continuation.md)，本地授权配置见[部署指南](../deployment/README.md)。

### 003：输入框内选择后端

按用户反馈，设置页按已登记的 worker ID 列出授权后端及默认设置。新建和重新开工时，图片入口旁只显示当前选项，点击才展开；已固定的 Attempt 在概览中只读。

### 004：升级前结清所有 Flow，旧记录不回填

用户确认没有未结清的 Flow。首次升级要求所有 Flow 已归档，取代前述旧 Attempt 回填和阻止派发的处理。旧记录的编码 Agent 保持为空；重新开工按新 Attempt 选择，后续重试沿用本轮已固定的 Agent。
