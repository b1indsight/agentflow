# 移除 Worker 的执行授权和隔离声明配置

**提案，待批准。** 移除 `AGENTFLOW_TRUSTED_HOST_EXECUTION` 和
`AGENTFLOW_EXECUTION_ISOLATION`。启动独立 Worker 即允许它在部署提供的权限范围内
调用已启用的编码工具。运维仍需提供隔离的账号、容器或虚拟机，并只接入可信控制端。

## 1. 初始方案

### 验收示例

在隔离的测试环境中，先为 Worker 账号登录 Codex，由密钥管理器注入
`AGENTFLOW_WORKER_TOKEN`。使用可达的控制端地址，复用这个实例的工作目录。

```sh
export AGENTFLOW_SERVE_WS_URL=wss://control.example.test/internal/workers/connect
export AGENTFLOW_WORKER_ROOT="$HOME/.agentflow/workers/worker-1"
uv run agentflow worker
```

不设置上述两个旧变量。按[首次交付](../feature-walkthroughs/first-delivery.md)提交测试任务。
当前版本可以上线，但会在调用 Codex 时拒绝执行。预期新版本可以启动并续接编码会话，
也能上报和处理原生推理请求。使用仓库的 Compose 部署且已有 CLI 登录时，
地址和工作目录由部署提供，`worker.env` 只需实例令牌。

以下两种情况应在独立 Worker 注册前失败，错误只报告变量名和处理建议。

- 环境中混入控制端凭据，例如非空的 `AGENTFLOW_DATABASE_URL`。
- 升级时仍显式设置 `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。提示操作员核实隔离并删除旧配置，避免把明确的拒绝静默改为允许。

### 跨模块接口与行为

- [Worker 配置](../../app/worker/config.py)移除两个字段及关联校验。
  [运行时](../../app/worker/runtime.py)与 Codex、Amp、agy 适配器移除 `trusted_host`
  参数及执行、恢复和推理路径上的对应判断。保留 `FULL_ACCESS` 策略校验、后端允许列表、
  实例认证和工作区归属检查。调度协议、持久化记录和任务凭据范围不变。
- 保留控制端凭据检查，覆盖独立 Worker 启动和绕过启动流程的原生推理调用。
  `execute=False` 只关闭仓库任务，仍可运行原生推理。控制端内嵌的 Bub 维持原有推理路径，
  不获得编码能力，也不对控制端进程套用独立 Worker 的环境检查。
- **升级会改变默认行为。** 旧版省略授权变量等同于禁用原生执行。新版无法从缺省值识别
  这类部署，升级前须排查仅用于连通性检查的实例，没有准备好隔离的实例应保持停止。
  迁移期只接受旧授权值中的真值并忽略它，显式假值或无效值触发上述迁移错误。
  旧隔离声明不再生效。部署示例、镜像、Kubernetes 和冒烟检查移除两项配置，
  CI 启动 Worker 时剔除控制端专用环境变量。
- 实施时同步[架构说明](../architecture/components.md)、[首次交付](../feature-walkthroughs/first-delivery.md)、
  [部署指南](../deployment/README.md)和 [Docker 指南](../deployment/docker.md)，
  补充无旧配置的执行与推理、凭据拒绝、旧值迁移和内嵌 Bub 回归测试。

### 未采用的方案

- 只删除隔离声明仍会让默认配置的 Worker 接到任务后因缺少授权而失败。
- 将旧开关默认改成开启会保留两套配置路径。移除开关的代价是部署者必须在启动前决定
  是否允许该实例运行模型命令。删除变量本身不会建立操作系统隔离。
- 连同开关一起删除凭据检查，会让全权限子进程接触控制端密钥。保留这道检查，
  同时让部署负责隔离文件、网络和账号权限。

## 2. PR 变更时间线
