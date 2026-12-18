# Worker 默认开启执行授权，移除隔离声明配置

> **已按[修订 002](#002-默认开启执行授权已实施)实施。** `AGENTFLOW_TRUSTED_HOST_EXECUTION`
> 默认开启，显式设为 `false` 可关闭。移除 `AGENTFLOW_EXECUTION_ISOLATION`。
> 初始方案和修订 001 仅保留为评审记录。

## 1. 初始方案

### 移除 Worker 的执行授权和隔离声明配置

**提案，待批准。** 移除 `AGENTFLOW_TRUSTED_HOST_EXECUTION` 和
`AGENTFLOW_EXECUTION_ISOLATION`。启动独立 Worker 即允许它在部署提供的权限范围内
调用已启用的编码工具。运维仍需提供隔离的账号、容器或虚拟机，并只接入可信控制端。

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

### 001 · 保留显式执行授权，只移除隔离声明（待批准）

本次修订取代[初始方案](#1-初始方案)。部署者仍需显式允许 Agent 执行命令。
Worker 不再要求填写隔离方式，因为这个值只用于校验配置，无法建立或验证隔离。

#### 验收示例

在已隔离的 Worker 账号下登录 Codex，注入实例令牌，设置 WSS 地址和固定的工作目录，然后运行以下命令。

```sh
unset AGENTFLOW_EXECUTION_ISOLATION
AGENTFLOW_TRUSTED_HOST_EXECUTION=true uv run agentflow worker
```

当前版本会因缺少隔离声明而拒绝启动。修订后，Worker 应能注册并执行
[首次交付](../feature-walkthroughs/first-delivery.md)中的编码任务。开启授权但混入控制端凭据时，
Worker 仍须在注册前拒绝启动。

省略授权开关或设为 `false` 时，Worker 仍可连接控制端，但无法运行 Codex、Amp 或 agy，
也不上报这些后端的推理能力。旧配置中的 `false` 继续有效，无需迁移。

#### 跨模块接口与行为

- [WorkerSettings](../../app/worker/config.py) 仅移除 `execution_isolation` 字段及要求它与授权开关配套的校验。
  已部署的环境仍可包含旧隔离变量，Worker 会忽略它。保留 `trusted_host_execution`，默认值仍为 `false`。
- [运行时](../../app/worker/runtime.py)继续将授权值作为 `trusted_host` 参数传给三个适配器。
  保留执行、恢复、推理和控制端凭据检查。调度、内嵌 Bub 和 CI 启动方式均保持现状。
- 实施时从镜像和 Kubernetes 清单移除隔离变量，更新 [README](../../README.md)
  和[部署指南](../deployment/README.md)。运维仍需用专用账号、容器或虚拟机落实隔离。
  测试覆盖授权开启且未声明隔离、旧隔离变量残留、授权关闭和控制端凭据混入。

#### 取舍

同时移除两个变量会让原本只做连通性检查的实例默认允许运行命令。保留显式授权可避免升级扩大权限。
代价是未授权的 Worker 仍可能接到无法执行的编码任务。本次不改变派发条件。

### 002 默认开启执行授权（已实施）

本次修订更新[修订 001](#2-pr-变更时间线)的授权默认值和受影响的调用方。
继续移除隔离声明，保留显式关闭执行的能力。

#### 验收示例

在已隔离的 Worker 账号下登录 Codex，配置实例令牌、WSS 地址和固定的工作目录。
分别启动以下两种配置，切换前先停止上一实例。

```sh
unset AGENTFLOW_TRUSTED_HOST_EXECUTION AGENTFLOW_EXECUTION_ISOLATION
uv run agentflow worker

AGENTFLOW_TRUSTED_HOST_EXECUTION=false uv run agentflow worker
```

- 省略两个变量时，当前版本会拒绝调用 Codex。修订后应与显式授权为 `true` 时一致，
  可执行[首次交付](../feature-walkthroughs/first-delivery.md)的编码任务并上报原生推理能力。
  两种开启方式下，混入控制端凭据都应在注册前报错。
- 显式设为 `false` 时仍可验证连接，但不能调用 Codex、Amp 或 agy，也不上报它们的推理能力。
  关闭执行不会改变编码任务派发条件。

#### 跨模块接口与行为

- [WorkerSettings](../../app/worker/config.py) 将 `trusted_host_execution` 默认值改为 `True`。
  [运行时](../../app/worker/runtime.py)继续传递实际授权值，适配器自身的默认值和凭据检查保持不变。
  `execute=False` 仅关闭仓库任务，不能替代推理授权开关。
- [控制端内嵌 Bub](../../app/worker/local_inference.py) 显式传入 `trusted_host_execution=False`，
  保持原有推理行为。CI 仅验证连接的 Worker 与 Docker 冒烟检查一样显式关闭执行，
  避免默认启用全权限工具。测试分别覆盖省略、显式开启、显式关闭和内嵌推理。
- **升级前**，只做连通性验证的实例应在 `worker.env` 中写入
  `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。此前省略该变量的实例升级后将允许全权限执行。
  [部署指南](../deployment/README.md)和示例需注明新默认值，提醒部署者在启动前落实账号、容器或虚拟机隔离。

#### 取舍

默认关闭会让准备执行任务的 Worker 在省略开关时上线后无法调用编码工具。
默认开启可省去常规部署中的授权配置，代价是仅验证连接的实例必须主动关闭执行。

### 003 实施结果

独立 Worker 已默认开启原生执行，保留显式关闭和控制端凭据检查。旧隔离声明不再参与配置校验。
内嵌 Bub 和 CI 连通性检查显式关闭原生执行。CI 将控制端专用环境变量限定在进程冒烟步骤，
避免运行独立 Worker 测试时继承这些变量。详见[升级说明](../operations/upgrade.md#检查-worker-执行权限)
和[首次交付](../feature-walkthroughs/first-delivery.md)。

### 004 统一 Worker 环境变量分类（已实施）

控制端读取配置时忽略大小写，之前 Worker 的两处检查各自匹配大写名称，导致混合大小写的凭据可能传入编码进程。
启动检查和子进程过滤现在共用[同一套分类规则](../../app/worker/workspace/credentials.py)。
例如 `AgentFlow_Database_Url` 非空时，开启执行的 Worker 应拒绝启动，编码进程也不能继承它。
Worker 自身的令牌仍可用于连接控制端。参见[回归测试](../../tests/test_config.py)和[部署指南](../deployment/README.md#2-启动-serve-和-worker)。
