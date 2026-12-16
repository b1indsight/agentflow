# 用一条命令登记 worker 并签发登录 token

管理员在控制端给 worker 起名并签发 token。新 worker 只需拿到这一个登录凭据，内部 ID 由控制端生成。已有 worker 保留原 ID、工作区和任务绑定。本次不增加自助注册、改名或凭据管理页面。

## 1. 初始方案

### 验收示例（预期，尚未运行）

用空的测试数据库启动控制端，不配置 `AGENTFLOW_WORKER_TOKENS`。在连接同一数据库的控制端终端运行一次：

```sh
uv run agentflow worker-token --name '上海构建机'
```

标准输出只有一行随机 token，供操作者存入 worker 的密钥配置。保持控制端运行。在已配好执行环境的独立 worker 上，使用新的空目录，不设置 `AGENTFLOW_WORKER_ID`：

```sh
export AGENTFLOW_SERVE_WS_URL=wss://flow.example.com/internal/workers/connect
export AGENTFLOW_WORKER_ROOT="$HOME/.agentflow/workers/shanghai"
# AGENTFLOW_WORKER_TOKEN is injected by the secret manager.
uv run agentflow worker
```

1. 回到控制端运行 `uv run agentflow workers`。注册完成后可看到「上海构建机」、一个 UUID 和在线状态。签发凭据本身不会让 worker 上线。按[现有部署流程](../deployment/README.md#L131-L148)，此前还需两端配置同一个 ID 并在控制端预置 token。
2. 停止 worker，保留根目录和 token 再启动。列表中仍是同一台机器。连接断开后登录记录保留，可按[恢复流程](../feature-walkthroughs/recovery.md)接回原任务。
3. 用无效 token 连接空目录，认证失败且不写入本地身份。再签发一个同名 worker 的 token，得到独立 ID。用它启动原目录时应报身份不匹配，原记录不变，也不能接管原任务。

### 跨模块接口与行为

- **控制端登记。** 新增 PostgreSQL 表 `worker_identities(worker_id TEXT PRIMARY KEY, name TEXT NOT NULL, token_digest BYTEA UNIQUE NOT NULL)`。每次 `agentflow worker-token [--name NAME]` 创建一个 UUIDv4 和独立随机 token，提交成功后只输出一次明文。数据库只存 token 的 SHA-256 摘要，日志和列表均不输出凭据。省略名称时默认用 ID，显式名称去掉首尾空白，拒绝空值和控制字符。允许重名，名称不参与认证。
- **登录。** [WebSocket 入口](../../app/controler/workers/transport.py#L81-L103)每次握手用 Bearer token 查库，调用 `WorkerStore.authenticate_worker(token: str) -> str | None` 取得 ID。无匹配或请求中附带的旧 ID 不符时拒绝连接。成功时在握手响应头 `X-FlowTool-Worker-ID` 返回 ID，反向代理需透传。首条消息仍为 `Register`，其 ID 必须与认证结果一致。只有注册完成的连接才进入[调度与会话流程](../architecture/overview.md#L34-L38)。
- **本地身份。** [独立 worker](../../app/worker/runtime.py#L659-L675)先锁定根目录，首次认证成功后才写入 `worker/id` 并初始化执行环境。每次连接都核对响应 ID、已有记录和可选的显式 ID，缺失响应或不一致时停止注册，禁止覆盖。保留[本地独占锁](../../app/worker/runtime.py#L149-L179)和内嵌 transport 的身份来源。
- **显示与调度。** [现有 workers 表](../../app/persistence/schema.py#L141-L166)继续保存连接与工作区状态。[worker 列表](../../app/cli.py#L219-L234)和[控制台编码 Agent 设置](../../app/controler/http/console.py#L278-L284)按 ID 关联名称，读模型 `WorkerView` 和 `WorkerAgentSetting` 增加 `name`，历史无登记行时显示原 ID。列表同时显示 ID 以便区分重名。设置写入、排空、Flow 绑定和恢复仍使用 `worker_id`。
- **升级。** 先用新版控制端 CLI 执行一次 `agentflow worker-import`，从原 `AGENTFLOW_WORKER_TOKENS` 导入 ID 和 token 摘要，默认以原 ID 为名称。完全相同的映射可重复导入，ID 或凭据冲突时整批回滚。再切换控制端，最后升级 worker。旧客户端可继续发送原 ID 和 token。只有导入命令读取旧映射，移除[服务启动必填项](../../app/controler/config.py#L151-L167)和内存凭据表。同步更新部署示例、CI 和冒烟流程，新安装直接用签发命令。

### 未采用的方案

- 继续维护环境变量映射，每加一台机器都要更新[启动时加载的配置](../../app/controler/runtime.py#L79-L82)。查库让新 token 立即生效，代价是每次握手多一次查询。
- 把凭据放进现有 `workers` 表，签发时就得虚构工作区、协议版本和首次连接时间。单独登记可以让从未连接的机器没有调度记录。
- 用名称当主键或把旧 ID 全量改成 UUID，会牵动本地日志和[既有工作区归属](../architecture/worker-storage.md)。保留文本主键可兼容历史 ID，所有新登记统一生成 UUID。

## 2. PR 变更时间线

### 001 · 已实现登记、登录和旧身份导入

- [验收入口](../feature-walkthroughs/README.md)覆盖按名签发、省略名称、同名隔离与原目录重连。旧部署按[升级步骤](../operations/upgrade.md#导入原有-worker)先导入再切换。
- 按[初始方案](#跨模块接口与行为)分离身份与工作区。CLI 在原列表末尾追加 NAME，保留原状态列顺序，控制台按名称和 ID 显示。[连接架构](../architecture/overview.md#一条连接如何成为可用的工作端)记录了握手边界。
