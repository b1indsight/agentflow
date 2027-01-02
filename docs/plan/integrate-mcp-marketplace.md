# MCP 市场与仓库授权

**目标**　所有者在控制台搜索官方 MCP Registry、查看服务详情、手动添加远程服务，也能选择运维已在 Worker 上部署的 MCP。控制端按仓库和工具统一授权。Codex、Amp、agy 共用授权规则，可用工具还取决于执行任务的机器。

| 接入方式 | 部署与调用位置 | 控制台操作 |
| --- | --- | --- |
| 公网远程服务 | 控制端通过 HTTPS Streamable HTTP 访问，支持匿名或专用 Bearer 凭据 | 从市场选择或手动填地址，测试后授权 |
| Worker 自部署服务 | 运维在指定机器部署常驻 HTTP 服务或预装 stdio 程序。该 Worker 管理地址、进程和凭据，直接调用 | 选择在线 Worker 和已登记服务，测试后授权，无需将服务暴露到公网 |

各 CLI 驱动沿用自己的配置格式和审批机制。首版不自动安装软件，不执行市场或控制台提供的命令，不含 OAuth 登录、旧式 SSE 服务、资源和提示词接入。

## 方案

### 验收示例

#### 从市场或手动地址添加公网服务

准备同一 GitHub 安装下的 `acme/shop` 和 `acme/blog`，以及一台没有手工配置同名工具的 Worker。用可控的 Registry 响应和远程 MCP 测试服务重现以下示例。域名、版本、ID 和返回值均为示例。现有[设置页](../../app/controler/web/SettingsPage.tsx)没有市场入口，[原生 MCP 配置](../deployment/README.md#skills-与-mcp-继承)需在 Worker 侧准备。

1. 所有者打开「设置 → MCP 市场」，搜索 `docs`，打开 `com.example/docs` 的详情。核对版本、发布名称、介绍、来源、实际目标域名和认证要求。浏览详情时测试服务收到零次请求。
2. 选择「添加到仓库」和 `acme/shop`。确认目标地址后测试连接，只列出 `lookup` 和 `publish`，不调用它们。仅勾选 `lookup` 并启用。刷新后仍能看到仓库、地址和已授权工具。
3. 用以下请求演示同一操作。示例使用已登录所有者的会话，省略现有写入保护头。测试服务允许匿名查询。

```http
GET /api/mcp/catalog?q=docs
GET /api/mcp/catalog/detail?name=com.example%2Fdocs&version=1.2.0

POST /api/mcp/probe
Content-Type: application/json

{"target":{"installation_id":42,"repo":"acme/shop"},"source":{"name":"com.example/docs","version":"1.2.0"},"alias":"docs","url":"https://docs.example.com/mcp"}
```

预期探测返回短期有效的探测编号 `probe_id` 和工具清单。保存时提交选择，服务端只接受这次探测确认过的配置和工具。

```http
POST /api/mcp/connections
Content-Type: application/json

{"probe_id":"probe-1","tools":["lookup"],"enabled":true}
```

4. 在 `acme/shop` 创建 Flow，要求「用文档服务查询退款时限并附出处」。验证编码后端能列出并调用如下工具，收到测试服务的「30 天」和文档地址。核对远端只收到查询参数和必要的协议、认证信息。用同一任务的修订和不同后端的新任务复验。

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"docs__lookup","arguments":{"query":"refund window"}}}
```

5. 在 `acme/blog` 运行相同请求，市场不提供该工具。伪造连接 ID、调用 `publish`、在停用后用旧会话重试，均应在出站前被拒，远端调用计数保持不变。停用不撤回已发送的参数。内置 `flow` 工具和原有审批规则保持可用。
6. 模拟 Registry 离线。页面注明上次同步时间，能继续使用已保存的连接。通过「手动添加」填写名称和另一个 HTTPS 地址，选择仓库、测试并保存，流程不依赖市场记录。缺少凭据、地址被拦截或测试超时均不能新建有效授权，也不覆盖已有连接。
7. 用专用测试令牌复验手动连接。只有绑定的远程服务能收到认证头。核对页面回读、Worker 消息、CLI 参数、配置和审计日志中均无令牌原文。确认实际非交互调用成功，若后端审批策略阻止调用，则显示原因，不自动放宽权限。

#### 连接仅 Worker A 可用的自部署服务

在 Worker A 上手动启动只监听回环地址的文档服务，并预装另一个 stdio 程序。Worker B 无法访问它们。运维为 A 设置拟新增的 `AGENTFLOW_WORKER_MCP_CONFIG=/etc/agentflow/mcp.json`，文件由运维维护，位于工作区外。以下两项可独立使用。

```json
{
  "handbook": {"transport":"streamable-http","url":"http://127.0.0.1:8800/mcp"},
  "reference": {"transport":"stdio","executable":"/opt/reference/bin/mcp","args":["--read-only"]}
}
```

1. 重启 A，进入「设置 → MCP 市场 → 添加已部署服务」。选择 A，看见两个服务的标识和传输方式，登记本身不启动程序。控制端无法访问 A 的回环地址。选择 `handbook`，测试连接并按以下示例授权，沿用前例的测试仓库。

```http
POST /api/mcp/probe
Content-Type: application/json

{"target":{"installation_id":42,"repo":"acme/shop"},"worker_service":{"worker_id":"A","service_id":"handbook","revision":"r1"},"alias":"manual"}

POST /api/mcp/connections
Content-Type: application/json

{"probe_id":"probe-2","tools":["lookup"],"enabled":true}
```

2. A、B 都有空闲槽位且满足资源要求时，新建 `acme/shop` 的 Flow，要求「查内部手册里的退款时限」。预期优先选 A，调用 `manual__lookup` 取得「14 天」。核对只有 A 连接了本机服务，控制端的授权请求中没有查询参数或结果正文。在 A 上执行 `acme/blog` 的任务看不到该工具。
3. 改用 `reference` 复验。测试连接结束后程序退出。两个并发编码任务使用独立进程，取消其一不影响另一个。程序无法启动时显示不可用，不安装依赖，也不回退到同名公网服务。
4. A 离线时在 B 新建任务，显示「handbook 仅在 A 可用，本轮未启用」。即使 B 登记了同名服务，也不连接它或借用 A。A 上线后，已绑定 B 的修订仍留在 B。若要让 B 也可用，需在 B 部署并单独测试授权。
5. 在 A 上更换地址或可执行文件配置后重新登记，旧授权显示「需重新确认」。在原会话中停用服务或断开控制连接，下一次调用被拒，服务端调用计数不再增加。重连不能恢复旧分配的调用权限。

### 跨模块接口与行为

#### 控制台与控制端

在现有[设置入口](../../app/controler/http/console.py)旁增加所有者专用 API，沿用登录及写入保护。市场目录与仓库连接分开显示。详情页区分可直接添加的远程地址和需自行部署的包。后者提供部署说明链接及「选择已部署服务」，不能仅凭同名推断安装来源。仓库连接显示调用位置、可用状态和工具，支持重新测试、编辑、停用和删除。启用前明确展示允许接收任务数据的目标和工具，提示同仓库的自动编码任务也可使用。服务自报的只读标记不构成授权。

| 接口 | 控制端负责的行为 |
| --- | --- |
| `GET /api/mcp/catalog?q=&cursor=`、`GET /api/mcp/catalog/detail?name=&version=` | 按名称、标题、描述搜索本地目录并分页。按名称和版本读取详情，列出远程地址与支持情况。只有包、未解析模板或不支持的认证方式要显示原因。 |
| `GET /api/mcp/worker-services?worker_id=` | 从当前已认证连接读取该 Worker 的服务清单。离线时明确提示，不用旧清单完成探测。 |
| `POST /api/mcp/probe` | 核验 target 和 alias。公网输入为 url、可选 source 和 credential_ref，市场来源须匹配所选版本。自部署输入为 worker_service，拒绝夹带地址、命令、参数或凭据。由对应执行端初始化并分页读取工具，返回别名、工具和绑定所有者、仓库、配置及工具定义的一次性短期 probe_id。 |
| `GET /api/mcp/connections?installation_id=&repo=`、`POST /api/mcp/connections(probe_id, tools, enabled)` | 列出该仓库配置，保存时再核验目标和探测结果。拒绝过期、跨仓、空授权和名称冲突。返回连接 ID、版本和可展示配置。 |
| `PUT /api/mcp/connections/{id}`、`DELETE /api/mcp/connections/{id}` | 带预期版本更新或删除，冲突返回 409。可直接停用或删除。变更地址、认证、授权工具或重新启用时重新探测确认，不能转移到其他仓库。 |

控制端按[官方聚合指南](https://modelcontextprotocol.io/registry/registry-aggregators)低频同步固定的 Registry API。首次分页，后续按更新时间增量同步，整轮成功才推进进度，失败退避并保留上次完整结果。按名称和版本去重，标明弃用，删除条目停止分发并阻止该版本的市场连接继续调用。已保存连接固定版本和地址，更新目录不会自动更换端点或扩大授权。描述作为外部文本展示，不执行其中的指令。官方[远程服务说明](https://modelcontextprotocol.io/registry/remote-servers)指出发布名称的验证不覆盖远程地址归属。

持久层分开保存目录、同步进度和仓库连接。控制端通过 [GitHub 仓库查询](../../app/github/repositories.py)补充稳定的仓库 ID，授权键包含安装 ID 和仓库 ID，保留全名用于展示与核对。保存和分配时确认安装仍可访问该仓库，拒绝归档、同名重建或身份不符的目标。每条连接只绑定一种来源，公网连接固定远端配置，自部署连接固定 Worker 身份、服务标识和配置版本。未配置时保持现有执行路径。

#### Worker 自部署与任务分配

- [WorkerSettings](../../app/worker/config.py) 读取可选的本机配置文件。仅接收运维显式登记的服务，不扫描用户或仓库的 CLI 配置。配置缺失时清单为空，配置有误时报告原因并禁用受影响项。凭据来自本机专用密钥引用。地址、可执行文件、固定参数和凭据绑定变化使配置版本失效，单纯轮换同一引用的密钥无需重新授权。
- 执行型 Worker 通过[登记协议](../../app/contracts/protocol/messages.py)发布有数量和大小上限的服务清单，仅含 `service_id, transport, revision`。控制端按[已认证连接及代次](../../app/controler/workers/registration.py)绑定清单，断线失效。所有者显式探测时才向所选 Worker 发送 `probe(service_id, revision)`，只初始化并列工具，不接受任意网络请求或程序启动参数。回包、保存时复核连接及版本，拒绝过期结果。
- [首次分配](../../app/domain/scheduling/policy.py)保留队列优先级、容量和资源约束。在符合条件的候选中优先选择当前可提供更多已授权本机连接的 Worker，再按现有规则排序。调度只读已登记的能力，不在领取事务中探测服务。没有匹配机器时继续分配，任务详情列出缺失工具及原因。辅助工具不可用不阻塞编码，也不改变[已绑定工作区](../architecture/components.md#L83)的位置。
- 本机 Streamable HTTP 只访问本地配置固定的地址。明文 HTTP 仅限回环，内网服务使用运维指定的 HTTPS 目标并验证证书。禁用重定向，不能通过公网入口指定这些地址。stdio 只按运维配置的绝对路径和固定参数直接启动，不经过 shell。探测与每个执行分配分别使用独立进程、工作目录和最小环境，不继承任务凭据。结束、取消、超时或断连时清理连接和子进程。
- 仓库授权约束 AgentFlow 提供的工具入口。[可执行主机命令的进程](../deployment/README.md#skills-与-mcp-继承)仍可能直接访问同机端口、文件或程序。跨信任域时使用隔离的 Worker、账号或容器并限制网络访问。敏感服务应自行鉴权，不能仅靠回环地址和工具列表实现隔离。

#### 执行与凭据边界

- 公网连接仅允许选择控制端预先配置、绑定目标地址的专用凭据引用。探测和运行共用出站策略，按 [MCP 安全建议](https://modelcontextprotocol.io/docs/2025-11-25/tutorials/security/security_best_practices)校验 HTTPS 目标、解析结果和实际连接地址，拦截本机、内网、链路本地及其他非公网地址，保留 TLS 主机名校验。两种接入均禁止重定向、URL 内凭据和含密钥的查询参数，禁止转发 GitHub、Worker 或内置 MCP 的令牌。控制台不能指定任意环境变量。
- 在[执行协议](../../app/contracts/protocol/tools.py)中增加 `marketplace.list(execution)`，返回连接 ID、授权版本、调用位置、别名与工具定义，自部署项另带本机服务标识和配置版本。控制端根据有效分配确定 Worker、仓库和可用服务，不接受模型传入的仓库、地址或请求头。仅向 `purpose=code` 的编码分配开放，覆盖首轮和修订。准备、只读问答和独立推理不注入。
- [Worker 执行器](../../app/worker/execution/executor.py)在启动或恢复时取得授权工具快照。非空时提供与 [WorkerMCP](../../app/worker/execution/mcp.py) 分离的本机端点和本轮令牌，按 `别名__工具名` 映射到连接及版本。三个驱动只适配本机入口，使用独立服务名，禁止覆盖 `flow`、借用它的自动批准或修改用户永久配置。空列表、异常和结束时禁用旧入口并撤销本轮访问。明确提示原生 MCP 配置仍由主机管理，市场授权不限制主机已有工具。
- [控制端实时调用](../../app/controler/workers/flow/routes.py)统一核验分配、仓库、Worker 身份、连接来源及版本、启用状态和工具白名单。公网调用用 `marketplace.call(execution, connection_id, revision, tool, arguments)`，控制端负责请求和响应。自部署调用用 `marketplace.authorize(execution, connection_id, revision, tool)`，每次调用前和交回结果前在线核验，不缓存许可。控制端不代发本机请求。Worker 复核当前分配、服务及配置版本，只调用登记在本机的目标。校验超时、身份变化或断连时拒绝执行或丢弃结果。
- 对应执行端按已确认的工具定义校验参数，只向服务提供显式工具参数，不附加提示词或工作区。工具定义变化须重新确认，新增工具默认不可用。停用后拒绝新调用，已经发出的调用可能完成，交回结果前再次核验，失效则丢弃。新增授权在下一次编码分配可见。
- 限制连接、调用时长、并发、工具数量及响应大小。远程输出按不可信工具结果处理，禁止服务端发起额外采样或读取本地资源。超时或断连后不自动重放调用，报告结果未知。目录或单个服务异常不阻塞内置交付。审计只记录仓库、分配、连接、工具、耗时与状态，不写认证头和原始请求响应。用户需知返回内容可能进入编码会话历史。

新增表初始为空，不迁移本机配置，不改写历史任务或交付回执。新增消息按[现有协议版本](../../app/contracts/protocol/common.py)协调升级控制端和 Worker，更新[升级说明](../operations/upgrade.md)。实施时同步更新[模块地图](../architecture/components.md)、[部署指南](../deployment/README.md)与[使用示例](../feature-walkthroughs/README.md)，在示例中关联覆盖双仓库、双 Worker、进程清理和撤权的行为测试。

### 取舍

- **仅依赖 Worker 或各后端的原生配置**可以直接使用主机已有的服务，但每台主机都要维护目录和授权，切换后端时难以保证相同的仓库权限与撤权行为。
- **所有服务都由控制端代理**无法访问 Worker 的回环服务和 stdio 程序。**所有服务都由 Worker 直连**则需要向各执行主机分发公网服务凭据。按部署位置分工可以保留凭据边界，代价是同时维护两种调用路径，自部署服务也依赖控制端在线授权。
- **跨 Worker 转发或强制等待指定机器**会扩大接收任务数据的范围或让辅助服务阻塞编码。优先匹配并明确提示缺失工具的代价是无法保证每次任务都有该服务。
- **复用内置 `flow` 名称暴露第三方工具**可以减少驱动改动，但 [Codex 驱动](../../app/worker/agents/codex/__init__.py)对内置工具有专门的批准策略。独立入口保留这条边界。
