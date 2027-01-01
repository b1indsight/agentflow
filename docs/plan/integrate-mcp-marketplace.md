# MCP 市场与仓库授权

**目标**　所有者在控制台搜索官方 MCP Registry、查看服务详情，也能手动添加远程服务。选定仓库和工具后，该仓库的编码任务可以调用它们。换 Worker 或在 Codex、Amp、agy 之间切换时沿用同一份授权。

控制端负责目录、授权、凭据和远程请求。Worker 只为当前编码任务提供本地 MCP 入口。各 CLI 驱动沿用自己的配置格式和审批机制。首版支持公网 HTTPS Streamable HTTP 服务，可匿名访问或使用专用 Bearer 凭据。暂不安装本地包、不执行市场提供的命令，不含 OAuth 登录、旧式 SSE 服务、资源和提示词接入。

## 方案

### 验收示例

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

### 跨模块接口与行为

#### 控制台与控制端

在现有[设置入口](../../app/controler/http/console.py)旁增加所有者专用 API，沿用登录及写入保护。市场目录与仓库连接分开显示。查看详情提供「添加到仓库」，仓库连接可查看工具、重新测试、编辑、停用和删除。启用前明确展示允许接收任务数据的目标和工具，提示同仓库的自动编码任务也可使用。服务自报的只读标记不构成授权。

| 接口 | 控制端负责的行为 |
| --- | --- |
| `GET /api/mcp/catalog?q=&cursor=`、`GET /api/mcp/catalog/detail?name=&version=` | 按名称、标题、描述搜索本地目录并分页。按名称和版本读取详情，列出远程地址与支持情况。只有包、未解析模板或不支持的认证方式要显示原因。 |
| `POST /api/mcp/probe(target, source?, url, credential_ref?, alias?)` | 核验安装与仓库、目标和凭据绑定。市场来源必须匹配所选版本的远程地址。手动来源省略 source 并填写别名。初始化并分页读取工具，返回别名、工具和绑定当前所有者、仓库、配置及工具定义的一次性短期 probe_id。 |
| `GET /api/mcp/connections?installation_id=&repo=`、`POST /api/mcp/connections(probe_id, tools, enabled)` | 列出该仓库配置，保存时再核验目标和探测结果。拒绝过期、跨仓、空授权和名称冲突。返回连接 ID、版本和可展示配置。 |
| `PUT /api/mcp/connections/{id}`、`DELETE /api/mcp/connections/{id}` | 带预期版本更新或删除，冲突返回 409。可直接停用或删除。变更地址、认证、授权工具或重新启用时重新探测确认，不能转移到其他仓库。 |

控制端按[官方聚合指南](https://modelcontextprotocol.io/registry/registry-aggregators)低频同步固定的 Registry API。首次分页，后续按更新时间增量同步，整轮成功才推进进度，失败退避并保留上次完整结果。按名称和版本去重，标明弃用，删除条目停止分发并阻止该版本的市场连接继续调用。已保存连接固定版本和地址，更新目录不会自动更换端点或扩大授权。描述作为外部文本展示，不执行其中的指令。官方[远程服务说明](https://modelcontextprotocol.io/registry/remote-servers)指出发布名称的验证不覆盖远程地址归属。

持久层分开保存目录、同步进度和仓库连接。控制端通过 [GitHub 仓库查询](../../app/github/repositories.py)补充稳定的仓库 ID，授权键包含安装 ID 和仓库 ID，保留全名用于展示与核对。保存和分配时确认安装仍可访问该仓库，拒绝归档、同名重建或身份不符的目标。未配置时保持现有执行路径。

#### 执行与凭据边界

- 控制端仅允许选择运维预先配置、绑定目标地址的专用凭据引用。浏览器和数据库只接触引用或配置状态，不能指定任意环境变量。探测和运行共用出站策略，按 [MCP 安全建议](https://modelcontextprotocol.io/docs/2025-11-25/tutorials/security/security_best_practices)校验 HTTPS 目标、解析结果和实际连接地址，拦截本机、内网、链路本地及其他非公网地址，禁止重定向、URL 内凭据和含密钥的查询参数。保留 TLS 主机名校验。独立构造请求，不转发 GitHub、Worker 或内置 MCP 的令牌。
- 在[执行协议](../../app/contracts/protocol/tools.py)中增加两类即时请求。示意为 `marketplace.list(execution) → [{connection_id, revision, alias, tools}]` 和 `marketplace.call(execution, connection_id, revision, tool, arguments) → result | error`。执行身份来自现有分配。控制端根据作业和 Flow 确定仓库，不接受模型传入的仓库、URL 或请求头。仅向 `purpose=code` 的有效编码分配开放，覆盖首轮和修订。准备、只读问答和独立推理不注入。
- [Worker 执行器](../../app/worker/execution/executor.py)在启动或恢复时取得授权工具快照。非空时提供与 [WorkerMCP](../../app/worker/execution/mcp.py) 分离的本机端点和本轮令牌，按 `别名__工具名` 映射到连接及版本。三个驱动只适配本机入口，使用独立服务名，禁止覆盖 `flow`、借用它的自动批准或修改用户永久配置。空列表、异常和结束时禁用旧入口并撤销本轮访问。明确提示原生 MCP 配置仍由主机管理，市场授权不限制主机已有工具。
- [控制端实时调用](../../app/controler/workers/flow/routes.py)在每次出站前复核分配、仓库、连接版本、启用状态和工具白名单，按已确认的输入定义校验参数。只把显式工具参数发给远端，不附加提示词或工作区。工具定义变化须重新确认，新增工具默认不可用。返回前再核验分配和授权，已失效则丢弃结果。停用对后续调用立即生效，新增授权在下一次编码分配可见。
- 限制连接、调用时长、并发、工具数量及响应大小。远程输出按不可信工具结果处理，禁止服务端发起额外采样或读取本地资源。超时或断连后不自动重放调用，报告结果未知。目录或单个服务异常不阻塞内置交付。审计只记录仓库、分配、连接、工具、耗时与状态，不写认证头和原始请求响应。用户需知返回内容可能进入编码会话历史。

新增表初始为空，不迁移本机配置，不改写历史任务或交付回执。新增消息按[现有协议版本](../../app/contracts/protocol/common.py)协调升级控制端和 Worker，更新[升级说明](../operations/upgrade.md)。实施时同步更新[模块地图](../architecture/components.md)、[部署指南](../deployment/README.md)与[使用示例](../feature-walkthroughs/README.md)，在示例中关联覆盖双仓库和撤权的行为测试。

### 取舍

- **仅依赖 Worker 或各后端的原生配置**可以直接使用主机已有的服务，但每台主机都要维护目录和授权，切换后端时难以保证相同的仓库权限与撤权行为。
- **控制台统一配置、Worker 直连第三方**少一次转发，也能访问仅 Worker 可达的服务。需要将远端凭据和出站限制分发到每台执行主机，增加具有主机权限的编码进程接触长期凭据的机会。
- **复用内置 `flow` 名称暴露第三方工具**可以减少驱动改动，但 [Codex 驱动](../../app/worker/agents/codex/__init__.py)对内置工具有专门的批准策略。独立入口保留这条边界。选择控制端代理的成本是多一次转发，控制端需要能访问目标服务，并承担调用负载和查询内容的保密责任。
