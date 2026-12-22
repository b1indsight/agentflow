# Flow MCP 工具分发与权限围栏

**目标**　维护者在同一处声明工具的输入、展示信息和可见范围，Worker 从这份声明列举和调用工具。生命周期统一负责当前分配，控制端只共享条件相同的检查与响应路径。已有客户端、在途消息和持久回执均无需迁移。

本次迁移现有十二个工具，不上线新工具。新增普通远程工具只改 `app/contracts/protocol/tools.py` 和控制端对应的 `service.py`。需要定制 Worker 执行策略时才改 `app/worker/execution/mcp.py`。`routes.py` 自动注册普通工具。普通工具指使用现有分配身份、单次请求和响应、已有授权与超时策略的查询或命令。Flow #224 负责的连接任务池、文件和凭据路由、Worker transport/business 与 communication 保持原样。文件工具只调整 Worker 入口和绑定。

## 方案

### 验收示例

在同仓库准备可读的 Flow 42。以下 Python 示例使用当前编码回合已认证的异步 HTTP 客户端。重构前后应得到相同结果。

```python
async def rpc(client, method, **params):
    response = await client.post("/mcp", json={
        "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
    })
    return response.json()

listing = await rpc(client, "tools/list")
names = [tool["name"] for tool in listing["result"]["tools"]]
info = await rpc(client, "tools/call", name="get_flow_info", arguments={"flow_id": 42})
search = await rpc(client, "tools/call", name="search_flows", arguments={"q": ""})
```

- 首轮编码列出按名称排序的十二项。info 的 structuredContent.flow_id 为 42，文本解析后与结构化结果相同。search 返回当前仓库的一页。换成已有 PR 的编码回合，列表去掉 open_pr 和 search_flows，直接调用搜索也返回 JSON-RPC -32602，且不发出下游请求。
- 在首轮暂停信息查询，令 open_pr 成功后再恢复查询。info 应返回 -32602 和 `a completion tool already succeeded`。相同 VCS 结果再次交付复用原回执，改变已推送提交后重试得到 isError，均不新增控制端交付调用。
- 在[跨 Flow 历史读取](../feature-walkthroughs/conversation.md)取得页面后、写锁放行前替换调用方令牌。控制端只发出关联原请求的 `inactive coding assignment` 错误，不泄露页面。以可控事件固定这些时序。

另在独立的首轮回合中，使用已推送且保持不变的分支，让受控调用方首次返回限流错误（`error="busy"`、`error_kind="rate_limited"`、`retryable=True`、`retry_after="60"`），第二次返回成功回执。

```python
delivery = {"title": "docs: update guide", "body": "Update the setup steps."}
first = await rpc(client, "tools/call", name="open_pr", arguments=delivery)
assert first["result"]["isError"]
assert first["result"]["content"][0]["text"] == "rate_limited: busy; retryable=true; retry_after=60"
second = await rpc(client, "tools/call", name="open_pr", arguments=delivery)
assert second["result"]["structuredContent"] == receipt.model_dump(mode="json")
```

失败不写入成功缓存。第二次显式调用重新核验推送并生成新的 call_id。若首次请求仅因断线而未收到响应，重连应沿用原请求。生命周期按 method、reply_to、call_id 三项匹配响应，错配仍触发 WorkerProtocolError，匹配的拒绝仍由 FlowToolCallError 携带分类和重试信息。

### 新增工具的验收示例

在隔离副本中临时加入只读的 `get_flow_status`，给 Flow 42 准备一个可读的运行中任务。它返回独立的状态模型，不能借用命令的整数结果绕过响应类型检查。沿用上面的客户端。

```python
listing = await rpc(client, "tools/list")
assert [t["name"] for t in listing["result"]["tools"]].count("get_flow_status") == 1
reply = await rpc(client, "tools/call", name="get_flow_status", arguments={"flow_id": 42})
assert reply["result"]["structuredContent"] == {"flow_id": 42, "status": "running"}
```

走真实的双向消息编解码、请求关联和控制端分配校验。无效参数在入口被拒，跨仓库请求不得返回状态，响应类型错误或等待期间分配失效时不得交出数据。再用一个返回 flow_id 的普通命令验证命令分发也无需添加分支。这两个样例都使用默认 Worker 策略。对照迁移完成后的基线检查生产文件差异，只允许改 tools.py 和 service.py，手写一行 routes.py 注册也算失败。移除临时样例后，原有工具列表、输入 schema、线消息及历史回执必须与迁移前一致。

再移除一个处理方法的标记、把同一请求绑定两次、尝试绑定非普通工具，三种情况均应在连接开始收消息前失败。未标记的同名辅助方法不能成为路由。分别在两个连接上调用样例，核对服务收到各自的 worker_id 和 epoch，避免复用旧连接的权限。

### 跨模块接口与行为

沿用[组件边界](../architecture/components.md)和[首轮交付](../feature-walkthroughs/first-delivery.md)。实施时在组件说明补充调用方向，在相应走查链接上述回归场景。

**协议与入口**　协议层在 tools.py 内以只读定义汇集 name、description、可选 annotations、输入模型和能力分组。保留 flow_tool_names 的签名和顺序，命令集合从同一来源取得。执行器继续从 pr_number 和 purpose 提供两个开关。allow_open_pr 控制交付和搜索，allow_commands 控制其余十项。Codex 配置仍使用共享名称接口。仅搜索和信息查询带 readOnlyHint，其余省略 annotations。

WorkerMCP 用 `@tool` 按输入模型声明执行约束。`delivery_lock` 表示独占当前实例的交付锁，`require_unfinished` 表示执行前检查，`recheck` 表示实时调用返回后、序列化前复查。三者默认关闭，普通工具无需添加装饰器。初始化时按分配过滤工具表，将处理方法及其约束一起绑定到工具名。重复绑定、交付别名、交付模型错配或缺少交付处理器时拒绝启动。列表从绑定表生成 schema，调用只按名称查表一次。执行策略决定校验时机，协议层不引用 Worker。四种命令共用转换，保留 flow_id、完成回执以及 ambiguous 候选的 item_id、role、timestamp、excerpt。文件字典原样返回。保留文本编码和 structuredContent，普通调用的 RuntimeError、OSError 返回 isError，参数错误仍由 HTTP 入口映射到 -32602。

| 工具 | Worker 执行顺序 |
| --- | --- |
| open_pr | 先校验并保留 exclude_unset，再持有 _delivery_lock。每次执行 verify_pushed_outcome，首次成功记录 last_call_id、last_result、last_vcs_outcome，重试比对 VCS。保留独立的 RuntimeError、ValueError 捕获范围。 |
| merge_pr | 在同一把锁内先 _require_unfinished() 再校验、调用和序列化。 |
| get_flow_info | 校验参数前和 await 成功返回后各检查一次未交付状态。 |
| register_file、share_file、read_file | 校验前检查一次未交付状态。 |
| read_flow_history、search_flows、四个命令 | 不新增交付检查。搜索另受实时分配限制。 |

**执行接口草案**　用一个使用联合类型的实时调用接口替换 FlowToolCaller 和生命周期的六个同名转发。以下展示接口形状，LiveQuery 和 LiveOutcome 指现有输入与对应返回类型的联合。

```python
# WorkerMCP -> execution lifecycle
async def live_call(self, query: LiveQuery) -> LiveOutcome: ...
# Runtime callback injected into the lifecycle
async def dispatch_live(self, identity: ExecutionIdentity, query: LiveQuery) -> LiveOutcome: ...
```

生命周期在调用前取 lease，要求 CodingTask 且 purpose 为 code，搜索还要求 pr_number 为空。保留缺失处理器错误。由该分配构造身份，返回后按对象身份复核 lease。Runtime 一次绑定回调，文件操作保留本地处理。其余查询与命令用 to_call 构造请求。请求声明对应的响应模型，响应提供统一的成功值读取接口，保留 page、info、result 和命令互斥字段。Runtime 只负责连接、发送、匹配和错误传播，使用声明的响应类型调用现有 request_reply，不再按工具逐项分支或维护返回类型清单。既有超时差异保持原值，普通工具共用默认值。实时调用不跨连接重放。open_pr 仍走 call_tool，断线沿用原 future 和 call_id。execution 不导入 transport 或编码后端。

验收时让搜索发出后挂起，替换为字段相同的新 lease，再释放原响应。入口应返回 isError 和 `Flow tool assignment ended`，不返回页面。另从生命周期直接以已有 PR 的编码分配发起搜索，预期在进入 Runtime 前拒绝。这样可独立验证入口隐藏和租约检查。

**消息解码**　一次性调整 messages.py，让 ServerCalls 和 ServerResults 直接组合 tools.py 的 FlowCall 与 FlowResult 类型联合，保留非 Flow 成员。构建固定方法集合时展开嵌套类型别名，包括 FlowCommandCall，读取全部 method 字面量。已知方法的错误参数或错误方向仍被拒绝，不能降级成未知工具。FlowToolRequest 与 FlowToolResponse 继续走原有独立路径。用全量方法清单对比和畸形消息测试验证。此后新增成员只更新 tools.py。

**控制端自动注册**　普通查询和命令在服务方法旁声明请求类型。以下是 service.py 中示例方法的接口，业务实现仍须在授权范围内读取目标 Flow。

```python
@flow_handler(FlowStatusCall)
def get_flow_status(
    self, request: FlowStatusCall, *, worker_id: str, connection_epoch: str,
) -> FlowStatus: ...
```

- `flow_handler` 由控制端服务层提供，只给方法附加静态标记。协议层不导入服务，服务不反向导入路由。标记不保存连接，也不在模块导入时修改全局路由表。
- `ServerFlowCallbacks.bind` 在 Dispatcher 冻结前，读取已知服务类上带标记的方法，按请求类型与协议声明的普通工具逐一核对。两侧必须一一对应。由请求契约取得唯一 method、响应类型和已有执行策略，使用当前服务实例和连接上下文调用 Dispatcher.register。保留 Dispatcher 的重复注册及模型校验。禁止按入站字符串查找 Python 属性。
- 服务负责授权和业务返回值。通用路径负责分配检查、调用、请求关联、超时、预期错误封装与写出。普通命令也按标记分发，删除默认转交最后一种命令的分支。保留需要独立交付、文件访问、历史写守卫或额外依赖的专用路径，专用请求不能被普通处理方法覆盖。

**执行围栏**　共享入口取 job_id 和 assignment_token，适用时在业务异常捕获外调用 validate_active。共享结果头继续关联 message_id 和 method。信息与合并共用限时执行、预期异常转换和写守卫。命令和历史共用 query_timeout 转换，按各自异常集合处理。发送时将检查函数交给 send_payload，避免提前求值。保留以下差异。

| 路由 | 执行和写出 |
| --- | --- |
| 四个命令 | 活跃检查后停止则返回 assignment stopping。仅 fork 使用 FORK_TIMEOUT_SECONDS。FlowToolRejected、ForkRejected、ConversationFailure 保留原文。成功按结果类型填充，不追加写守卫。 |
| 信息、合并 | 活跃检查后拒绝停止态。各限 30、90 秒。FlowToolRejected、GitHubError、TimeoutError 优先使用原文，空消息分别回退到 Flow lookup timed out 和 timeout: merge outcome unknown。保留 MergeService 内部停止检查。仅成功写出要求仍未停止。 |
| 历史 | 保留服务内的调用方授权，不增加入口 validate_active 或停止短路。读取限 35 秒，拒绝与会话失败保留原文。成功页的异步 is_current 在线程复核 history_caller_active，再检查未停止及 matches_current。写入被拒时改发 inactive coding assignment。 |
| 搜索 | 活跃检查后停止则直接构造 assignment stopping，否则在线程中取得服务结果。无新增超时、异常转换或写守卫。 |
| 交付与未注册请求 | 共用活跃和任务所属 Flow 校验，越界仍抛 ProtocolViolation。停止时静默返回，所有响应写出时复查未停止。保留服务响应。未注册 FlowToolRequest 按原 call_id 回 INVALID_REQUEST，其他未路由消息仍属协议违规。 |

控制端不导入 app.worker。验证时覆盖停止发生在执行前和等待写锁期间两种时序，分别断言错误、静默丢弃或降级，检查非预期异常和取消继续传播。

**线协议与回执**　可在 tools.py 内为同属 _ExecutionCall 且 arguments 恰为 ExecutionIdentity 的请求提取窄基类。直接删除字段会放宽到 StopFence。历史与文件仍继承 ToolCall，交付仍用 FlowToolArguments。保留具名具体类、method 字面量、字段顺序、默认值和现有联合解码。结果中的 FileError、普通字符串、命令互斥校验及交付分类各有不同，保留独立模型。用现有消息和历史回执样本核对编码、解码和非法组合，特别检查 error_kind、retryable、retry_after。若基类改变 schema 或校验行为，保留显式字段。遵守[包边界检查](../../tests/test_boundaries.py)，不增加协议子模块间依赖。

### 取舍

在 routes.py 再列一份普通工具清单会引入漏注册风险。按服务方法名自动暴露会把内部辅助方法也纳入候选。选择显式标记并自动绑定，代价是每个处理方法多一行声明，绑定时需核对完整性。

将类型联合保留在协议所有者处，允许工具在同一文件内显式声明请求与响应，避免运行时根据字符串寻找服务或生成模型。代价是本次需一次性调整消息组合和 Runtime，以后新增普通工具不再改这两处。继续分别维护列表和分支容易让隐藏工具仍可调用。共享定义消除这种漂移，代价是需要核对每项定义都有执行策略。跨层共享可执行注册表会把锁、租约和控制端授权混在一起，故只共享静态契约。统一套用六条路由的超时或停止异常会改变交付重试与历史保密行为，保留独立写出策略。动态生成全部协议类也会削弱静态类型和历史兼容性检查，收益有限。
