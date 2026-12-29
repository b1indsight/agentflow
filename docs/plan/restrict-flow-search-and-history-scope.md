# 限制 Flow 搜索和历史读取的授权范围

编码 Agent 使用 `search_flows` 和 `read_flow_history` 时，默认只可查看当前 Flow 所属 GitHub App 安装下的同仓库 Flow。管理员可以显式允许同一安装内的其他仓库。两个工具共享可见范围，读取历史仍需满足会话和执行状态要求。

范围仅覆盖这两个 MCP 工具。控制台和 CLI 的管理查询、`get_flow_info`、Fork、文件分享、发送消息和合并权限保持不变。

## 验收示例

在安装 42 下，Flow 10 和 11 属于 `acme/app`，Flow 12 属于 `acme/lib`。安装 99 下另有同名仓库 `acme/app` 的 Flow 13。四个 Flow 都有可读的当前会话快照。由 Flow 10 的首次编码任务调用以下工具。

```python
page = search_flows(q="", limit=1)
older = search_flows(q="", limit=1, cursor=page.next_cursor)
other = search_flows(q="repo:acme/lib")
read_flow_history(flow_id=11)
read_flow_history(flow_id=12)
read_flow_history(flow_id=13)
```

- 目前[搜索](../../app/persistence/console.py#L292)只按仓库名限定范围，13 也会命中。[历史读取](../../app/controler/workers/flow/service.py#L177)已经核对安装和仓库。
- 默认两页依次只出现 11 和 10，阶段计数合计为 2，分页上界为 11，第二页结束。指定 `acme/lib` 得到空页、零计数、无游标。能读 11，直接读 12、13 和不存在的 ID 都返回 `source_unavailable`。
- 在控制端设置以下规则并重新加载服务。用新分配从第一页查询，可见 12、11、10，能读 12 的公开历史，仍看不到 13。从 12 反向查找 10 仍被拒绝，10 也不能据此 Fork 12。

```dotenv
AGENTFLOW_FLOW_READ_RULES='[{"installation_id":42,"caller":"acme/app","target":"acme/lib"}]'
```

移除规则并重启后，搜索不能用旧范围的游标续页，返回 `cursor_invalid`。再用 12 的 ID 和旧历史游标读取时，先检查目标权限，返回 `source_unavailable`。已交付的内容不会被撤回。

## 跨模块约定

- [控制端配置](../../app/controler/config.py)新增 `flow_read_rules`，默认为空。每条规则只允许指定安装中的 `caller` 读取 `target`，不反向、不传递、不支持通配符。安装 ID 必须是正整数，仓库名使用现有 `owner/repo` 校验，非法配置阻止启动。文件分享规则和消息中的 Flow 引用均不授予读取权限。
- [Flow 工具服务](../../app/controler/workers/flow/service.py)从已验证的当前编码分配取得调用方，按同一策略生成不可变的 `FlowReadScope(installation_id, repositories)`。仓库名按 GitHub 的大小写不敏感语义统一并去重排序，包含自身和直接获准的目标。缺失有效安装或仓库时拒绝调用。每页都重新验证分配并计算范围，Worker 无法指定授权范围。
- [看板查询](../../app/persistence/console.py)将 `ConsoleStore.flows` 的单仓库参数 `repo_scope` 替换为 `read_scope: FlowReadScope | None`。只有原有管理查询省略范围。MCP 搜索在验证分配的同一数据库快照内按 `flows` 的安装和仓库约束看板行。列表、阶段计数与分页上界使用同一授权条件，用户查询只在可见集合内筛选。游标绑定安装、完整仓库集合和原有查询条件。旧版单仓库搜索游标失效后从第一页重试，管理查询游标不变。
- [历史读取](../../app/controler/workers/history.py)在解析目标和每次复核来源时验证同一范围，再按原规则检查归档、停止、执行绑定和当前 Attempt，保留发送前的调用方复核。将读权限判断与 Fork 的同仓限制分开，复用目标状态检查。继续只读已发布的公开消息和脱敏工具状态。
- 两个工具的参数和响应结构不变，更新[工具说明](../../app/contracts/protocol/tools.py)、`env.example`、[组件职责](../architecture/components.md)、[会话接口](../architecture/conversation-api.md)及[首次交付](../feature-walkthroughs/first-delivery.md)和[会话走查](../feature-walkthroughs/conversation.md)。无需数据库迁移。在[搜索测试](../../tests/test_flow_search.py)和[历史测试](../../tests/test_flow_history.py)覆盖上述示例、无效分配、历史来源变化及管理查询兼容性。

## 取舍

仅在 Worker 过滤结果无法限制计数和分页上界，已知 ID 也能跳过搜索。只给搜索补安装条件可以统一默认边界，但无法表达明确授权的跨仓读取。复用文件分享规则会把单个文件的许可扩大到整个仓库的对话。独立的控制端规则需要管理员在配置变更后重新加载服务，换来清晰的授权方向和独立的权限边界。
