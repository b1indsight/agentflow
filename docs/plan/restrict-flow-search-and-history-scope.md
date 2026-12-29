# 限制 Flow 搜索和历史读取的授权范围

编码 Agent 使用 `search_flows` 和 `read_flow_history` 时，默认只能查看同一 GitHub App 安装下与当前 Flow 同仓库的 Flow。管理员可为**一个调用方 Flow** 显式添加**一个或多个目标 Flow**。跨仓授权只在同一安装内生效，双方仓库中的其他 Flow 都不会因此获得权限或被公开。

范围仅覆盖这两个 MCP 工具。控制台和 CLI 的管理查询、`get_flow_info`、Fork、文件分享、发送消息和合并权限保持不变。

## 验收示例

安装 42 下，Flow 10、11 属于 `acme/app`，12、14、15 属于 `acme/lib`。安装 99 下还有同名仓库 `acme/app` 的 Flow 13。各 Flow 都有可读的当前会话快照。目前[搜索](../../app/persistence/console.py#L292)只按仓库名过滤，10 能搜到 13。[历史读取](../../app/controler/workers/flow/service.py#L177)已经校验安装和仓库。

由 Flow 10 的首次编码任务调用以下工具。每次修改控制端配置并重启后，用有效分配从第一页重新查询。

```python
page = search_flows(q="", limit=1)
older = search_flows(q="", limit=1, cursor=page.next_cursor)
other = search_flows(q="repo:acme/lib")
read_flow_history(flow_id=12)
read_flow_history(flow_id=14)
```

| 控制端配置 | 空查询翻完所有页的 ID | `other` 的 ID | 读取 12 的历史 | 读取 14 的历史 |
| --- | --- | --- | --- | --- |
| 默认空规则 | 11、10 | 无 | 拒绝 | 拒绝 |
| 只授权 12 | 12、11、10 | 12 | 允许 | 拒绝 |
| 同时授权 12 和 14 | 14、12、11、10 | 14、12 | 允许 | 允许 |
| 撤销 12，保留 14 | 14、11、10 | 14 | 拒绝 | 允许 |

单个目标和多个目标使用同一个列表字段。只授权 12 时这样配置。

```dotenv
AGENTFLOW_FLOW_READ_RULES='[{"caller_flow_id":10,"target_flow_ids":[12]}]'
```

要同时授权 12 和 14，将配置替换为下面这一行。

```dotenv
AGENTFLOW_FLOW_READ_RULES='[{"caller_flow_id":10,"target_flow_ids":[12,14]}]'
```

- 每次查询的阶段计数合计等于匹配的可见 Flow 数，分页上界只取可见 ID。未授权的 15 即使是 12 的子任务，也不出现在搜索行或关联 ID 中。即使把 13 加入列表，也不能跨安装查看。
- 11 不能借用 10 的授权，12 也不能反向查看 10。若另有规则允许 12 读取同一安装下第三个仓库的 Flow 16，10 不会自动获得对 16 的权限。10 不能据此 Fork 12。
- 撤销 12 后，旧范围的搜索游标返回 `cursor_invalid`。直接读 12 或带旧历史游标读 12，与读取不存在的 ID 一样返回 `source_unavailable`。已经交付的内容不会被撤回。删除整条规则后，10 恢复默认范围。

## 跨模块约定

- [控制端配置](../../app/controler/config.py)新增 `flow_read_rules`，默认为空。每条规则指定一个 `caller_flow_id` 和非空的 `target_flow_ids` 列表。ID 必须是正整数，不接受仓库名或通配符，非法配置阻止启动。同一调用方的目标取并集并去重。授权跟随 Flow ID，切换 Attempt 后仍有效。文件分享、父子关系和消息引用都不授予读取权限。
- [Flow 工具服务](../../app/controler/workers/flow/service.py)从已验证的编码分配取得调用方 ID、仓库和安装，每页生成 `FlowReadScope(installation_id, repo, target_flow_ids)`。缺少有效安装或仓库时拒绝调用。先排除与调用方安装不同的目标。在同一安装内，只允许仓库名相同（忽略大小写）或 ID 在该调用方授权列表中的目标。Worker 无法指定调用方或授权列表。
- [看板查询](../../app/persistence/console.py)将 `ConsoleStore.flows` 的 `repo_scope` 替换为 `read_scope: FlowReadScope | None`。管理查询仍省略范围。MCP 搜索在验证分配的同一快照内按 `flows` 的安装、仓库和 ID 约束列表、阶段计数及分页上界。用户查询只能缩小结果。[搜索条目](../../app/contracts/protocol/tools.py#L344)中的 `child_flow_ids`、`depends_on` 和 `start_wait` 里的关联 ID 也按授权范围过滤。搜索游标绑定安装、仓库、排序去重后的授权 ID 和原有查询条件。旧版单仓库搜索游标失效后从第一页重试，管理查询游标不变。
- [历史读取](../../app/controler/workers/history.py)在解析目标和每次复核来源时验证同一范围，再按原规则检查归档、停止、执行绑定和当前 Attempt，保留发送前的调用方复核。将读权限判断与 Fork 的同仓限制分开，复用目标状态检查。继续只读已发布的公开消息和脱敏工具状态。
- 两个工具的参数和响应结构不变，更新[工具说明](../../app/contracts/protocol/tools.py)、`env.example`、[组件职责](../architecture/components.md)、[会话接口](../architecture/conversation-api.md)及[首次交付](../feature-walkthroughs/first-delivery.md)和[会话走查](../feature-walkthroughs/conversation.md)。无需数据库迁移。在[搜索测试](../../tests/test_flow_search.py)和[历史测试](../../tests/test_flow_history.py)覆盖上述示例、无效分配、历史来源变化及管理查询兼容性。

## 取舍

仓库级白名单会同时扩大调用方和目标的范围。按 Flow ID 列举双方可以单独撤销某个目标，并保留其他授权。沿用控制端静态配置需要管理员在变更后重启服务。仅在 Worker 过滤结果无法约束计数和分页上界，也无法阻止通过已知 ID 直接读取历史。
