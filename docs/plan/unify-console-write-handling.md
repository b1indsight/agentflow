# 统一控制台 HTTP 写请求处理

## 目标

让控制台所有写入口按相同顺序检查来源和媒体类型，复用数据库命令执行和已知领域错误的 HTTP 转换。保留路径、请求模型、成功响应、业务拒绝和鉴权规则。唯一待确认的兼容性例外是多个校验同时失败时，六个 Flow POST 优先返回来源或媒体类型错误。

## 方案

### 验收示例

使用已登录所有者的测试客户端和有效 Flow ID。下例刻意提交重试模型不接受的字段或媒体类型，所有请求都应在调用业务服务前结束。

```python
path = f"/api/flows/{flow_id}/retry"
invalid = {"force": True}
foreign = headers | {"Origin": "https://other.test", "Sec-Fetch-Site": "cross-site"}
plain = headers | {"Content-Type": "text/plain"}

response = client.post(path, headers=foreign, json=invalid)
assert response.status_code == 403
assert response.json() == {"detail": "cross_origin_request"}

response = client.post(path, headers=plain, content="{}")
assert response.status_code == 415
assert response.json() == {"detail": "json_required"}

assert client.post(path, headers=headers, json=invalid).status_code == 422
```

前两例当前均会先触发 422。[现有命令测试](../../tests/test_console_api.py#L1114)明确要求 archive、resume 和 retry 的纯文本请求返回 422。采用依赖后应将该断言改为 415 并检查错误体，保留合法媒体类型下的字段错误断言。若必须逐请求保留旧状态码，就无法同时满足这项优先级要求。

对六个 POST 和各设置 PUT 覆盖同样的拒绝顺序，包括跨源且媒体类型错误时优先 403。验证拒绝后无 GitHub 校验、命令写入、作业或同步请求。保留未认证 401、非所有者 403、代理转发与同源 Fetch Metadata 的用例。FastAPI 可能在求解依赖前解析 JSON，语法损坏的 JSON 仍沿用框架的 422，不承诺被来源检查覆盖。

### 接口与职责

[控制台客户端](../../app/controler/web/api.ts)继续以 JSON 提交请求。[HTTP 入口](../../app/controler/http/api.py)保留所有者依赖和统一响应处理。[控制台路由](../../app/controler/http/console.py)沿用设置 PUT 的路由依赖，覆盖创建、归档、归档预览、恢复、重试、追加任务，移除函数体内的手工检查。保留隐藏的 PUT /api/settings 和 /api/settings/values 下三个具体键的独立模型。GET 和事件流不挂写依赖。

HTTP 层统一将同步命令交给 `runtime.console.db`，按命令原有类型返回结果。恢复与重试复用加载 Flow、执行动作、读取详情的流程。创建和追加保留所有者身份与请求标识的生成方式。追加和预览沿用服务按 ID 作出的判断，避免新增 Flow 预查改变错误优先级。事务、并发控制、幂等性和状态转换仍由服务及存储层负责。遵循[模块边界](../architecture/components.md)和[依赖测试](../../tests/test_boundaries.py)，不引入 `app.worker`，不修改前端、服务、存储或其他 Flow 负责的模块。

在控制台命令边界集中转换已知拒绝，继续由全局处理器输出 `{"detail": code}` 和 `Cache-Control: no-store`。原有 `ConsoleFailure`、只读和配额异常直接传播，后两者仍为 409。数据库故障沿用原处理器。仅在原先识别业务拒绝的调用处转换普通 `ValueError`，避免把查询详情、组装响应等意外失败改成业务错误。

| 操作 | 保留的结果和顺序 |
| --- | --- |
| 创建 | 先只读核验 GitHub 仓库和可选 Issue，再原子写入输入和 INITIAL。归档仓库和创建冲突分别为 409 `repository_archived`、`flow_conflict`。成功为 201 `FlowDetail`。 |
| 归档与预览 | 单项返回 200 `FlowDetail`，确认后代范围后批量返回 200 `ArchiveBatch`。归档拒绝按是否包含后代区分 409 `archive_scope_changed` 与 `archive_rejected`。预览返回 200 `ArchivePreview` 或 409 `archive_scope_unavailable`。 |
| 恢复、重试、追加 | 成功为 200 `FlowDetail`。恢复拒绝为 409 `resume_rejected`，重试未改变状态为 409 `retry_no_change`。先识别继承自 `ValueError` 的 `RetryRejected` 和 `AgentTaskRejected`，分别取 `error.code` 和 `str(error)`。保留原码，`flow_not_found` 为 404，其余为 409。按 ID 加载 Flow 未命中也保留 404。 |
| 设置 | `SettingsConflict` 统一为 409 `settings_conflict`。保留旧 effort 回填前的版本检查、422 `unsupported_model_effort` 和 422 `unsupported_worker_agent`。模型保存返回 200 `CodingModelSettings`，worker 更新后重读并返回 200 `WorkerAgentSettings`。 |
| 技能仓库 | 有目标时先验证安装授权并读取仓库，归档仓库为 422 `repository_archived`。选择和清空都只在落库成功后调用一次 `runtime.request_skill_sync()`，返回 200 仓库全名或 null。 |

创建和技能仓库设置共用只读 GitHub 调用的错误转换，沿用 `github_{kind.value}`。认证和权限错误为 403，未找到为 404，校验失败为 422，冲突为 409，限流为 429，其他为 503。远程失败时不进入写命令。

用[控制台 API 测试](../../tests/test_console_api.py)核对上表的状态、错误体、响应字段和副作用，重点覆盖范围变更、重试无变化、设置冲突、远程拒绝和同步时机。对照[续办与归档流程](../feature-walkthroughs/continuation.md)确认正常调用无需迁移，实施时补充校验顺序及回归用例链接。

### 未采用的方案

- 保留函数体内校验会继续让请求模型抢先拒绝纯文本和跨源无效字段，设置与 Flow 行为仍有差异。
- 在应用全局捕获 `ValueError` 无法区分归档范围、恢复和 worker 设置的不同语义，还会影响其他路由。保留少量操作特有的转换上下文可以限制捕获范围。
- 强制所有命令先加载 Flow 并返回详情会改变预览的缺失处理，还无法表达批量归档和设置响应。
