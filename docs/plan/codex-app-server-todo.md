# Codex App Server 迁移清单

`codex` 后端已直接切换到 `codex app-server`（每次执行单独启动一个 stdio 进程），取代原有 `codex exec` 驱动；历史试点期留下的 `codex-app-server` 数据库记录、环境配置与协议载荷会在升级和入口校验时自动归并到 `codex`。以下按建议实施顺序排列，完成验收后再勾选。

## 已完成的基础能力

- [x] 直接以 `codex app-server` 取代旧 `codex exec` 作为 `codex` 后端实现，自动迁移并兼容旧 `codex-app-server` 记录、配置、模型设置与滚动升级消息。
- [x] 对齐原 CLI 执行与诊断能力（[app_server.py](../../app/worker/agents/codex/app_server.py)、[codex/__init__.py](../../app/worker/agents/codex/__init__.py)）：支持新建、恢复（含沿用首轮模型/推理强度）、图片、模型、推理强度、输出 Schema、按次授权 MCP、进程组取消回收、管道溢出保会话、敏感信息脱敏、错误 `stderr` 回传，以及在 `initialize` 屏蔽冗余流式 delta 通知。
- [x] 区分启动失败、轮次已提交后断线和最终结果丢失；仅在 `turn/start` 发送前可证明未执行时有限重试一次，已提交后断线保留会话 ID 且不盲目重跑。
- [x] 将 [Worker 镜像](../../Dockerfile)的 Codex 默认版本从 0.153.4 升至 0.178.0。

## P0 · 扩大试用前验证稳定性

- [ ] 在 Linux amd64 构建 Worker 镜像，确认实际版本。用 10 个全新 `CODEX_HOME` 各跑 8 路并发，再用同一目录复跑，检查 SQLite 初始化错误和残留进程。
- [ ] 验证是否需要单进程预热。若仍有初始化竞争，在接收并发任务前完成一次握手，验证失败时能明确报告原因。
- [ ] 补做数小时运行和 Worker 重启回归，核对每次交付只执行一次。
- [ ] 允许[创建子任务](../../app/controler/workers/flow/service.py)时明确指定后端，未指定且匹配不同厂商的同名模型时给出可操作的提示。

## P1 · 支持执行中交互和工具扩展

- [ ] 用 `developerInstructions` 分离平台规则与用户需求，验证新建和恢复时均使用当前规则。
- [ ] 为 `baseInstructions` 提供可选覆盖，未配置时保留 Codex 原有基础指令。
- [ ] 试点 `dynamicTools`，按任务注册允许使用的工具，恢复时重新核对授权。
- [ ] 处理 `item/tool/call`，复用 Worker 的鉴权和去重逻辑，覆盖工具失败、超时和取消。
- [ ] 用 `turn/steer` 追加输入。验证与轮次结束同时发生时不丢失、不重复，明确区分已记录、已送达和[排队](../feature-walkthroughs/conversation.md)。
- [ ] 用 `turn/interrupt` 请求停止，收到终态后核实进程退出，超时保留强制回收。
- [ ] 将 `item/agentMessage/delta` 传到控制台，断线后用已保存的消息补齐，避免重复显示。
- [ ] 实时展示命令、工具与文件修改的开始、进度和结果，沿用敏感信息过滤。

## P2 · 权限、会话与原生查询

- [ ] 验证 Hooks 对命令、补丁及 MCP 参数的拦截和修改范围，记录超时行为，保留沙箱和服务端鉴权。
- [ ] 接入人工审批，覆盖审批人身份、权限范围、超时、拒绝及断线重连。
- [ ] 用 `thread/read`、`thread/turns/list` 和 `thread/items/list` 对照[现有历史读取](../../app/worker/agents/codex/history.py)，验证旧会话、游标、工具结果和附件。
- [ ] 用 `thread/tokenUsage/updated` 对照[现有用量统计](../../app/worker/agents/codex/usage.py)，检查恢复后累计值不重复。
- [ ] 用 `account/rateLimits/read` 查询支持的账户额度，区分未知额度和零剩余额度。
- [ ] 用 `model/list` 对照 CLI 模型目录，检查分页、可见性和推理强度。
- [ ] 评估 `thread/fork` 与 Flow 摘要分叉的适用范围，验证截点、工作区和依赖关系。
- [ ] 接入 `thread/compact/start`，验证压缩完成后可继续执行和恢复会话。

## P3 · 可选架构调整

- [ ] 测量常驻进程的启动收益与资源占用，验证跨任务凭据、工具权限、工作目录隔离及崩溃恢复。
- [ ] 评估独立 ACP 后端，列出标准协议和 Codex 专有功能的差异。

协议字段以所用版本生成的 Schema 为准。参考 [App Server 协议](https://learn.chatgpt.com/zh-Hans/docs/app-server)、[Hooks](https://learn.chatgpt.com/docs/hooks) 和 [ACP](https://agentclientprotocol.com/protocol/v1/overview)。
