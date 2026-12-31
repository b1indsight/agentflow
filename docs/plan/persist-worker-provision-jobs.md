# 持久化 Worker 工作区容量请求

让控制端能追踪每次 `worker.provision` 的分配、恢复和终态。只处理容量请求，保留现有 Worker RPC 和库存授权规则。

## 验收示例

创建仓库尚无工作区的 Flow。执行型 Worker 注册并完成库存上报后，轮询产生定向的 `worker_provision` Job，领取前为 queued，发送时为 running。即使 initial 仍在排队，Worker 也能收到容量请求。成功回执使任务进入 done，只有真实库存能供 initial 领取。

断线后重新领取同一任务，旧连接的回执无效。若库存已满、需求消失或目标变化，旧请求不能发出。超时和文件系统错误进入 failed，30 秒后按当前需求再试。其他仓库仍能获得请求。参见[恢复演练](../feature-walkthroughs/recovery.md)。

## 模块与兼容性

- AssignmentStore 计算仓库绝对目标，ProvisionStore 对照当前需求整理队列，并在领取时复核。WorkerJobStore 统一定向写入、分配、回执和断线重排。WorkerStore 在连接生命周期锁内发起恢复。
- WorkspaceProvisioning 保留连接内的超时、退避和按仓库并发限制。调用 ID 同时标识分配，回执必须匹配目标 Worker、当前连接代次和运行中的分配。
- 新库和已有 v3 库都更新 jobs 类型约束，并限制每个 Worker 和仓库最多一个活跃容量任务。保留旧任务和 Worker 的存储及协议，见[存储架构](../architecture/worker-storage.md)。

## 取舍

把容量请求放入 Flow 头部队列会使其等待依赖该容量的 initial。采用独立轮询和定向任务，代价是领取时多一次需求查询。仅保存连接内请求会在控制端重启时丢失分配记录。
