# 按平台和可用资源调度 Flow

## 目标

首次分配编码工作区时，控制器根据 Flow 需求和各 worker 当前余量选择机器。用户能从调度状态看到需求等级、候选分数或等待原因。保留已有工作区、并发配额、编码后端限制和独立推理通道。本次不迁移运行中的任务，也不提供操作系统级资源隔离。

## 方案

### 验收示例

在同一仓库准备三个在线 worker，各有一个空闲工作区且编码后端兼容。提交“在 Linux x86_64 上使用 CUDA 跑完整训练验证，至少需要 12 GiB 显存”。A 是高配 macOS，B 是 Linux x86_64 且 CUDA 单卡空闲 14 GiB，C 与 B 平台相同但单卡只剩 4 GiB。B 和 C 的 CPU、内存和磁盘余量均达到大档目标。队列里只有该初始编码任务。

三个连接已注册。首次调度先向现有推理队列提交一次需求评估。即使 A 先轮询，也不能在评估等待期间领取该初始任务。此时没有工作区绑定，重复扫描不会产生第二个逻辑请求。验收时让推理 worker 返回以下 JSON。

```json
{
  "hard_constraints": {
    "os": "linux",
    "arch": "x86_64",
    "gpu_backend": "cuda"
  },
  "tier": "large",
  "evidence": ["Linux x86_64", "CUDA"]
}
```

若输入仅为“修改 README 中的错别字”，预期返回 `{"hard_constraints": {}, "tier": "small", "evidence": []}`，无需限定平台。对上面的训练任务，结果通过校验后再调用现有领取接口。

```python
scheduler = JobSchedulingService(store.database)
assert scheduler.assign_job("A", "token-a", "epoch-a") is None
assert scheduler.assign_job("C", "token-c", "epoch-c") is None
job = scheduler.assign_job("B", "token-b", "epoch-b")
assert job is not None and job.flow_id == flow_id
```

A 因平台不符被排除。B 的分数高于 C，即使 C 先轮询也由 B 领取。若 B 降至 2 GiB，C 以 81.25 分胜出。即使任务描述写了 12 GiB，数值也只影响等级估计，不保证最低显存。另用两个均符合条件的 Linux worker 验证评分，其他条件相同时，CPU 和 RAM 余量更高者即使后轮询也赢得大任务。交换余量后，新任务的选择随之反转，已绑定的续跑仍回原工作区。

### 跨模块接口与行为

**资源上报。** Worker 采集执行环境可见的容量和余量，考虑容器限制及工作区所在卷。注册时发送完整快照，连接期间每 15 秒独立刷新一次，包括空闲期。采集在连接事件循环外执行。协议拟增加以下字段和消息。

```text
Register.resources?: ResourceSnapshot
ResourceUpdate(resources: ResourceSnapshot)
ResourceSnapshot(os, arch, cpu_cores, available_cores, ram_bytes, available_ram_bytes,
                 disk_bytes, free_disk_bytes, gpus[{backend, vram_bytes, free_vram_bytes}])
```

统一 OS、架构和 GPU 后端枚举。未知指标留空，空 GPU 列表表示确认无设备。协议限制设备数并拒绝负数、非有限值及超过容量的余量。控制器先升级，兼容旧 worker 缺字段。持久层在 worker 主记录保存最新快照和接收时间，仅接受当前连接代次，重连清空旧值。动态数据超过 45 秒视为未知，平台在当前连接内有效。资源更新不续租任务。Linux cgroup v2 以 cpu.max 和 CPU 亲和性约束核数，用 cpu.stat 中 usage_usec 的增量估算已用核数，用 memory.max 和 memory.current 约束内存。磁盘继续取工作区所在卷。

**首次调度前的需求推理。** 工作流在启动依赖满足、INITIAL 尚未绑定时，先通过 `JobInference(database, flow_id=flow.id, initial_id=initial.id).infer(task)` 提交一个带输出模式、限时 30 秒的 InferenceTask。沿用现有推理槽、持久化、重试和取消。收到 InferencePending 时让出当前任务，继续处理其他 Flow。参照 ASK，通过来源 INITIAL 和 placement 键唯一关联推理任务。推理结算通知触发读取结果，写入评估后唤醒领取，定时扫描补偿漏掉的通知。评估完成或降级前禁止领取该 INITIAL。推理任务自身不经过这道检查。初始化后的 ASK 继续负责命名和技能选择。

直接输入使用 Flow 的任务文本。没有直接输入的 Issue 在绑定前读取标题和正文，沿用准备阶段的读取错误处理，读取失败不能当成无约束。冻结本次评估输入，按初始任务和策略版本生成稳定请求标识，重复扫描复用同一请求。仅将结果写回对应的当前 Attempt 和未绑定的 INITIAL。取消或已降级后忽略迟到结果。首次资源评估、ASK 和编码共用同一份标题与正文快照。在排队且已评估、未绑定工作区时，手动重试在工作流锁内结束原 INITIAL 并使用原任务载荷创建新的 INITIAL，重新读取输入并按现有流程评估。评估后编辑 Issue 不改变本次执行。未经过资源评估且无快照的任务保留原来的读取路径。

```text
SchedulingDemand(hard_constraints: HardConstraints, tier: small | medium | large,
                 evidence: list[str])
HardConstraints(os: any | linux | macos | windows,
                arch: any | x86_64 | arm64,
                gpu_backend: any | required | cuda | rocm | metal)
```

系统、架构和 GPU 各自独立选取，缺省为 `any`，表示不限制。`required` 表示必须有 GPU，后端不限。模型仅对明确要求提供限制并引用原文。控制器校验枚举与引文是否存在，无法保证模型理解正确。资源数值只由等级决定。读取历史评估时忽略旧数值门槛，旧显存要求仍表示需要 GPU。等待评估时跳过此任务，其他任务可继续。无推理能力、输出不合法或等待超过 30 秒时，按无平台限制的中档评分并标记降级。未能识别的自然语言约束无法保证执行，状态中展示实际采用的条件。

**领取与评分。** JobCoordinator 与独立推理槽按连接调用 JobSchedulingService.assign_job。服务管理事务及领取顺序，先锁 Worker，再锁 Flow 和 Job。AssignmentStore 负责 SQL、快照解码、行锁和绑定写入。领域包 app/domain/scheduling 根据快照汇总预留、判断资格和比较候选，控制台与等待检测也复用同一算法。首次领取与锁内复查分别读取快照，沿用仓库、连接、排空、配额、执行上限和后端检查。要求的平台与 GPU 必须匹配，显存按单个兼容设备的最大余量评分。工作区供给继续支持尚未准备好仓库的机器。已绑定任务沿用原路径。

领域策略以当前可用核数、RAM、磁盘及需要时的显存计算 0 到 100 的匹配分。小、中、大档的初始目标分别为 2/4/8 核、4/8/16 GiB RAM、10/20/40 GiB 磁盘，GPU 任务另计 4/8/16 GiB 显存。各项达到等级目标即得满分，按余量占比封顶后等权平均，未知项计零。正余量无需达到等级目标，所需资源中任意一项新鲜实测值为零则等待。每次查询按 Worker 汇总一次预留并复用已验证的快照，锁内复查独立计算。相同分数优先执行槽占用率较低者，再按 worker ID 稳定排序。小任务达到目标后无需追逐更大容量。全部缺少快照且没有硬条件时保留旧领取顺序。

当前连接只能领取自己胜出的最早任务。锁定 Flow 后复查资格和排名，再沿用现有绑定和领取事务。Worker 在每次周期采样前记录正在执行的调用 ID（最多 1024 个）。首次绑定后仍占用执行槽的任务若未出现在快照中，按等级扣除预算，剩余不足下一任务目标时等待同步。覆盖执行的快照过期或所需资源有一项实测为零时也等待。旧 Worker 未携带调用 ID 时，未确认的预留最迟在执行槽释放时解除。设置 CUDA_VISIBLE_DEVICES 时，采集器仅上报驱动可见且能按 UUID 匹配显存的卡。连接失效或不再可领时重新排名。调度状态与领取共用条件和评分，区分评估中、平台不符、资源未知、余量不足及原有阻塞原因。候选分数按查询计算，绑定时间沿用 `flow_executions.bound_at`。

**存储与升级。** 仅给 workers 添加可空的 resources 和 resources_at。jobs 沿用原有列，INITIAL 的 `payload.placement` 保存 content、demand 和 degraded。创建新的 INITIAL 时清除旧评估。若曾部署带 assessment 或 demand 列的预发布版，停用旧控制端后升级。启动迁移只给缺少 placement 的 INITIAL 复制原评估，保留旧列和其他载荷字段。

实施时更新[组件边界](../architecture/components.md)和[首次交付流程](../feature-walkthroughs/first-delivery.md)，关联上述示例的回归测试，覆盖旧协议、过期及旧连接更新、推理降级、竞争领取、配额和续跑。

### 取舍

- 只看注册容量会把已被其他进程占满的机器当作空闲机器，因此接受周期采样开销和短暂滞后。
- 只在单个 worker 内调整队列顺序仍由轮询先后决定归属，因此接受在领取事务内比较候选的查询成本。推理和采集均在事务外完成。
- 直接让模型挑机器会让结果依赖过时的负载信息。模型只估计任务需求，控制器使用新鲜快照重新打分。等级目标需要根据实际工作负载校准。
