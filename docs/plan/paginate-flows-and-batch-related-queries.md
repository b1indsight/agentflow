# 按页列出 Flow，一次读取当前执行与交付摘要

运行 `agentflow flows` 时，[FlowStore](../../app/persistence/flows.py#L536) 会把所有匹配的 Flow 连同任务正文读进内存。[CLI](../../app/cli.py#L149) 再逐行读取当前 Attempt 和交付。排除数据库初始化，列出 N 条记录需要 1 + 2N 次查询。目标是默认只显示最新 50 条，每页一次业务查询，客户端内存和输出行数受页大小限制。

## 验收示例

假设库中只有以下四条 Flow。105 的旧 Attempt 有 PR#7，当前 Attempt 已修订两次且尚未交付。104 已归档，103 和 101 仍活跃。

| ID | 目标 | 状态 | 当前 PR | 修订次数 |
| --- | --- | --- | --- | --- |
| 105 | acme/app#9 | running | 无 | 2 |
| 104 | acme/app#8 | archived，历史只读 | 18 | 1 |
| 103 | acme/lib | queued | 无 | 0 |
| 101 | acme/app#6 | review | 16 | 3 |

以下是拟议用法与预期结果。现有命令没有分页选项，直接运行会打印全部四条。

```sh
uv run agentflow flows --active --limit 2
uv run agentflow flows --active --limit 2 --before-id 103
uv run agentflow flows --limit 2
```

- 第一条命令的标准输出如下。标准错误单独提示下一页命令，即上面的第二条命令。

  ```text
  [105] acme/app#9 running    - cycles=2
  [103] acme/lib queued     - cycles=0
  ```

- 第二条只输出 101，包含 `PR#16 cycles=3`，不再提示翻页。两次调用之间即使新建 106，也不会挤走 101 或重复 103。
- 在原始数据上运行第三条会显示 105、104，保留 104 的 `PR#18 cycles=1 [历史只读]`，续读边界是 104。
- 恰好一整页时不提示续读。空页成功退出，没有输出。非法参数在打开数据库前由 CLI 拒绝，退出码为 2。

## 接口与职责

[命令行](../../app/cli.py) 增加 `--limit`（默认 50，范围 1–200）和 `--before-id`（可选的正 BIGINT）。每次只请求一页，沿用现有行格式。有后续数据时，将保留页大小和 `--active` 的续读命令写到标准错误。依赖完整输出处理历史的脚本需要逐页读取，以下一页提示中的 ID 继续。实现时同步更新 [README](../../README.md#L85) 和[首次交付演练](../feature-walkthroughs/first-delivery.md)，在演练中链接对应的 CLI 回归测试。

拟议的持久层接口如下，类型由 [FlowStore 所在模块](../../app/persistence/flows.py) 定义。

```python
FlowStore.list_flows(*, active_only: bool = False, limit: int = 50,
                     before_id: int | None = None) -> FlowListPage
FlowListPage(items: list[FlowListItem], next_before_id: int | None)
FlowListItem(id: int, repo: str, issue_number: int | None, state: FlowState,
             history_only: bool, revision_cycles: int, pr_number: int | None)
FlowStore.iter_flow_ids() -> Iterator[int]
```

- **列表读取由 FlowStore 负责。** 校验范围，先按 `--active` 排除归档行并应用排他上界 `id < before_id`，按 ID 降序最多取 `limit + 1` 行。仅当多出一行时才返回最后一条展示记录的 ID 供续读。每页反映该次查询时的状态，跨页期间归档或恢复会改变活跃集合。
- **关联数据来自同一次查询。** 按 [Flow 所选 Attempt 的归属约束](../../app/persistence/schema.py#L72) 同时匹配 Flow ID 和 `current_attempt_id`，只投影摘要所需列。沿用[当前交付语义](../../app/persistence/flows.py#L170)，没有交付分支或 PR 号时显示 `-`。缺少必需的当前 Attempt 应报错，避免静默漏行。去掉列表循环内两次单行读取，保留详情等调用方的单条读取接口。无需修改表结构、控制台或 MCP 搜索。
- **全量校验独立枚举 ID。** [`flow verify`](../../app/cli.py#L449) 省略 ID 时，由持久层在开始时取得最大 ID，按 ID 升序分批读到该上界。CLI 逐个校验，去掉全量 Flow 加载和内存排序。保留[账本校验](../architecture/flow-ledger.md#查看历史和校验当前行)的单 ID 路径、跳过历史只读、汇总和退出码。上界防止持续新增拖长校验，不提供跨批次事务快照。
- **迁移内部调用方。** 移除返回全部 `list[Flow]` 的旧契约。测试按意图读取页内摘要或完整 ID 集合，需验证[任务正文](../../tests/test_workflow_transactions.py#L193)时按 ID 读取详情。实现时在[组件说明](../architecture/components.md)和账本校验文档中说明两条读取路径。

## 性能与回归验收

- 在同一 PostgreSQL 环境对比改动前后相同数据集，分别使用 50 和 5,000 条历史记录，记录业务 SQL 次数、输出行数与客户端峰值内存。默认首屏均应只输出 50 行。用查询计数覆盖 1 条和满页，确认每页一次查询、最多返回 `limit + 1` 行，无全表计数或正文传输。另查归档占多数时的活跃页执行计划，区分数据库扫描量和客户端返回量。
- 覆盖示例、边界值、无间断翻完有 ID 空洞的多页，以及跨批次校验。让最后一批包含账本差异，确认全量校验仍报告该差异并非零退出。

## 取舍

- 在 Python 切片仍会先加载全部正文，分批后自动打印所有页也无法限制一次调用的输出。选择默认分页，代价是全量脚本要显式续读。
- 页码加偏移量需要跳过前面的记录，期间插入新 Flow 还可能重复上一页末行。按 ID 续读可沿用现有排序，代价是不能直接跳到任意页码。
- 分开批量读取 Attempt 与交付也能消除逐行查询，但[两组字段同在 attempts 表](../../app/persistence/schema.py#L42)。一次关联即可保证同一行的修订次数与 PR 对应同一轮执行，也省去额外往返。
