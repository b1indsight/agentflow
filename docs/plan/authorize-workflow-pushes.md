# 按仓库授权 AgentFlow 推送 GitHub 工作流

**目标**　让管理员明确授权的仓库能在编码任务中用常规 Git 或 jj 推送 `.github/workflows/`。默认保留单仓库的普通代码推送能力。此次不代推已有提交，不改变 PR、分支保护或宿主机的 `gh-bot`。

## 1. 初始方案

### 验收示例（拟验证）

假设安装 `42` 已获 `octo/repo` 的 Contents 和 Workflows 写权限，分支允许推送。管理员在 Control 的部署环境中配置下列名单并重启 Control。

```sh
export AGENTFLOW_WORKFLOW_PUSH_REPOSITORIES='42:octo/repo'
```

用两个独立的测试工作区分别准备包含 `.github/workflows/ci.yml` 变更的提交。派发编码任务后，在对应工作区任选其一执行。

```sh
# Git checkout
git push origin HEAD:refs/heads/fix/ci
# jj workspace with the fix/ci bookmark at the proposed commit
jj git push --remote origin --bookmark fix/ci
```

当前[签发入口](../../app/github/apps.py#L158)只申请并接受 `contents: write` 和可选的 `metadata: read`。单独批准 App 的新权限后，GitHub 仍会拒绝工作流变更。预期两种方式都能使远端分支指向目标提交，令牌到期后恢复会话再推送也能成功。

| 条件 | 预期结果 |
| --- | --- |
| 名单为空、另一安装或同名的其他仓库 | 只申请普通凭据。普通提交可推，工作流变更受限，提示核对管理员配置和安装授权。 |
| 名单命中，安装尚未获批，GitHub 拒绝增权申请 | 独立申请并校验普通凭据。普通提交仍可推，Control 记录降级原因。 |
| 返回其他仓库、多仓库、缺少请求的权限或夹带额外权限 | 拒绝交付该凭据，签发失败，不把异常响应当作普通授权。 |
| 续签时授权已移除，或任务已停止、过期、改派 | 仍有效的编码任务只取得普通凭据。失去执行权的任务拿不到新凭据。 |

### 跨模块契约与行为

**授权由 Control 决定。** [ServerSettings](../../app/controler/config.py) 新增默认空的逗号分隔名单，每项为正整数安装 ID 和完整 `owner/repo`，仓库名按 GitHub 的大小写规则精确匹配。拒绝通配符、前缀和非法配置。仓库转移、改名或重建时管理员须复核名单，尤其要防止旧名称被复用。该授权覆盖匹配仓库的所有代码任务，管理员应先核对谁能触发这些任务。

[派发](../../app/controler/workflow/coordinator.py#L338)从已绑定的 Flow 获取安装和仓库，仅首轮编码和代码修订（`CodingTask.purpose == "code"`）有资格申请。工作区初始化（`JobKind.INITIAL`）、只回答问题和其他作业保持原权限。[续签范围](../../app/persistence/assignments.py#L443)增加从持久化作业读取的编码用途，签发和交付前均检查。保留现有租约、Attempt、worker、连接代次、停止状态和工作区绑定检查。[worker 请求](../../app/worker/runtime.py#L464)不能指定仓库、用途或权限。

```python
# Proposed Control and GitHub client interfaces
async def issue_push_secret(installation_id: int, repository: str, *, purpose: CodingPurpose | None) -> PushCapability: ...
async def create_push_capability(full_name: str, *, workflows: bool = False) -> PushCapability: ...
```

**签发与校验使用同一权限集合。** 初次签发和续签都通过 `issue_push_secret` 按当前配置判定。每次[创建安装令牌](https://docs.github.com/en/rest/apps/apps#create-an-installation-access-token-for-an-app)都指定 `repositories=[name]` 和 `contents: write`，仅获准时加 `workflows: write`。返回仓库必须恰为目标全名，权限必须与请求一致，仅允许隐式附带 `metadata: read`。检查原始权限字段，避免[现有过滤](../../app/github/apps.py#L38)丢弃未知权限值。保留 bot 身份、有效期、凭据脱敏及独立的 skills 只读边界。

仅在增权的令牌创建请求被 GitHub 拒绝（非限流的权限 403 或校验 422）时，用相同安装和仓库重试一次普通签发。记录仓库、错误类别和降级结果，不推断具体拒绝原因。普通签发也失败则沿用失败路径。身份错误、异常返回、限流、超时和其他服务故障均不触发降级。

**诊断和恢复。** [worker](../../app/worker/execution/executor.py#L405) 继续让 Git、jj、`gh` 和远端校验共用本次凭据。Agent 自行运行推送命令，worker 无法直接捕获每次推送的标准错误。首轮、修订和恢复会话的指引都要求遇到 GitHub 明确拒绝工作流文件时保留提交，向用户报告受限路径，并提示核对 `AGENTFLOW_WORKFLOW_PUSH_REPOSITORIES`、[安装的 Workflows 写权限](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/choosing-permissions-for-a-github-app#choosing-permissions-for-git-access)及凭据签发时间。其他 403 不据此归因。诊断不包含令牌、认证头或原始响应。

部署后，安装方批准权限，管理员加载名单。已签发令牌的权限不变，撤销配置也不会即时吊销旧令牌。失败的 Flow 在原 Attempt 重试，等待输入或已有开放 PR 的 Flow 在原工作区继续编码，下一次派发重新签发。运行中的进程不会热替换环境，仍有效的任务可在过期后由 worker 于回合边界换发，再恢复会话。不要自动重放推送。无需迁移数据库或修改远程协议。

**验证范围。** 扩展[签发测试](../../tests/test_github_client.py#L426)覆盖请求参数、权限矩阵、仓库边界和拒绝降级。用[续签测试](../../tests/test_push_credential_renewal.py)覆盖派发与续签策略一致、用途隔离、撤权和签发期间停止。用假签发端和测试远端核对[子进程环境](../../tests/test_worker_github_environment.py)、推送、恢复与脱敏诊断，区分模拟验收和真实 GitHub 验证。实现时同步更新[权限架构](../architecture/github-app.md)、[部署配置](../deployment/README.md)、[首次交付](../feature-walkthroughs/first-delivery.md)与[继续执行](../feature-walkthroughs/continuation.md)。

### 未采用的方案

- 只更新 App 安装或修改宿主机脚本，无法改变 Control 明确收窄的令牌权限。省略权限参数或统一申请 Workflows 会扩大无关任务的权限。
- 让 worker 按任务文本或变更路径自行申请权限，会让不受信任的输入决定授权。按任务逐条审批更细，但需要额外的可信审批入口和持久化记录。本次接受仓库内全部编码任务共享授权这一取舍。
- 在凭据中增加权限状态能让 worker 提供更具体的提示，但需要协调升级严格校验的协议。本次通过 GitHub 拒绝信息和 Control 的降级记录排查，不改变凭据格式。

## 2. PR 变更时间线

### 001 由 GitHub App 安装授权决定共享推送凭据的权限（拟议修订）

按评审意见，取消[初始方案](#1-初始方案)中的 Control 名单和任务用途筛选。以下约定取代原方案中涉及这两项限制的配置、接口、验收及排障步骤。

**验收示例。** 安装 `42` 已获 `octo/repo` 的 Contents 和 Workflows 写权限，无需配置 `AGENTFLOW_WORKFLOW_PUSH_REPOSITORIES`。首次派发和到期续签都使用现有调用。

```python
capability = await github.installation(42).create_push_capability("octo/repo")
```

预期请求只包含仓库 `repo` 和权限 `{"contents": "write", "workflows": "write"}`。用[初始示例](#验收示例拟验证)中的 Git 和 jj 命令推送，远端应指向包含工作流变更的目标提交。换用只有 Contents 写权限的安装，验证普通提交仍能推送。若 GitHub 明确拒绝工作流变更，保留本地提交，提示核对 App 的 Workflows 写权限、安装方审批及当前凭据是否已换发。

**跨模块契约。** 直接修改 [Installation.create_push_capability](../../app/github/apps.py#L158) 的权限申请和返回值校验。[首次派发](../../app/controler/workflow/coordinator.py#L338)和[续签](../../app/controler/runtime.py#L149)沿用相同入口，方法签名、续签范围、执行权检查和 worker 协议均不变。每次只接受目标仓库及本次请求的权限，可附带隐式 `metadata: read`。仅当增权请求收到非限流的权限 403 或校验 422 时，单独申请一次同仓库的 `contents: write` 并严格校验，记录脱敏诊断。成功响应缺权、越权或仓库不符均拒绝交付。

部署后，已有 Flow 在原工作区继续或重试编码时获取新凭据。运行中的任务沿用现有凭据，过期后按原流程续签。验证安装权限在两次签发之间变化时，新凭据反映最新授权，停止或改派的任务仍无法取得新凭据。

**取舍。** 省去第二套授权配置和跨模块用途传递。安装方批准后，该安装下所有原本接收推送凭据的任务都能获得各自仓库的 Workflows 写权限，包括工作区初始化和仅答复任务。管理员若需缩小覆盖范围，应限制 GitHub App 安装可访问的仓库。[只读克隆凭据](../../app/github/apps.py#L106)和原本不接收推送凭据的作业不变。

### 002 共享签发与权限不足时的处理（已实现）

按[修订 001](#001-由-github-app-安装授权决定共享推送凭据的权限拟议修订)在共享签发入口请求两项写权限，核对原始授权，拒绝异常响应。安装拒绝增权时为同仓库单独申请普通凭据。派发、续签和 worker 协议保持不变。编码和恢复会话增加工作流推送受限时的排障指引。见[权限边界](../architecture/github-app.md#a1-认证链)和[已有 Flow 的换发步骤](../feature-walkthroughs/continuation.md#作业失败目标没变在本轮重试)。
