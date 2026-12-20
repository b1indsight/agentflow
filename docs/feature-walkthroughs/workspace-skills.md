# 为什么工作区里只出现了部分技能？

假设团队维护写作、数据库和前端三份技能。你希望写作规范始终可用，只有涉及表结构时才加载数据库指引。先核对来源，再确认本次任务用的是哪份快照。

## 先设置来源，再创建任务

以所有者身份打开「设置 → Skill 仓库」，选择已授权的来源仓库并保存。重新打开页面，确认仓库选择仍在，其他模型设置没有改变。选择「不指定」可取消新任务的共享来源。已固定的工作区仍可能引用旧快照。

在测试仓库中准备 `database/SKILL.md`，或使用 `.agents/skills/database/SKILL.md`。文件开头可以这样写。

```yaml
---
name: database
description: 修改数据库表结构或编写迁移时使用。
---
```

将实际操作说明写在第二条分隔线后面。需要常驻的写作技能另在自己的元数据里设置 `metadata.always_on: "true"`。名称应与目录匹配。选择器依据名称和描述决定可选项，允许选择为空。

## 用工作区里的链接判断结果

在测试项目创建一项涉及改表的任务。工作区初始化后检查常驻项，准备阶段结束后再检查可选项。在项目根目录可以只读核对：

```sh
ls -la .agents/skills
git status --porcelain
```

| 观察 | 解释与下一步 |
| --- | --- |
| 写作和数据库链接都在 | 这两份说明可供读取。检查实际输出是否遵守指引。 |
| 没有数据库项 | 检查是否只有 README、目录布局是否正确、描述是否适用，以及模型是否选中了它。 |
| 出现 `invalid skill frontmatter` | 检查文件头、名称和目录是否一致。修好后再验证准备流程。 |
| 已有同名项目文件 | 保留项目原件。不要为了验证链接而删除它。 |

仅由安装器生成的链接不应出现在业务提交中。若工作区在准备时断线，重连不代表原快照已被清空。参见[技能来源与版本固定](../plan/workspace-skills.md)。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_workspace_skills.py tests/test_worker_workspaces.py
```

核对常驻项、可选项和已有同名项。快照变化后，旧选择结果不得覆盖新链接。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/workspace-skills.md)
