# 共享技能更新了，为什么两个任务看到的说明不同？

给 CSV 导出任务安装日期规范时，Worker 本机已有版本 A，正在下载 B。决定新任务使用哪个版本的时间点是安装时取得快照。要查具体文件，按[技能走查](../feature-walkthroughs/workspace-skills.md)核对工作区链接。

## 用三次发布判断版本

| 时刻 | 新任务使用的快照 | 已安装 A 的任务 |
| --- | --- | --- |
| B 仍在下载 | 立即使用 A | 继续使用 A |
| B 成功发布，下一次刷新失败 | 使用 B | 继续使用 A |
| C 已成功发布 | 使用 C | 继续使用 A，直到解除引用 |

[控制端](../../app/controler/workers/skills.py)下发来源，[SkillService](../../app/worker/workspace/skill.py)在后台同步。`acquire` 只查当前来源本机已发布的版本。首次同步还没完成且无可用快照时，安装需要等待。首次同步失败应检查来源与访问权限，不能拿别的仓库的旧版本顶替。

清理旧快照时要保留最近发布的版本、安装过程中取得的版本和工作区仍引用的版本。遇到版本与预期不符，先看这台 Worker 的同步结果，再查具体任务的固定版本。

## 哪些技能出现在工作区

1. `initial` 安装常驻技能。共享技能可在 `SKILL.md` 的 YAML 头部声明如下字段。

```yaml
metadata:
  always_on: "true"
```

2. `ask` 通过 `optional_candidates` 获取可选项。选择结果必须对应这次展示的候选集合。同步期间迟到的回复不能改用新列表解释。
3. `link_selected` 链接选中的可选项。`coding` 使用已固定的技能。项目已有的同名文件或链接由项目管理，Worker 不能覆盖它们。

只用工作区里是否存在同名目录，无法判断它来自项目还是共享仓库。检查链接目标与所指版本，尤其是在本地装有个人技能时。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_workspace_skills.py tests/test_worker_workspaces.py tests/test_remote_e2e.py
```

核对同步未完成时能否使用旧版、首次同步失败时是否停止准备、选中项是否来自展示时的快照，以及新版本发布后旧任务的链接是否保持不变。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/workspace-skills.md)
