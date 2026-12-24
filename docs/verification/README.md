# 本地验证与打包

在仓库根目录运行以下检查。完整 Python 测试需要 Git、jj 和独立的测试 PostgreSQL，数据库用户要能创建和删除 schema；不要使用生产库。恢复工具的测试需要本机 TCP 回环地址，不能只用 Unix socket。下面使用仓库 Compose 的开发数据库。

```bash
uv sync --locked --dev
uv run ruff check app tests
uv run mypy app tests
docker compose up -d postgres
AGENTFLOW_TEST_DATABASE_URL=postgresql://agentflow:agentflow@127.0.0.1:5432/agentflow uv run pytest
```

pytest 和 CI 进程重连检查固定 Worker CPU 可用比例为 50%。在目标环境运行 `uv run python -m benchmarks.worker_cpu --samples 20` 测量真实采样耗时。输出按主机或 cgroup 路径列出次数、中位数和 P95，读数无效时以错误退出。

每个 pytest 进程在首次使用 PostgreSQL 时初始化一个独立的 schema。普通测试共用表结构，每例开始前清空业务表、重置所属序列并恢复默认设置。清理时，CI 的临时 PostgreSQL 超级用户在独占锁和事务内暂时停用普通触发器，删除测试行并重置序列，以减少重建索引的开销。普通账号使用 `TRUNCATE … RESTART IDENTITY`，无需提升权限。[清理回归测试](../../tests/test_store.py)在 CI 中使用独立临时 schema 和临时无登录权限角色验证两种路径。普通账号运行时只验证截断路径。测试执行时触发器正常工作，结束后从独立连接校验 Flow 账本。需要空 schema 或修改表、视图、索引等数据库结构的测试必须标注 `@pytest.mark.isolated_schema`。这些用例的 `postgresql_url` 指向独立空 schema，使用 `store` 夹具时会在其中初始化表结构。

未设置 `AGENTFLOW_TEST_DATABASE_URL` 时，数据库用例会跳过。本地 pytest 默认运行全量；[CI](../../.github/workflows/ci.yml) 将 pytest 按模块分成两片并行运行，用 testmon 缓存选择受影响的测试。缓存失效或手动触发时运行全量；路径判断、包边界、已安装 Worker CLI 和进程重连检查在第一片中运行，不依赖 testmon 选例。每次 pytest 调用在日志末尾列出最慢的 20 个阶段，区分夹具准备（setup）、用例执行（call）和清理（teardown）。

[路径判断](../../.github/workflows/scope.yml)只把 `docs/**`、根目录 `README.md` 和 `CHANGELOG.md` 视作文档。纯文档 PR 只做路径判断。混合 PR 按非文档路径选择前后端检查。合入 main 后一律运行完整测试、打包和镜像发布。路径不可用时运行全部检查。可用[路径测试](../../tests/test_ci_scope.py)验证两类事件。手动运行和版本标签不受文档过滤影响。

CI 浏览器测试通过 Vite 开发服务器拦截源码模块以模拟加载故障，使用 Playwright 的 Chromium Headless Shell。生产构建和类型检查由 Build 任务中的 `scripts/build_console.py` 执行。只有 pytest 使用的临时 PostgreSQL 容器挂载 2 GiB 的 tmpfs，恢复验证和部署配置保持不变。

## 构建带控制台的发行包

先用 Node 24 构建控制台，再从仓库根目录打包。安装构建好的发行包后，serve 不需要 Node。

```bash
uv run python scripts/build_console.py
uv build --no-sources
uv run agentflow --help
```

前端单测、开发服务器和生产预览见[控制台开发](../../app/controler/web/README.md)。

## 自动化与真实环境验收

数据库测试验证事务、并发和重启恢复；外部 GitHub、编码 CLI 或模型调用使用替身。bub 契约测试连接本机模拟 provider，不验证真实模型或账号权限。部署后的 Issue → PR → 审核 → 合并须单独按[真实闭环验收](m5-live-e2e.md)执行。历史验收结果见[实施记录](../plan/README.md)。
