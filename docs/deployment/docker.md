# Docker / Compose 部署

首版支持 Linux amd64。`serve`、`worker` 是长期服务镜像；每个 worker 固定一个身份和两份
持久卷，不创建每 Flow 容器。现有根目录 `compose.yaml` 仍只用于开发数据库。

## 准备配置

在仓库根目录执行，Docker Engine 和 Compose v2 需已安装：

```sh
export AGENTFLOW_DEPLOY_DIR="$HOME/agentflow-deploy"
mkdir -p "$AGENTFLOW_DEPLOY_DIR/secrets"
chmod 700 "$AGENTFLOW_DEPLOY_DIR" "$AGENTFLOW_DEPLOY_DIR/secrets"
cp deploy/docker/serve.env.example "$AGENTFLOW_DEPLOY_DIR/serve.env"
cp deploy/docker/worker.env.example "$AGENTFLOW_DEPLOY_DIR/worker.env"
chmod 600 "$AGENTFLOW_DEPLOY_DIR/"*.env
```

编辑两个文件的占位值。serve 配置 GitHub App、Webhook secret、数据库和允许用户。
worker 只配置自身 token 和模型凭据，首次启动时按下文签发 token。
GitHub App 私钥放 `secrets/app.pem`。不要挂载个人 HOME 或 Docker socket。
模型默认可以在 worker 容器内执行命令，仅接受可信仓库。只验证连接时，在 `worker.env` 中显式设置 `AGENTFLOW_TRUSTED_HOST_EXECUTION=false`。
模型配置和权限参见[原生部署](README.md)。

使用内置开发 PostgreSQL 时，将随机数据库密码写入 `secrets/db-password`，并同步到 serve.env
的数据库 URL（特殊字符须 URL 编码）。生产可用外部 PostgreSQL，省略 database profile。

内部 worker 连接必须使用 WSS。以下证书只服务 Compose 网络名，不是公网证书：

```sh
openssl req -x509 -newkey rsa:3072 -nodes -days 90 \
  -subj /CN=worker-gateway -addext subjectAltName=DNS:worker-gateway \
  -keyout "$AGENTFLOW_DEPLOY_DIR/secrets/tls.key" \
  -out "$AGENTFLOW_DEPLOY_DIR/secrets/tls.crt"
docker compose -f deploy/docker/compose.yaml build --pull
# 保留公共根证书，否则 GitHub/模型 API TLS 验证会失败。
docker run --rm --entrypoint cat agentflow-worker:local /etc/ssl/certs/ca-certificates.crt \
  > "$AGENTFLOW_DEPLOY_DIR/secrets/ca-bundle.pem"
cat "$AGENTFLOW_DEPLOY_DIR/secrets/tls.crt" >> "$AGENTFLOW_DEPLOY_DIR/secrets/ca-bundle.pem"
chmod 444 "$AGENTFLOW_DEPLOY_DIR/secrets/"*
```

Compose 文件挂载的 secret 必须可被容器 UID 10001 读取，私有父目录限制宿主用户访问。
生产可改为受控组权限或 secret manager；不要把该目录放入 Git。证书到期前轮换 TLS key/cert
及 CA bundle，再重建 gateway/worker。serve 不接收模型凭据，worker 不接收 App/数据库凭据。

## 启动与检查

```sh
docker compose -f deploy/docker/compose.yaml --profile database config --quiet
docker compose -f deploy/docker/compose.yaml --profile database up -d --wait postgres serve worker-gateway
# For a new instance only, put the output in AGENTFLOW_WORKER_TOKEN in the private worker.env.
docker compose -f deploy/docker/compose.yaml exec -T serve agentflow worker-token --name worker-1
docker compose -f deploy/docker/compose.yaml --profile database up -d worker
# 仅在容器内部访问控制面；默认不向宿主发布任何端口。
docker compose -f deploy/docker/compose.yaml exec serve agentflow workers
docker compose -f deploy/docker/compose.yaml exec serve python -c \
  "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8000/healthz').status)"
```

等待数据库就绪及 worker 显示 online。`/healthz` 是进程探针，不保证完整闭环可用。
没有模型凭据时，连接测试不能证明任务可执行。真实验收使用 [M5 闭环流程](../verification/m5-live-e2e.md)。
复制 worker 服务时，为其单独签发 token 并准备独立 root/home 卷。已有部署先[导入原有 worker](../operations/upgrade.md#导入原有-worker)。
不要 `--scale worker=2` 共享同一个身份和卷。

## 可选 Cloudflare 入口

按[原生部署文档](README.md)在运维机器创建 named tunnel 和 DNS。
将对应凭据 JSON 放 `secrets/tunnel.json`，复制 `deploy/docker/cloudflare.yml.example` 到部署目录
的 `cloudflare.yml`，填写 tunnel UUID 和 Webhook 主机名。只放行精确 `/webhook` 路径：

```sh
docker compose -f deploy/docker/compose.yaml --profile database --profile cloudflare up -d
```

先用 cloudflared 的 ingress validate/rule 检查配置，再执行真实 GitHub ping/redelivery。
Cloudflare 仅在部署层，不能访问模型凭据；worker WS、数据库和后续指标端点不暴露公网。

## 镜像发布与版本

PR 的 Images 工作流只 build/test，不登录 GHCR。合并到 main（以及直接 push main）后自动
构建并发布镜像；tag `v*` 或手工选择 publish 也会执行发布。仓库需自行保护 main、release
tag 和 workflow 权限。默认包名为
`ghcr.io/b1indsight/agentflow-serve` 和 `ghcr.io/b1indsight/agentflow-worker`。
发布先上传 candidate（尚未验收，禁止用于部署），拉取精确 digest 执行 Compose smoke，成功后
将同一 manifest 标记为 `sha-<完整提交 SHA>` / release tag。失败留下 candidate 供诊断，
不会更新 release tag；两个角色的 tag 更新不是跨镜像事务，以同一成功 job 输出的 digest 对为准。
SBOM/provenance 附在候选 manifest 上，晋升不重新 build。

main 发布使用 `sha-<完整提交 SHA>`，不更新 `latest`，也不会自动更新已部署的 server/worker。
例如 main 更新后的 serve 镜像为 `ghcr.io/b1indsight/agentflow-serve:sha-<main 提交的完整 SHA>`；
实际部署仍应使用该成功发布 job 的镜像 digest。

使用 job summary 里的真实 digest 设置 `AGENTFLOW_SERVE_IMAGE`、`AGENTFLOW_WORKER_IMAGE`，
然后 `docker compose ... pull` 和 `up -d --no-build`。当前文档不宣称包已发布。
Python 基础镜像固定 digest，依赖锁在 uv.lock；Codex CLI 0.178.0、jj 0.45.1 固定版本，jj 校验
SHA256。Debian 安全包仍从当前仓库安装，因此源代码相同不等于镜像逐字节相同，部署以 digest 为准。
worker 提供 Python、Node/npm、Git、gh、jj、Codex 和 Amp；serve 不包含这些编码 CLI。
Amp 仅在 worker target 安装，固定为 `0.0.1794672034-g01d6fa`，不使用 `latest` 或运行期
安装。构建下载官方发布的 Linux amd64（官方文件名为 x64）压缩产物
`https://static.ampcode.com/cli/0.0.1794672034-g01d6fa/amp-linux-x64.gz`，解压后以同一官方
目录的 `linux-x64-amp.sha256` 校验 SHA-256
`0a8e4858ba97cf3fac9bcc551b67e32139a5de99740febfee70d639bbed650af`。这是对官方
[`install.sh`](https://ampcode.com/install.sh/) 安装逻辑的固定化复现；镜像构建不会请求其
`cli-version.txt`。项目依赖仍须在派生 worker 镜像构建时安装并测试。
参见 [Codex CLI 安装](https://developers.openai.com/codex/cli)。

### 可选 Amp worker

`AGENTFLOW_ALLOWED_CODING_AGENTS` 未设置时默认授权 Codex（通过 `codex app-server` 执行；旧值 `codex-app-server` 会自动归并到 `codex`）。要让一个**空闲且已 drain** 的
worker 使用 Amp，在其 worker.env 中设置 `AGENTFLOW_ALLOWED_CODING_AGENTS=["amp"]`；
`AGENTFLOW_AMP_RUN_TIMEOUT_SECONDS=1200` 是 Amp 连续无新 stdout/stderr 输出的空闲上限，
Codex 对应 `AGENTFLOW_CODEX_RUN_TIMEOUT_SECONDS`，同样默认 1200；两者必须为正有限值。
持续输出不会因累计运行时长而终止；静默工具仍可能超时，worker 心跳和历史查询不续期。
活动定义、独立请求时限与凭据到期限制见[本机部署说明](README.md)。不要为活动或执行状态未知的
Flow 切换后端，也不要把未知续跑当作可安全重跑的任务。Amp 新会话默认以 `--mode low`
执行；可在 `/console/#settings` 的下拉框选择具体全局默认模型和推理强度，分别通过
`--model provider/name` 和可选 `--effort` 传入新会话，不与 `--mode low` 同时使用。
设置随后续 assignment 下发，仅在新建会话时使用；continue 不传模型、模式或强度覆盖，
由原生会话恢复处理。CLI 在镜像构建时升级到上述固定版本，
不在运行期自动更新；预置模型列表不探测账号权限，真实账号的模型可用性与恢复效果仍须验收。

Amp 认证只属于该 worker：可进入该 worker 的专用运行身份执行一次原生 `amp login`，或在
worker.env 提供可选的 `AMP_API_KEY`。后者按 Amp CLI 自己的优先级生效。`worker_home` 是这个
长期 worker 容器的专用、持久 HOME，原生登录状态保存在其中；不要挂载个人 HOME、Docker
socket 或 control 的 secret。它不是每个 Flow 创建/自动回收的容器，取消一个任务不会自动
回收该容器。Git/gh 仍由每轮 assignment 的 GitHub App 凭据配置，使用临时独立配置且不改动
个人全局 Git/gh 设置；提交作者仍按 worker 的 Git 配置决定。

Amp 历史读取使用 CLI 原生完整 thread 快照，因此可能比正在运行或刚刚外部续跑的 thread
滞后；快照读取不证明本地离线历史。Docker smoke 只验证两个 CLI 可启动及 serve/worker
边界，不验证真实模型、登录、Amp 恢复或完整 GitHub 闭环。

## 数据与升级限制

`serve` 独占 `serve_history` 卷，挂载在 `/var/lib/agentflow`。Compose 将
`AGENTFLOW_HISTORY_ROOT` 设为卷内的 `/var/lib/agentflow/history`，重建容器后保留历史文件。
`worker_root` 保存 checkout/journal，`worker_home` 保存 Codex session 及可选 Amp 原生登录状态。
`postgres_data` 保存控制面数据库。备份时需同时覆盖数据库、控制端历史卷和 worker 文件。
不要用 `down --volumes` 操作正式部署。
当前升级先停止新触发，等待现有 Flow 收尾，再停止 worker，保留卷并换镜像。持久 drain 由 F6 补齐。

容器重建或卷迁移后，相同 worker ID 可以读取完整副本，允许路径、设备号和 inode 变化。
启动前确认旧实例已停止，按[迁移步骤](../feature-walkthroughs/recovery.md#同一-worker-id-迁移到新目录)检查数据和外部引用。恢复失败时保留原数据和 binding。
同一卷中的普通文件还在，不代表活动执行可恢复。当前 smoke 只验证控制端历史卷、无任务 worker 的卷、TLS、
注册、serve 重启后的重连及角色边界；不宣称已完成 terminal journal 重放、多 worker、真实模型、
Cloudflare 公网或跨挂载恢复验收。这些需要实际环境逐项补充证据。

Codex API key 认证使用 worker 的 `CODEX_API_KEY`，不要仅设置 `OPENAI_API_KEY`。
Compose 内部网关通过 Docker DNS 每 5 秒重新解析 serve；重建 serve 换 IP 后无需重启网关，
已有 WSS 会断开并由 worker 重连。镜像 CI 会强制换 IP、保持同一个网关容器验证此路径。
