# Hermes Telegram Downloader 部署与运维手册

本文档面向当前**预构建镜像（Docker Hub）为主 + 本地源码构建兜底**的纯镜像部署形态，覆盖初始化配置、个性化挂载、WebUI 可选重启配置、PostgreSQL 存储切换/回滚、备份恢复与常见故障排查。

> 相关文档：[中文 README](./README.md) · [英文 README](./README_EN.md) · [版本规范](./VERSIONING.md) · [config.yaml.example](./config.yaml.example) · [docker-compose.yaml](./docker-compose.yaml)

---

## 部署方式与更新口径

- **推荐：拉取 Docker Hub 预构建镜像**：镜像仓库 `henryshi1109/tgdown`（公开镜像，`linux/amd64`），每次发布 tag（`YYYY-MMDD-X`）由 GitHub Actions 自动构建并推送同名 tag、`latest` 与 `sha-<7位>`。生产环境推荐在 `docker-compose.yaml` 中锁版本（如 `henryshi1109/tgdown:2026-1220-1`）或跟踪 `latest`。
- **兜底：本地源码纯镜像构建**：修改源码或无法直连 Docker Hub 拉取成品镜像时，可在 `docker-compose.yaml` 中切换为 `build: .`，使用 [Dockerfile](./Dockerfile) 白名单显式 `COPY` 打包镜像（不逐文件挂载 `.py` / `templates` / `static`）。
  - 正常网络环境直接运行 `docker compose build`；
  - NAS 等直连 Docker Hub / Alpine / PyPI 受限环境如遇 BuildKit 元数据超时，改用 classic builder：`DOCKER_BUILDKIT=0 docker compose build`。
- **NAS 应急热更新边界**：与 [AGENTS.md](./AGENTS.md) 口径一致——**正式发版一律拉取新镜像或重建镜像**；NAS 仅在临时验证单文件小改动时可使用 `docker cp + docker compose restart` 应急热更新，任何依赖变更或正式发布必须更新镜像。严禁在 NAS 实例目录执行 `git` 操作，也不要回写 `config.yaml` / `data.yaml` / `sessions/` / `log/` 到仓库。

---

## 前置条件与初始化

1. 宿主机已安装 Docker 与 Docker Compose（v2 插件 `docker compose`）。
2. 已准备 Telegram API 凭证（[my.telegram.org](https://my.telegram.org/apps) 的 `api_id`、`api_hash`）及 [@BotFather](https://t.me/BotFather) 的 `bot_token`。
3. 准备本机配置（`config.yaml` 与 `data.yaml` 已在 `.gitignore` 中忽略，严禁入库；仓库跟踪的 `docker-compose.yaml` 为脱敏模板，本机个性化路径/代理/密码建议通过 `.env` 或已忽略的 `docker-compose.override.yaml` 覆盖）：

```bash
# 方式 A：已克隆仓库
cp config.yaml.example config.yaml
touch data.yaml

# 方式 B：纯镜像部署（无需克隆源码，直接从镜像导出配置模板）
docker pull henryshi1109/tgdown:latest
docker run --rm --entrypoint cat henryshi1109/tgdown:latest /app/config.yaml.example > config.yaml
touch data.yaml
```

4. 编辑 `config.yaml`，填入 `api_id`、`api_hash`、`bot_token`、`allowed_user_ids` 及下载过滤策略。

> **容器入口自检（`docker-entrypoint.sh`）**：启动时会自动创建 `/app/log`、`/app/sessions`、`/app/temp`、`/app/downloads`；若 `/app/config.yaml` 缺失或因宿主机未提前创建而被 Docker 误建为目录，容器会输出中文修复指引并直接以非零退出；若 `/app/data.yaml` 缺失，容器会自动初始化空 `{}` 文件（但被误建为目录时同样会报错退出）。镜像内置 `HEALTHCHECK`，每 30 秒探活 `http://127.0.0.1:5000/get_app_version`。

---

## 挂载清单与环境变量

容器基础运行仅需以下 **6 项个性化宿主机映射**（无任何源码挂载），另提供 **1 项可选挂载**：

| # | 宿主机路径（示例） | 容器内路径 | 必需 | 用途说明 |
|---|---|---|---|---|
| 1 | `/path/to/downloads`（或 `./downloads`） | `/app/downloads/` | 必选 | 下载的媒体文件保存目录（与 `config.yaml` 中 `save_path` 一致） |
| 2 | `./config.yaml` | `/app/config.yaml` | 必选 | 主配置文件（Telegram 凭证、并发数、代理、`storage` / `naming` / `dedupe` / `rate_limit` / `notify`） |
| 3 | `./data.yaml` | `/app/data.yaml` | 必选 | 运行时重试数据（`ids_to_retry` 等；缺失时 entrypoint 可自动初始化，但宿主机挂载前建议 `touch data.yaml` 防止 Docker 建目录） |
| 4 | `./log` | `/app/log/` | 必选 | 运行日志（`tdl.log` / `download.log`）、`file` 后端 JSON、`dedupe_index.json` 及迁移前备份（`backup_pre_pg_*`） |
| 5 | `./sessions` | `/app/sessions` | 必选 | Telegram 账号 session 文件 |
| 6 | `./temp` | `/app/temp` | 必选 | 下载过程中的临时文件（启动时自动清理残留） |
| 7 | `/var/run/docker.sock` | `/var/run/docker.sock` | 可选 | 启用 WebUI 右上角一键「重启容器」按钮（必须可写，不能加 `:ro`；**见下方安全说明**） |

### 常用环境变量

| 环境变量 | 说明 |
|---|---|
| `TZ` | 容器时区（如 `Asia/Shanghai`） |
| `WEB_SECRET_KEY` | Flask 会话密钥（未设置时每次启动随机生成；如需固定会话密钥可配置随机十六进制字符串） |
| `http_proxy` / `https_proxy` | 容器网络代理地址（如 `socks5://your-proxy-host:1080`） |
| `TGDOWN_PG_PASSWORD` | PostgreSQL 密码（`storage.backend: postgres` 时推荐用环境变量注入，优先级高于 `config.yaml` 明文） |

### `docker-compose.yaml` 参考模板

```yaml
services:
  hermes-telegram-downloader:
    image: henryshi1109/tgdown:latest
    # image: henryshi1109/tgdown:2026-1220-1  # 锁版本推荐
    # build: .  # 源码自建兜底
    container_name: hermes-telegram-downloader
    network_mode: bridge
    stdin_open: true
    tty: true
    ports:
      - "5000:5000"
    environment:
      - TZ=Asia/Shanghai
      # 可选：Flask 会话密钥（未设置时启动随机生成）
      # - WEB_SECRET_KEY=<your-random-hex-key>
      # 可选代理（替换为本机/宿主机实际代理地址）
      # - http_proxy=socks5://your-proxy-host:1080
      # - https_proxy=socks5://your-proxy-host:1080
      # 启用 storage.backend=postgres 时推荐通过环境变量注入密码
      # - TGDOWN_PG_PASSWORD=<your-db-password>
    volumes:
      - "./downloads:/app/downloads/"
      - "./config.yaml:/app/config.yaml"
      - "./data.yaml:/app/data.yaml"
      - "./log:/app/log/"
      - "./sessions:/app/sessions"
      - "./temp:/app/temp"
      # 可选：启用 WebUI 一键「重启容器」按钮（高权限挂载，仅限可信内网按需启用；不挂载时按钮自动隐藏）
      # - "/var/run/docker.sock:/var/run/docker.sock"
    restart: unless-stopped
```

---

## 启动与升级步骤

### 1. 首次部署（拉取 Docker Hub 镜像）

```bash
# 拉取最新预构建镜像
docker pull henryshi1109/tgdown:latest

# 首次前台运行以完成 Telegram 手机号与验证码授权
docker compose run --rm hermes-telegram-downloader
# 授权登录成功并生成 sessions/ 后按 Ctrl+C 退出

# 后台常驻运行
docker compose up -d

# 查看启动日志
docker compose logs -f
```

### 2. 日常升级

```bash
# 方式 A：Docker Hub 镜像更新（推荐）
docker compose pull
docker compose up -d
docker compose ps

# 方式 B：本地源码构建兜底（需在 compose 中启用 build: .）
docker compose build
# 若在 NAS 等受限网络遇到 BuildKit 元数据超时，改用：
# DOCKER_BUILDKIT=0 docker compose build
docker compose up -d
```

### 3. WebUI 容器自重启配置（可选 `docker.sock`）

- WebUI 支持右上角一键「重启容器」（`POST /restart_container`），仅读取容器内 `/etc/hostname` 重启自身容器，绝不接受客户端传入容器名或 ID；触发后前端每 2 秒探活 `/get_app_version` 并在恢复后自动刷新。
- 页面加载时会请求 `GET /get_capabilities` 探测 `/var/run/docker.sock` 可用性：**未挂载或无权限时，重启按钮自动隐藏**（直接调用 `POST /restart_container` 也会安全返回无权限提示，不影响其它功能）。
- **安全警示**：挂载宿主机 `/var/run/docker.sock`（可写）赋予容器较高的宿主机 Docker 控制面权限，**仅建议在受信任的内网/本机环境按需开启**，切勿在暴露公网的实例上启用。

### 4. 访问 WebUI 与安全边界

- 浏览器访问 `http://<宿主机IP>:5000`，默认直接进入 Material Design 3 控制台。
- **安全边界**：当前 WebUI 无内置登录认证，定位为本机/内网裸接口，所有 `POST` 写操作启用同源校验（`Origin`/`Referer` 同源或 `X-Requested-With: fetch`）与下载目录白名单。**切勿直接暴露到公网**；如需公网或异地访问，请通过 VPN 或反向代理（Nginx / Caddy / Authelia 等）前置认证。

---

## PostgreSQL 存储后端切换与回滚

默认 `storage.backend` 为 `file`（读写 `./log/*.json`），无需 PostgreSQL 即可运行。若需切换到 PostgreSQL，按以下手册操作。

### 1. 准备 PostgreSQL 配置

先确保 PostgreSQL 实例已运行，并创建独立数据库与角色（下例使用脱敏占位 `127.0.0.1:5432/tgdown`）。在 `config.yaml` 中加入 `storage` 段（先保留 `backend: file` 直到迁移验收通过）：

```yaml
storage:
  backend: file  # 迁移校验通过后再改为 postgres
  file:
    data_dir: ./log
  postgres:
    host: 127.0.0.1            # Docker bridge 访问宿主机时填写实际可达地址
    port: 5432
    dbname: tgdown
    user: tgdown
    password: ""               # 留空并通过环境变量 TGDOWN_PG_PASSWORD 注入
    sslmode: prefer
    pool_min: 2
    pool_max: 8
    connect_timeout: 5
    statement_timeout_ms: 10000
    auto_migrate: true         # 启动时按序自动执行幂等 DDL（module/storage/migrations/*.sql，含任务表 001_init.sql 与去重索引 002_dedupe_index.sql）
    on_startup_failure: fail_fast
```

### 2. 从 `file` 切换到 `postgres`

```bash
# 1) 停止容器，防止迁移期间产生双写
docker compose stop

# 2) 演练迁移（仅解析 ./log/*.json，不写入数据库）
python scripts/migrate_json_to_pg.py --config config.yaml --dry-run

# 3) 正式幂等导入并校验（默认先自动备份 4 份核心 JSON 至 ./log/backup_pre_pg_<timestamp>/）
TGDOWN_PG_PASSWORD='<your-db-password>' python scripts/migrate_json_to_pg.py --config config.yaml --verify
# 确认输出 "[verify] PASSED: all counts and sampled fields match 100%." 且退出码为 0

# 4) 将 config.yaml 中 storage.backend 改为 postgres，
#    并在 docker-compose.yaml 的 environment（或 .env）中配置 TGDOWN_PG_PASSWORD

# 5) 启动容器并验收
docker compose up -d
docker compose logs -f --tail=100
# 确认日志出现 "Storage initialized: backend=postgres"
curl -s http://127.0.0.1:5000/get_storage_backend
# 预期返回: {"backend":"postgres"}
```

### 3. 从 `postgres` 回滚到 `file`

```bash
# 1) 停止容器
docker compose stop

# 2) 将 config.yaml 中 storage.backend 改回 file

# 3) （可选）若需恢复到迁移前的 JSON 快照：
#    cp ./log/backup_pre_pg_<timestamp>/*.json ./log/

# 4) 启动容器并验证
docker compose up -d
curl -s http://127.0.0.1:5000/get_storage_backend
# 预期返回: {"backend":"file"}
```

### 4. 存储后端自动化测试安全提醒

运行 [scripts/test_storage_backends.py](./scripts/test_storage_backends.py) 时：

- 未设置 `TGDOWN_TEST_DATABASE_URL` 时仅执行本地 `FileBackend` 与门面/工厂测试。
- 传入 `TGDOWN_TEST_DATABASE_URL` 时，**库名必须包含 `test`（如 `tgdown_test`）**；测试套件会在每个用例前后 `TRUNCATE` 数据表，严禁指向生产库（脚本会直接拒绝非测试库并退出）。

```bash
TGDOWN_TEST_DATABASE_URL='postgresql://tgdown@127.0.0.1:5432/tgdown_test' TGDOWN_PG_PASSWORD='<your-db-password>' \
  python scripts/test_storage_backends.py
```

---

## 备份与恢复

### 1. 实例配置与运行状态全量打包（`instances tar.gz`）

在进行版本大升级或切换存储后端前，建议停容器后对实例目录的个性化资产打包归档（排除海量 `downloads/` 与临时 `temp/`）：

```bash
# 建议先停容器保证文件一致性
docker compose stop

# 打包实例关键状态（config/data/compose/sessions/log）
mkdir -p ../backups/instances
tar -czf "../backups/instances/tgdown-instance-$(date +%Y%m%d-%H%M%S).tar.gz" \
  config.yaml data.yaml docker-compose.yaml sessions log

docker compose start
```

> 归档文件包含 Telegram session 与 API 凭证，请妥善保存在私有备份介质中，**切勿提交到 Git**。

恢复实例归档：

```bash
docker compose down
tar -xzf ../backups/instances/tgdown-instance-<timestamp>.tar.gz -C .
docker compose up -d
```

### 2. 迁移前 JSON 自动快照（`log/backup_pre_pg_*`）

- 每次运行 `scripts/migrate_json_to_pg.py`（未指定 `--no-backup`）时，脚本会自动将 `./log/` 下的 `bot_tasks.json`、`download_history.json`、`paused_tasks.json`、`task_counter.json` 复制到 `./log/backup_pre_pg_<timestamp>/`。
- 注：若在非 PG 模式下启用了下载去重，`./log/dedupe_index.json` 同样位于 `./log` 挂载内，随实例 `tar.gz` 一并备份。
- 该快照用于 `postgres` 切换异常时快速回滚 `file` 后端或核对历史数据。

### 3. PostgreSQL 数据库备份与恢复

启用 `postgres` 后端后，定期使用 `pg_dump` 逻辑备份：

```bash
# 备份
PGPASSWORD='<your-db-password>' pg_dump -h 127.0.0.1 -p 5432 -U tgdown -Fc -d tgdown \
  -f "../backups/tgdown-pg-$(date +%Y%m%d-%H%M%S).dump"

# 恢复（恢复前先停止 tgdown 容器）
docker compose stop
PGPASSWORD='<your-db-password>' pg_restore -h 127.0.0.1 -p 5432 -U tgdown -d tgdown --clean --if-exists \
  ../backups/tgdown-pg-<timestamp>.dump
docker compose start
```

---

## 常见故障排查

| 现象 | 原因 | 处理方式 |
|---|---|---|
| 容器启动立即退出，提示 `/app/config.yaml` 缺失或是目录 | 宿主机未先创建 `config.yaml` 就启动 compose（Docker 会自动建同名目录） | 执行 `docker compose down && rm -rf config.yaml`，从模板复制并填写 `api_id`/`api_hash` 后重启 |
| `docker compose build` 拉取基础镜像元数据超时 / EOF | NAS 等直连 Docker Hub 受限环境下 BuildKit 请求元数据超时 | 优先直接 `docker pull henryshi1109/tgdown:latest`；本地构建时改用 classic builder：`DOCKER_BUILDKIT=0 docker compose build` |
| 启用 PG 后容器反复重启循环（Restarting） | `storage.postgres.on_startup_failure: fail_fast` 在 3 次退避重试（2s/4s/8s）后非零退出 | 先检查 PostgreSQL 容器/服务是否已启动并监听就绪，再核对 `host`/`port`、容器到 PG 的网络连通性及 `TGDOWN_PG_PASSWORD`；PG 恢复后容器将自动拉起（不建议常态改为 `fallback_file`，避免双写脑裂） |
| 无法连接 Telegram / 超时 | 网络受限或代理配置错误 | 检查 `docker-compose.yaml` 中 `http_proxy`/`https_proxy` 或 `config.yaml` 中 `proxy`，确认容器能经代理访问 Telegram |
| 下载文件写入报错 / 权限不足 | 宿主机挂载目录权限不匹配 | 检查 `./downloads`、`./log`、`./sessions`、`./temp` 的目录权限与属主 |
| 重启后要求重新登录 Telegram | `./sessions` 未正确挂载或被清理 | 核对 `docker-compose.yaml` 中 `./sessions:/app/sessions` 映射，或从 `instances tar.gz` 恢复 `sessions/` |
| 触发 `FLOOD_WAIT` 或静默限速（V3.1） | 频道消息抓取或下载速率触发 Telegram 限速 | 无需重启容器；程序采用非阻塞冷却，等待 WebUI 横幅或 Bot 私聊置顶状态卡提示恢复即可 |
| WebUI 不显示「重启容器」按钮或调用 `/restart_container` 提示无权限 | 未挂载 `/var/run/docker.sock` 或无读写权限 | 如确需 WebUI 一键自重启，在可信内网环境中按需挂载 `/var/run/docker.sock:/var/run/docker.sock`（可写），否则直接通过宿主机执行 `docker compose restart` |
| 正常文件误命中去重被跳过 | 命中 `file_unique_id` 或低清版本判定（`dedupe.shadow_mode: false`） | 在 WebUI「异常 → 已跳过」页签点击单条「强制下载」，或在 `config.yaml` 中将 `dedupe.shadow_mode` 保持为 `true`（仅观测不拦截） |
| 需要批量整理历史存量坏文件名 | 旧版本下载的媒体文件未经过 `module/naming.py` 命名 | 先在容器或本机使用 `scripts/dump_channel.py` 导出频道元数据（拷贝临时 session 快照，不锁主进程），再在宿主机运行 `scripts/rename_bad_names.py --dry-run` 预览确认无误后加 `--go` 执行（支持 sidecar 同步改名与回滚 TSV） |
