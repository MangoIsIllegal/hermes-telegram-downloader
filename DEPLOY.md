# Hermes Telegram Downloader 部署与运维手册

本文档面向当前**纯镜像部署**形态，覆盖初始化配置、6 项个性化挂载、PostgreSQL 存储切换/回滚、备份恢复与常见故障排查。

> 相关文档：[中文 README](./README.md) · [英文 README](./README_EN.md) · [config.yaml.example](./config.yaml.example) · [docker-compose.example.yaml](./docker-compose.example.yaml)

---

## 部署形态说明

- **纯镜像模式**：应用代码（`media_downloader.py`、`module/`、`utils/`、`templates/`、`static/`）在 `docker compose build` 时通过 [Dockerfile](./Dockerfile) `COPY . /app` 打包进镜像，**不再逐文件挂载源码**。
- **标准迭代流程**：`修改代码` → `DOCKER_BUILDKIT=0 docker compose build` → `docker compose up -d`。
- **Classic Builder**：在 NAS 等直连 Docker Hub 受限环境下，统一使用 `DOCKER_BUILDKIT=0` 禁用 BuildKit，避免拉取基础镜像元数据超时。
- **单向发布（可选）**：若从本地开发仓库同步代码到 NAS 构建目录，使用白名单脚本 [scripts/deploy_whitelist.py](./scripts/deploy_whitelist.py)（`--dry-run` 预检），严禁在 NAS 实例目录执行 `git` 操作，也不要同步任何 `config.yaml` / `data.yaml` / `sessions/` / `log/`。

---

## 前置条件与初始化

1. 宿主机已安装 Docker 与 Docker Compose（v2 插件 `docker compose`）。
2. 已准备 Telegram API 凭证（[my.telegram.org](https://my.telegram.org/apps) 的 `api_id`、`api_hash`）及 [@BotFather](https://t.me/BotFather) 的 `bot_token`。
3. 基于仓库模板准备本机配置（`config.yaml` 已在 `.gitignore` 中忽略，严禁入库；仓库跟踪的 `docker-compose.yaml` 仅为脱敏占位模板，本机个性化路径/代理/密码建议通过 `.env` 或已忽略的 `docker-compose.override.yaml` 覆盖，切勿将真实密钥或私密路径提交到 Git）：

```bash
cp config.yaml.example config.yaml
# 如需从模板重置 compose 文件：
# cp docker-compose.example.yaml docker-compose.yaml
```

4. 编辑 `config.yaml`，填入 `api_id`、`api_hash`、`bot_token`、`allowed_user_ids` 及下载过滤策略。

---

## Config 与 6 项个性化挂载清单

容器仅挂载以下 **6 项个性化宿主机映射**（无任何 `.py` / `templates` / `static` 源码挂载）：

| # | 宿主机路径（示例） | 容器内路径 | 用途说明 |
|---|---|---|---|
| 1 | `/path/to/downloads`（或 `./downloads`） | `/app/downloads/` | 下载的媒体文件保存目录（与 `config.yaml` 中 `save_path` 一致） |
| 2 | `./config.yaml` | `/app/config.yaml` | 主配置文件（Telegram 凭证、并发数、代理、`storage` 后端配置） |
| 3 | `./data.yaml` | `/app/data.yaml` | 运行时重试数据（`ids_to_retry` 等） |
| 4 | `./log` | `/app/log/` | 运行日志（`tdl.log` / `download.log`）、`file` 后端 JSON 持久化及迁移前备份（`backup_pre_pg_*`） |
| 5 | `./sessions` | `/app/sessions` | Telegram 账号 session 文件 |
| 6 | `./temp` | `/app/temp` | 下载过程中的临时文件（启动时自动清理残留） |

`docker-compose.yaml` 参考模板（脱敏占位，按本机实际路径与环境修改）：

```yaml
services:
  hermes-telegram-downloader:
    build: .
    container_name: hermes-telegram-downloader
    network_mode: bridge
    stdin_open: true
    tty: true
    ports:
      - "5000:5000"
    environment:
      - TZ=Asia/Shanghai
      # 可选代理（替换为本机/宿主机实际代理地址）
      # - http_proxy=socks5://your-proxy-host:1080
      # - https_proxy=socks5://your-proxy-host:1080
      # 启用 storage.backend=postgres 时推荐通过环境变量注入密码
      # - TGDOWN_PG_PASSWORD=<your-db-password>
    volumes:
      - "/path/to/downloads:/app/downloads/"
      - "./config.yaml:/app/config.yaml"
      - "./data.yaml:/app/data.yaml"
      - "./log:/app/log/"
      - "./sessions:/app/sessions"
      - "./temp:/app/temp"
    restart: unless-stopped
```

---

## 纯镜像构建与启动步骤

### 1. 首次部署

```bash
# 使用 classic builder 构建镜像
DOCKER_BUILDKIT=0 docker compose build

# 首次前台运行以完成 Telegram 手机号与验证码授权
docker compose run --rm hermes-telegram-downloader
# 授权登录成功并生成 sessions/ 后按 Ctrl+C 退出

# 后台常驻运行
docker compose up -d

# 查看启动日志
docker compose logs -f
```

### 2. 日常代码更新

```bash
# 代码更新后重新构建并替换容器
DOCKER_BUILDKIT=0 docker compose build
docker compose up -d
docker compose ps
```

### 3. 访问 WebUI 与安全边界

- 浏览器访问 `http://<宿主机IP>:5000`，默认直接进入控制面板。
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
    auto_migrate: true         # 启动时自动执行幂等 DDL（module/storage/migrations/001_init.sql）
    on_startup_failure: fail_fast
```

### 2. 从 `file` 切换到 `postgres`

```bash
# 1) 停止容器，防止迁移期间产生双写
docker compose stop

# 2) 演练迁移（仅解析 ./log/*.json，不写入数据库）
python scripts/migrate_json_to_pg.py --config config.yaml --dry-run

# 3) 正式幂等导入并校验（默认先自动备份 4 份 JSON 至 ./log/backup_pre_pg_<timestamp>/）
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
| `docker compose build` 拉取基础镜像元数据超时 / EOF | NAS 等直连 Docker Hub 受限环境下 BuildKit 请求元数据超时 | 构建命令改用 classic builder：`DOCKER_BUILDKIT=0 docker compose build` |
| 启用 PG 后容器反复重启循环（Restarting） | `storage.postgres.on_startup_failure: fail_fast` 在 3 次退避重试（2s/4s/8s）后非零退出 | 先检查 `general_postgres`（或对应 PG 服务）是否已启动并监听就绪，再核对 `host`/`port`、容器到 PG 的网络连通性及 `TGDOWN_PG_PASSWORD`；PG 恢复后容器将自动拉起（不建议常态改为 `fallback_file`，避免双写脑裂） |
| 无法连接 Telegram / 超时 | 网络受限或代理配置错误 | 检查 `docker-compose.yaml` 中 `http_proxy`/`https_proxy` 或 `config.yaml` 中 `proxy`，确认容器能经代理访问 Telegram |
| 下载文件写入报错 / 权限不足 | 宿主机挂载目录权限不匹配 | 检查 `./downloads`、`./log`、`./sessions`、`./temp` 的目录权限与属主 |
| 重启后要求重新登录 Telegram | `./sessions` 未正确挂载或被清理 | 核对 `docker-compose.yaml` 中 `./sessions:/app/sessions` 映射，或从 `instances tar.gz` 恢复 `sessions/` |
| 触发 `FLOOD_WAIT` 或静默限速 | 频道消息抓取或下载速率触发 Telegram 限速 | 无需重启容器；程序采用非阻塞冷却，等待 WebUI 提示的冷却时间结束后自动继续 |
