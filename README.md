<h1 align="center">Hermes Telegram Downloader</h1>

<p align="center">
<strong>Telegram 媒体下载 / 转发 / 监听工具，带任务持久化 + 崩溃恢复 + 智能命名/去重 + Material 3 WebUI</strong>
</p>

<p align="center">
<a href="https://github.com/MangoIsIllegal/hermes-telegram-downloader/blob/master/LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
<a href="https://github.com/MangoIsIllegal/hermes-telegram-downloader/tags"><img alt="Version" src="https://img.shields.io/github/v/tag/MangoIsIllegal/hermes-telegram-downloader?label=version&color=blue"></a>
<a href="https://www.python.org/downloads/"><img alt="Python" src="https://img.shields.io/badge/python-3.11+-blue"></a>
<a href="https://hub.docker.com/r/henryshi1109/tgdown"><img alt="Docker Hub" src="https://img.shields.io/badge/docker-henryshi1109%2Ftgdown-blue"></a>
</p>

<p align="center">
  <a href="./README_EN.md">English</a> ·
  <a href="#功能特性">功能特性</a> ·
  <a href="#架构设计">架构设计</a> ·
  <a href="#智能命名与去重">智能命名与去重</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#配置说明">配置说明</a> ·
  <a href="#存储后端">存储后端</a> ·
  <a href="#bot-命令">Bot 命令</a> ·
  <a href="#web-api">Web API</a> ·
  <a href="./DEPLOY.md">部署指南</a> ·
  <a href="./VERSIONING.md">版本规范</a> ·
  <a href="#相比上游的改动">相比上游的改动</a>
</p>

---

## 功能特性

### 下载

- **多类型媒体下载** — audio / document / photo / video / voice / animation / video_note
- **批量下载** — 指定消息 ID 范围 `[start, end]`，支持过滤器
- **单条下载** — 直接发送 `t.me` 链接给 Bot 即可下载
- **转发媒体下载** — 转发一条媒体消息给 Bot，自动从源频道下载
- **断点续传** — 文件大小 ≥ 已下载大小即判定为已完成，跳过重复下载
- **下载去重与跳过审计（`module/dedupe/`）** — 零哈希轻量预检（100ms 硬超时 fail-open），支持同 `file_unique_id` 精确去重、在途并发去重与低清版本识别（默认 `shadow_mode: true` 观测，受保护转发默认豁免）；索引存入 PostgreSQL `tgdown_media_index`（无 PG 时自动回退 `./log/dedupe_index.json`）；被跳过的任务进入 WebUI「已跳过」视图并支持单条强制下载
- **大小不匹配重下** — 已有文件但大小不符时，备份 `.bak` 后重新下载，成功后删除备份
- **智能重试与分级退避** — 每个文件最多重试 3 次：普通连接错误退避 `10s/60s/300s`，网络/代理超时退避 `60s/120s/300s`（重连成功后缩短为 `5s`），断点续传瞬时网络错误独立指数退避（`15s..600s`）且不消耗重试次数
- **文件引用过期处理** — BadRequest 时自动 `fetch_message` 刷新引用
- **临时文件清理** — 下载失败自动清理 `.temp` 文件，启动时清理残留
- **坏文件名自动命名（`module/naming.py`）** — 内置 12 类坏名规则（日期/纯数字/UUID/水印/哈希/占位词等）+ Layer 2 语义兜底；命中时在转发 Ack 与下载阶段自动从消息/相册 caption 派生安全文件名（User Client 主动补拉相册 caption），支持 `per_chat` 按频道覆盖；存量目录配套 `scripts/dump_channel.py` 与 `scripts/rename_bad_names.py`（默认 `--dry-run`，支持 sidecar 同步改名与回滚 TSV）

### 转发

- **跨频道转发** — 支持普通频道和受保护频道（`has_protected_content`）
- **受保护频道** — 自动切换为下载再上传模式
- **评论区转发** — `/forward_to_comments` 转发媒体到指定帖子评论区
- **实时监听转发** — `/listen_forward` 基于 NewMessage 事件驱动，频道有新消息立即触发下载/转发（非轮询）
- **config.yaml 频道监控** — 配置文件中的 `chat` 列表也会自动监听新消息，启动后实时更新

### 广告过滤

- **关键词过滤** — `/add_ad` 添加广告关键词，转发时自动跳过包含这些关键词的消息
- **关键词移除** — `/remove_ad` 移除广告关键词
- **内容替换** — `/add_replace_ad` 添加替换规则，自动从 caption 中删除匹配的广告文字
- **替换移除** — `/remove_replace_ad` 移除替换规则
- **群组广告** — `/set_ad` 为特定群组设置追加广告文字，转发时自动添加到 caption 末尾

### 任务管理

- **任务持久化** — 所有下载/转发任务经统一存储层 `module/storage/`（本地 JSON 或 PostgreSQL）持久化，容器重启不丢任务
- **崩溃恢复** — 重启后单条未完成任务统一重置为 `pending` 逐个消费，批量/转发范围任务标记为 `interrupted`
- **任务 ID** — `MMDD-序号` 格式（如 `1220-1`），每日序号重置，原子持久化计数器
- **Pending 队列** — 任务先入 `pending` 状态，由 2 秒消费循环经 `claim_next_pending()`（PG 使用 `FOR UPDATE SKIP LOCKED`）逐个认领并喂给 worker 池
- **下载进度持久化** — 每 50 条消息自动保存 `last_read_message_id`，中断不丢进度
- **下载历史持久化** — 完成/失败/跳过记录由统一存储层持久化（`log/download_history.json` 或 PostgreSQL `tgdown_tasks`）
- **手动终止** — 停止任务时未完成文件记入失败列表（原因：手动终止）

### FLOOD_WAIT 与静默限速治理（V3.1）

- **非阻塞式等待** — 设置冷却时间戳，不 sleep，不卡死整个队列
- **Pending 消费者限速** — `get_messages` 遇到 FloodWait 时全局冷却，任务保持 `pending`
- **下载限速** — 累计 FloodWait > 600 秒则跳过该文件；官方 FloodWait 420 `<= 30s` 静默等待，`> 30s` 触发分层通知
- **消息编辑限速** — `edit_message` 遇到 FloodWait 时设置 node 级冷却，且严格与 User Client 下载隔离
- **静默限速检测 V3.1（`module/throttle.py`）** — 单级全局状态机（`NORMAL <-> THROTTLED`），采用「60s 窗口/5s 桶，零速桶占比 ≥ 60% 且中位桶速 `p50 < 5 KB/s` 持续 30s」主判定并列「多任务饿死占比 ≥ 60% 持续 30s」（V3.1），辅以 90s 无进度与极低均速兜底，精准识别偶发尖峰下的假健康限速且不误杀稳定低速；恢复门槛为 60s 均速 ≥ 200 KB/s 持续稳定 60s（且饿死占比 ≤ 20%）
- **限速置顶状态卡（`module/pin_status.py`）** — 进入限速时在 Bot 私聊发送并置顶单张状态卡，仅在状态切换点原地更新，恢复后默认保留 60 秒自动撤顶删除（零周期性 edit）

### WebUI

- **Material Design 3（M3）现代控制台** — 纯原生 HTML/CSS/JS（无第三方框架），支持浅色/深色主题切换、桌面左侧导航轨 + 移动端底部导航栏与可折叠实时驾驶舱、PWA 安装（`manifest.json` + 多尺寸图标）
- **四大导航（含「失败 / 已跳过」双子视图）**：
  - 📥 **下载中** — 活跃下载，实时进度 / 速度 / ETA / 暂停与取消
  - ⏳ **待下载** — Pending 队列分页展示、等待时长、暂停态标识与恢复继续
  - ✅ **已完成** — 无限滚动、服务端搜索、清空历史记录（不删磁盘文件）与可选删本地文件
  - ⚠️ **失败 / 已跳过（M3 分段切换）** — 「失败」展示错误原因、源消息链接与单条/批量重试；「已跳过」展示去重/已存在等跳过审计记录，支持原因 Chip 筛选、搜索、查看去重对比详情、单条强制下载与清空记录
- **实时速度（方案 C）** — 分任务 1 秒结算桶，全局总速度 = 所有活跃分任务速度精确整数相加，5 秒无结算回调归零
- **热调并发与容器自重启** — 1–6 分段按钮实时伸缩 worker 池；页面加载自动探测 `GET /get_capabilities`，挂载 `/var/run/docker.sock` 时显示右上角「重启容器」按钮与确认弹窗（未挂载时自动隐藏，仅重启自身容器，重启后自动轮询恢复并刷新页面）

### 通知

- **单任务单卡片（HTML）与频率闸门** — 统一使用 `ParseMode.HTML`，进度刷新采用 20% 台阶阈值驱动（`notify.card_progress_step_pct: 20`，无周期保活编辑），并受全局 `EditMessage` 频率闸门保护（默认每 chat 每分钟最多 10 次）；终态卡片不显示文件大小并自动清空按钮
- **通知故障隔离** — Bot 侧 `FloodWait 420` 严格隔离不阻塞 User Client 下载；`send_initial_card` 永不抛异常，任何渲染/网络/RPC 故障均安全降级，确保通知异常绝不阻断任务入队落库
- **完成通知** — 终态按 `msg_id` 集合权威去重统计，撞限速自动进入终态补偿队列确保送达
- **失败通知** — 列出归一化错误原因与可点击原消息链接（批量最多展示 5 条 + WebUI 查看提示），单文件失败支持一键重试
- **交互控制** — 任务卡内嵌 `[暂停]/[继续]/[取消]/[重试]` 按钮，与精简 `/stop` 面板及 WebUI 操作实时同步
- **分层限速告警与置顶状态卡** — 官方 FloodWait 420（`> 30s` 通知）、连续连接超时（≥ 3 次）与全局静默限速 V3.1 分层去重告警（触发/恢复各一次），并支持 Bot 私聊置顶状态卡自动切换与撤顶
- **重启复用卡片** — 持久化 `reply_message_id` / `reply_chat_id`，重启恢复与重试复用原任务卡不重复刷屏

### 其他

- **多语言** — 默认中文（`ZH`），支持中/英切换（配置文件兼容 `RU` / `UA`）
- **rclone 云盘上传** — 下载完成后可选上传到云盘
- **代理支持** — Pyrogram 原生代理 + Docker 环境变量代理
- **本地开发模式** — `run_local.py` 无需 Telegram 账号，Mock 数据调试 WebUI
- **日志分离** — `tdl.log`（主日志）+ `download.log`（下载日志），10MB 轮转，保留 30 天

---

## 架构设计

```
┌─────────────────────────────────────────────────────┐
│                    Docker Container                  │
│                                                       │
│  ┌──────────┐   ┌──────────────┐   ┌──────────────┐ │
│  │ Bot (TG) │   │  WebUI :5000 │   │  Worker Pool │ │
│  │ Pyrogram │   │   Flask (M3) │   │ (1-6 workers)│ │
│  └────┬─────┘   └──────┬───────┘   └──────┬───────┘ │
│       │                │                   │         │
│       │    ┌───────────┼───────────────────┘         │
│       │    │           │                             │
│       ▼    ▼           ▼                             │
│  ┌────────────────────────────┐                      │
│  │  Naming + Dedupe Precheck  │                      │
│  │  asyncio.Queue (msg, node) │                      │
│  └────────────┬───────────────┘                      │
│               │                                      │
│               ▼                                      │
│  ┌────────────────────────────┐                      │
│  │  Pending Consumer Loop     │                      │
│  │  (every 2s, fill workers)  │                      │
│  └────────────┬───────────────┘                      │
│               │                                      │
│               ▼                                      │
│  ┌───────────────────────────────────────┐           │
│  │  统一存储层 (module/storage/)          │           │
│  │  ├─ FileBackend: ./log/*.json         │           │
│  │  └─ PostgresBackend: tgdown_tasks     │           │
│  │                      + dedupe_index   │           │
│  └───────────────────────────────────────┘           │
│                                                       │
│  ┌────────────────────────────┐                      │
│  │  Downloads / Sessions      │                      │
│  │  /app/downloads/           │                      │
│  │  /app/sessions/            │                      │
│  └────────────────────────────┘                      │
└─────────────────────────────────────────────────────┘
```

### 核心流程

1. **用户发命令 / 转发** → Naming + Dedupe 轻量预检（100ms fail-open）→ 创建 `TaskNode` → `save_task()` 持久化（`pending`）→ 消费循环认领并调用 `add_download_task()` 入队
2. **Worker 从队列取任务** → `download_task()` → `download_media()` → Pyrogram 下载
3. **进度回调** → `update_download_status()` 仅更新内存 `_download_result`（方案 C：1 秒结算桶，5 秒归零）→ 跨 20% 进度台阶且通过全局编辑闸门时刷新 Bot 任务卡
4. **下载完成** → 校验文件大小并归位后调用 `record_completed_download()` 落盘 `completed` 并更新去重索引 → `complete_task()` 清理活跃记录
5. **下载失败** → `add_failed_download()` 记入失败列表 → WebUI 可重试
6. **容器重启** → `recover_interrupted_tasks()` 将单条未完成任务重置为 `pending`（批量/转发标为 `interrupted`）→ 2 秒消费循环逐个喂入 worker

### Pending 消费者机制

重启时所有未完成单条任务统一进入 `pending` 队列，而非直接恢复，彻底避免 100+ 任务同时恢复引发 `FLOOD_WAIT` 风暴：

```
pending task → claim_next_pending() (pending -> fetching) → get_messages(300s timeout)
    ├─ 成功 → 创建 placeholder → add_download_task() → mark_downloading() → worker 下载
    ├─ FloodWait / FloodPremiumWait → 全局冷却 → 释放回 pending → 通知用户
    ├─ 超时 / 网络错误 → 指数退避（60s..600s）→ 释放回 pending（网络问题永不判死）
    └─ 永久错误 / 消息已删 → 记入失败列表 → 移出活跃队列

_pending_consumer_loop() 每 2 秒：
    └─ 填充最多 max_download_task 个 pending 任务到 worker 队列
```

### Pyrogram 补丁与 TCP 超时

Pyrogram 默认 `TCP.TIMEOUT=10s`，在 TG 限速时容易触发连接拆除与 MTProto 重连风暴。项目在 `module/patches/pyrogram_patches.py` 中集中管理启动超时、分片与 `TCP.TIMEOUT=900` 补丁：

```python
from module.patches.pyrogram_patches import apply_pyrogram_patches
apply_pyrogram_patches(tcp_timeout=900)
```

---

## 智能命名与去重

### 坏文件名自动命名（`module/naming.py` + `module/group_caption.py`）

- **12 类内置规则（R01–R12）+ Layer 2 语义兜底**：自动识别中文日期、纯数字、相机/录屏导出名、UUID、水印转存、随机哈希、时间戳、占位词等无意义文件名；对已具备可读标题的文件零干预。
- **相册 caption 主动补拉**：在转发 Ack 与下载阶段，由 User Client 自动补拉同 `media_group_id` 兄弟消息的 caption 并缓存，清洗 Emoji / 推广标签后派生安全文件名，支持 `max_len`、`max_bytes`、`allow_patterns`、`per_chat` 按频道覆盖。
- **存量目录批处理工具**：
  - `scripts/dump_channel.py`：拷贝临时 session 快照导出频道元数据，不锁主进程；
  - `scripts/rename_bad_names.py`：默认 `--dry-run` 预览，确认后加 `--go` 执行，同步改名 `-poster.jpg` / `.nfo` 等 sidecar 并生成回滚 TSV。

### 下载去重与跳过审计（`module/dedupe/`）

- **零额外磁盘哈希 & 100ms fail-open**：预检仅使用 Telegram 媒体元数据（`file_unique_id`、分辨率、时长、体积），任何超时或异常均 fail-open 放行正常下载。
- **三类识别**：精确重复（同 `file_unique_id`）、在途并发重复（`duplicate_inflight`）与低清版本（`duplicate_version`，默认 `shadow_mode: true` 只记录不拦截）；受保护转发任务默认豁免。
- **可观测与强制下载**：PG 模式写入 `tgdown_media_index`（无 PG 时原子写入 `./log/dedupe_index.json`）；被跳过任务可在 WebUI「失败 / 已跳过 → 已跳过」页签展开比对详情并一键点击「强制下载」（`POST /force_download`）。

---

## 快速开始

### Docker 部署（推荐：直接拉取 Docker Hub 镜像）

官方镜像已发布至 Docker Hub：`henryshi1109/tgdown`（`linux/amd64`）。

```bash
# 1. 拉取镜像
docker pull henryshi1109/tgdown:latest

# 2. 准备目录与配置（无需克隆源码，直接从镜像导出配置模板）
mkdir -p tgdown && cd tgdown
docker run --rm --entrypoint cat henryshi1109/tgdown:latest /app/config.yaml.example > config.yaml
touch data.yaml
# 编辑 config.yaml，填入 api_id / api_hash / bot_token / allowed_user_ids

# 3. 准备 docker-compose.yaml（可直接使用仓库根目录的 docker-compose.yaml）
```

最小 `docker-compose.yaml` 示例：

```yaml
services:
  hermes-telegram-downloader:
    image: henryshi1109/tgdown:latest
    # image: henryshi1109/tgdown:2026-1220-1  # 生产环境推荐锁版本
    container_name: hermes-telegram-downloader
    network_mode: bridge
    stdin_open: true
    tty: true
    ports:
      - "5000:5000"
    environment:
      - TZ=Asia/Shanghai
    volumes:
      - "./downloads:/app/downloads/"
      - "./config.yaml:/app/config.yaml"
      - "./data.yaml:/app/data.yaml"
      - "./log:/app/log/"
      - "./sessions:/app/sessions"
      - "./temp:/app/temp"
      # 可选：启用 WebUI 一键重启容器按钮（仅限可信内网）
      # - "/var/run/docker.sock:/var/run/docker.sock"
    restart: unless-stopped
```

启动与首次授权：

```bash
# 首次前台运行（用于输入手机号与验证码登录 Telegram）
docker compose run --rm hermes-telegram-downloader

# 登录成功并生成 sessions/ 后，改为后台常驻运行
docker compose up -d

# 查看日志
docker compose logs -f
```

> **源码自建兜底**：如需修改代码自建镜像，克隆仓库后取消 `docker-compose.yaml` 中的 `build: .` 注释并执行 `docker compose build`（NAS 等直连 Docker Hub 受限环境如遇 BuildKit 超时，改用 `DOCKER_BUILDKIT=0 docker compose build`）。完整部署、挂载清单、PostgreSQL 切换/回滚与备份恢复手册见 [DEPLOY.md](./DEPLOY.md)。

### 手动安装

```bash
git clone https://github.com/MangoIsIllegal/hermes-telegram-downloader.git
cd hermes-telegram-downloader
pip install -r requirements.txt

cp config.yaml.example config.yaml
# 编辑 config.yaml...

python media_downloader.py
```

### 本地开发模式

```bash
# 无需 Telegram 账号，Mock 数据启动 WebUI
python run_local.py
# 访问 http://localhost:5000
```

---

## 配置说明

### config.yaml

完整注释配置请参考 [config.yaml.example](./config.yaml.example)，以下为常用配置片段：

```yaml
# Telegram API 凭证（必填）
api_id: your_api_id
api_hash: your_api_hash
bot_token: your_bot_token  # Bot Token，用于 Bot 命令交互

# 媒体类型与格式过滤
media_types:
  - audio
  - document
  - photo
  - video
  - voice
  - animation

file_formats:
  audio: [all]
  document: [pdf, epub]
  video: [mp4]

# 下载与路径
save_path: /app/downloads
file_name_prefix:
  - file_name
hide_file_name: false
date_format: ''  # 留空不建日期子目录；缺省该键时默认 '%Y_%m'

# 并发与 WebUI
max_download_task: 5
web_host: 0.0.0.0
web_port: 5000

# 权限与语言
allowed_user_ids:
  - 'me'
language: ZH
enable_download_txt: false
log_level: DEBUG

# 代理（按需配置）
proxy:
  scheme: http
  hostname: your-proxy-host
  port: 20172
```

### 配置参数说明

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `api_id` | Telegram API ID（[my.telegram.org](https://my.telegram.org/apps)） | — |
| `api_hash` | Telegram API Hash | — |
| `bot_token` | Bot Token（[@BotFather](https://t.me/BotFather)） | — |
| `media_types` | 下载的媒体类型列表 | — |
| `file_formats` | 各类型文件格式过滤 | — |
| `save_path` | 文件保存路径 | `./downloads` |
| `max_download_task` | 并发下载 worker 数（1–6，WebUI 可实时调整） | `5` |
| `web_host` | WebUI 监听地址 | `0.0.0.0` |
| `web_port` | WebUI 端口 | `5000` |
| `allowed_user_ids` | 允许使用 Bot 的用户 ID（`'me'` = 自己） | `[]` |
| `language` | 界面与通知语言（`ZH` / `EN` / `RU` / `UA`） | `ZH` |
| `proxy` | 代理配置（`scheme` / `hostname` / `port`） | `{}` |
| `log_level` | 日志级别 | `INFO` |
| `hide_file_name` | 隐藏文件名（UI 显示 `****.mp4`） | `false` |
| `enable_download_txt` | 纯文本消息保存为 `.txt` | `false` |
| `date_format` | 日期目录格式（置空 `''` 不建日期子目录；缺省键默认 `%Y_%m`） | `%Y_%m` |
| `storage.backend` | 任务与历史存储后端（`file` / `postgres`） | `file` |
| `naming.*` | 坏名自动命名开关（`enabled`）、长度/字节上限（`max_len: 80` / `max_bytes: 180`）、语义兜底、表情剥离与 `per_chat` 按频道覆盖 | 默认启用 |
| `dedupe.*` | 下载去重开关（`enabled`）、`shadow_mode`（默认 `true`）、预检超时（`100ms`）、最小体积（`10MB`）、受保护转发豁免与 JSON 回退路径 | 默认启用（低清观测） |
| `rate_limit.*` | 全局限速检测 V3.1（零速桶占比 `0.60`、p50 `5.0 KB/s`、任务饿死占比 `0.60`、恢复均速 `200 KB/s`）及 `pin_status` 置顶状态卡配置 | 默认启用 |
| `notify.*` | 全局通知开关（`enabled`）、全局编辑闸门（`edit_global_per_min: 10`）、进度台阶（`card_progress_step_pct: 20`） | 默认启用 |

---

## 存储后端

任务队列、下载历史、暂停状态、去重索引与每日任务计数器通过统一存储层（`module/storage/`）持久化，`storage.backend` 支持两种后端：

- **`file`（默认）**：沿用 `./log/` 下的本地 JSON 文件，零额外依赖，兼容存量部署。
- **`postgres`**：使用 PostgreSQL 持久化（基于 `psycopg3` 连接池），启动时按序自动执行 `module/storage/migrations/*.sql` 幂等 DDL（当前含 `001_init.sql` 与 `002_dedupe_index.sql`）。

### 配置示例（`config.yaml`）

```yaml
storage:
  backend: postgres  # 可选: file（默认）| postgres

  file:
    data_dir: ./log

  postgres:
    host: 127.0.0.1
    port: 5432
    dbname: tgdown
    user: tgdown
    password: ""               # 留空并通过环境变量 TGDOWN_PG_PASSWORD 注入，避免明文落盘
    sslmode: prefer
    pool_min: 2
    pool_max: 8
    connect_timeout: 5
    statement_timeout_ms: 10000
    auto_migrate: true
    on_startup_failure: fail_fast  # 默认 fail_fast，启动自检失败后退出交由 compose 重启
```

### 切换与回滚

- **切换至 PostgreSQL**：停容器 → 运行 `scripts/migrate_json_to_pg.py --dry-run` 与 `--verify` 导入校验 → 将 `config.yaml` 的 `storage.backend` 改为 `postgres` 并注入 `TGDOWN_PG_PASSWORD` → 启动容器。
- **回滚至 `file`**：停容器 → 将 `storage.backend` 改回 `file`（必要时从 `log/backup_pre_pg_*` 还原 JSON 快照）→ 启动容器。

详细操作手册见 [DEPLOY.md](./DEPLOY.md#postgresql-存储后端切换与回滚)。

### 数据迁移脚本

使用 [scripts/migrate_json_to_pg.py](./scripts/migrate_json_to_pg.py) 将存量 `./log/*.json` 幂等导入 PostgreSQL（正式导入前默认自动备份至 `log/backup_pre_pg_<timestamp>/`）：

```bash
# 1. 演练模式：仅解析并输出迁移计划，不写入 PostgreSQL
python scripts/migrate_json_to_pg.py --config config.yaml --dry-run

# 2. 正式导入 + 全量计数与 20 条字段抽样校验（任一偏差均返回非零退出码）
TGDOWN_PG_PASSWORD='<your-password>' python scripts/migrate_json_to_pg.py --config config.yaml --verify

# 也可通过环境变量 DATABASE_URL 指定目标库（不要将密码写入命令行或仓库）
DATABASE_URL='postgresql://tgdown@127.0.0.1:5432/tgdown' TGDOWN_PG_PASSWORD='<your-password>' \
  python scripts/migrate_json_to_pg.py --log-dir ./log --verify
```

### 存储后端测试脚本

使用 [scripts/test_storage_backends.py](./scripts/test_storage_backends.py) 运行双后端契约与并发测试：

```bash
# 仅运行本地 FileBackend 与门面/工厂测试（无需 PostgreSQL）
python scripts/test_storage_backends.py

# 连同 PostgreSQL 后端测试一起运行
# 注意：TGDOWN_TEST_DATABASE_URL 必须指向库名包含 test 的独立测试库（如 *_test），
# 测试前后会 TRUNCATE 数据表，脚本对非测试库会直接拒绝退出（防误清生产库）
TGDOWN_TEST_DATABASE_URL='postgresql://tgdown@127.0.0.1:5432/tgdown_test' TGDOWN_PG_PASSWORD='<your-password>' \
  python scripts/test_storage_backends.py
```

---

## Bot 命令

| 命令 | 说明 | 示例 |
|------|------|------|
| `/download <link> <start> <end> [filter]` | 批量下载消息 | `/download https://t.me/c/123 1 100` |
| `/forward <src> <dst> <start> <end> [filter]` | 转发消息到目标群组 | `/forward https://t.me/c/A https://t.me/c/B 1 500` |
| `/forward_to_comments <src> <dst> <start> <end>` | 转发媒体到评论区 | `/forward_to_comments https://t.me/c/A https://t.me/c/B 1 10` |
| `/listen_forward <src> <dst> [filter]` | 实时监听并自动转发 | `/listen_forward https://t.me/c/A https://t.me/c/B` |
| `/get_info <link>` | 获取群组/频道/消息信息 | `/get_info https://t.me/c/123/456` |
| `/add_ad <keyword>` | 添加广告关键词（转发时跳过） | `/add_ad 推广` |
| `/remove_ad <keyword>` | 移除广告关键词 | `/remove_ad 推广` |
| `/add_replace_ad <msg_link> <keyword>` | 添加替换规则（从 caption 删除） | `/add_replace_ad https://t.me/c/123/456 广告` |
| `/remove_replace_ad <msg_link> <keyword>` | 移除替换规则 | `/remove_replace_ad https://t.me/c/123/456 广告` |
| `/set_ad <msg_link> <ad_text>` | 设置群组追加广告（空文本删除） | `/set_ad https://t.me/c/123 关注我` |
| `/set_language <lang>` | 设置界面与通知语言（`zh`/`en`，配置文件兼容 `ru`/`ua`） | `/set_language zh` |
| `/stop` | 停止下载/转发/监听（交互式按钮） | `/stop` |
| `/help` `/start` | 显示帮助 | — |

### 快捷操作（无需命令）

- **发送 `t.me` 链接** → 下载单条消息
- **转发媒体消息给 Bot** → 下载该媒体（优先从源频道下载，并自动补拉相册 caption 命名）

### 消息 ID 说明

- `start_id = 1` → 从最早的消息开始
- `end_id = 0` → 直到最新消息
- `[filter]` 可选，支持日期/文件名等过滤

---

## Web API

> **安全边界说明**：WebUI 无内置登录认证，定位为本机/内网裸接口，所有 `POST` 写接口均开启同源校验（`Origin`/`Referer` 同源或 `X-Requested-With: fetch`）与下载目录白名单校验。**切勿直接暴露到公网**；如需远程访问，请通过 VPN 或反向代理（Nginx / Caddy / Authelia 等）前置身份认证。

以下为 `module/web.py` 全部 29 个端点：

| 端点 | 方法 | 说明 |
|------|------|------|
| `/` | GET | WebUI 主页（`Cache-Control: no-cache`） |
| `/get_download_list` | GET | 下载列表（支持 `already_down=true/false`、`offset`、`limit`、`search`，含可选 `dedupe` 字段） |
| `/get_completed_count` | GET | 已完成数量（轻量轮询） |
| `/get_completed_list` | GET | 分页获取已完成列表（`offset`/`limit`/`search`，含可选结构化 `dedupe` 字段） |
| `/get_skipped_count` | GET | 已跳过审计记录总数（支持可选 `?reason=` 按原因过滤） |
| `/get_skipped_list` | GET | 分页获取已跳过审计任务（`offset`/`limit`/`search`/`reason`，含去重对比详情与 `force_downloadable`） |
| `/force_download` | POST | 强制下载单条 `skipped` 且 `force_downloadable=true` 任务（`task_id`，写去重排除项并重新入队） |
| `/clear_skipped` | POST | 清空已跳过审计记录（不影响去重索引与磁盘文件） |
| `/get_pending_list` | GET | Pending 队列（支持 `offset`/`limit` 分页，返回 `{"tasks":[...], "total":N}`，含 `is_paused` / `queue_label` / 可选 `dedupe`） |
| `/get_failed_downloads` | GET | 失败列表（按时间倒序，含归一化错误原因、源消息链接及可选 `dedupe`） |
| `/get_download_status` | GET | 总下载速度（方案 C：活跃分任务 1s 结算桶速度精确相加，含 `download_speed_bps`） |
| `/get_download_state` | GET | 全局下载状态（`downloading` / `paused`） |
| `/get_flood_wait` | GET | FloodWait 420 冷却状态 + 全局限速 V3.1 快照 `throttle`（`zero_bucket_ratio`、`p50_kbps`、`starve_ratio`、`starved_tasks` 等） |
| `/get_app_version` | GET | 应用版本（读 `utils.__version__`，前端也用于重启后存活探活） |
| `/get_storage_backend` | GET | 当前生效的存储后端（`file` / `postgres`） |
| `/get_capabilities` | GET | 探测可选运行能力（返回 `{"can_restart": bool}`，前端据此自动显示/隐藏重启按钮） |
| `/restart_container` | POST | 容器自重启（仅重启 `/etc/hostname` 自身容器，不接客户端参数；需挂载 `/var/run/docker.sock`，延迟 1s 执行） |
| `/get_max_workers` | GET | 当前最大并发 worker 数 |
| `/set_max_workers` | POST | 动态调整并发 worker 数（`n=1..6`，热伸缩池并写回配置） |
| `/check_file_exists` | POST | 检查任务本地文件是否存在（支持 `task_id`、`scope` 及 `save_path` 安全白名单校验） |
| `/set_download_state` | POST | 全局暂停/恢复（`state=pause` / `state=continue`） |
| `/pause_task` | POST | 暂停单个任务并同步 Bot 卡片 |
| `/resume_task` | POST | 恢复单个任务（支持活跃任务或暂停态 pending 任务） |
| `/delete_task` | POST | 删除单条任务（支持 `task_id`、`scope=active\|pending\|completed\|failed\|skipped` 及 `delete_file=true`） |
| `/batch_delete` | POST | 批量删除（JSON：`{"task_ids": [...], "scope": "...", "delete_file": false}`，支持 `skipped`） |
| `/clear_completed` | POST | 清空已完成历史记录（仅清记录，不删除磁盘文件） |
| `/retry_task` | POST | 重试失败任务（PG 走原子状态流转 `failed -> pending`，复用原 Bot 卡） |
| `/batch_retry` | POST | 批量重试（JSON：`{"task_ids": [...]}`） |
| `/remove_pending` | POST | 移除 `pending` / `interrupted` 任务并清理内存与卡片 |

---

## Docker 管理

```bash
# 拉取最新镜像并升级（推荐）
docker compose pull && docker compose up -d

# 启动 / 停止 / 重启 / 日志
docker compose up -d
docker compose down
docker compose restart
docker compose logs -f

# 本地源码构建兜底（compose 中启用 build: .）
docker compose build && docker compose up -d
# NAS 等直连 Docker Hub 受限环境如遇 BuildKit 超时：
# DOCKER_BUILDKIT=0 docker compose build && docker compose up -d
```

### 数据持久化

容器基础运行仅挂载以下 6 项个性化配置与运行时数据目录（不包含源码挂载），详细说明与环境变量（含 `WEB_SECRET_KEY` / `TGDOWN_PG_PASSWORD`）见 [DEPLOY.md](./DEPLOY.md)：

| 路径 | 说明 |
|------|------|
| `./downloads/` | 下载的文件 |
| `./config.yaml` | 配置文件 |
| `./data.yaml` | 运行时数据（`ids_to_retry` 等） |
| `./log/` | 日志 + `file` 后端任务持久化 JSON + `dedupe_index.json` + 迁移前备份（`backup_pre_pg_*`） |
| `./sessions/` | Telegram session 文件 |
| `./temp/` | 下载临时文件 |

> **可选挂载（WebUI 重启容器按钮）**：如需通过 WebUI 触发容器自重启（`POST /restart_container`），需在 `docker-compose.yaml` 中额外挂载 `/var/run/docker.sock:/var/run/docker.sock`（可写）。注意挂载 `docker.sock` 具备较高宿主机权限，仅建议在可信内网使用；不挂载时前端通过 `GET /get_capabilities` 自动隐藏重启按钮，不影响其它功能。

---

## 相比上游的改动

基于 [tangyoha/telegram_media_downloader](https://github.com/tangyoha/telegram_media_downloader) v2.2.6 深度改造。

### 新增模块

| 模块 / 脚本 | 说明 |
|-------------|------|
| `module/storage/` | 统一双后端存储层（`FileBackend` JSON / `PostgresBackend` `psycopg3` 连接池 + 幂等迁移） |
| `module/task_store.py` | 任务持久化与崩溃恢复门面层 |
| `module/notify.py` | HTML 单任务卡、20% 台阶刷新、全局编辑闸门、终态补偿与通知异常隔离 |
| `module/throttle.py` | 全局限速检测 V3.1（零速桶占比 + p50 + 多任务饿死并列主判定） |
| `module/pin_status.py` | Bot 私聊限速置顶状态卡（状态切换点驱动，零周期 edit） |
| `module/naming.py` / `module/group_caption.py` | 12 类坏名正则 + 语义兜底命名与 User Client 相册 caption 补拉 |
| `module/dedupe/` | 下载去重引擎（PG 索引 + 本地 JSON 回退、在途去重、低清观测与强制下载排除） |
| `module/patches/pyrogram_patches.py` | Pyrogram 补丁集中管理（`TCP.TIMEOUT=900`、启动超时等） |
| `module/runtime.py` | 跨线程共享运行时与 worker 池热伸缩调度 |
| `scripts/migrate_json_to_pg.py` | `./log/*.json` → PostgreSQL 幂等迁移与抽样校验脚本 |
| `scripts/dump_channel.py` / `scripts/rename_bad_names.py` | 存量频道元数据导出与坏文件名批量重命名工具（支持 sidecar 与回滚 TSV） |
| `run_local.py` | 本地 WebUI 开发调试模式（Mock 数据，无需 Telegram） |

### 核心改动

| 改动 | 上游 | 本项目 |
|------|------|--------|
| **任务持久化** | 无（重启丢任务） | 统一存储层（JSON / PostgreSQL），崩溃后自动恢复 |
| **下载历史与跳过审计** | 无 | 完成 / 失败 / 已跳过全量持久化与查询 |
| **任务 ID** | 纯递增整数 | `MMDD-序号` 格式，每日重置，持久化计数器 |
| **Web UI** | layui 框架 | 原生 Material Design 3 控制台，浅色/深色主题 + PWA + 桌面与移动端自适应 |
| **WebUI 功能** | 基础列表 | 4 主导航（含失败/已跳过双子视图）+ 暂停/恢复 + 删除 + 重试 + 强制下载 + 搜索 + 容器自重启 |
| **Pending 队列** | 无 | 重启任务统一入 pending，逐个消费，防 FLOOD_WAIT 风暴 |
| **FLOOD_WAIT** | 阻塞 sleep | 非阻塞冷却时间戳，分层通知，不卡死队列 |
| **静默限速** | 不检测 | 限速检测 V3.1（零速桶占比 + p50 + 任务饿死并列主判定）→ WebUI 横幅 + Bot 私聊置顶状态卡 |
| **并发任务数** | 固定（config） | WebUI 1–6 分段按钮动态调整，热伸缩 worker 池实时生效 |
| **进度通知** | 定时轮询 | 20% 台阶驱动（无保活编辑）+ 全局编辑闸门 + 通知故障隔离 + 终态按 `msg_id` 去重 |
| **智能命名与去重** | 无 | 12 类坏名规则 + 语义兜底自动命名 + 零哈希下载去重预检 |
| **失败处理** | 仅日志 | 失败列表持久化 + 归一化错误原因 + 源链接 + WebUI 重试 |
| **停止任务** | 直接停止 | 未完成文件记入失败列表（手动终止），不留残留 |
| **TCP 超时** | 10s（默认） | 900s（集中封装于 `pyrogram_patches.py`），防止限速时 reconnect 风暴 |
| **下载重试** | 3 次 5s 间隔 | 3 次分级退避（连接错误 `10s/60s/300s`，超时 `60s/120s/300s`，续传网络错独立退避） |
| **大小不匹配** | 直接覆盖 | 备份 `.bak` 后重下，成功删备份 |
| **文件引用过期** | 日志记录 | 自动 `fetch_message` 刷新引用 |
| **日志** | 单文件 | `tdl.log` + `download.log`，10MB 轮转，30 天保留 |
| **Docker** | 单阶段 | 多阶段 Alpine 白名单镜像 + entrypoint 自检 + healthcheck + Docker Hub 自动发版 |
| **版本号** | v2.2.6 | 日期式版本 `YYYY-MMDD-X`（唯一源头 `utils/__init__.py`，见 [VERSIONING.md](./VERSIONING.md)） |

---

## License

[MIT](./LICENSE)

## 致谢

- 原项目：[tangyoha/telegram_media_downloader](https://github.com/tangyoha/telegram_media_downloader)
- Pyrogram：[pyrogram](https://github.com/pyrogram/pyrogram)
