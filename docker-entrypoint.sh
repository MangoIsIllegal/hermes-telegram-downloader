#!/bin/sh
set -e

# Ensure runtime directories exist
mkdir -p /app/log /app/sessions /app/temp /app/downloads

# Guard against missing or mis-mounted config.yaml (e.g. Docker auto-created directory)
if [ -d /app/config.yaml ]; then
  cat >&2 <<'EOF'
[tgdown] 错误：/app/config.yaml 当前是一个目录而非文件！
通常是因为宿主机尚未创建 config.yaml 就执行了 docker compose up，导致 Docker 自动建了同名目录。

请按以下步骤修复：
  1. 停止容器：docker compose down
  2. 删除误建目录并生成配置模板：
       rm -rf config.yaml
       cp config.yaml.example config.yaml
     （若仅使用镜像部署，可从镜像导出模板：
       docker run --rm --entrypoint cat henryshi1109/tgdown:latest /app/config.yaml.example > config.yaml）
  3. 编辑 config.yaml，至少填入 api_id、api_hash（及 bot_token / allowed_user_ids）
  4. 首次授权前台运行：docker compose run --rm hermes-telegram-downloader
     登录成功后后台启动：docker compose up -d
EOF
  exit 1
fi

if [ ! -f /app/config.yaml ]; then
  cat >&2 <<'EOF'
[tgdown] 错误：未找到配置文件 /app/config.yaml！

请先在宿主机准备配置文件后再启动：
  1. 复制模板：cp config.yaml.example config.yaml
     （若仅使用镜像部署，可从镜像导出模板：
       docker run --rm --entrypoint cat henryshi1109/tgdown:latest /app/config.yaml.example > config.yaml）
  2. 编辑 config.yaml，填入 Telegram api_id、api_hash（及 bot_token / allowed_user_ids）
  3. 确保 data.yaml 为普通文件（可先执行 touch data.yaml）
  4. 首次授权前台运行：docker compose run --rm hermes-telegram-downloader
     登录成功后后台启动：docker compose up -d
EOF
  exit 1
fi

# Guard against mis-mounted data.yaml directory; auto-create empty YAML if missing
if [ -d /app/data.yaml ]; then
  cat >&2 <<'EOF'
[tgdown] 错误：/app/data.yaml 当前是一个目录而非文件！
请先在宿主机修复后再启动：
  docker compose down
  rm -rf data.yaml && touch data.yaml
  docker compose up -d
EOF
  exit 1
fi

if [ ! -f /app/data.yaml ]; then
  echo "[tgdown] 未检测到 /app/data.yaml，已自动初始化为空 YAML 文件。"
  printf '{}\n' > /app/data.yaml
fi

exec python -u media_downloader.py "$@"
