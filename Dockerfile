FROM python:3.11.9-alpine AS build

WORKDIR /app

# Build deps for pip packages that need compilation
RUN apk add --no-cache --virtual .build-deps gcc musl-dev

# Install python deps
COPY requirements.txt /app/
RUN pip install --no-cache-dir --timeout 120 --retries 8 -r requirements.txt

# Install rclone (runtime binary)
RUN apk add --no-cache rclone


FROM python:3.11.9-alpine AS runtime

ARG VERSION=dev

LABEL org.opencontainers.image.title="tgdown (Hermes Telegram Downloader)" \
      org.opencontainers.image.description="Telegram media downloader, forwarder & listener with task persistence, crash recovery, and Material 3 WebUI" \
      org.opencontainers.image.source="https://github.com/MangoIsIllegal/hermes-telegram-downloader" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${VERSION}"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Runtime timezone data (for TZ=Asia/Shanghai) and CA certificates (for rclone HTTPS)
RUN apk add --no-cache tzdata ca-certificates

# Copy installed deps from build stage
COPY --from=build /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages

# Copy rclone to the path expected by the app (matches code default: ./rclone/rclone)
COPY --from=build /usr/bin/rclone /app/rclone/rclone

# Whitelist explicit COPY (excludes docs, scripts, tests, markdown, local configs)
COPY media_downloader.py /app/media_downloader.py
COPY module/ /app/module/
COPY utils/ /app/utils/
COPY config.yaml.example /app/config.yaml.example
COPY docker-entrypoint.sh /app/docker-entrypoint.sh

# Normalize line endings (Windows CRLF -> LF) and ensure entrypoint is executable
RUN sed -i 's/\r$//' /app/docker-entrypoint.sh && chmod +x /app/docker-entrypoint.sh

EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://127.0.0.1:5000/get_app_version', timeout=3)" || exit 1

ENTRYPOINT ["/app/docker-entrypoint.sh"]
