# AGENTS.md — 仓库协作约定（AI 助手必读）

本仓库在多台设备（公司机、家里机、NAS 部署目录）间迭代，任何 AI 助手（agy / Hermes / Claude Code 等）动手前必须先读本文件：

1. **版本号规范**：见 [VERSIONING.md](./VERSIONING.md)。格式 `YYYY-MMDD-X`（如 `2026-1215-1`，同日后缀递增）。唯一源头是 `utils/__init__.py` 的 `__version__`；产生用户可见变更并提交/部署前必须递增版本号。
2. **脱敏**：`config.yaml` / `data.yaml` / `sessions/` / `log/` / 含密钥与内网地址的内容**永不入库**；NAS 实例配置永不回写仓库（单向 git→NAS）。
3. **compose 边界**：可增删无用挂载，但**禁止改**用户个性化映射（如 `/volume3/henry个人资料本地 → /app/downloads`）与自定义配置（TZ/端口/config 内容）。
4. **分支策略**：单人项目，直接 `master` 提交；发布用 `YYYY-MMDD-X` tag。
5. **部署形态**：NAS 走"纯镜像构建源"实例目录，日常热更新用 `docker cp + restart`；镜像重建仅在需要时进行（NAS 直连 Docker Hub/alpine/pypi 受限，构建前先看 DEPLOY.md）。
6. **测试**：改动命名/限速/通知等核心逻辑后，至少跑 `scripts/test_naming.py`、`scripts/test_starvation.py`、`scripts/test_pin_status.py`、`scripts/test_group_caption.py`（能用容器真环境就跑容器）。
