# AGENTS.md — 仓库协作约定（AI 助手必读）

本仓库在多台设备（公司机、家里机、NAS 部署目录）间迭代，任何 AI 助手（agy / Hermes / Claude Code 等）动手前必须先读本文件：

1. **版本号规范**：见 [VERSIONING.md](./VERSIONING.md)。格式 `YYYY-MMDD-X`（如 `2026-1215-1`，同日后缀递增）。唯一源头是 `utils/__init__.py` 的 `__version__`；产生用户可见变更并提交/部署前必须递增版本号。
2. **脱敏**：`config.yaml` / `data.yaml` / `sessions/` / `log/` / 含密钥与内网地址的内容**永不入库**；NAS 实例配置永不回写仓库（单向 git→NAS）。
3. **compose 边界**：可增删无用挂载，但**禁止改**用户本机个性化映射（如 `<host_downloads_dir> → /app/downloads`）与自定义配置（TZ/端口/代理/config 内容）。
4. **分支策略**：单人项目，直接 `master` 提交；发布用 `YYYY-MMDD-X` tag。
5. **部署形态**：正式发版优先拉取 Docker Hub 预构建镜像（`henryshi1109/tgdown`）或本地纯镜像构建；NAS 仅在验证单文件小改动时可使用 `docker cp + restart` 应急热更新，依赖变更或正式发布必须更新镜像（受限网络构建前先看 [DEPLOY.md](./DEPLOY.md)）。
6. **测试与脱敏门禁**：提交前必跑 `python scripts/check_secrets.py --all`（0 违规）；按改动范围执行 `scripts/test_*.py` 回归套件（共 19 个单测，覆盖命名 `test_naming.py`/`test_group_caption.py`、限速与速度 `test_rate_limit_v2.py`/`test_rate_limit_v3.py`/`test_starvation.py`/`test_pin_status.py`/`test_speed_display.py`/`test_speed_option_c.py`、通知 `test_notify.py`/`test_notify_isolation.py`/`test_edit_gate.py`/`test_web_notify_contract.py`、去重 `test_dedupe.py`/`test_web_dedupe_contract.py`/`test_bot_dedupe_contract.py`、重启/存储/回归 `test_restart_endpoint.py`/`test_storage_backends.py`/`test_forward_hang_fix.py`/`test_round6_regressions.py`，能用容器真环境优先跑容器）。
