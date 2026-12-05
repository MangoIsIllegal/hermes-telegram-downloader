# tgdown Bot 通知重构：复审问题修复报告（Fix2）

> 基于独立复审报告 `docs/bot-notification-audit-20261205.md`（3 个 P0、9 个 P1、7 个 P2），逐条核对源码属实后完成全部修复与真实契约测试补强。本轮未执行 commit / push / deploy / 重启容器，所有改动保留在工作区。

---

## 一、逐条核对与修复清单

### P0（3/3 属实并已修复）

| 编号 | 复审项 | 结论 | 根因与修复要点 | 验证用例 |
|------|--------|------|----------------|----------|
| **P0-1** | `pyrogram_extension.update_upload_stat` 缩进错位 | **已修复** | 删除插入在 `if node.upload_stat_dict.get(message_id):` 与 `else:` 之间的重复 `if getattr(node, "bot", None): await task_notifier.on_progress(node)`，使初始化 `UploadProgressStat` 的 `else` 分支恢复可达，且每次回调仅触发 1 次 `on_progress`、`node.bot=None` 不再覆盖重置对象。 | `test_notify.py::test_p0_update_upload_stat_and_protected_skip_forward`（连续两次调用真实函数，断言 `upload_stat_dict[42]` 创建且 `upload_size` 200→600、`on_progress` 每次仅调用 1 次、`bot=None` 保持同实例递增） |
| **P0-2** | `pg_backend.update_extra_data` 缺 `import json` 及 JSON `null` 风险 | **已修复** | 在 `module/storage/pg_backend.py` 顶部补充 `import json`；SQL 改用 `CASE WHEN jsonb_typeof(extra_data) = 'object' THEN extra_data ELSE '{}'::jsonb END \|\| %s::jsonb` 兼防 SQL `NULL` / JSON `null` / 非对象退化；限定 `_resolve_matching_ids(..., allowed_statuses=("pending", "fetching", "downloading", "interrupted"))`。 | `test_notify.py::test_p0_pg_update_extra_data_and_file_null_extra_data`（伪游标调用真实 `PostgresStorageBackend.update_extra_data` 校验 JSON 序列化、防 `null` SQL 与活跃状态过滤）+ `test_storage_backends.py::test_12_update_extra_data_contract`（PG 真库环境待 `TGDOWN_TEST_DATABASE_URL` 执行） |
| **P0-3** | 失败卡 `[🔄 重试]` 在节点 >3 秒清理后 100% 失效 | **已修复** | 1) `module/notify.py` `build_task_keyboard` 在 `TaskPhase.FAILED` 改用 `f"t:retry:{_display_id(node)}"`（带 64 字节 UTF-8 上限回落保护）；2) `module/storage/file_backend.py` `mark_failed` 同步落盘 `internal_task_id`、`_failed_dict_to_record` 还原 `TaskRecord.id`、`retry_failed` 同时支持按 `task_id`（display_id）、`internal_task_id` 与 `chat_id_msg_id` 匹配，兼容已发出的旧按钮。 | `test_notify.py::test_callbacks_pause_resume_cancel_retry_legacy_and_listen_stop`（用 `build_task_keyboard` 真实产出 `t:retry:1205-72`，先 `remove_task_node(702)` 模拟 >3s 清理后再点击，验证零新发消息且复用原卡编辑为“重试排队中”；同时验证旧 `t:retry:7020` 按钮仍可重试） |

### P1（9/9 属实并已修复）

| 编号 | 复审项 | 结论 | 根因与修复要点 | 验证用例 |
|------|--------|------|----------------|----------|
| **P1-1** | `update_reply_message` / `_consume_one_pending` 局部 import 致 `UnboundLocalError` | **已修复** | 删除 `update_reply_message` 内两处局部 `from module.task_store import complete_task`，以及 `_consume_one_pending` 内三处局部 `from module.download_stat import add_failed_download`（及冗余 `from module.app import TaskNode`），统一使用模块顶部导入。 | `test_notify.py::test_p1_zombie_branch_and_consume_empty_msg_no_unbound_local`（全新调用直接进入僵尸分支及 `queued_ok=False + msg.empty=True` 分支，确认无 `UnboundLocalError` 且失败记录写入存储） |
| **P1-2** | `download_from_link` 截胡带 `t.me` caption 的转发媒体 | **已修复** | `module/bot.py` `_register_bot_handlers` 为 `download_from_link` 增加 `pyrogram.filters.text &`，避免 `filters.regex` 匹配媒体 `caption`；保留 `download_forward_media` 的 `media_filter & ~web_page_filter`。 | `test_notify.py::test_p1_download_from_link_filter_requires_text`（调用真实 `_register_bot_handlers` 断言 filter 组合含 `text`、`regex` 与 `media & ~web_page`） |
| **P1-3** | 终态补偿 `_runner` 与 `refresh_task_card` 并发重复补发 | **已修复** | `_deliver_terminal` 入口检测若 `_pending_final_tasks[tid_str]` 已有运行中补偿任务则直接返回 `False`；`_runner()` 在 `await self._sleep` 之外，用 `async with self._lock_for(node):` 包裹 `_attempt_terminal_send_or_edit` 及 `node.final_notified = True` / `release_task`，并在 `finally` 中仅当仍是当前任务时清理登记。 | `test_notify.py::test_terminal_retry_runner_and_concurrent_refresh_single_delivery`（可挂起 `send_message` 模拟 `_runner` 执行补发时并发调 `refresh_task_card`，断言最终只发出 1 条终态消息） |
| **P1-4** | 带过滤器批量任务非终态进度卡死 `N/N (100%)` | **已修复** | `compute_task_stats` 非终态下载分支区分入队已完成数 `queued_done = max(total_download_task, stats.success + stats.failed + node.skip_download_task)` 与 `remaining_queued = max(0, total_task - queued_done)`，令 `stats.total = max(total_task, stats.done + remaining_queued)`，终态仍严格满足 `total == success + failed + skipped`。 | `test_notify.py::test_filtered_batch_task_stats_non_terminal_and_terminal`（`total_task=5, total_download_task=1`, 1 成功 + 95 过滤跳过 → 非终态 `done=96, total=100, progress_pct=96`，终态 `total=100=5+0+95`） |
| **P1-5** | WebUI 卡片同步（历史 completed/failed 被改取消、pending resume 错显下载中、`/batch_delete` 与 PG `/batch_retry` 漏同步） | **已修复** | 1) `sync_task_card_for_webui` 与 `web_delete_task` 对 `delete`/`cancel`/`remove_pending` 严格限定仅活跃状态 `("pending", "fetching", "downloading", "interrupted")` 同步，已完成/失败或已 `final_notified` 任务绝不篡改旧卡；2) `sync_task_card_for_webui` 的 `resume` 改为 `force_phase=None, is_paused=False` 并按 `rec.status` 区分 `QUEUED` / `RUNNING`；3) `web_batch_delete`（预读活跃记录）与 PG `web_batch_retry` 补调 `schedule_webui_card_sync`。 | `test_notify.py::test_p1_webui_sync_pending_cancel_throttle_and_listen_replace` + `test_web_notify_contract.py`（真实调用 `web_delete_task`、`web_batch_delete`、PG `web_batch_retry` 与 `sync_task_card_for_webui`） |
| **P1-6** | pending 卡片 `[⏹ 取消]` 在内存无节点时未真正删除任务 | **已修复** | `on_query_handler` 在 `action in ("cancel", "stop")` 且 `node is None` 时，回查 `storage.find_task(tid_str, allowed_statuses=("pending", "fetching", "interrupted"))`，执行 `mark_task_cancelled` + `storage.delete_task` + `cleanup_pending_task_memory` + `delete_download_result_entry`，并构造轻量节点将原卡刷新为 `TaskPhase.CANCELLED`。 | `test_notify.py::test_p1_webui_sync_pending_cancel_throttle_and_listen_replace`（直接 `save_task` 不入内存 `task_node`，点 `t:cancel:864` 后存储记录删除、原卡编辑为“任务已取消”且清按钮） |
| **P1-7** | 暂停恢复/空闲未清零 `ThrottleNotifier` 低速计时器致恢复后立即误报 | **已修复** | `ThrottleNotifier` 新增同步方法 `clear_speed_timers()`（清零 `slow_since` / `recovery_since` 及 `kind == "slow_speed"` 的 `active`，保留 `flood_wait` / `timeout` 冷却）；`module/download_stat.py` 在 `_maybe_reset_throttle_if_idle`、`pause_task`、`resume_task` 中同步调用。 | `test_notify.py::test_p1_webui_sync_pending_cancel_throttle_and_listen_replace`（采样低速 → `pause_task` → 推进 180s → `resume_task` → 再次低速采样，断言不立即返回 `"notified"` 且计时重新起算） |
| **P1-8** | `compute_task_stats` 漏读真实键 `db_id`；`FileStorageBackend.update_extra_data` 对 `extra_data=None` 崩溃 | **已修复** | 1) `module/notify.py` `compute_task_stats` 改读 `str(item.get("db_id") or item.get("id") or "")` 同时兼容 `internal_task_id`；2) `FileStorageBackend.update_extra_data` 改为校验 `isinstance(extra, dict)`，遇到 `None` 安全重置为 `{}`。 | `test_notify.py::test_move_task_to_failed_without_counter_gate`（改用 `TaskRecord.to_legacy_failed_dict()` 真实产物并测无 `display_id` 命中 `db_id`）+ `test_p0_pg_update_extra_data_and_file_null_extra_data`（旧 `bot_tasks.json` 含 `"extra_data": null`） |
| **P1-9** | 受保护转发下载阶段 `SkipDownload` 未计入 `skip_forward_task` 致漏记或误判 `EMPTY` | **已修复** | 1) `module/pyrogram_extension.py` `upload_telegram_chat` 在 `download_status is DownloadStatus.SkipDownload and message.media` 路径同步 `node.stat_forward(ForwardStatus.SkipForward)`（覆盖普通消息与媒体组）；2) `module/notify.py` `compute_task_stats` 转发分支取 `max(skip_forward_task, skip_download_task)` 防止全跳过误判 `EMPTY`。 | `test_notify.py::test_p0_update_upload_stat_and_protected_skip_forward` + `test_protected_forward_skip_download_and_upload_card_and_href_escape`（含 `success=3, skip_download=2, total=5` 与全跳过不判 `EMPTY`） |

### P2（7/7 属实并已修复）

| 编号 | 复审项 | 结论 | 修复要点 | 验证方式 |
|------|--------|------|----------|----------|
| **P2-1** | `StorageBackend` Protocol 缺 `update_extra_data` 且 File/PG 匹配语义不一致 | **已修复** | `module/storage/base.py` 补 `update_extra_data` 签名；File 与 PG 统一限定活跃任务（`pending`/`fetching`/`downloading`/`interrupted`），先按内部 `task_id` 再按 `display_id` 匹配。 | `test_storage_backends.py::test_12_update_extra_data_contract`（校验 `isinstance(backend, StorageBackend)` 及双 ID 合并幂等） |
| **P2-2** | 同频道重复 `/listen_forward` 旧卡停留在运行中且保留按钮 | **已修复** | `module/bot.py` `set_listen_forward_msg` 在替换 `old_node` 并移除前，调用 `task_notifier.refresh_task_card(old_node, force=True, force_phase=TaskPhase.CANCELLED)` 刷新为“监听转发已停止”并清按钮。 | `test_notify.py::test_p1_webui_sync_pending_cancel_throttle_and_listen_replace`（调用真实 `set_listen_forward_msg` 断言旧卡更新且 `reply_markup=None`） |
| **P2-3** | 转发任务上传阶段被通用上传分支截断，丢失路由与已处理数 | **已修复** | `module/notify.py` `render_task_card` 将通用上传分支限定为 `not is_forward`，并在 `is_forward` 分支纳入 `TaskPhase.UPLOADING`，激活原死代码展示路由、已处理计数与 TG 上传进度条。 | `test_notify.py::test_protected_forward_skip_download_and_upload_card_and_href_escape` |
| **P2-4** | `href` 使用 `quote=False` 存在属性注入闭合风险 | **已修复** | `module/notify.py` 新增 `esc_attr()`（`html.escape(..., quote=True)`），两处 `<a href="...">` 均改为 `esc_attr(...)`。 | `test_notify.py::test_protected_forward_skip_download_and_upload_card_and_href_escape`（含 `"` 的 URL 转义为 `&quot;` 并通过 `_TagBalanceChecker`） |
| **P2-5** | 后台 `create_task` 无强引用、`query.answer` 偏慢、`stop` 未有界等终态、EN 模式 toast/skip_reason 残留中文 | **已修复** | 1) `module/bot.py` 新增 `_bg_tasks` + `_spawn_bg_task`，`media_downloader.py` 新增 `_bg_notify_tasks` + `_spawn_notify_task` 强引用托管；2) `on_query_handler` 与 `_handle_card_retry_callback` 确认可执行的分支先 `await _safe_answer_query` 再编辑卡片；3) `TaskNotifier.flush_pending_finals(timeout=...)` 支持有界等待并在超时后取消未完重试，`stop_download_bot` 关闭前 `timeout=5.0` 等待；4) `module/notify.py` 补齐 `notify_text`（中英 toast/面板文案）与 `format_skip_reason`（中英跳过原因），`media_downloader.py` 写入规范键 `file_exists`/`format_excluded`/`no_media`。 | `test_notify.py::test_p1_webui_sync_pending_cancel_throttle_and_listen_replace`（`Language.EN` 回调 toast 与 skip_reason 零中文断言）+ `test_flush_pending_finals_bounded_timeout` |
| **P2-6** | `/set_language` 文档写 `en/ru/zh/ua` 与代码 `ZH`/`EN` 不一致 | **已修复** | 更新 `README.md:409` 与 `README_EN.md:377` 为 `zh`/`en` 并注明配置文件向后兼容 `ru`/`ua`。 | 人工比对 `module/bot.py:889` 与 `render_language_usage()` 一致 |
| **P2-7** | 测试中两处手写假串/假键掩盖 P0-3 / P1-8，且缺真实模块契约用例 | **已修复** | 移除 `test_notify.py` 手写 `"t:retry:1205-72"` 与虚构 `"internal_task_id"` 键，补齐 `update_upload_stat`、`pg_backend.update_extra_data`、僵尸/空消息分支、WebUI 同步等真实函数契约测试，新增 `scripts/test_web_notify_contract.py`。 | `test_notify.py`（16 → 25 项全绿）+ `test_web_notify_contract.py`（2 项全绿）+ `test_storage_backends.py`（+1 共享契约项） |

---

## 二、既有测试修改说明（遵循硬性要求 #3）

本轮未削弱或删除任何既有断言；仅调整了 3 处与真实契约不符的旧测试数据，使其更严格贴合真实实现：

1. `scripts/test_notify.py::test_single_file_all_phases`：`self.assertIn("t:retry:101", ...)` → `self.assertIn("t:retry:1205-3", ...)`。原因：P0-3 修复后 `build_task_keyboard` 为 `FAILED` 卡片编码 `task_id_display`（`1205-3`）而非内部 ID（`101`），旧断言本身绑定了修复前的错误契约。
2. `scripts/test_notify.py::test_move_task_to_failed_without_counter_gate`：由手写含虚构 `"internal_task_id"` 键的 dict 改为调用真实 `TaskRecord(...).to_legacy_failed_dict()`（输出真实 `"db_id"` 键），并新增无 `task_id_display` 场景断言，测试更严格。
3. `scripts/test_notify.py::test_callbacks_pause_resume_cancel_retry_legacy_and_listen_stop`：由手写 `"t:retry:1205-72"` 改为读取 `build_task_keyboard(failed_node, TaskPhase.FAILED)` 真实生成的 `callback_data`，并在点击前调用 `bot_mod._bot.remove_task_node(failed_node.task_id)` 模拟 >3s 清理，同时额外增加旧版 `t:retry:7020` 兼容断言。

---

## 三、改动文件清单

- 核心代码：
  - `module/pyrogram_extension.py`（P0-1, P1-9）
  - `module/storage/pg_backend.py`（P0-2, P2-1）
  - `module/storage/file_backend.py`（P0-3, P1-8, P2-1）
  - `module/storage/base.py`（P2-1）
  - `module/notify.py`（P0-3, P1-3, P1-4, P1-7, P1-8, P1-9, P2-3, P2-4, P2-5）
  - `module/bot.py`（P1-1, P1-2, P1-5, P1-6, P2-2, P2-5）
  - `module/download_stat.py`（P1-7）
  - `module/web.py`（P1-5）
  - `media_downloader.py`（P2-5）
- 文档：
  - `README.md`（P2-6）
  - `README_EN.md`（P2-6）
  - `docs/bot-notification-fix2-report.md`（本报告）
- 测试：
  - `scripts/test_notify.py`（修正 3 处旧契约 + 新增 9 项真实契约测试，共 25 项）
  - `scripts/test_storage_backends.py`（新增 `test_12_update_extra_data_contract` 共享契约测试）
  - `scripts/test_web_notify_contract.py`（新增 WebUI 路由卡片同步契约测试，2 项）

---

## 四、全套验证原始输出摘要

环境：Windows + Python 3.14.9（纯 stdlib，未安装 `pyrogram` / `flask` / `psycopg` / `ruamel`），仓库 `./log` 不存在（`Test-Path ./log == False`）。

1. **字节码编译 + 纯 stdlib 导入校验**：
   ```
   python -m py_compile module/pyrogram_extension.py module/storage/pg_backend.py module/storage/file_backend.py module/storage/base.py module/notify.py module/bot.py module/download_stat.py module/web.py media_downloader.py scripts/test_notify.py scripts/test_storage_backends.py scripts/test_web_notify_contract.py
   python -c "import module.notify; print('STDLIB_IMPORT_OK', module.notify.TaskPhase.COMPLETED.value)"
   -> exit 0, STDLIB_IMPORT_OK completed
   ```
2. **`python scripts/test_notify.py`**：
   ```
   Ran 25 tests in 0.485s
   OK
   ```
3. **`python scripts/test_web_notify_contract.py`**：
   ```
   Ran 2 tests in 0.230s
   OK
   ```
4. **`python scripts/test_storage_backends.py`**：
   ```
   Ran 40 tests in 2.308s
   OK (skipped=16)
   ```
   跳过明细（均因本地 Windows 缺第三方/PG 服务环境）：
   - `TestPostgresBackend` 共 14 项：`TGDOWN_TEST_DATABASE_URL not set; skipping PostgreSQL backend tests`
   - `test_m10_m12_web_csrf_cache_and_pending_resume`：`flask not installed in local stdlib test environment`
   - `test_round41a_bot_consume_lock_and_stopped_cleanup`：`pyrogram/ruamel not installed in local stdlib test environment`
5. **`python scripts/test_round6_regressions.py`**：
   ```
   Ran 12 tests in 0.600s
   OK
   ```
6. **`python scripts/check_secrets.py --all`**：
   ```
   Secret check passed (0 violations).
   ```
7. **`git diff --check`**：
   ```
   exit 0（无空白/冲突标记错误）
   ```
8. **`python scripts/deploy_whitelist.py --dry-run`**：
   ```
   Whitelist resolved: 40 files (one-way deploy)
   Secret check passed (0 violations).
   ```

---

## 五、剩余风险与 Docker / NAS 发布前必测清单

当前 Windows 本地环境缺少真实 `tangyoha/pyrogram` fork、真实 Flask HTTP 上下文与真实 PostgreSQL (`psycopg3`) 实例，以下 4 类项需在容器 / NAS 环境补测确认：

1. **容器内全量自动化回归（零 skip）**：
   - 在含 `pyrogram`/`flask`/`ruamel`/`psycopg` 且配置 `TGDOWN_TEST_DATABASE_URL` 的环境中运行：`python scripts/test_notify.py`、`python scripts/test_web_notify_contract.py`、`python scripts/test_storage_backends.py`（验证 PG 全部 14 项含 `test_12_update_extra_data_contract` 通过）、`python scripts/test_round6_regressions.py`。
2. **真实 Telegram Bot API 行为**：
   - 核实 `tangyoha/pyrogram` fork 下 `edit_message_text(..., reply_markup=None)` 与 `edit_message_reply_markup(..., reply_markup=None)` 终态按钮真实清空；
   - 核实带 `https://t.me/...` 开头 `caption` 的转发视频/图片走 `download_forward_media` 正常下载，而纯文本带网页预览的 `https://t.me/...` 走 `download_from_link`。
3. **真实端到端交互冒烟**：
   - 单文件失败等待 >5 秒（节点已清理）后点失败卡 `[🔄 重试]`，分别在 File 与 PG 后端验证复用原卡且成功入队；
   - 容器重启后对仍在 `pending` 的任务卡点 `[⏹ 取消]`，确认队列记录被删除且卡片更新为“任务已取消”；
   - 受保护频道 `/forward` 验证下载进度、TG 上传进度（保留 `源 → 目标` 与已处理计数）及下载阶段跳过计入 `跳过` 而不误判 `EMPTY`；
   - 带过滤器批量 `/download` 验证进行中不再卡 `100%`、终态 `共 = 成功 + 失败 + 跳过`；
   - WebUI 单条/批量删除（含历史 `completed`/`failed` 不改旧卡）、pending 恢复显示“排队中”、PG 批量重试同步原卡；
   - `/set_language en` 后核验卡片、跳过原因与按钮 toast 无中文残留；同频道重复 `/listen_forward` 验证旧卡变为已停止并清按钮。
4. **已知非阻塞提示**：
   - 历史已入库但尚未触发过本轮 `mark_failed` 的极旧 `download_history.json` 失败条目不含 `internal_task_id`，但新发出的失败卡均已改为 `t:retry:<display_id>`（匹配其原有 `"task_id"` 字段），因此不受影响。
