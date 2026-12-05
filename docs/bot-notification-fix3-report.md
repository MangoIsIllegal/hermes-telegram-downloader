# tgdown Bot 通知重构：第二轮复审问题修复报告（Fix3）

> 基于第二轮独立复审报告 `docs/bot-notification-audit2-20261205.md`（1 个 P0、6 个 P1、2 个完整 P2 及 1 条原文截断的 P2 项），逐条核对源码属实后完成全部修复与真实契约测试补强。本轮未执行 commit / push / deploy / 重启容器，所有改动保留在工作区。

---

## 一、逐条核对与修复清单

### P0（1/1 属实并已修复）

| 编号 | 复审项 | 结论 | 根因与修复要点 | 验证用例 |
|------|--------|------|----------------|----------|
| **P0-1** | `web.py` & `file_backend.py` — File 后端通过 WebUI 重试失败任务（>3 秒节点已清理）双发卡片；`save_task=False` 遗留孤儿“重试排队中”卡；命中旧节点未取消终态补偿 | **【已修复】** | 1) `module/storage/file_backend.py`：`mark_failed` 在移除单文件 `_bot_tasks` 记录前提取 `extra_data.reply_message_id` / `reply_chat_id`（并保留原同 `(chat_id, msg_id)` 失败记录中的旧值作为兜底）写入 `failed_entry`；`_failed_dict_to_record` 还原至 `TaskRecord.extra_data`；`retry_failed` 同步带回新任务 `extra_data`；`find_task` 失败分支补齐 `internal_task_id` 匹配。<br>2) `module/storage/base.py`：`TaskRecord.to_legacy_failed_dict` 透出 `reply_message_id` / `reply_chat_id` 供 WebUI 路由 `target` 读取。<br>3) `module/notify.py`：`TaskNotifier` 新增 `cancel_pending_final(task_id)` 供旧节点摘除时取消未完成终态补偿。<br>4) `module/web.py`：`web_retry_task` / `web_batch_retry` 传出 `reply_message_id` / `reply_chat_id` 给 `_async_retry_download`；`_async_retry_download` 按“内存 `old_node` → 入参 `reply_message_id`/`reply_chat_id` → 存储 failed 记录”优先级复用原卡；命中 `old_node` 时立即 `cancel_pending_final` 并 `remove_task_node`；若 `save_task` 返回 `False` 且本次新发了卡片（`sent_new_card` 为真），编辑该卡为 `render_duplicate_task(existing_did)` 并置 `reply_markup=None`。 | `test_storage_backends.py::test_13_mark_failed_and_retry_preserve_reply_card` + `test_web_notify_contract.py::test_p0_file_backend_async_retry_reuses_card_and_reclaims_duplicate_card`（覆盖 File 后端 `save_task(reply=5001)` → `mark_failed` → 删内存节点 → `_async_retry_download` 断言 `sent==[]` 且编辑 `5001`、命中 `old_node` 取消终态补偿与摘除旧节点、以及 `save_task=False` 回收占位卡为“已在队列中”且 `reply_markup=None`） |

---

### P1（6/6 属实并已修复）

| 编号 | 复审项 | 结论 | 根因与修复要点 | 验证用例 |
|------|--------|------|----------------|----------|
| **P1-1** | `bot.py` — `/stop` 面板 `s:one:<tid>` 缺终态守卫致 3 秒窗口误删已完成历史；提前清 `_download_result` 破坏“手动终止”失败落库 | **【已修复】** | 1) `module/bot.py` 新增 `_is_node_terminal(node)`，在 `s:one:<tid>`、`_cancel_or_stop_node_and_refresh` 入口及 `get_active_tasks()` 统一过滤 `final_notified` 或（非 `ListenForward` 且 `is_finish()`）的终态节点；命中时 `s:one` 弹出 `toast_task_finished` 并刷新面板，不停止、不删库。<br>2) `_cancel_or_stop_node_and_refresh` 先执行 `node.stop_transmission()` 与 `_bot.stop_task(str(tid))`；若 `node.total_task > 0`，先调用 `_cleanup_stopped_task(node)` 记录“手动终止”至失败列表并仅清理未完成进度，再清理 `pending/fetching/interrupted` 占位；若 `node.total_task == 0`，仅清理待执行记录与未完成占位（改用 `_delete_download_progress(..., allowed_statuses=("pending","fetching","downloading"))`，绝不触碰已完成历史）。 | `test_notify.py::test_fix3_p1_stop_one_terminal_guard_and_cancel_records_manual_stop`（验证已完成节点仍在内存时点击 `s:one` 返回“已结束”且 `list_completed()` 保留记录；下载中单文件点 `t:cancel` 在 `list_failed()` 写入“手动终止”） |
| **P1-2** | `bot.py` & `notify.py` — 重启后 pending 卡片暂停/继续误报“已结束”；`resume` 硬传 `force_phase=TaskPhase.RUNNING` 致排队中误显下载中 | **【已修复】** | 1) `module/bot.py` `on_query_handler` 在 `node is None and action in ("pause", "resume")` 时回查 `storage.find_task(tid_str, allowed_statuses=("pending","fetching","downloading","interrupted"))`，按记录执行 pause/resume 并通过共用 `_build_light_node_from_record` 刷新卡片。<br>2) `on_query_handler` 内存节点 `resume` 改为 `force_phase=None, is_paused=False`。<br>3) `module/notify.py` `TaskNotifier.refresh_task_card` 在进入 `PAUSED` 时保存 `node._pre_pause_phase`，`resolve_task_phase` 在恢复（`is_paused=False`）时按 `_pre_pause_phase` 还原，确保排队中暂停再继续显示“排队中”（带 `[⏹ 取消]`），下载中暂停再继续保持“下载中”（带 `[⏸ 暂停]`）。 | `test_notify.py::test_fix3_p1_restarted_pending_pause_resume_and_queued_resume` + 既有 `test_callbacks_pause_resume_cancel_retry_legacy_and_listen_stop`（覆盖重启后无内存节点 pending 暂停→`t:resume` 显示排队中带 `[⏹ 取消]`，以及内存 QUEUED / RUNNING 节点各自暂停再继续的准确阶段恢复） |
| **P1-3** | `download_stat.py` — 明确 `FloodWait` / 连接超时触发时 WebUI 误显示“静默限速 0 秒” | **【已修复】** | `module/download_stat.py` `update_download_status` 同步 `_throttle_state` 时严格区分 `throttle_notifier.kind == "slow_speed"`：仅 `throttle_notifier.active and throttle_notifier.kind == "slow_speed"` 置 `_throttle_state["notified"] = True`；当 `FloodWait` / `timeout` 激活时 `since` 与 `recovery_since` 置 `0.0`，避免 WebUI `/get_flood_wait` 误亮静默限速横幅。 | `test_notify.py::test_fix3_p1_throttle_flood_not_silent_and_send_failure_rollback`（触发 `notify_flood_wait` 后调用真实 `update_download_status`，断言 `get_throttle_snapshot()["notified"] is False` 且 `since == 0.0`） |
| **P1-4** | `bot.py` — 单文件失败卡连续双击 `[🔄 重试]` 竞态清空新排队卡的 `[⏹ 取消]` 按钮 | **【已修复】** | `module/bot.py` `_handle_card_retry_callback` 的 `retried is None` 分支先检查 `_bot.task_node` 是否存在绑定同一 `card_msg_id` 且未终态/未停止的活跃 `TaskNode`；若存在则仅 `query.answer` 提示，不调用 `_clear_query_keyboard`；同时在首次重试成功时若原 `existing_node` 仍在内存且 ID 不同，主动取消其挂起终态补偿并移除旧节点。 | `test_notify.py::test_fix3_p1_double_click_retry_keeps_new_card_keyboard`（连续两次同 callback/mid 点击，断言第一次编辑出 `[⏹ 取消]` 按钮，第二次 `markup_cleared == []`） |
| **P1-5** | `bot.py` — 从存储重建 `TaskNode` 时 `rec.msg_limit or 1` 且未恢复 `task_type`/`dst_chat_title`，导致 `limit=0` 批量/转发任务卡错位 | **【已修复】** | `module/bot.py` 抽出共用 `_build_light_node_from_record(rec, ...)`：`rec.task_type in ("batch_download", "forward")` 保留 `limit=int(rec.msg_limit or 0)`；`forward`/`listen_forward` 恢复 `TaskType.Forward`/`TaskType.ListenForward`、`upload_telegram_chat_id=extra.get("dst_chat_id")`、`dst_chat_title=extra.get("dst_chat_title", "")`；单文件保持 `limit=int(rec.msg_limit or 1)`。`sync_task_card_for_webui` 与 `on_query_handler` 存储回退统一复用该函数。 | `test_notify.py::test_fix3_p1_rebuild_light_node_preserves_forward_and_zero_limit`（构造 `task_type="forward", msg_limit=0, status="interrupted"`，分别触发 `sync_task_card_for_webui("delete", ...)` 与 `on_query_handler(..., "t:stop:...")`，断言包含 `源频道Alpha → 目标频道Beta` 且 `batch_download` 保持 `limit=0`） |
| **P1-6** | `notify.py` — `ThrottleNotifier` 发送告警失败后仍保留 `active=True`，后续误发“限速已恢复”幽灵通知 | **【已修复】** | `module/notify.py` `ThrottleNotifier` 的 `notify_flood_wait`、`notify_timeout` 与 `on_speed_sample`（有 Bot 通道时）均改为先执行 `await send_html(...)`，仅在发送成功后才置 `self.active = True` / `self.kind` / `self.notified_at`；发送抛异常时保持未激活状态并分别返回 `False` / `False` / `None`，后续 `notify_recovered_if_active` 绝不凭空发恢复通知。 | `test_notify.py::test_fix3_p1_throttle_flood_not_silent_and_send_failure_rollback`（向 `send_side_effects` 注入 `RuntimeError`，验证三种方法均不置 `active=True` 且后续 `notify_recovered_if_active` 返回 `False`、`len(sent) == 0`） |

---

### P2（2/2 完整项属实并已修复；1 条原文截断项已核查说明）

| 编号 | 复审项 | 结论 | 根因与修复要点 | 验证用例 |
|------|--------|------|----------------|----------|
| **P2-1** | `notify.py` — 3800 字符极端兜底未重新转义 HTML；`send_html` / `edit_html` 降级重试仅 pop `parse_mode` 未显式传 `ParseMode.DISABLED` | **【已修复】** | 1) `_append_failed_block_with_budget`（含 `failed_items` 为空但 `base_lines` 超长时）先 `_strip_html_tags` 转纯文本、按预算截断并重新 `esc(...)`，循环微调确保严格 `<= budget` 且不截断实体、HTML 标签平衡。<br>2) 新增 `get_disabled_parse_mode()`（存在 `pyrogram.enums.ParseMode.DISABLED` 时返回该枚举，否则返回 `"disabled"` 兼容无 Pyrogram 环境与 mock），`send_html` / `edit_html` 捕获实体解析错误降级重试时显式传入 `parse_mode=get_disabled_parse_mode()`。 | `test_notify.py::test_fix3_p2_html_fallback_escape_disabled_mode_and_nobot_guard`（校验含 `<foo>&bar` 超 3800 字符文本降级后 `len <= 3800`、转义为 `&lt;foo&gt;&amp;bar` 且通过 `_TagBalanceChecker`；校验 `send_html` / `edit_html` 降级显式传 `ParseMode.DISABLED` / `"disabled"`） |
| **P2-2** | `pyrogram_extension.py:1109` — `node.bot=None` 且 `reply_message_id=0` 时的旧契约边界偏移 | **【已修复】** | `module/pyrogram_extension.py` `_report_bot_status` 入口增加守卫：`if getattr(node, "bot", None) is None and not getattr(node, "reply_message_id", 0): return False`，防止无 Bot 且无既有卡片的节点回退用 user `client` 补发消息。 | `test_notify.py::test_fix3_p2_html_fallback_escape_disabled_mode_and_nobot_guard`（对 `TaskNode(bot=None, reply_message_id=0, from_user_id=9001)` 调用 `report_bot_status(..., immediate_reply=True)`，断言返回 `False` 且 `sent == []`） |
| **P2-3** | `docs/bot-notification-audit2-20261205.md:88` — 末行原文在 `[file_backend.py]` 处截断（无正文） | **【无法验证（原文截断）/已主动自查补齐】** | 复审报告第 88 行原文为 `- **[P2] [file_backend.py](file:///.../file_backend.py`（无换行、无问题描述）。主动复核 `git diff module/storage/file_backend.py` 全部改动后，顺手补齐了两处 File/PG 语义对齐：`update_extra_data` 补加活跃状态过滤 `("pending","fetching","downloading","interrupted")`，以及 `find_task` 失败分支补齐 `internal_task_id` 匹配。 | `test_storage_backends.py::test_12_update_extra_data_contract` + `test_13_mark_failed_and_retry_preserve_reply_card` |

---

## 二、改动文件清单

- 核心代码（仅涉及本次复审问题，未改动无关业务/compose/config/session/log/temp）：
  - `module/storage/file_backend.py`（P0-1, P2-3 自查对齐）
  - `module/storage/base.py`（P0-1：`to_legacy_failed_dict` 透出 `reply_message_id` / `reply_chat_id`）
  - `module/web.py`（P0-1：WebUI 重试复用原卡、移除 `old_node` 并取消终态补偿、`save_task=False` 回收占位卡）
  - `module/bot.py`（P1-1, P1-2, P1-4, P1-5）
  - `module/download_stat.py`（P1-3：`_throttle_state` 仅跟踪 `slow_speed`）
  - `module/notify.py`（P0-1 `cancel_pending_final`, P1-2 `_pre_pause_phase`, P1-6 `ThrottleNotifier` 发送失败回滚, P2-1 HTML 兜底与 `ParseMode.DISABLED`）
  - `module/pyrogram_extension.py`（P2-2：`node.bot=None` 且无 `reply_message_id` 守卫）
- 测试代码（未删除或弱化任何既有断言）：
  - `scripts/test_notify.py`（新增 6 项 Fix3 真实契约测试，25 → 31 项）
  - `scripts/test_web_notify_contract.py`（新增 P0 真实契约测试，2 → 3 项）
  - `scripts/test_storage_backends.py`（新增共享契约测试 `test_13_mark_failed_and_retry_preserve_reply_card`，40 → 42 项）
- 文档：
  - `docs/bot-notification-fix3-report.md`（本报告；`README.md` 与其他无关文档未改动）

---

## 三、全套验证原始输出摘要

测试环境：Windows + Python 3.14.9（本地无 `pyrogram` / `flask` / `psycopg` 服务，仓库 `./log` 不存在：`LOG_EXISTS=False`）。

1. **`py_compile` + 纯 stdlib 导入校验**：
   ```
   python -m py_compile module/storage/file_backend.py module/storage/base.py module/web.py module/bot.py module/download_stat.py module/notify.py module/pyrogram_extension.py scripts/test_notify.py scripts/test_web_notify_contract.py scripts/test_storage_backends.py scripts/test_round6_regressions.py
   python -c "import module.notify; print('STDLIB_IMPORT_OK', module.notify.TaskPhase.COMPLETED.value, module.notify.get_disabled_parse_mode())"
   -> exit 0
   -> STDLIB_IMPORT_OK completed disabled
   ```
2. **`python scripts/test_notify.py`**：
   ```
   Ran 31 tests in 0.520s
   OK
   ```
3. **`python scripts/test_web_notify_contract.py`**：
   ```
   Ran 3 tests in 0.343s
   OK
   ```
4. **`python scripts/test_storage_backends.py`**：
   ```
   Ran 42 tests in 2.397s
   OK (skipped=17)
   ```
   跳过明细（均为本地环境无 PG / Flask / Pyrogram）：
   - `TestPostgresBackend` 共 15 项（含新增 `test_13_mark_failed_and_retry_preserve_reply_card`）：`TGDOWN_TEST_DATABASE_URL not set; skipping PostgreSQL backend tests`
   - `test_m10_m12_web_csrf_cache_and_pending_resume`：`flask not installed in local stdlib test environment`
   - `test_round41a_bot_consume_lock_and_stopped_cleanup`：`pyrogram/ruamel not installed in local stdlib test environment`
5. **`python scripts/test_round6_regressions.py`**：
   ```
   Ran 12 tests in 0.615s
   OK
   ```
6. **`python scripts/check_secrets.py --all`**：
   ```
   Secret check passed (0 violations).
   ```
7. **`git diff --check`**：
   ```
   exit 0 (DIFF_CHECK_OK)
   ```
