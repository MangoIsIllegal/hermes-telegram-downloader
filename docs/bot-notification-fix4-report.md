# tgdown Bot 通知重构第三轮复审修复报告（Fix4）

> 基准提交：`7282f01` | 依据复审报告：[bot-notification-audit3-20261205.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/docs/bot-notification-audit3-20261205.md)
> 本轮仅在工作区完成修复与回归验证，未执行 `commit` / `push` / `deploy`，未 amend 旧提交。

---

## 一、逐条核对与修复结果

### P0 阻断项

#### 1. 【已修复】PG 重试同 `task_id` 被旧终态节点 `is_finish()` 误删与覆写卡片
- **核查结论**：属实。`sync_task_card_for_webui` 在 `action == "retry_queued"` 时直接复用了仍在 `_bot.task_node` 中的旧失败节点，仅重置 `final_notified=False` 而未移除旧节点或清零旧计数器；`_handle_card_retry_callback` 仅在 `existing_node.task_id != new_tid` 时才取消旧终态补偿任务。
- **修复内容**：
  - [module/bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2748-L2795)：`sync_task_card_for_webui` 的 `retry_queued` 分支命中已终态内存节点（`_is_node_terminal(node)`，含 `final_notified` 与非监听 `is_finish()`）时，先提取 `fallback_reply_mid` / `fallback_reply_cid`，执行 `task_notifier.cancel_pending_final(node.task_id)` 并 `_bot.remove_task_node(node.task_id)`，再基于 `fallback_rec`（或存储回查）调用 `_build_light_node_from_record` 重建全新轻量节点后执行 `reset_for_retry` 与 `refresh_task_card(..., force_phase=TaskPhase.QUEUED)`。
  - [module/bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2885-L2895)：`_handle_card_retry_callback` 只要 `existing_node is not None` 即无条件先 `cancel_pending_final(existing_node.task_id)` 并 `_bot.remove_task_node(existing_node.task_id)`，不再限制 ID 是否变化。
- **新增契约测试**：[scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_fix4_p0_pg_same_task_id_retry_preserves_pending_and_queued_card`（模拟 PG 复用 `old_tid=9960` 并执行真实 `update_reply_message` 单轮循环，断言 `pending` 记录未被删且卡片仍停留 `重试排队中`；同时覆盖 `_handle_card_retry_callback` 同 ID 场景）。

---

### P1 必须修

#### 2. 【已修复】上传统计残留（TG 上传 & 网盘 rclone 上传）
- **核查结论**：属实。`update_upload_stat` 距上次采样不足 1s 时会丢弃 `upload_size >= total_size` 终态回调；`upload_telegram_chat_message` 与 `media_downloader.py` 网盘上传结束/异常退出均未清理对应统计字典，导致 `compute_task_stats` 持续判 `is_upload=True`。
- **修复内容**：
  - [module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L335-L390) & [module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L905-L925)：`upload_telegram_chat_message` 及媒体组 `cache_media` 分支在 `finally` 中 `node.upload_stat_dict.pop(msg_id, None)`。
  - [module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1370-L1445)：`update_upload_stat` 在 `elapsed >= 1.0 or (total_size > 0 and upload_size >= total_size)` 时必更新 `upload_size`（防 `elapsed == 0` 除零），且每次回调仅触发 1 次 `on_progress`。
  - [media_downloader.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L835-L845)：`app.upload_file(...)` 包裹 `try ... finally: node.cloud_drive_upload_stat_dict.pop(message_id, None)`。
- **新增契约测试**：[scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_fix4_p1_upload_stat_cleanup_fast_finish_error_and_cloud_drive`（覆盖 0.2s 内完成、异常退出清理、网盘无 100% 回调完成与异常清理后 `is_upload is False`）。

#### 3. 【已修复】`_move_task_to_failed` 对批量任务单条失败误刷终态并删除活跃任务
- **核查结论**：属实。`_move_task_to_failed` 未调用 `node.stat(DownloadStatus.FailedDownload)`，且无条件调用 `complete_task` 与 `force_phase=TaskPhase.FAILED`。
- **修复内容**：
  - [media_downloader.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L570-L630)：先执行 `node.stat(DownloadStatus.FailedDownload)`；计算 `is_single = (limit == 1 and not upload_telegram_chat_id)` 与 `is_finished = node.is_finish()`；仅当 `is_single or is_finished` 时才 `complete_task` 并强制刷终态（单文件传 `TaskPhase.FAILED`，批量终态传 `force_phase=None` 交由 `resolve_task_phase` 按真实汇总判定）；批量未完成时不删 `bot_tasks`、不 `final_notified`，仅发 `refresh_task_card(node, force=False)` 保留 `[⏹ 停止]` 按钮。
- **新增契约测试**：[scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_fix4_p1_move_task_to_failed_batch_keeps_running_and_summarizes`（构造 `limit=0, total_task=5`，首条失败后断言 `final_notified=False`、`total_download_task=1`、`bot_tasks` 仍在、保留 `t:stop:` 按钮；其余 4 条完成后正确渲染 `共 5 · 成功 4 · 失败 1`；同步验证单文件立即终态）。

#### 4. 【已修复】WebUI 复用旧卡判重未回收及旧卡已删未补发
- **核查结论**：属实。`_async_retry_download` 复用卡遇到 `MessageIdInvalid` 仅标记 `card_deleted=True` 未补发新卡；且 `not saved_ok` 回收仅判断 `sent_new_card`，遗漏已编辑的复用旧卡。
- **修复内容**：
  - [module/web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1418-L1520)：复用卡 `refresh_task_card` 后若 `node.card_deleted` 为真，清零 `node.reply_message_id = 0`，并在 `from_user_id` 有效时回落 `send_initial_card` 置 `sent_new_card=True`；新增 `touched_card` 追踪新建或编辑状态，`not saved_ok` 时只要 `(sent_new_card or touched_card) and node.reply_message_id` 且 `int(node.reply_message_id) != existing_reply_mid`，即编辑为 `render_duplicate_task(existing_did)` 并清空键盘 `reply_markup=None`。
- **新增契约测试**：[scripts/test_web_notify_contract.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_web_notify_contract.py) `test_fix4_p1_reused_card_duplicate_reclaim_deleted_fallback_and_rollback_card_id`（已有活跃 `(chat=-100940, msg=45, reply=6002)`，以 `reply=6001` 重试，断言 6001 变为 `已在队列中` 且 `reply_markup=None`、6002 不受影响；覆盖 `MessageIdInvalid` 回落发新卡写入 `save_task`）。

#### 5. 【已修复】`refresh_task_card` 失败快照同步阻塞事件循环
- **核查结论**：属实。`_default_snapshots()` 在主事件循环同步执行 `snapshot_failed_downloads()` → `list_failed(offset=0, limit=0)`，且位于非终态节流/FloodWait 检查之前。
- **修复内容**：
  - [module/notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2107-L2215) & [module/notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2460-L2480)：`_default_snapshots` 改为异步并通过 `await asyncio.to_thread(snapshot_failed_downloads)` 卸载到 worker 线程；对非终态轮询先检查 `card_deleted`/`reply_message_id`、`flood_wait_until` 与 `min_edit_interval`（排除阶段跃迁）再决定是否读失败快照；对非终态单文件且 `failed_download_task == 0`、`not force` 直接跳过失败查询（传入 `[]`）。
- **新增契约测试**：[scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_fix4_p1_failed_snapshot_offloaded_and_skipped_for_non_terminal_single`（注入线程 ID 断言与调用计数，验证单文件非终态高频刷新 0 次调用 `list_failed`，批量/终态均在 worker 线程执行且节流/FloodWait 期间不再查表）。

---

### P2 建议项

#### 6. 【已修复】首次登记上传 `message_id` 立即刷新 `Running -> Uploading`
- **核查结论**：属实。`on_progress` 的 5s 预过滤会吞掉下载刚完成即进入上传的首次阶段跃迁。
- **修复内容**：[module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1370-L1445) 在 `update_cloud_upload_stat` 和 `update_upload_stat` 首次登记新 `message_id`（`is_new = message_id not in ...`）时传 `force=is_new` 调用 `task_notifier.on_progress(node, force=is_new)`，后续进度回调维持 `force=False`。
- **验证**：已包含在 `test_fix4_p1_upload_stat_cleanup_fast_finish_error_and_cloud_drive` 中（验证 `Running` 编辑后 1s 首次 TG 上传 / 网盘上传均立即切至上传态，后续 1s 内同 `msg_id` 回调保持节流）。

#### 7. 【已修复】`ThrottleNotifier` 增加 `tg_notified` 防止无前文恢复消息
- **核查结论**：属实。`chat_id=0` 静默低速未向 Telegram 发送告警却置 `active=True`，后续用户任务高速恢复会收到无前文的 `限速已恢复`。
- **修复内容**：[module/notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2515-L2735) 新增 `self.tg_notified: bool = False`，仅在实际成功调用 `send_html` 发送告警后置 `True`；`on_speed_sample` 恢复分支与 `notify_recovered_if_active` 仅当 `was_tg_notified` 为真时才发送恢复消息，并在复位/清零路径同步清零 `tg_notified`。
- **新增契约测试**：[scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_fix4_p2_throttle_tg_notified_and_terminal_lock_release`（验证 `chat_id=0` 120s 静默低速后用户 `9001` 高速 15s 及显式恢复调用均不发消息）。

#### 8. 【已修复】终态不可重试异常与重试耗尽释放任务锁
- **核查结论**：属实。`TaskNotifier._locks` 仅在投递成功时 `release_task`，不可重试异常或重试耗尽会残留锁对象。
- **修复内容**：[module/notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2310-L2455) 在 `_deliver_terminal` 的 `retry_delay is None`（及调度失败）分支与 `_schedule_final_retry._runner` 的 `finally` 块（排除被重试主动 `CancelledError` 取消的场景，避免误删新重试的锁）调用 `self.release_task(...)`。
- **新增契约测试**：[scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_fix4_p2_throttle_tg_notified_and_terminal_lock_release`（验证 `UserIsBlocked` 与 `TimeoutError` 耗尽后 `_locks` 为空）。

#### 9. 【已修复】PG `update_extra_data` 追加活跃状态并发守卫
- **核查结论**：属实。`PostgresStorageBackend.update_extra_data` 的 `UPDATE` 语句缺少 `AND status IN ('pending', 'fetching', 'downloading', 'interrupted')`。
- **修复内容**：[module/storage/pg_backend.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/pg_backend.py#L798-L815) 在 `UPDATE tgdown_tasks ... WHERE id = ANY(%s::bigint[])` 后追加 `AND status IN ('pending', 'fetching', 'downloading', 'interrupted')`。
- **验证**：在 [scripts/test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py) `test_p0_pg_update_extra_data_and_file_null_extra_data` 补充 SQL 断言。

#### 10. 【已修复】README 旧文案、未使用导入与 File 后端回滚透传卡片 ID
- **核查结论**：属实。
- **修复内容**：
  - [README.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README.md#L153)（第 153、521 行）与 [README_EN.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README_EN.md#L153)（第 153、489 行）同步更新为 `10% 档位 + 30 秒保活` / `10% milestone + 30s keepalive`，全文检索已无 `20% 里程碑` / `20% milestone`。
  - [media_downloader.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L35-L45) 移除未使用的 `report_bot_download_status` 导入。
  - [module/storage/base.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/base.py#L302-L316)、[module/storage/file_backend.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/file_backend.py#L810-L895)、[module/storage/pg_backend.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/pg_backend.py#L969-L983)、[module/download_stat.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L575-L615)、[module/web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L959-L975)（及第 1091、1278 行）：`add_failed_download` / `mark_failed` 支持可选透传 `reply_message_id` / `reply_chat_id`，File 后端重试回滚后保留原任务卡绑定；已由 `test_fix4_p1_reused_card_duplicate_reclaim_deleted_fallback_and_rollback_card_id` 覆盖验证。

---

## 二、原始测试与检查输出摘要

```text
$ python scripts/test_notify.py
Ran 36 tests in 0.718s
OK
(exit=0; 新增 5 组 Fix4 契约用例 + PG SQL 并发守卫断言)

$ python scripts/test_web_notify_contract.py
Ran 4 tests in 0.425s
OK
(exit=0; 新增 1 组 WebUI 复用旧卡判重回收/删卡补发/回滚透传契约用例)

$ python scripts/test_storage_backends.py
Ran 42 tests in 2.418s
OK (skipped=17)
(exit=0; 25 passed, 17 skipped — 15 项真实 PG 用例因未设置 TGDOWN_TEST_DATABASE_URL 跳过，2 项因本地未装 flask/pyrogram/ruamel 跳过)

$ python scripts/test_round6_regressions.py
Ran 12 tests in 0.619s
OK
(exit=0)

$ python -m py_compile module/bot.py module/notify.py module/pyrogram_extension.py module/web.py module/download_stat.py module/storage/base.py module/storage/file_backend.py module/storage/pg_backend.py media_downloader.py scripts/test_notify.py scripts/test_web_notify_contract.py
py_compile=0

$ python scripts/check_secrets.py --all
Secret check passed (0 violations).
check_secrets=0

$ git diff --check
diff_check=0
```

### 仍需在容器/真实环境验证的外部依赖项（【无法验证】）
与第三轮复审一致，当前本地环境未安装 `pyrogram`、`flask`、`psycopg`、`loguru` 且无 `TGDOWN_TEST_DATABASE_URL`，真实 PostgreSQL 集成用例（`TestPostgresBackend` 15 项）、真实 Flask/Pyrogram 2 项及 Telegram 线上 Bot 冒烟验证仍需在目标部署容器内执行。
