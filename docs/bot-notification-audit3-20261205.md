# tgdown Bot 通知重构独立复审报告

> 复审基准：提交 `7282f01`（相对 `39ed038`），依据设计文档 [bot-notification-redesign-20261205.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/docs/bot-notification-redesign-20261205.md)。全程只读核查，未修改任何代码、未执行 commit/push/deploy。

---

## P0 阻断发布

### [P0] [module/bot.py:2748,2779-2783](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2748-L2783)（联动 [module/bot.py:400-410](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L400-L410)、[module/storage/pg_backend.py:1109-1145,1489-1510](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/pg_backend.py#L1109-L1145)）
- **现象**：PostgreSQL 后端下，单文件下载失败后若在 0–3 秒窗口内通过 WebUI `/retry_task` 或 `/batch_retry` 点击重试，卡片会被 `update_reply_message` 覆写回 `❌ 下载失败`，并且刚刚被 `retry_failed` 置回 `status='pending'` 的数据库任务行会被随后执行的 `complete_task` **直接删除（丢任务）**。
- **根因**：
  1. PG 后端 `retry_failed()` 原地复用同一主键 `id`（`status: 'failed' -> 'pending'`），因此 `retried.effective_task_id == old_node.task_id`。
  2. `download_task` 失败后，`old_node` 仍在 `_bot.task_node` 存活最多 3 秒等待 `update_reply_message` 回收，且持有终态计数 `total_task=1, total_download_task=1, failed_download_task=1, is_running=True`（即 `old_node.is_finish() == True`）。
  3. WebUI 投递 `sync_task_card_for_webui("retry_queued", retried.effective_task_id, fallback_rec=retried)` 时，第 2748 行命中该 `old_node`，第 2780 行仅调用 `task_notifier.reset_for_retry(old_node)` 把 `final_notified` 重置为 `False`，**未移除 `old_node` 也未重置 `total_task / total_download_task / failed_download_task / download_status`**。
  4. 下一次 `update_reply_message`（第 400–410 行）判定 `value.is_running and value.is_finish()` 仍为 `True`，因 `final_notified` 已被清空而重刷 `❌ 下载失败`，紧接着调用 `complete_task(value.task_id)` → `pg_backend.remove_bot_task(id)`（SQL 条件 `status IN ('pending', 'fetching', 'downloading', 'interrupted')`），把刚重试入队的 `pending` 记录从数据库删掉。
- **最小修复**：
  1. 在 `sync_task_card_for_webui` 的 `action == "retry_queued"` 分支：若命中的内存 `node` 已处于终态（`_is_node_terminal(node)` 或 `node.is_finish()`），先执行 `task_notifier.cancel_pending_final(node.task_id)` 和 `_bot.remove_task_node(node.task_id)`，再强制基于 `fallback_rec` 重建全新 `light_node` 执行 `reset_for_retry` 与 `refresh_task_card(..., force_phase=TaskPhase.QUEUED)`。
  2. 同步加固 `_handle_card_retry_callback`（[module/bot.py:2873-2875](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2873-L2875)）：只要 `existing_node is not None` 即先 `cancel_pending_final(existing_node.task_id)`（不再受 `str(existing_node.task_id) != str(new_tid)` 限制）。
- **验证方法**：新增单测模拟 PG 复用相同 `task_id` 的 `retry_failed`：保留失败后的 `old_node` 在 `_bot.task_node` 中，调用 `sync_task_card_for_webui("retry_queued", old_tid, fallback_rec=retried)`，再执行一轮 `update_reply_message` 处理逻辑；断言存储中 `status='pending'` 记录未被删除、卡片停留在 `⏳ 重试排队中`。

---

## P1 必须修

### [P1] [module/pyrogram_extension.py:1394-1421](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1394-L1421) & [media_downloader.py:815-816](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L815-L816)（联动 [module/notify.py:501-534,790-791,966,1011](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L501-L534)）
- **现象**：
  1. 受保护频道 `/forward` 或 `/listen_forward` 多文件上传至 Telegram 时，只要某文件的最后一次上传回调距离上一次 1 秒采样不足 1 秒，或上传中途失败，任务卡就会**永久停留在旧文件的 `⬆️ 上传至 Telegram XX% · Y MB/s`**，后续文件的下载/上传进度被完全遮蔽。
  2. 开启 rclone 网盘上传（`enable_upload_file: true`）的批量下载中，首个文件上传完成或失败后，整张批量任务卡会**永久卡在 `⬆️ 上传至网盘 file1.mp4 XX%`**，无法切回 `⬇️ 批量下载中`。
- **根因**：
  1. `update_upload_stat` 第 1397 行仅在 `cur_time - upload_stat.last_stat_time >= 1.0` 时才写 `upload_stat.upload_size = upload_size`，最终回调 `upload_size == total_size` 若在 1 秒内到达会被跳过；且 `upload_telegram_chat_message`（[module/pyrogram_extension.py:327-387](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L327-L387)）结束后从未 `node.upload_stat_dict.pop(message_id, None)`。
  2. `CloudDrive.rclone_upload_file`（[module/cloud_drive.py:145-168](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/cloud_drive.py#L145-L168)）命中 `100%` + `1 / 1` 分支时不调用 `progress_callback`，且 `media_downloader.py:815-816` 在 `app.upload_file(...)` 结束后从未 `node.cloud_drive_upload_stat_dict.pop(message_id, None)`。
  3. `compute_task_stats`（[module/notify.py:501-534](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L501-L534)）发现任意残留项 `u_done < u_total` 或 `c_pct < 100` 即置 `stats.is_upload = True`，导致 `resolve_task_phase`（第 790 行）与 `render_task_card`（第 966、1011 行）持续按上传态渲染。
- **最小修复**：
  1. `update_upload_stat` 第 1397 行改为 `if cur_time - upload_stat.last_stat_time >= 1.0 or (total_size > 0 and upload_size >= total_size):`，并在 `upload_telegram_chat_message` 中加 `finally: node.upload_stat_dict.pop(getattr(message, "id", None), None)`。
  2. `media_downloader.py:815` 改为 `try: ... finally: node.cloud_drive_upload_stat_dict.pop(message_id, None)`。
- **验证方法**：在 `scripts/test_notify.py` 补测：① `update_upload_stat` 连续 0.2s 到达 `upload_size == total_size` 以及上传失败退出后 `compute_task_stats(...).is_upload is False`；② `cloud_drive_upload_stat_dict` 上传结束未收 `100%` 回调时清理后 `is_upload is False`。

### [P1] [media_downloader.py:551-600](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L551-L600)
- **现象**：多文件批量 `/download` 或受保护频道 `/forward` 任务中，只要**单个文件**因 watchdog 僵尸超限（第 1686 行）或 worker 未捕获异常（第 1769 行）进入 `_move_task_to_failed`，整张批量任务卡会立即被强制改为终态失败、清空 `[⏹ 停止]` 按钮并置 `node.final_notified = True`；后续仍在队列中执行的其余文件进度与最终汇总全部永久静默丢失，且批量 `node` 因 `total_download_task` 未递增导致 `is_finish()` 永假，滞留内存直至 1 小时僵尸回收。
- **根因**：`_move_task_to_failed` 未区分单文件与多文件批量任务：无条件调用 `_ct(node.task_id)` 和 `task_notifier.refresh_task_card(node, force=True, force_phase=TaskPhase.FAILED)`，且仅设 `node.failed_download_task = max(..., 1)` 而未调用 `node.stat(DownloadStatus.FailedDownload)`。
- **最小修复**：先调用 `node.stat(DownloadStatus.FailedDownload)`；判定 `is_single = (getattr(node, "limit", 0) == 1 and not getattr(node, "upload_telegram_chat_id", None))`；仅当 `is_single or node.is_finish()` 时才执行 `_ct(node.task_id)` 并发送终态 `TaskPhase.FAILED`（批量任务仍有成功项时让 `resolve_task_phase` 按真实汇总渲染，不硬写 `FAILED`）；若多文件任务未完成，则不删 `bot_tasks`、仅发非终态 `refresh_task_card(node, force=False)`。
- **验证方法**：单测构造 `TaskNode(limit=0, total_task=5)`，第 1 条消息调用 `_move_task_to_failed`，断言 `node.final_notified is False`、`node.total_download_task == 1`、卡片仍为运行态且保留 `[⏹ 停止]` 按钮；其余 4 条完成后正确渲染 `共 5 · 成功 4 · 失败 1`。

### [P1] [module/web.py:1418-1488](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1418-L1488)
- **现象**：File 后端下，当失败记录保留了原卡片 `reply_message_id`（`reused_reply_mid > 0`），而同一 `(chat_id, msg_id)` 已在活跃下载队列中时，在 WebUI 点击该失败记录重试，原卡片会被改写为 `⏳ 重试排队中 #新编号` 并附带指向不存在 `new_tid` 的 `[⏹ 取消]` 按钮，随后 `save_task` 判重返回 `False` 却不收回该卡片，导致原卡片永久停留假排队态。此外若原卡片已被用户删除（`MessageIdInvalid`），第 1423 行非终态编辑不会补发新卡，却仍将失效的 `reply_message_id` 写入了 `save_task`。
- **根因**：
  1. 第 1421–1425 行在 `save_task` 判重之前直接编辑了复用卡片（此时 `sent_new_card = False`），而第 1467 行回收判断写了 `if sent_new_card and node.reply_message_id:`，遗漏了复用旧卡分支。
  2. 第 1423 行编辑遇到 `MessageIdInvalid` 时仅设 `node.card_deleted = True` 返回 `False`，未回落 `send_initial_card`。
- **最小修复**：
  1. 若复用卡 `refresh_task_card` 后 `node.card_deleted` 为真且 `from_user_id` 有效，将 `node.reply_message_id = 0` 后调用 `send_initial_card` 并置 `sent_new_card = True`。
  2. `if not saved_ok:` 分支去掉 `sent_new_card` 限制：只要此前执行了新建或改写卡片，且 `node.reply_message_id` 不等于已有活跃任务的 `reply_message_id`，即将其编辑为 `render_duplicate_task(existing_did)` 并清空键盘 `reply_markup=None`。
- **验证方法**：在 [scripts/test_web_notify_contract.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_web_notify_contract.py) 增加用例：已有活跃任务 `(chat=-100940, msg=45, reply_message_id=6002)` 时，以 `reply_message_id=6001` 调用 `_async_retry_download`，断言 `6001` 被编辑为 `已在队列中` 且 `reply_markup=None`。

### [P1] [module/notify.py:2112-2118,2405-2412](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2112-L2118)
- **现象**：在 PostgreSQL 后端下，`update_reply_message` 每 3 秒轮询每个运行中任务及进度回调触发 `refresh_task_card` 时，都会在主 `asyncio` 事件循环线程上**同步阻塞**执行无 `LIMIT` 的 `SELECT * FROM tgdown_tasks WHERE status = 'failed'`，且发生在非终态 5 秒节流判定之前，直接阻塞 Bot 事件循环与下载协程。
- **根因**：`TaskNotifier.refresh_task_card` 第 2112–2117 行无条件同步调用 `_default_snapshots()` → `snapshot_failed_downloads()` → `get_storage().list_failed(offset=0, limit=0)`，既未用 `asyncio.to_thread` 卸载，也未在非终态快速跳过全表失败快照。
- **最小修复**：
  1. 将 `snapshot_failed_downloads()` 改为 `await asyncio.to_thread(snapshot_failed_downloads)`。
  2. 非终态单文件下载且 `getattr(node, "failed_download_task", 0) == 0` 且 `not force` 时跳过失败表查询（直接传入 `[]`）；对非终态且 `not force` 的轮询，先检查 `flood_wait_until` 与 `min_edit_interval`（排除阶段跃迁）再读失败快照。
- **验证方法**：单测给 `storage.list_failed` 注入线程断言（校验运行在 worker 线程而非主 event loop 线程）及调用计数器，验证单文件非终态高频刷新不反复全表查 `list_failed`。

---

## P2 建议

### [P2] [module/notify.py:2075-2080](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2075-L2080)（联动 [module/pyrogram_extension.py:1373-1374,1420-1421](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1373-L1374)）
- **现象**：下载刚完成并在 5 秒内立即进入 TG/网盘上传时，`on_progress(node)`（`force=False`）因 `cur_phase == "running"` 且距上次编辑 `< 5s` 直接返回 `False`，吞掉了 `Running -> Uploading` 阶段跃迁的立即刷新（需等待 3 秒轮询或 5 秒后才切换为 `⬆️ 上传中`）。
- **根因**：`on_progress` 将 `RUNNING` 与 `UPLOADING` 合并在同一个 5 秒预过滤条件中，未放行首次进入上传的阶段跃迁。
- **最小修复**：在 `update_cloud_upload_stat` 和 `update_upload_stat` 首次登记新 `message_id` 时传 `force=True` 调用 `task_notifier.on_progress(node, force=True)`，后续进度回调维持 `force=False`。
- **验证方法**：单测 t=100s 完成下载编辑后 t=101s 首次触发 `update_upload_stat`，断言立即编辑为 `⬆️ 上传至 Telegram`。

### [P2] [module/notify.py:2591-2607,2625-2637](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2591-L2607)
- **现象**：若 `config.yaml` 监控频道（`from_user_id=0, reply_chat_id=0`）先触发 120 秒静默低速，`ThrottleNotifier` 未向 Telegram 发送任何限速告警却置 `self.active = True`；后续若存在用户直下任务恢复高速，会向该用户发出一条无前文的 `✅ 限速已恢复`。
- **根因**：`ThrottleNotifier` 共用 `self.active` 同时表达 WebUI 低速状态与 Telegram 是否已告警，缺少独立的 `tg_notified` 标记。
- **最小修复**：新增 `self.tg_notified: bool = False`，仅在实际向 Telegram 成功发出告警后置 `True`，发恢复通知前检查 `self.tg_notified` 并在复位时清零。
- **验证方法**：单测先以 `chat_id=0` 触发 120s 静默低速，再以 `chat_id=9001` 采样高速 15s，断言 `bot.sent` 为空。

### [P2] [module/notify.py:2273-2275,2371-2383](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2273-L2275)
- **现象**：终态投递遇到不可重试异常（如 `UserIsBlocked`、`ChatWriteForbidden`）或 3 次重试耗尽后，未调用 `self.release_task(...)`，导致 `TaskNotifier._locks` 随长期运行缓慢积累残留锁对象。
- **根因**：`release_task()` 仅在投递成功分支调用，未覆盖不可重试失败与重试耗尽路径。
- **最小修复**：在 `_deliver_terminal` 的 `retry_delay is None` 分支及 `_schedule_final_retry` 的 `finally` 块中调用 `self.release_task(getattr(node, "task_id", ""))`。
- **验证方法**：单测模拟终态编辑抛不可重试异常后断言 `task_notifier._locks` 为空。

### [P2] [module/storage/pg_backend.py:808](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/pg_backend.py#L808)
- **现象**：`PostgresStorageBackend.update_extra_data` 的 `UPDATE` 语句仅有 `WHERE id = ANY(%s::bigint[])`，缺少同文件 `mark_downloading` / `update_download_state` / `remove_bot_task` 一致的 `AND status IN ('pending', 'fetching', 'downloading', 'interrupted')` 二次并发守卫。
- **根因**：仅在 `_resolve_matching_ids` 阶段限定了活跃状态，未在 `UPDATE` 的 `WHERE` 中重复约束。
- **最小修复**：在 `pg_backend.py:808` 追加 `AND status IN ('pending', 'fetching', 'downloading', 'interrupted')`。
- **验证方法**：在 `test_p0_pg_update_extra_data_and_file_null_extra_data` 中断言 `UPDATE` SQL 包含该活跃状态约束。

### [P2] [README.md:153,521](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README.md#L153) & [README_EN.md:153,489](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README_EN.md#L153) & [media_downloader.py:40](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L40) & [module/web.py:959,1091,1274](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L959)
- **现象**：
  1. `README.md` 第 153、521 行与 `README_EN.md` 第 153、489 行仍保留旧文案 `20% 里程碑触发 Bot 通知` / `20% milestone`，与同文档第 92 行及 `module/notify.py:43` 的 `10% 档位 + 30 秒保活` 不一致。
  2. `media_downloader.py:40` 残留未使用的 `report_bot_download_status` 导入。
  3. File 后端在 `web_retry_task` / `web_batch_retry` / `_async_retry_download._restore_failed` 调度或取消息失败回滚 `add_failed_download` 时，未透传原 `reply_message_id` / `reply_chat_id`，导致再次重试时丢失旧卡复用。
- **根因**：文档局部未同步更新；重试回滚仍使用旧版 `add_failed_download` 签名。
- **最小修复**：同步修正两份 README 的 4 处旧描述；移除 `media_downloader.py:40` 未使用导入；视需要为 File 后端回滚保留 `reply_message_id`/`reply_chat_id`。
- **验证方法**：全文检索 README 不再出现 `20% 里程碑` / `20% milestone`；运行全部 4 个回归测试脚本。

---

## 已确认无问题项清单

以下各项已逐行核对源码并结合本地回归测试确认：

1. **集成契约（硬问题 1）**：
   - 全仓核对了 `report_bot_status`、`report_bot_download_status`、`report_bot_forward_status`、`forward_normal_content` 的全部调用点（[module/bot.py:381,406,565-566,1816,1895](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L381)、[media_downloader.py:823,833](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L823)）。
   - `_report_bot_status`（[module/pyrogram_extension.py:1101-1118](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1101-L1118)）正确优先使用 `node.bot`，仅在 `node.bot is None and reply_message_id > 0` 时回落 `client`；当 `node.bot is None and reply_message_id == 0` 时直接返回 `False`，不会经 user client 误发消息。
   - `_on_new_message`（[module/bot.py:565-566](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L565-L566)）已修正为传 `self.bot`；`config.yaml` 监控节点（`from_user_id=0, reply_chat_id=0`）在 `refresh_task_card` 第 2100 行安全短路。
2. **下载链接与转发媒体路由顺序（硬问题 2 局部）**：
   - `_register_bot_handlers`（[module/bot.py:704-722](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L704-L722)）先注册 `download_from_link`（要求 `filters.text & filters.regex(r"^https?://t\.me.*")`），再注册排除 `filters.web_page` 的 `download_forward_media`，且 `download_forward_media` 内部保留 `t.me` 文本分流兜底，消除了带网页预览链接被截胡问题。
3. **非受保护转发 `finally` 与批量 0 媒体终态（硬问题 2 局部）**：
   - `forward_message_impl` 非受保护分支（[module/bot.py:1825-1847](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1825-L1847)）按 `forward_failed` / `is_stop_transmission` / `done_total == 0` / `COMPLETED` 精确刷一次终态，不再覆盖报错或停止状态。
   - `download_chat_task`（[media_downloader.py:1857-1884](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1857-L1884)）在 `total_task == 0` 时正确补发 `TaskPhase.EMPTY` 并清理任务节点。
   - `_consume_one_pending` 全部失败/取消黑洞路径均接入 `_notify_pending_terminal`，重启恢复优先复用 `extra_data.reply_message_id`，旧任务缺字段时降级发新卡并经 `update_extra_data` 回写。
4. **统计恒等式（硬问题 3）**：
   - 核对 [module/notify.py:451-720](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L451-L720) `compute_task_stats`：批量 6 成功 + 2 失败（已从 `_download_result` 删除）+ 2 跳过场景按 `msg_id` 集合去重，终态严格满足 `total == success + failed + skipped`；失败采集不依赖 `node.failed_download_task > 0` 门控，同时匹配 `task_id` / `internal_task_id` / `db_id` / `task_id_display`；取消态不将中止项计入 `skipped`。
5. **节流与终态单调锁（硬问题 4 除前述 P1/P2 外）**：
   - 外部 `download_stat.py` 已完全移除抢写 `node.last_progress_pct` 及误传 `immediate_reply=True`；节流状态（5s 间隔、10% bucket、30s 保活）收口于 `TaskNotifier`。
   - 终态 FloodWait 补偿任务托管在 `TaskNotifier._pending_final_tasks` 中，`DownloadBot.remove_task_node` 不会取消该补偿任务；`MessageIdInvalid` / `MessageDeleteForbidden` 终态立即降级 `send_html` 补发；`final_notified = True` 单调锁阻止迟到回调倒退。
   - Bot 编辑限速仅在 `wait_seconds >= 30` 时联动 `_unified_flood_wait`，不再用轻度编辑限流阻塞 user client。
6. **HTML 安全与 3800/4096 硬预算（硬问题 5 局部）**：
   - 动态文本经 `esc()` / `esc_attr()` 转义；`_append_failed_block_with_budget`（[module/notify.py:854-904](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L854-L904)）在 3800 预算内逐条裁剪失败项并在极端超长时先剥标签截断再转义，确保合法闭合 HTML 且长度 `<= 3800 < 4096`；终态模板零文件大小、零 em dash、零树状符、零反引号包裹。
7. **鸭子类型与真实数据类匹配（硬问题 6）**：
   - 核对 [module/app.py:32-100,124-262](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/app.py#L32-L100)：`DownloadStatus`（`SkipDownload`/`SuccessDownload`/`FailedDownload`/`Downloading`）、`ForwardStatus`、`TaskType`、`UploadProgressStat`（`total_size`/`upload_size`/`upload_speed`/`file_name`）、`CloudDriveUploadStat`（`transferred`/`total`/`percentage`/`speed`/`file_name`）字段名与 `module/notify.py` 访问完全一致。
8. **回调与权限（硬问题 7）**：
   - `CallbackQueryHandler` 绑定 `filters=pyrogram.filters.user(self.allowed_user_ids)`（含 `admin.id`）；`on_query_handler` 所有分支均调用 `_safe_answer_query`；旧 `stop_download`/`stop_forward`/`stop_listen_forward` 回调回复过期提示并清空键盘。
   - `ListenForward` 停止同时设置 `is_running = False` 并从 `self.listen_forward_chat` 移除；`DownloadBot.stop_task("all", task_type=...)` 按 `task_type` 过滤。
9. **存储基础契约与旧数据兼容（硬问题 8 除 P2 外）**：
   - `FileStorageBackend.update_extra_data`（[module/storage/file_backend.py:676-711](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/file_backend.py#L676-L711)）加锁、幂等、兼容 `"extra_data": null` 且仅作用于活跃态；`PostgresStorageBackend.update_extra_data`（[module/storage/pg_backend.py:785-814](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/pg_backend.py#L785-L814)）使用 `jsonb_typeof(extra_data) = 'object'` 防 JSON `null` 合并崩溃并与 `_resolve_matching_ids` 活跃状态筛选一致；`TaskNode` 全部新增字段均带默认值。
10. **WebUI 跨线程调度（硬问题 9）**：
    - `runtime.call_soon_threadsafe(callback, *args)` 实际存在于 [module/runtime.py:106-114](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/runtime.py#L106-L114)，`schedule_webui_card_sync`（[module/bot.py:2795-2808](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2795-L2808)）以无参闭包 `_kick` 投递到主事件循环并在事件循环内经 `_spawn_bg_task`（持有 `_bg_tasks` 强引用防 GC）创建任务，不会因 Flask 线程或未持有引用而静默丢协程。
11. **回归测试与部署白名单/文档链接（硬问题 10 除 P2 外）**：
    - 实际运行全部 4 个测试脚本均通过（退出码 0）：
      - `scripts/test_notify.py`：31 passed
      - `scripts/test_web_notify_contract.py`：3 passed
      - `scripts/test_storage_backends.py`：25 passed, 17 skipped（PG 15 项 + Flask/Pyrogram 2 项）
      - `scripts/test_round6_regressions.py`：12 passed
    - [scripts/deploy_whitelist.py:60,87](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/deploy_whitelist.py#L60) 已将 `module/notify.py` 同时加入 `WHITELIST_MODULE_FILES` 与 `REQUIRED_CRITICAL_FILES`；[README.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README.md)、[README_EN.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README_EN.md)、[DEPLOY.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/DEPLOY.md) 互链完整且仓库内已无残留 `README_CN.md` 死链。

---

## 仍无法在当前环境验证的项（明确标未确认）

当前本地 Python 环境未安装 `pyrogram`、`flask`、`psycopg`、`loguru`，且未配置 `TGDOWN_TEST_DATABASE_URL`，以下项目**未确认**：

1. **真实 `tangyoha/pyrogram@51a100c5...` 运行时 API 行为**：
   - `send_message` / `edit_message_text` 对 `parse_mode=ParseMode.HTML`、`parse_mode=ParseMode.DISABLED`、`disable_web_page_preview=True`、`reply_markup=None`（是否真实清除已有 Inline 按钮）的实际服务端表现。
   - `pyrogram.filters.web_page` 在该 fork 版本中的存在性与 `~web_page` 组合行为，以及 `CallbackQueryHandler(..., filters=filters.user(allowed_user_ids))` 的实际鉴权拦截效果。
   - Telegram 服务端对 `edit_message_text` 超长 HTML、特殊字符文件名、点击 `<a href="...">` 链接的真实渲染效果。
2. **真实 PostgreSQL 后端集成**：
   - `TestPostgresBackend` 全部 15 个用例被跳过（含 `test_12_update_extra_data_contract`、`test_13_mark_failed_and_retry_preserve_reply_card`、`test_pg_skip_locked_concurrent_claim_no_double_claim`），PG SQL 语法与并发事务行为仅经静态审查与 fake cursor 验证，未在真实 PG 实例实跑。
3. **真实 Flask + 多线程事件循环**：
   - `test_m10_m12_web_csrf_cache_and_pending_resume` 与 `test_round41a_bot_consume_lock_and_stopped_cleanup` 在本地被跳过；WebUI 在真实 Flask 工作线程与主 asyncio 事件循环并发交互（尤其是 PG 模式下失败后 0–3 秒内点重试）尚未经容器实测。

---

## 发布前最小必测清单

修复上述 P0 + P1 后，上线/构建镜像前必须完成以下最小验证：

1. **自动化回归（含真实 PG）**：
   - 在容器或带依赖环境中运行 `python scripts/test_notify.py`、`python scripts/test_web_notify_contract.py`、`python scripts/test_round6_regressions.py` 及带 `TGDOWN_TEST_DATABASE_URL` 的 `python scripts/test_storage_backends.py`（确保 0 skipped）。
   - 执行 `python scripts/deploy_whitelist.py --dry-run` 确认包含 `module/notify.py` 且秘钥扫描通过。
2. **Telegram 真实 Bot 冒烟（容器内实测）**：
   - **单文件直下**：发送带网页预览的 `https://t.me/...` 链接 → 验证走链接下载不被 `download_forward_media` 截胡；验证 10% 进度刷新、暂停→继续→完成卡无文件大小且 Inline 按钮彻底清空。
   - **重启恢复复用卡**：任务排队/下载中重启容器 → 验证编辑原卡片而非发第二条消息。
   - **失败与重试（Bot + WebUI）**：制造 1 条失败任务 → (a) 在失败后 1 秒内分别测试 PG 模式 WebUI 重试与卡片 `[🔄 重试]`，确认不丢任务且复用原卡；(b) 测试重复入队时 WebUI 重试不污染原卡。
   - **受保护频道转发 & 网盘上传**：多文件受保护 `/forward` 验证首文件上传完成后卡片正常切回后续文件下载/上传进度，不卡死在旧上传百分比。
   - **监听转发与 `/stop`**：`/listen_forward` 转发新消息确认计数实时刷新，点 `[⏹ 停止]` 与 `/stop` 面板停止后新消息不再被转发。
   - **基础命令与旧按钮**：`/start`、`/help`、`/get_info`、`/set_language en`→`/set_language zh`（重启后生效）；点击升级前残留旧按钮返回过期 toast 并清空键盘。
