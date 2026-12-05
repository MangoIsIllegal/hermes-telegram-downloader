# tgdown Bot 通知重构 — 独立复审报告

> 复审范围：`git diff` 全量变更（16 个已修改文件 + 新增 [notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py)、[test_notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_notify.py)、[test_web_notify_contract.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/scripts/test_web_notify_contract.py)、[README_EN.md](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/README_EN.md)）。复审过程只读，未修改任何仓库文件。
>
> 本地实测环境：`Python 3.14.9`，已安装 `ruamel`，**未安装** `pyrogram`、`flask`、`psycopg`、`loguru`。4 个本地脚本全部通过：`test_notify.py`（25/25）、`test_storage_backends.py`（File + Factory/Facade 全过，PG 跳过）、`test_round6_regressions.py`（12/12）、`test_web_notify_contract.py`（2/2）。

---

## P0 阻断发布

- **[P0] [web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1333-L1407) & [file_backend.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/file_backend.py#L818-L853) — File 后端通过 WebUI 重试失败任务（失败超 3 秒后）必然发出第二张重复卡片；若 `save_task` 返回 `False` 还会遗留孤儿“重试排队中”卡片**
  - **现象**：在默认 `file` 存储后端下，单文件任务失败 3 秒后用户从 WebUI 点击“重试”或“批量重试”，Bot 会发出全新的 `⏳ 重试排队中` 卡片，原 `❌ 下载失败` 卡片（连同其 `[🔄 重试]` 按钮）永久残留在聊天里；且若 `_save_task` 因重复活跃任务返回 `False`，已发出的新卡片无人编辑或回收，永久停留在 `⏳ 重试排队中` 并保留 `[⏹ 取消]` 按钮。另外若在 3 秒内点击重试命中了仍在内存中的 `old_node`，`old_node` 未从 `_bot.task_node` 移除，若其存在未完成的 FloodWait 终态补偿，后续会反写覆盖新排队卡。
  - **根因**：
    1. [file_backend.py:818-853](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/file_backend.py#L818-L853) 的 `mark_failed` 在删除 `self._bot_tasks` 中对应单文件记录前，未把 `extra_data` 中的 `reply_message_id` / `reply_chat_id` 复制保存到 `failed_entry`（而 PG 后端因原地 `UPDATE` 保留了 `extra_data`）。
    2. [bot.py:410](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L410) 每 3 秒执行 `self.remove_task_node(key)`，因此 [web.py:1337](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1337) 仅查 `_bot.find_task_node(original_task_id)` 在 3 秒后恒返回 `None`，`reused_reply_mid` 恒为 `0`，必然走 `send_initial_card`。
    3. [web.py:1368-1407](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1368-L1407) 先 `send_initial_card` 再调用 `_save_task`，在 `if not saved_ok:` 分支直接 `return`，未像 [bot.py:1291-1302](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1291-L1302) 那样编辑为 `render_duplicate_task()` 并清空键盘。
  - **最小修复**：
    1. 在 `FileStorageBackend.mark_failed` 移除单文件 `bot_tasks` 前，提取匹配条目的 `reply_message_id` / `reply_chat_id` 写入 `failed_entry`；在 `web_retry_task` / `web_batch_retry` 读取 `target.get("reply_message_id")`、`target.get("reply_chat_id")` 传入 `_async_retry_download`（`reused_reply_mid` 优先取内存 `old_node`，再回落取 `target` 持久化字段；若命中 `old_node`，同时移除 `old_node` 并取消其挂起终态重试）。
    2. `_async_retry_download` 在 `if not saved_ok:` 时，若本次新发了卡片（原 `reused_reply_mid == 0` 且 `node.reply_message_id > 0`），调用 `edit_html(..., render_duplicate_task(), reply_markup=None)` 回收占位卡。
  - **验证方法**：在 `file` 后端单测中先 `save_task`（带 `reply_message_id=5001`）→ `mark_failed` → `remove_task_node` → 调 `_async_retry_download`，断言 `fake_bot.sent == []` 且 `fake_bot.edited[-1]["message_id"] == 5001`；再测 `save_task` 返回 `False` 场景，断言卡片被更新为“已在队列中”且 `reply_markup is None`。

---

## P1 必须修

- **[P1] [bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2984-L2990) & [bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2608-L2609) — `/stop` 面板点击 `s:one:<tid>` 缺少终态守卫，3 秒窗口内误删已完成历史；且提前清 `_download_result` 破坏“手动终止”失败落库**
  - **现象**：
    1. 单文件任务刚完成（`download_task` 已写已完成记录并完成终态卡片，但 `node` 在 `_bot.task_node` 中最多再停留 3 秒等待 `update_reply_message` 清理），用户此时点击之前打开的 `/stop` 面板中的 `s:one:<tid>`，Bot 会回复“已停止”并将该条**刚完成的下载记录从内存和数据库（`completed` 历史）永久删除**。
    2. 用户通过卡片 `[⏹ 取消]` 或 `/stop` 停止正在下载中的单文件任务时，任务不会按设计记录到 WebUI 失败页（原因：“手动终止”），直接静默消失。
  - **根因**：
    1. [bot.py:2986-2989](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2986-L2989) 的 `s:one` 分支未像 `t:cancel`（[bot.py:2890-2892](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2890-L2892)）那样检查 `node.final_notified` 或 `node.is_finish()`，直接进入 `_cancel_or_stop_node_and_refresh(node)`。
    2. [bot.py:2608-2609](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2608-L2609) 无条件调用 `delete_download_result_entry(node.chat_id, node.source_message_id)`，而 [download_stat.py:561,566-567](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L561-L567) 在 `was_complete` 为真时会调用 `get_storage().delete_completed_by_chat_msg(chat_id, msg_id)` 删库。
    3. 对于未完成的下载中单文件，[bot.py:2609](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2609) 在 `_cleanup_stopped_task(value)`（[bot.py:392](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L392)）执行前就把 `_download_result` 条目删空，导致 `_cleanup_stopped_task` 查不到活跃条目而跳过 `add_failed_download(..., "手动终止")`。
  - **最小修复**：
    1. 在 `s:one` 分支和 `_cancel_or_stop_node_and_refresh` 入口都增加终态守卫：若 `node.final_notified` 或 `(node.task_type is not TaskType.ListenForward and node.is_finish())`，`s:one` 回复 `toast_task_finished` 并刷新面板，不执行停止和删除。
    2. 在 `_cancel_or_stop_node_and_refresh` 中，仅当 `node.total_task == 0`（尚未开始下载）时清理占位；若已有下载条目，先调用 `_cleanup_stopped_task(node)` 再刷新取消卡（避免重复写失败，`_cleanup_stopped_task` 会仅处理 `not is_complete` 条目）。
  - **验证方法**：单测构造已完成（`down_byte == total_size`, `is_finish() == True`, `final_notified == True`）且仍在 `_bot.task_node` 中的单文件节点，触发 `on_query_handler(..., "s:one:<tid>")`，断言 toast 为“该任务已结束”且 `storage.list_completed()` 中记录未被删除；再测下载中单文件点击 `t:cancel`，断言 `list_failed()` 存在“手动终止”记录。

- **[P1] [bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2834-L2915) — 重启后 WebUI 暂停的 pending 任务，在 Telegram 卡片点击 `[▶ 继续]` 误报“该任务已结束”并清空全部按钮**
  - **现象**：容器重启后，某 pending 任务在 `_bot.task_node` 中尚未建节点；用户在 WebUI 点击暂停，`sync_task_card_for_webui("pause", ...)`（[bot.py:2639-2677](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2639-L2677)）会将 Telegram 卡片刷新为 `⏸ 已暂停` 并展示 `[▶ 继续]`（`t:resume:<tid>`）和 `[⏹ 取消]` 按钮。用户随后在 Telegram 点击 `[▶ 继续]`，Bot 弹出“该任务已结束”并删掉所有按钮，但该任务实际仍处于永久暂停状态。此外，当排队中（未下载）任务存在内存节点且被暂停后点击卡片 `[▶ 继续]`，[bot.py:2913](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2913) 强传 `force_phase=TaskPhase.RUNNING`，卡片会误显示 `⬇️ 下载中 0%` 而非 `⏳ 排队中`。
  - **根因**：[bot.py:2835](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2835) 仅对 `action in ("cancel", "stop")` 做了 `node is None` 时的存储回查，未覆盖 `resume` / `pause`；且 [bot.py:2913](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2913) 硬编码 `force_phase=TaskPhase.RUNNING` 而非 `force_phase=None`。
  - **最小修复**：
    1. 在 `on_query_handler` 中 `node is None and action in ("pause", "resume")` 时，参照 `cancel` 分支回查 `storage.find_task(tid_str, allowed_statuses=("pending", "fetching", "downloading", "interrupted"))`，找到后执行 `_pause_download_task` / `_resume_download_task` 并用轻量 `TaskNode`（按 `rec.status` 设置 `phase`）刷新卡片为 `PAUSED` 或 `QUEUED`/`RUNNING`。
    2. [bot.py:2913](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2913) 改为 `force_phase=None, is_paused=False`（与 `sync_task_card_for_webui` [bot.py:2680](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2680) 保持一致）。
  - **验证方法**：单测 `save_task` 一条 pending 记录（内存无 `TaskNode`）→ `sync_task_card_for_webui("pause", tid)` → `on_query_handler(..., f"t:resume:{tid}")`，断言 toast 为“已继续”、`is_task_paused(tid)` 为 `False`、卡片编辑为“排队中”且含 `[⏹ 取消]` 按钮。

- **[P1] [download_stat.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L933-L936) & [web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L244-L255) — 明确 `FloodWait` 或连接超时触发时，WebUI 误亮“静默限速 0秒”横幅与状态标签**
  - **现象**：当发生明确的 `FloodWait` 或连接超时并调用 `throttle_notifier.notify_flood_wait` / `notify_timeout` 后，只要有活跃下载进度回调，WebUI `/get_flood_wait` 会同时返回 `throttle.active = True, throttle.elapsed = 0`，界面在显示 FloodWait 横幅的同时额外弹出“静默限速（0秒）”横幅，且顶栏状态误切为“静默限速”。
  - **根因**：`ThrottleNotifier.active` 合流了 `flood_wait`、`timeout`、`slow_speed` 三种事件，而 `slow_since` 仅在 `slow_speed` 时赋值。[download_stat.py:935](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L935) 直接执行 `_throttle_state["notified"] = throttle_notifier.active`，未区分 `throttle_notifier.kind == "slow_speed"`。
  - **最小修复**：将 [download_stat.py:935](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L935) 改为：
    `_throttle_state["notified"] = bool(throttle_notifier.active and throttle_notifier.kind == "slow_speed")`。
  - **验证方法**：单测触发 `throttle_notifier.notify_flood_wait(...)` 后调用一次 `update_download_status`，断言 `get_throttle_snapshot()["notified"] is False`；仅当持续低速达 120s 触发 `kind == "slow_speed"` 时 `notified is True` 且 `since > 0`。

- **[P1] [bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2761-L2764) — 单文件失败卡连续双击 `[🔄 重试]` 竞态清空新排队卡的 `[⏹ 取消]` 按钮**
  - **现象**：用户双击失败卡片上的 `[🔄 重试]`，第 1 次回调成功把任务重新入队并将同一张消息卡片编辑为 `⏳ 重试排队中` + `[⏹ 取消]`；第 2 次回调因记录已不在失败表导致 `retried is None`，随后调用 `_clear_query_keyboard(client, query)`，把第 1 次刚刚贴上去的 `[⏹ 取消]` 按钮清空，导致卡片失去取消交互且与 `node.last_keyboard_sig` 脱节。
  - **根因**：`_handle_card_retry_callback` 复用同一条 `card_msg_id`，但 `retried is None` 分支无条件对 `card_msg_id` 执行 `edit_message_reply_markup(..., reply_markup=None)`，未检查该 `card_msg_id` 是否已被刚创建的活跃任务节点接管。
  - **最小修复**：在 [bot.py:2763](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2763) 前判断是否存在未终态的 `TaskNode` 绑定同一 `card_msg_id`（`any(getattr(n, "reply_message_id", 0) == card_msg_id and not getattr(n, "final_notified", False) for n in _bot.task_node.values())`），若存在则仅 `answer` 提示，不清空键盘。
  - **验证方法**：单测并发或连续两次调用 `on_query_handler(..., "t:retry:<display_id>")`（同一 `mid`），断言第 1 次编辑出 `[⏹ 取消]` 按钮，第 2 次不触发 `edit_message_reply_markup(..., reply_markup=None)`。

- **[P1] [bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2655-L2671) & [bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2870-L2885) — 从存储重构 `TaskNode` 时 `rec.msg_limit or 1` 且未恢复 `task_type`/`dst_chat_title`，导致 `limit=0` 批量/转发任务卡错位**
  - **现象**：`/download <link> 1 0`（下载至最新，`msg_limit=0`）或 `/forward <src> <dst> 1 0` 任务重启中断后，在无内存 `TaskNode` 情况下通过卡片按钮或 WebUI 执行删除/暂停/恢复时，卡片被渲染成单文件下载卡片（转发任务丢失 `源 → 目标` 路由；暂停/恢复还会渲染单文件按钮而非 `[⏹ 停止]`）。
  - **根因**：`sync_task_card_for_webui`（[bot.py:2659](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2659)）与 `on_query_handler` pending 取消回退（[bot.py:2874](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2874)）均写 `limit=rec.msg_limit or 1`，当 `rec.msg_limit == 0` 时被错误转成 `limit=1`，触发 `_is_single_download_node(node) == True`；同时均未按 `rec.task_type == "forward"` 设置 `TaskType.Forward`、`upload_telegram_chat_id`、`dst_chat_title`。
  - **最小修复**：抽出共用辅助函数 `_build_light_node_from_record(rec, ...)`：当 `rec.task_type in ("batch_download", "forward")` 时保留 `limit=int(rec.msg_limit or 0)`，否则 `rec.msg_limit or 1`；若 `rec.task_type == "forward"`，设置 `task_type=TaskType.Forward`、`upload_telegram_chat_id=extra.get("dst_chat_id")`、`dst_chat_title=extra.get("dst_chat_title", "")`。
  - **验证方法**：单测构造 `task_type="forward", msg_limit=0, status="interrupted"`（带 `dst_chat_id` / `dst_chat_title` / `reply_message_id`），触发 `on_query_handler(..., "t:stop:<tid>")` 与 `sync_task_card_for_webui("delete", tid)`，断言渲染文本包含 `源 → 目标` 路由而非单文件模板。

- **[P1] [notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2456-L2467), [L2487-L2498](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2487-L2498), [L2532-L2545](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L2532-L2545) — `ThrottleNotifier` 发送限速告警失败后仍保留 `active=True`，后续误发“限速已恢复”幽灵通知**
  - **现象**：当限速发生时若 Bot API 自身短暂报错导致 `send_html` 抛出异常，用户并未收到任何限速告警，但因为 `self.active` 已提前置 `True` 且未回滚，后续同阶段重试被吞，且恢复后会凭空收到一条 `✅ 限速已恢复` 消息，违背“未发过告警则不发恢复”的契约。
  - **根因**：`notify_flood_wait`、`notify_timeout`、`on_speed_sample` 都在 `await send_html(...)` 之前将 `self.active = True`、`self.kind = ...`，`except` 分支仅记 debug 日志并返回 `False`（`on_speed_sample` 甚至仍返回 `"notified"`），未回滚状态。
  - **最小修复**：仅在 `send_html` 成功返回后置 `self.active = True` / `self.kind` / `self.notified_at`（或在 `except` 中恢复 `self.active = False`, `self.kind = ""`，且 `on_speed_sample` 发送失败时返回 `None`）。
  - **验证方法**：单测给 `_FakeBotClient.send_side_effects` 注入一次 `RuntimeError("net err")`，调用 `notify_flood_wait` 断言返回 `False` 且 `tn.active is False`，随后调用 `notify_recovered_if_active` 断言返回 `False` 且 `len(bot.sent) == 0`。

---

## P2 建议

- **[P2] [notify.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L886-L889), [L1826-L1832](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L1826-L1832), [L1867-L1873](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L1867-L1873) — HTML 解析兜底降级两处边界缺陷**
  - **现象**：(1) `_append_failed_block_with_budget` 基础行超 3800 字符的极端兜底分支执行 `_strip_html_tags(fallback_text)`（内部 `html.unescape` 会把 `&lt;` 还原成 `<`），随后仍以 `ParseMode.HTML` 发送；(2) `send_html` / `edit_html` 捕获实体解析错误降级重试时仅 `pop("parse_mode", None)`，在 Pyrogram v2 中省略 `parse_mode` 走 `ParseMode.DEFAULT`（Markdown+HTML 混合解析），并非纯文本 `ParseMode.DISABLED`。
  - **根因**：兜底返回未重新 `esc(...)`，且未显式传入 `ParseMode.DISABLED`。
  - **最小修复**：[notify.py:889](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/notify.py#L889) 对纯文本先截断再 `esc(...)`（并二次确保 `<= budget`）；`send_html` / `edit_html` 降级分支在可导入 `pyrogram.enums.ParseMode` 时设置 `plain_kwargs["parse_mode"] = ParseMode.DISABLED`。
  - **验证方法**：单测传入含 `<foo>&bar` 的超长 `base_lines`（>3800 字符），校验返回值仍通过 HTML 标签平衡检查且 `len <= 3800`；单测 `send_html` 首次抛出 `can't parse entities` 后校验二次调用携带禁用解析的 `parse_mode`。

- **[P2] [pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1109) — `node.bot=None` 时的旧契约边界偏移**
  - **现象**：旧 `_report_bot_status` 明确 `if not node.reply_message_id or not node.bot: return`；新实现改为 `eff_bot = getattr(node, "bot", None) or client`。当前生产调用点均有 `if node.bot:` 或 `from_user_id=0` 保护未触发异常，但若后续任何调用点对 `node.bot=None, reply_message_id=0, from_user_id!=0` 的节点以 `immediate_reply=True` 传入 user `client`，将通过用户号补发一条新消息。
  - **根因**：`eff_bot` 无条件回退到 `client` 且终态允许无 `reply_message_id` 时走 `send_html`。
  - **最小修复**：若 `getattr(node, "bot", None) is None` 且 `not getattr(node, "reply_message_id", 0)`，在 `_report_bot_status` 直接 `return False`。
  - **验证方法**：单测对 `TaskNode(chat_id=-1001, from_user_id=9001, bot=None, reply_message_id=0)` 调用 `report_bot_status(fake_client, node, immediate_reply=True)`，断言返回 `False` 且未发送消息。

- **[P2] [file_backend.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/file_backend.py