#!/usr/bin/env python3
"""
本地开发专用 - 独立 Flask Web UI + Mock 数据
不依赖项目中的 module/web.py, 不依赖 pyrogram
用法: python run_local.py
访问: http://localhost:5000
"""

import os, json, secrets

os.chdir(os.path.dirname(os.path.abspath(__file__)))

from flask import Flask, Response, jsonify, render_template, request

app = Flask(__name__, 
    template_folder=os.path.join(os.path.dirname(__file__), 'module', 'templates'),
    static_folder=os.path.join(os.path.dirname(__file__), 'module', 'static'),
    static_url_path='/static')

# M13: Avoid hardcoded secret_key literal
app.secret_key = os.environ.get("WEB_SECRET_KEY") or secrets.token_hex(16)

# ====== Mock 数据 ======
MOCK_ACTIVE = [
    {
        "task_id": "active_001",
        "chat": "摄影爱好者群",
        "id": "10472",
        "filename": "2024_Summer_Vacation_Beach_Sunset_4K_HDR.mp4",
        "total_size": "1.2 GB",
        "total_size_bytes": 1288490188,
        "download_progress": "67.3",
        "download_progress_raw": 67.3,
        "download_speed": "8.5 MB/s",
        "save_path": "/app/downloads/摄影爱好者群/2024_Summer_Vacation.mp4",
        "status": "active"
    }
]

MOCK_COMPLETED = [
    {
        "task_id": "done_001",
        "chat": "设计素材共享",
        "id": "8915",
        "filename": "Figma_UI_Kit_2025_Complete_Pack.zip",
        "total_size": "342 MB",
        "total_size_bytes": 358612992,
        "download_progress": "100.0",
        "download_progress_raw": 100.0,
        "download_speed": "0 B/s",
        "save_path": "/app/downloads/设计素材共享/Figma_UI_Kit_2025_Complete_Pack.zip",
        "status": "completed"
    }
]

MOCK_FAILED = [
    {
        "task_id": "fail_001",
        "chat": "电影资源分享",
        "id": "15623",
        "filename": "[4K-HDR] Dune.Part.Two.2024.2160p.mkv",
        "error_message": "文件引用过期，重试3次后跳过 (file reference expired after 3 retries)",
        "total_size": "18.5 GB"
    }
]

MOCK_PENDING = [
    {
        "task_id": "101",
        "task_id_display": "1204-1",
        "chat": "-100123456",
        "chat_title": "摄影爱好者群",
        "filename": "2024_Autumn_RAW_Archive.zip",
        "total_size": "512 MB",
        "url": "",
        "source_type": "消息",
        "created_at": "12-04 12:00:00",
        "created_ts": 1733284800,
        "wait_time": "2m",
        "queue_label": "等待中",
        "is_paused": False,
    }
]

_MOCK_MAX_WORKERS = 3
_MOCK_IS_DOWNLOADING = True

# ====== API 路由 ======
@app.route("/")
def index():
    return render_template("index.html")

@app.route("/get_download_list")
def get_download_list():
    already_down = request.args.get("already_down") == "true"
    if already_down:
        return jsonify({"tasks": MOCK_COMPLETED, "total": len(MOCK_COMPLETED), "offset": 0, "limit": 50})
    return Response(json.dumps(MOCK_ACTIVE), mimetype='application/json')

@app.route("/get_pending_list")
def get_pending_list():
    return jsonify({"tasks": MOCK_PENDING, "total": len(MOCK_PENDING)})

@app.route("/get_failed_downloads")
def get_failed_downloads():
    return Response(json.dumps(MOCK_FAILED), mimetype='application/json')

@app.route("/get_completed_count")
def get_completed_count():
    return jsonify(total=len(MOCK_COMPLETED))

@app.route("/get_download_status")
def get_download_status():
    return jsonify(download_speed="8.5 MB/s", upload_speed="0.00 B/s")

@app.route("/get_download_state")
def get_download_state():
    return "downloading" if _MOCK_IS_DOWNLOADING else "paused"

@app.route("/get_flood_wait")
def get_flood_wait():
    return jsonify(active=False, remaining=0, reason="", silent_throttle=False, silent_elapsed=0)

@app.route("/get_storage_backend")
def get_storage_backend():
    return jsonify(backend="file", ok=True)

@app.route("/get_max_workers")
def get_max_workers():
    return jsonify(max_workers=_MOCK_MAX_WORKERS)

@app.route("/set_max_workers", methods=["POST"])
def set_max_workers():
    global _MOCK_MAX_WORKERS
    n = request.args.get("n", type=int) or _MOCK_MAX_WORKERS
    _MOCK_MAX_WORKERS = max(1, min(6, n))
    return jsonify(max_workers=_MOCK_MAX_WORKERS)

@app.route("/get_app_version")
def get_app_version():
    return "2.2.7-dev"

@app.route("/set_download_state", methods=["POST"])
def set_download_state():
    global _MOCK_IS_DOWNLOADING
    st = request.args.get("state", "")
    if st == "pause":
        _MOCK_IS_DOWNLOADING = False
    elif st == "continue":
        _MOCK_IS_DOWNLOADING = True
    return "pause" if _MOCK_IS_DOWNLOADING else "continue"

@app.route("/check_file_exists", methods=["POST"])
def check_file_exists():
    return jsonify(code="1", exists=False, path="", filename="")

@app.route("/delete_task", methods=["POST"])
def delete_task():
    return jsonify(code="1", message="deleted")

@app.route("/batch_delete", methods=["POST"])
def batch_delete():
    data = request.get_json(silent=True) or {}
    return jsonify(code="1", deleted=len(data.get("task_ids", [])), files_deleted=0, files_not_found=0)

@app.route("/clear_completed", methods=["POST"])
def clear_completed():
    return jsonify(code="1", cleared=len(MOCK_COMPLETED))

@app.route("/retry_task", methods=["POST"])
def retry_task():
    return jsonify(code="1", message="retry queued")

@app.route("/batch_retry", methods=["POST"])
def batch_retry():
    data = request.get_json(silent=True) or {}
    return jsonify(code="1", queued=len(data.get("task_ids", [])), errors=[])

@app.route("/remove_pending", methods=["POST"])
def remove_pending():
    return jsonify(code="1", message="removed")

@app.route("/pause_task", methods=["POST"])
def pause_task():
    return jsonify(code="1", message="paused")

@app.route("/resume_task", methods=["POST"])
def resume_task():
    return jsonify(code="1", message="resumed")

if __name__ == "__main__":
    port = 5000
    print("=" * 50)
    print("  Telegram Media Downloader - Dev Mode")
    print(f"  浏览器: http://localhost:{port}")
    print("  修改前端文件后刷新即可")
    print("=" * 50)
    app.config['TEMPLATES_AUTO_RELOAD'] = True
    app.run("0.0.0.0", port, debug=True, use_reloader=True)