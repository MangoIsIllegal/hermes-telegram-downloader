"""web ui for media download"""

import asyncio
import datetime
import logging
import os
import re
import secrets
import shutil
import socket
import subprocess
import threading
import time
from urllib.parse import urlparse

from flask import Flask, jsonify, make_response, render_template, request
from loguru import logger

import utils
from module.app import Application
from module.task_store import batch_remove_tasks, get_pending_tasks, remove_task
from module.download_stat import (
    DownloadState,
    _norm_id,
    add_failed_download,
    batch_delete_failed,
    batch_delete_tasks,
    clear_cancelled_task,
    clear_completed_downloads,
    delete_task,
    get_chat_title,
    get_completed_count as _get_completed_count,
    get_download_state,
    get_entry_download_speed,
    get_failed_downloads,
    get_throttle_snapshot,
    get_total_download_speed,
    is_task_paused,
    pause_task,
    remove_failed_download,
    resume_task,
    set_download_state,
    snapshot_download_result,
)
from module.dedupe import get_dedupe_service, reason_label
from module.runtime import runtime
from module.storage import get_storage, get_storage_backend_name
try:
    from utils.format import format_byte, format_speed
except ImportError:  # pragma: no cover - fallback when utils/format.py predates format_speed
    from utils.format import format_byte

    def format_speed(speed_bps: float, dot: int = 2) -> str:
        val = max(0.0, float(speed_bps or 0.0))
        if val <= 0:
            return "0.00 B/s"
        units = ("B", "KB", "MB", "GB", "TB")
        idx = 0
        while val >= 1024.0 and idx < len(units) - 1:
            val /= 1024.0
            idx += 1
        return f"{val:.{dot}f} {units[idx]}/s"

log = logging.getLogger("werkzeug")
log.setLevel(logging.ERROR)

_flask_app = Flask(__name__, static_folder='static', static_url_path='/static')
_flask_app.secret_key = os.environ.get("WEB_SECRET_KEY") or secrets.token_hex(32)
# M12: Pure-image production mode keeps Jinja's default template cache enabled
# for performance; auto-reload is enabled only when app.debug_web is True.
_flask_app.config["SEND_FILE_MAX_AGE_DEFAULT"] = 0


def get_flask_app() -> Flask:
    """get flask app instance"""
    return _flask_app


def run_web_server(app: Application):
    """
    Runs a web server using the Flask framework.
    """
    get_flask_app().run(
        app.web_host, app.web_port, debug=app.debug_web, use_reloader=False
    )


# pylint: disable = W0603
_app: Application = None


def init_web(app: Application):
    """
    Initialize and start the web server.

    Args:
        app: The Application instance.

    Returns:
        None.
    """
    global _app
    _app = app
    if app.debug_web:
        _flask_app.config["TEMPLATES_AUTO_RELOAD"] = True
        _flask_app.jinja_env.auto_reload = True
        threading.Thread(target=run_web_server, daemon=True, args=(app,)).start()
    else:
        threading.Thread(
            target=get_flask_app().run, daemon=True, args=(app.web_host, app.web_port)
        ).start()


def _is_safe_download_file(file_path: str) -> bool:
    """S-08: Verify target path is a non-symlink file strictly inside _app.save_path."""
    if not file_path or not _app or not getattr(_app, "save_path", None):
        return False
    try:
        if os.path.islink(file_path):
            return False
        real_save = os.path.realpath(_app.save_path)
        real_target = os.path.realpath(file_path)
        if real_target == real_save:
            return False
        if os.path.commonpath([real_save, real_target]) != real_save:
            return False
        return True
    except (OSError, ValueError):
        return False


def _get_expected_hosts() -> set:
    """Return allowed hostnames (request.host plus first X-Forwarded-Host behind reverse proxy)."""
    hosts = set()
    if request.host:
        hosts.add(request.host.strip().lower())
    xfh = request.headers.get("X-Forwarded-Host", "").strip()
    if xfh:
        first = xfh.split(",", 1)[0].strip().lower()
        if first:
            hosts.add(first)
    return hosts


def _normalize_host_for_scheme(raw_host: str, scheme: str):
    """Normalize host[:port] for a given scheme ('http'/'https'), stripping only its default port (80/443)."""
    host_str = (raw_host or "").strip().lower()
    if not host_str or "/" in host_str or "@" in host_str or " " in host_str:
        return None
    try:
        parsed = urlparse(f"{scheme}://{host_str}")
        hostname = (parsed.hostname or "").lower()
        if not hostname:
            return None
        port = parsed.port  # raises ValueError on invalid/out-of-range port
    except ValueError:
        return None
    host_fmt = f"[{hostname}]" if ":" in hostname else hostname
    default_port = 443 if scheme == "https" else 80
    if port is None or port == default_port:
        return host_fmt
    return f"{host_fmt}:{port}"


def _is_same_origin_url(url_str: str, expected_hosts) -> bool:
    """Check whether Origin/Referer host matches the request Host (or X-Forwarded-Host).

    Normalizes default ports per scheme (http:80, https:443) so reverse proxies forwarding
    'X-Forwarded-Host: host:443' match browser 'Origin: https://host' without relaxing
    non-default port enforcement.
    """
    if not url_str or not expected_hosts:
        return False
    if isinstance(expected_hosts, str):
        expected_hosts = {expected_hosts.strip().lower()}
    try:
        parsed = urlparse(url_str)
        scheme = (parsed.scheme or "").lower()
        if scheme not in ("http", "https") or not parsed.netloc:
            return False
        origin_norm = _normalize_host_for_scheme(parsed.netloc, scheme)
        if not origin_norm:
            return False
        for exp in expected_hosts:
            exp_norm = _normalize_host_for_scheme(exp, scheme)
            if exp_norm and origin_norm == exp_norm:
                return True
        return False
    except Exception:
        return False


def _scope_to_allowed_statuses(scope: str):
    """Map optional UI tab/scope name to storage allowed_statuses tuple (S4)."""
    s = (scope or "").strip().lower()
    if s == "completed":
        return ("completed",)
    if s == "failed":
        return ("failed",)
    if s == "skipped":
        return ("skipped",)
    if s == "pending":
        return ("pending", "interrupted")
    if s == "active":
        return ("fetching", "downloading")
    return None


def _build_optional_dedupe_field(extra_data, *, skip_reason: str = ""):
    """Extract normalized optional structured `dedupe` dict from task extra_data (or None if absent)."""
    extra = extra_data if isinstance(extra_data, dict) else {}
    raw = extra.get("dedupe_meta")
    if isinstance(raw, dict) and raw:
        dm = dict(raw)
        r = str(dm.get("reason") or skip_reason or "")
        if r and not dm.get("reason"):
            dm["reason"] = r
        if r and not dm.get("reason_label"):
            dm["reason_label"] = reason_label(r)
        return dm
    if skip_reason:
        return {
            "action": "skip",
            "reason": skip_reason,
            "reason_label": reason_label(skip_reason),
            "shadow_hit": False,
            "force_downloadable": skip_reason in ("duplicate_file", "duplicate_version", "file_exists"),
            "current": {},
            "matched": None,
        }
    if extra.get("force_download") or extra.get("bypass_dedupe"):
        return {
            "action": "allow",
            "reason": "force_download",
            "reason_label": reason_label("force_download"),
            "shadow_hit": False,
            "force_downloadable": False,
            "current": {"file_unique_id": str(extra.get("file_unique_id") or "")},
            "matched": None,
        }
    return None


def _serialize_completed_records(records, offset: int, limit: int, total: int) -> dict:
    result = []
    for rec in records:
        chat_id = str(rec.chat_id)
        idx = str(rec.message_id if rec.message_id is not None else "")
        task_id = f"{chat_id}_{idx}" if idx else str(rec.effective_task_id)
        fpath = rec.save_path or rec.file_name or ""
        chat_title = rec.chat_title or get_chat_title(rec.chat_id)
        start_time = float(rec.started_at or rec.created_at or 0)
        end_time = float(rec.completed_at or start_time or 0)
        created_at = (
            datetime.datetime.fromtimestamp(start_time).strftime("%m-%d %H:%M:%S")
            if start_time
            else ""
        )
        ts = end_time if end_time else start_time
        completed_time = (
            datetime.datetime.fromtimestamp(ts).strftime("%m-%d %H:%M:%S")
            if ts
            else ""
        )
        item = {
            "task_id": task_id,
            "chat": chat_id,
            "chat_title": chat_title,
            "id": idx,
            "filename": os.path.basename(fpath) if fpath else f"msg_{idx}",
            "total_size": format_byte(rec.total_size) if rec.total_size > 0 else "未知",
            "total_size_bytes": rec.total_size,
            "download_progress": "100.0",
            "download_progress_raw": 100.0,
            "download_speed": format_speed(0),
            "download_speed_bps": 0,
            "eta": "",
            "save_path": fpath.replace("\\", "/"),
            "status": "completed",
            "phase": "downloading",
            "start_time": start_time,
            "end_time": end_time,
            "created_at": created_at,
            "completed_time": completed_time,
            "task_id_display": rec.display_id or task_id,
        }
        dedupe_info = _build_optional_dedupe_field(rec.extra_data)
        if dedupe_info is not None:
            item["dedupe"] = dedupe_info
        result.append(item)
    return {
        "tasks": result,
        "total": total,
        "offset": offset,
        "limit": limit,
    }


@_flask_app.before_request
def _csrf_same_origin_guard():
    """S-08 + M12: Strict CSRF guard for all POST write endpoints.

    Priority:
      1. If Origin header is present, ALWAYS enforce same-origin (never bypassed by X-Requested-With).
      2. Else if Referer header is present, enforce same-origin.
      3. Else (non-browser/stripped headers), require X-Requested-With: fetch.
    """
    if request.method != "POST":
        return None
    expected_hosts = _get_expected_hosts()
    origin = request.headers.get("Origin", "").strip()
    if origin:
        if _is_same_origin_url(origin, expected_hosts):
            return None
        return jsonify({"code": "0", "message": "Forbidden: cross-origin request"}), 403
    referer = request.headers.get("Referer", "").strip()
    if referer:
        if _is_same_origin_url(referer, expected_hosts):
            return None
        return jsonify({"code": "0", "message": "Forbidden: cross-origin referer"}), 403
    if request.headers.get("X-Requested-With", "").strip().lower() == "fetch":
        return None
    return jsonify({"code": "0", "message": "Forbidden: missing same-origin or X-Requested-With header"}), 403


@_flask_app.route("/")
def index():
    """Index page (Cache-Control: no-cache so re-deployed UI assets refresh promptly, M12)."""
    resp = make_response(render_template("index.html"))
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@_flask_app.route("/get_completed_count")
def get_completed_count():
    """Lightweight endpoint: return only the total count of completed downloads.
    Used for polling to detect new completions without fetching full data."""
    return jsonify(total=_get_completed_count())


@_flask_app.route("/get_completed_list")
def get_completed_list():
    """Return paginated completed downloads (with optional structured `dedupe` field)."""
    offset = max(0, request.args.get("offset", 0, type=int))
    limit = request.args.get("limit", 100, type=int)
    search = request.args.get("search", "").strip()
    records, total = get_storage().list_completed(offset=offset, limit=limit, search=search)
    return jsonify(_serialize_completed_records(records, offset, limit, total))


@_flask_app.route("/get_skipped_count")
def get_skipped_count():
    """Lightweight endpoint: return total count of skipped audit records (optionally filtered by reason)."""
    reason = request.args.get("reason", "").strip()
    return jsonify(total=get_storage().count_skipped(reason=reason))


@_flask_app.route("/get_skipped_list")
def get_skipped_list():
    """Return paginated skipped audit tasks with structured `dedupe` details."""
    offset = max(0, request.args.get("offset", 0, type=int))
    limit = request.args.get("limit", 50, type=int)
    search = request.args.get("search", "").strip()
    reason = request.args.get("reason", "").strip()

    records, total = get_storage().list_skipped(
        offset=offset,
        limit=limit,
        search=search,
        reason=reason,
    )
    items = []
    for rec in records:
        chat_id = str(rec.chat_id)
        idx = str(rec.message_id if rec.message_id is not None else "")
        composite = f"{chat_id}_{idx}" if idx else str(rec.effective_task_id)
        fpath = rec.save_path or rec.file_name or ""
        chat_title = rec.chat_title or get_chat_title(rec.chat_id)
        skipped_ts = float(rec.skipped_at or rec.updated_at or rec.created_at or 0)
        skipped_time = (
            datetime.datetime.fromtimestamp(skipped_ts).strftime("%m-%d %H:%M:%S")
            if skipped_ts
            else ""
        )
        dedupe_info = _build_optional_dedupe_field(rec.extra_data, skip_reason=rec.skip_reason) or {}
        eff_reason = str(rec.skip_reason or dedupe_info.get("reason") or "")
        force_dl = dedupe_info.get("force_downloadable")
        if force_dl is None:
            force_dl = eff_reason in ("duplicate_file", "duplicate_version", "file_exists")
        current_info = dict(dedupe_info.get("current") or {})
        if not current_info.get("chat_title"):
            current_info["chat_title"] = chat_title
        if not current_info.get("chat_id"):
            current_info["chat_id"] = rec.chat_id
        if current_info.get("message_id") is None and rec.message_id is not None:
            current_info["message_id"] = rec.message_id
        if not current_info.get("file_name") and fpath:
            current_info["file_name"] = os.path.basename(fpath)
        if not current_info.get("file_size") and rec.total_size:
            current_info["file_size"] = rec.total_size
        if not current_info.get("file_size_label") and rec.total_size:
            current_info["file_size_label"] = format_byte(rec.total_size)
        if not current_info.get("display_id"):
            current_info["display_id"] = rec.display_id or composite
        dedupe_info["current"] = current_info
        dedupe_info["reason"] = eff_reason
        dedupe_info["reason_label"] = reason_label(eff_reason)
        dedupe_info["force_downloadable"] = bool(force_dl)

        items.append({
            "task_id": str(rec.display_id or rec.effective_task_id or composite),
            "internal_task_id": str(rec.effective_task_id) if rec.effective_task_id is not None else "",
            "db_id": rec.id,
            "task_id_display": rec.display_id or composite,
            "chat": chat_id,
            "chat_title": chat_title,
            "id": idx,
            "filename": os.path.basename(fpath) if fpath else (current_info.get("file_name") or f"msg_{idx}"),
            "save_path": fpath.replace("\\", "/"),
            "total_size": format_byte(rec.total_size) if rec.total_size > 0 else "未知",
            "total_size_bytes": int(rec.total_size or 0),
            "source_link": rec.source_link or "",
            "from_user_id": str(rec.from_user_id) if rec.from_user_id not in (None, "", 0) else "",
            "status": "skipped",
            "skip_reason": eff_reason,
            "skip_reason_label": reason_label(eff_reason),
            "skipped_at": skipped_ts,
            "skipped_time": skipped_time,
            "force_downloadable": bool(force_dl),
            "dedupe": dedupe_info,
        })

    return jsonify({
        "tasks": items,
        "total": total,
        "offset": offset,
        "limit": limit,
        "reason": reason,
    })


@_flask_app.route("/force_download", methods=["POST"])
def web_force_download():
    """Force-download a skipped task (CSRF-protected; strictly requires status='skipped' + force_downloadable=True)."""
    data = request.get_json(silent=True) or {}
    task_id = request.args.get("task_id") or (data.get("task_id") if isinstance(data, dict) else None)
    if not task_id or not str(task_id).strip():
        return jsonify({"code": "0", "message": "task_id required"}), 400

    tid_str = str(task_id).strip()
    storage = get_storage()
    existing = storage.find_task(tid_str, allowed_statuses=("skipped",))
    if existing is None:
        return jsonify({"code": "0", "message": "跳过任务不存在或已不在已跳过列表"}), 404

    meta = (existing.extra_data or {}).get("dedupe_meta") if isinstance(existing.extra_data, dict) else {}
    force_dl = meta.get("force_downloadable") if isinstance(meta, dict) else None
    if force_dl is None:
        force_dl = existing.skip_reason in ("duplicate_file", "duplicate_version", "file_exists")
    if not bool(force_dl):
        return jsonify({"code": "0", "message": "该跳过原因不支持强制下载"}), 400

    # Write exclusion override before transitioning task (PG with JSON fallback)
    try:
        extra = existing.extra_data if isinstance(existing.extra_data, dict) else {}
        fuid = (
            str(extra.get("file_unique_id") or "")
            or str(((meta or {}).get("current") or {}).get("file_unique_id") or "")
        )
        get_dedupe_service().record_force_exclusion(
            file_unique_id=fuid,
            chat_id=existing.chat_id,
            message_id=existing.message_id,
            reason="force_download",
            created_by="webui",
            task_id=existing.id if isinstance(existing.id, int) else None,
        )
    except Exception as exc:
        logger.warning(f"web_force_download: record_force_exclusion warning for {tid_str}: {exc}")

    forced = storage.force_download_skipped(tid_str)
    if forced is None:
        return jsonify({"code": "0", "message": "强制下载失败：同消息已在下载队列中或任务状态已变化"}), 409

    clear_cancelled_task(
        forced.composite_key,
        str(forced.effective_task_id),
        str(forced.display_id),
        tid_str,
    )
    try:
        from module.bot import schedule_webui_card_sync
        schedule_webui_card_sync("force_queued", forced.effective_task_id, fallback_rec=forced)
    except Exception:
        pass

    return jsonify({
        "code": "1",
        "message": "已加入强制下载队列",
        "task_id": str(forced.effective_task_id),
        "task_id_display": forced.display_id or str(forced.effective_task_id),
    })


@_flask_app.route("/clear_skipped", methods=["POST"])
def web_clear_skipped():
    """Clear ONLY skipped audit records; never touches dedupe index, completed/failed, or disk files."""
    try:
        cleared = get_storage().clear_skipped()
        return jsonify({"code": "1", "cleared": cleared})
    except Exception as e:
        return jsonify({"code": "0", "message": str(e)})


@_flask_app.route("/get_download_status")
def get_download_speed():
    """Get download speed"""
    speed_bps = get_total_download_speed()
    return jsonify(
        download_speed=format_speed(speed_bps),
        download_speed_bps=speed_bps,
        upload_speed=format_speed(0),
    )


@_flask_app.route("/get_flood_wait")
def get_flood_wait():
    """Get authoritative FloodWait 420 and V2 global silent-throttle status for WebUI."""
    from module.pyrogram_extension import (
        is_flood_wait_active,
        get_flood_wait_remaining,
        _unified_flood_wait,
    )
    snap = get_throttle_snapshot()
    return jsonify(
        active=is_flood_wait_active(),
        remaining=int(get_flood_wait_remaining()),
        reason=_unified_flood_wait.get("reason", ""),
        throttle={
            "active": bool(snap.get("active", False)),
            "elapsed": int(snap.get("elapsed", 0)),
            "avg_kbps": float(snap.get("avg_kbps", 0.0)),
            "window_bytes": int(snap.get("window_bytes", 0)),
            "window_sec": int(snap.get("window_sec", 120)),
            "no_progress_sec": int(snap.get("no_progress_sec", 0)),
            "active_tasks": int(snap.get("active_tasks", 0)),
            "trigger_reason": str(snap.get("trigger_reason", "")),
            "threshold_kbps": float(snap.get("threshold_kbps", 80.0)),
            "exit_threshold_kbps": float(snap.get("exit_threshold_kbps", 200.0)),
            "zero_bucket_ratio": float(snap.get("zero_bucket_ratio", 0.0)),
            "p50_kbps": float(snap.get("p50_kbps", 0.0)),
            "stall_window_sec": int(snap.get("stall_window_sec", 60)),
            "stall_bucket_sec": int(snap.get("stall_bucket_sec", 5)),
            "stall_sustain_sec": int(snap.get("stall_sustain_sec", 0)),
            "stall_zero_bucket_threshold": float(snap.get("stall_zero_bucket_threshold", 0.6)),
            "stall_p50_threshold_kbps": float(snap.get("stall_p50_threshold_kbps", 5.0)),
            "starve_ratio": float(snap.get("starve_ratio", 0.0)),
            "starved_tasks": int(snap.get("starved_tasks", 0)),
            "task_starvation_sustain": int(snap.get("task_starvation_sustain", 0)),
            "starve_gap_sec": int(snap.get("starve_gap_sec", 30)),
            "starve_ratio_threshold": float(snap.get("starve_ratio_threshold", 0.6)),
            "starve_exit_ratio": float(snap.get("starve_exit_ratio", 0.2)),
            "shadow_mode": bool(snap.get("shadow_mode", False)),
        },
    )


@_flask_app.route("/get_download_state")
def web_get_download_state():
    """Get current download state"""
    state = get_download_state()
    if state is DownloadState.Downloading:
        return "downloading"
    return "paused"


@_flask_app.route("/set_download_state", methods=["POST"])
def web_set_download_state():
    """Set download state"""
    state = request.args.get("state")

    if state == "continue" and get_download_state() is DownloadState.StopDownload:
        set_download_state(DownloadState.Downloading)

    if state == "pause" and get_download_state() is DownloadState.Downloading:
        set_download_state(DownloadState.StopDownload)

    # Always return action based on actual current state
    return "pause" if get_download_state() is DownloadState.Downloading else "continue"


@_flask_app.route("/get_app_version")
def get_app_version():
    """Get telegram_media_downloader version"""
    return utils.__version__


@_flask_app.route("/get_storage_backend")
def web_get_storage_backend():
    """Read-only endpoint returning active storage backend ('file' or 'postgres')."""
    return jsonify(backend=get_storage_backend_name())


@_flask_app.route("/get_capabilities")
def web_get_capabilities():
    """Read-only endpoint reporting optional runtime capabilities (e.g. docker.sock restart)."""
    docker_bin = shutil.which("docker")
    can_restart, _ = _probe_docker_restart_permission(_DOCKER_SOCK_PATH, docker_bin)
    return jsonify({"can_restart": bool(can_restart)})


_DOCKER_SOCK_PATH = "/var/run/docker.sock"
_CONTAINER_HOSTNAME_PATH = "/etc/hostname"
_RESTART_DELAY_SECONDS = 1.0
_RESTART_TIMEOUT_SECONDS = 5
_CONTAINER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_DOCKER_NO_PERM_MSG = "容器无重启权限（docker.sock 未挂载）"


def _read_self_container_id() -> str:
    """Read and validate current container ID from /etc/hostname (never from client input)."""
    try:
        with open(_CONTAINER_HOSTNAME_PATH, "r", encoding="utf-8") as fp:
            cid = fp.read().strip()
    except OSError:
        return ""
    if not cid or not _CONTAINER_ID_RE.match(cid):
        return ""
    return cid


def _probe_docker_restart_permission(sock_path: str, docker_bin):
    """Verify /var/run/docker.sock exists and is accessible without raising."""
    try:
        if not os.path.exists(sock_path):
            return False, _DOCKER_NO_PERM_MSG
    except PermissionError:
        return False, _DOCKER_NO_PERM_MSG
    except OSError:
        return False, _DOCKER_NO_PERM_MSG

    if docker_bin:
        try:
            if not os.access(sock_path, os.R_OK | os.W_OK):
                return False, _DOCKER_NO_PERM_MSG
        except (PermissionError, OSError):
            return False, _DOCKER_NO_PERM_MSG
        return True, ""

    af_unix = getattr(socket, "AF_UNIX", None)
    if af_unix is None:
        return False, _DOCKER_NO_PERM_MSG

    sock = None
    try:
        sock = socket.socket(af_unix, socket.SOCK_STREAM)
        sock.settimeout(2.0)
        sock.connect(sock_path)
        return True, ""
    except (FileNotFoundError, PermissionError):
        return False, _DOCKER_NO_PERM_MSG
    except OSError as exc:
        logger.warning(f"Docker socket probe failed ({sock_path}): {exc}")
        return False, _DOCKER_NO_PERM_MSG
    finally:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


def _docker_api_restart_via_unix_socket(
    container_id: str,
    sock_path: str = _DOCKER_SOCK_PATH,
    timeout_sec: int = _RESTART_TIMEOUT_SECONDS,
) -> int:
    """Send raw HTTP/1.1 POST /containers/{id}/restart?t=N over AF_UNIX docker.sock."""
    af_unix = getattr(socket, "AF_UNIX", None)
    if af_unix is None:
        raise OSError("AF_UNIX is not supported on this platform")
    req = (
        f"POST /containers/{container_id}/restart?t={int(timeout_sec)} HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "Content-Length: 0\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("ascii")
    sock = socket.socket(af_unix, socket.SOCK_STREAM)
    try:
        sock.settimeout(15.0)
        sock.connect(sock_path)
        sock.sendall(req)
        try:
            raw = sock.recv(4096)
        except OSError:
            return 0
    finally:
        try:
            sock.close()
        except OSError:
            pass

    if not raw:
        return 0
    first_line = raw.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
    parts = first_line.split()
    if len(parts) >= 2 and parts[1].isdigit():
        return int(parts[1])
    return 0


def _perform_container_restart(container_id: str) -> None:
    """Execute container self-restart (runs in delayed background timer thread)."""
    try:
        docker_bin = shutil.which("docker")
        logger.info(
            f"Executing container self-restart: container_id={container_id}, "
            f"timeout={_RESTART_TIMEOUT_SECONDS}s, via={'docker-cli' if docker_bin else 'unix-socket'}"
        )
        if docker_bin:
            proc = subprocess.run(
                [docker_bin, "restart", "-t", str(_RESTART_TIMEOUT_SECONDS), container_id],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            if proc.returncode != 0:
                logger.error(
                    f"Docker CLI restart failed (rc={proc.returncode}): "
                    f"{(proc.stderr or proc.stdout or '').strip()}"
                )
        else:
            status = _docker_api_restart_via_unix_socket(
                container_id,
                sock_path=_DOCKER_SOCK_PATH,
                timeout_sec=_RESTART_TIMEOUT_SECONDS,
            )
            if status >= 400:
                logger.error(f"Docker API restart returned HTTP {status} for container {container_id}")
    except Exception as exc:
        logger.error(f"Container self-restart failed for {container_id}: {exc}")


@_flask_app.route("/restart_container", methods=["POST"])
def web_restart_container():
    """Restart ONLY the current container via Docker CLI or AF_UNIX Docker Engine API.

    Protected by global `_csrf_same_origin_guard` before_request hook.
    Never accepts any container name/ID parameter from the client.
    """
    docker_bin = shutil.which("docker")
    ok, err_msg = _probe_docker_restart_permission(_DOCKER_SOCK_PATH, docker_bin)
    if not ok:
        logger.warning(f"Container self-restart rejected: {err_msg}")
        return jsonify({"code": "0", "message": err_msg})

    container_id = _read_self_container_id()
    if not container_id:
        logger.warning("Container self-restart rejected: unable to read valid container ID from /etc/hostname")
        return jsonify({"code": "0", "message": "无法获取当前容器 ID"})

    remote = getattr(request, "remote_addr", "") or ""
    logger.warning(
        f"WebUI triggered container self-restart: container_id={container_id}, "
        f"remote_addr={remote}, via={'docker-cli' if docker_bin else 'unix-socket'}"
    )
    timer = threading.Timer(
        _RESTART_DELAY_SECONDS,
        _perform_container_restart,
        args=(container_id,),
    )
    timer.daemon = True
    timer.start()
    return jsonify({"code": "1", "message": "容器重启中…"})


@_flask_app.route("/get_max_workers")
def get_max_workers():
    """Get current max download task count"""
    return jsonify(max_workers=_app.max_download_task)


@_flask_app.route("/set_max_workers", methods=["POST"])
def set_max_workers():
    """Set max download task count (1-6, hot-applies to the live worker pool)"""
    n = request.args.get("n", type=int)
    if n is None or n < 1 or n > 6:
        return jsonify(error="n must be 1-6"), 400
    _app.max_download_task = n
    # max_concurrent_transmissions follows max_download_task * 5
    _app.max_concurrent_transmissions = n * 5
    # Apply to pyrogram client on the main event loop thread (M1 + S-10 + M-05(2))
    from module.pyrogram_extension import set_max_concurrent_transmissions
    try:
        client = runtime.main_client
        if client is None:
            from module.bot import _bot
            client = _bot.client if _bot else None
        if client is not None:
            if not runtime.call_soon_threadsafe(set_max_concurrent_transmissions, client, n * 5):
                logger.warning("set_max_workers: runtime loop not running, skipped semaphore resize")
    except Exception as e:
        logger.warning(f"set_max_workers: failed to schedule semaphore resize: {e}")
    # 热生效：通过共享 runtime 回调动态伸缩 worker 池 (M1)
    try:
        runtime.set_worker_target(n)
    except Exception as e:
        logger.warning(f"set_max_workers: worker pool adjust failed: {e}")
    # Persist to config file
    _app.update_config(True)
    return jsonify(max_workers=n)


@_flask_app.route("/get_download_list")
def get_download_list():
    """Get download list with task_id and status"""
    if request.args.get("already_down") is None:
        return "[]"

    already_down = request.args.get("already_down") == "true"

    # Pagination support for completed downloads
    offset = max(0, request.args.get("offset", 0, type=int))
    limit = request.args.get("limit", 0, type=int)
    # Server-side search for completed downloads
    search = request.args.get("search", "").strip()

    if already_down:
        records, total = get_storage().list_completed(offset=offset, limit=limit, search=search)
        return jsonify(_serialize_completed_records(records, offset, limit, total))

    search_lower = search.lower()
    download_result = snapshot_download_result()
    now_ts = time.time()
    seen_keys = set()
    result = []
    for chat_id, messages in download_result.items():
        for idx, value in messages.items():
            is_already_down = value["down_byte"] == value["total_size"] and value["total_size"] > 0

            # Hide placeholder entries (total_size==0, down_byte==0) and completed entries
            if value.get("total_size", 0) == 0 and value.get("down_byte", 0) == 0:
                continue
            if is_already_down:
                continue

            progress = value.get("progress", 0)
            if not progress and value["total_size"] > 0:
                progress = round(value["down_byte"] / value["total_size"] * 100, 1)

            # Use shared live per-task speed (per-task recent window, stall-to-0, pause/cancel/placeholder)
            raw_speed = get_entry_download_speed(
                value, chat_id=chat_id, msg_id=idx, now=now_ts
            )
            download_speed = format_speed(raw_speed)

            # ETA calculation (use stale-checked speed)
            eta = ""
            speed = raw_speed
            if speed > 0:
                remaining = value["total_size"] - value["down_byte"]
                eta_seconds = int(remaining / speed)
                if eta_seconds >= 3600:
                    eta = f"{eta_seconds // 3600}h{(eta_seconds % 3600) // 60:02d}m"
                elif eta_seconds >= 60:
                    eta = f"{eta_seconds // 60}m{eta_seconds % 60:02d}s"
                else:
                    eta = f"{eta_seconds}s"

            # Internal key for operations (stable across restarts)
            task_id = f"{chat_id}_{idx}"
            seen_keys.add(task_id)

            if is_task_paused(task_id) or is_task_paused(value.get("task_id", "")):
                status = "paused"
            else:
                status = "active"

            if status == "active" and value.get("total_size", 0) <= 1 and value.get("down_byte", 0) == 0:
                phase = "fetching"
            else:
                phase = "downloading"

            source_title = value.get("source_chat_title", "")
            if not source_title and value.get("source_chat_id"):
                source_title = get_chat_title(value["source_chat_id"]) or ""
            chat_title = source_title or get_chat_title(chat_id)

            end_time = value.get("end_time", 0)
            start_time = value.get("start_time", 0)
            created_at = ""
            if start_time:
                created_at = datetime.datetime.fromtimestamp(start_time).strftime("%m-%d %H:%M:%S")

            if search_lower:
                task_id_display = value.get("task_id_display", "") or task_id
                searchable = f"{task_id} {task_id_display} {os.path.basename(value['file_name'])} {chat_title}".lower()
                if search_lower not in searchable:
                    continue

            active_item = {
                "task_id": str(task_id),
                "chat": str(chat_id),
                "chat_title": chat_title,
                "id": str(idx),
                "filename": os.path.basename(value["file_name"]) if value.get("file_name") else f"msg_{idx} (等待下载)",
                "total_size": format_byte(value["total_size"]) if value["total_size"] > 0 else "未知",
                "total_size_bytes": value["total_size"],
                "download_progress": str(progress),
                "download_progress_raw": progress,
                "download_speed": download_speed,
                "download_speed_bps": raw_speed,
                "eta": eta,
                "save_path": value["file_name"].replace("\\", "/"),
                "status": status,
                "phase": phase,
                "start_time": start_time,
                "end_time": end_time,
                "created_at": created_at,
                "completed_time": "",
                "task_id_display": value.get("task_id_display", "") or task_id,
            }
            if isinstance(value.get("dedupe_meta"), dict):
                active_item["dedupe"] = dict(value["dedupe_meta"])
            result.append(active_item)

    # Include storage-level 'fetching' tasks not yet mirrored in _download_result
    try:
        for rec in get_storage().list_active():
            if rec.status != "fetching" or rec.message_id is None:
                continue
            ckey = f"{rec.chat_id}_{rec.message_id}"
            if ckey in seen_keys:
                continue
            seen_keys.add(ckey)
            start_time = float(rec.started_at or rec.created_at or 0)
            created_at = (
                datetime.datetime.fromtimestamp(start_time).strftime("%m-%d %H:%M:%S")
                if start_time
                else ""
            )
            chat_title = rec.chat_title or get_chat_title(rec.chat_id)
            fetch_item = {
                "task_id": ckey,
                "chat": str(rec.chat_id),
                "chat_title": chat_title,
                "id": str(rec.message_id),
                "filename": os.path.basename(rec.file_name) if rec.file_name else "获取文件信息中...",
                "total_size": format_byte(rec.total_size) if rec.total_size > 0 else "未知",
                "total_size_bytes": rec.total_size,
                "download_progress": "0",
                "download_progress_raw": 0,
                "download_speed": format_speed(0),
                "download_speed_bps": 0,
                "eta": "",
                "save_path": (rec.save_path or rec.file_name or "").replace("\\", "/"),
                "status": "paused" if rec.is_paused else "active",
                "phase": "fetching",
                "start_time": start_time,
                "end_time": 0,
                "created_at": created_at,
                "completed_time": "",
                "task_id_display": rec.display_id or ckey,
            }
            dedupe_info = _build_optional_dedupe_field(rec.extra_data)
            if dedupe_info is not None:
                fetch_item["dedupe"] = dedupe_info
            result.append(fetch_item)
    except Exception:
        pass

    result.sort(key=lambda x: x.get("start_time", 0), reverse=True)
    return jsonify(result)


@_flask_app.route("/get_failed_downloads")
def web_get_failed_downloads():
    """Get list of failed downloads"""
    failed = get_failed_downloads()
    # Sort by failure timestamp, newest first
    failed = sorted(failed, key=lambda f: f.get("timestamp", 0), reverse=True)
    result = []
    for f in failed:
        chat_id = f.get("chat_id", "")
        chat_title = get_chat_title(chat_id)
        failed_time = ""
        ts = f.get("timestamp", 0)
        if ts:
            failed_time = datetime.datetime.fromtimestamp(ts).strftime("%m-%d %H:%M:%S")
        failed_item = {
            "task_id": str(f["task_id"]),
            "chat": str(chat_id),
            "chat_title": chat_title,
            "id": str(f.get("msg_id", "")),
            "filename": os.path.basename(f.get("file_name", "")),
            "error_message": f.get("error_message", "Unknown error"),
            "total_size": format_byte(f.get("total_size", 0)),
            "failed_time": failed_time,
            "source_link": f.get("source_link", ""),
            "from_user_id": f.get("from_user_id", "") or "",
        }
        if isinstance(f.get("dedupe_meta"), dict):
            failed_item["dedupe"] = dict(f["dedupe_meta"])
        result.append(failed_item)
    return jsonify(result)


@_flask_app.route("/pause_task", methods=["POST"])
def web_pause_task():
    """Pause a specific download task"""
    task_id = request.args.get("task_id")
    if not task_id:
        return jsonify({"code": "0", "message": "task_id required"})
    pause_task(task_id)
    try:
        from module.bot import schedule_webui_card_sync
        schedule_webui_card_sync("pause", task_id)
    except Exception:
        pass
    return jsonify({"code": "1", "message": "paused"})


@_flask_app.route("/resume_task", methods=["POST"])
def web_resume_task():
    """Resume a specific download task"""
    task_id = request.args.get("task_id")
    if not task_id:
        return jsonify({"code": "0", "message": "task_id required"})
    success = resume_task(task_id)
    if success:
        try:
            from module.bot import schedule_webui_card_sync
            schedule_webui_card_sync("resume", task_id)
        except Exception:
            pass
        return jsonify({"code": "1", "message": "resumed"})
    return jsonify({"code": "0", "message": "task not paused"})


@_flask_app.route("/check_file_exists", methods=["POST"])
def web_check_file_exists():
    """Check if the local file for a completed task exists.
    Returns: {code, exists, path, filename}"""
    task_id = request.args.get("task_id")
    if not task_id:
        return jsonify({"code": "0", "message": "task_id required"})
    scope = request.args.get("scope", "").strip().lower()
    allowed_statuses = _scope_to_allowed_statuses(scope)

    file_path = None
    if allowed_statuses is None or bool(set(allowed_statuses) & {"fetching", "downloading", "completed"}):
        download_result = snapshot_download_result()
        for chat_id, messages in download_result.items():
            for msg_id, value in messages.items():
                composite_key = f"{chat_id}_{msg_id}"
                if composite_key == str(task_id) or str(value.get("task_id", "")) == str(task_id):
                    is_comp = value.get("total_size", 0) > 0 and value.get("down_byte", 0) >= value.get("total_size", 0)
                    if allowed_statuses == ("completed",) and not is_comp:
                        continue
                    if allowed_statuses == ("fetching", "downloading") and is_comp:
                        continue
                    file_path = value.get("file_name", "")
                    break
            if file_path:
                break

    if not file_path:
        rec = get_storage().find_task(str(task_id), allowed_statuses=allowed_statuses)
        if rec is not None:
            file_path = rec.save_path or rec.file_name or ""

    if not file_path:
        return jsonify({"code": "1", "exists": False, "path": "", "filename": ""})

    if not _is_safe_download_file(file_path):
        logger.warning(f"S-08 blocked check_file_exists outside save_path or symlink: {file_path}")
        return jsonify({"code": "1", "exists": False, "path": "", "filename": ""})

    exists = os.path.isfile(file_path)
    return jsonify({
        "code": "1",
        "exists": exists,
        "path": file_path.replace("\\", "/"),
        "filename": os.path.basename(file_path),
    })


@_flask_app.route("/delete_task", methods=["POST"])
def web_delete_task():
    """Delete a specific download task. If delete_file=true, also remove the local file."""
    from module.pyrogram_extension import remove_download_cache
    task_id = request.args.get("task_id")
    if not task_id:
        return jsonify({"code": "0", "message": "task_id required"})
    delete_file = request.args.get("delete_file", "false").lower() == "true"
    scope = request.args.get("scope", "").strip().lower()
    allowed_statuses = _scope_to_allowed_statuses(scope)

    # Find file path before deleting (needed if delete_file=true)
    file_path = None
    matched_entries = []
    had_active_in_dr = False
    if allowed_statuses is None or bool(set(allowed_statuses) & {"fetching", "downloading", "completed"}):
        download_result = snapshot_download_result()
        for chat_id, messages in download_result.items():
            for msg_id, value in messages.items():
                composite_key = f"{chat_id}_{msg_id}"
                if composite_key == str(task_id) or str(value.get("task_id", "")) == str(task_id):
                    is_comp = value.get("total_size", 0) > 0 and value.get("down_byte", 0) >= value.get("total_size", 0)
                    if allowed_statuses == ("completed",) and not is_comp:
                        continue
                    if allowed_statuses == ("fetching", "downloading") and is_comp:
                        continue
                    if not is_comp:
                        had_active_in_dr = True
                    file_path = value.get("file_name", "")
                    matched_entries.append((chat_id, msg_id))

    if not file_path:
        rec = get_storage().find_task(str(task_id), allowed_statuses=allowed_statuses)
        if rec is not None:
            file_path = rec.save_path or rec.file_name or ""
            if rec.message_id is not None:
                matched_entries.append((rec.chat_id, rec.message_id))

    # Delete local file if requested (S-08: enforce save_path realpath/commonpath + non-symlink whitelist)
    file_deleted = False
    file_error = ""
    if delete_file and file_path:
        if not _is_safe_download_file(file_path):
            logger.warning(f"S-08 blocked delete_task file outside save_path or symlink: {file_path}")
            return jsonify({
                "code": "0",
                "message": "path outside save_path or symlink",
                "file_deleted": False,
                "file_error": "invalid file path",
            }), 403
        if os.path.isfile(file_path):
            try:
                os.remove(file_path)
                file_deleted = True
            except Exception as e:
                file_error = str(e)
        else:
            file_error = "file not found"

    for chat_id, msg_id in matched_entries:
        remove_download_cache(chat_id, msg_id)

    _active_sync_statuses = ("pending", "fetching", "downloading", "interrupted")
    sync_allowed = (
        _active_sync_statuses
        if allowed_statuses is None
        else tuple(s for s in allowed_statuses if s in _active_sync_statuses)
    )
    pre_delete_rec = None
    if sync_allowed:
        try:
            pre_delete_rec = get_storage().find_task(str(task_id), allowed_statuses=sync_allowed)
        except Exception:
            pre_delete_rec = None

    # S4: Respect allowed_statuses when deleting so completed/failed delete never hits active tasks
    if allowed_statuses == ("failed",):
        success = remove_failed_download(task_id)
    else:
        success = delete_task(task_id, allowed_statuses=allowed_statuses)
        if not success and allowed_statuses is None:
            success = remove_failed_download(task_id)
    if success:
        if sync_allowed and (pre_delete_rec is not None or had_active_in_dr):
            try:
                from module.bot import schedule_webui_card_sync
                schedule_webui_card_sync("delete", task_id, fallback_rec=pre_delete_rec)
            except Exception:
                pass
        return jsonify({
            "code": "1",
            "message": "deleted",
            "file_deleted": file_deleted,
            "file_error": file_error,
        })
    return jsonify({"code": "0", "message": "task not found"})


@_flask_app.route("/batch_delete", methods=["POST"])
def web_batch_delete():
    """Batch delete tasks by task_ids (supports active/completed, failed, and pending).
    If delete_file=true in JSON body, also remove local files within app.save_path.
    Optional JSON field `scope` ('active'|'pending'|'completed'|'failed') restricts
    deletion strictly to matching statuses so cross-state accidental deletion cannot occur (S4).
    """
    from module.pyrogram_extension import remove_download_cache
    data = request.get_json(silent=True)
    if not data or "task_ids" not in data:
        return jsonify({"code": "0", "message": "task_ids required"})

    task_ids = data["task_ids"]
    if not isinstance(task_ids, list):
        return jsonify({"code": "0", "message": "task_ids must be a list"})

    delete_file = data.get("delete_file", False)
    scope = str(data.get("scope", "") or "").strip().lower()
    allowed_statuses = _scope_to_allowed_statuses(scope)

    # Collect file paths & download_cache keys before deletion
    files_deleted = 0
    files_not_found = 0
    handled_ids = set()
    active_dr_tids = set()
    task_id_set = {str(tid) for tid in task_ids}
    if allowed_statuses is None or bool(set(allowed_statuses) & {"fetching", "downloading", "completed"}):
        download_result = snapshot_download_result()
        for chat_id, messages in download_result.items():
            for msg_id, value in messages.items():
                composite_key = f"{chat_id}_{msg_id}"
                val_tid = str(value.get("task_id", ""))
                if composite_key in task_id_set or (val_tid and val_tid in task_id_set):
                    is_comp = value.get("total_size", 0) > 0 and value.get("down_byte", 0) >= value.get("total_size", 0)
                    if allowed_statuses == ("completed",) and not is_comp:
                        continue
                    if allowed_statuses == ("fetching", "downloading") and is_comp:
                        continue
                    if not is_comp:
                        if composite_key in task_id_set:
                            active_dr_tids.add(composite_key)
                        if val_tid and val_tid in task_id_set:
                            active_dr_tids.add(val_tid)
                    handled_ids.add(composite_key)
                    if val_tid:
                        handled_ids.add(val_tid)
                    remove_download_cache(chat_id, msg_id)
                    if delete_file:
                        file_path = value.get("file_name", "")
                        if file_path:
                            if not _is_safe_download_file(file_path):
                                logger.warning(f"S-08 blocked batch_delete file outside save_path or symlink: {file_path}")
                                files_not_found += 1
                            elif os.path.isfile(file_path):
                                try:
                                    os.remove(file_path)
                                    files_deleted += 1
                                except Exception:
                                    files_not_found += 1
                            else:
                                files_not_found += 1

    # Also resolve file paths from storage backend (e.g. PG completed records not in _download_result)
    if delete_file:
        storage = get_storage()
        for tid in task_id_set:
            if tid in handled_ids:
                continue
            rec = storage.find_task(tid, allowed_statuses=allowed_statuses)
            if rec is None:
                continue
            if rec.message_id is not None:
                remove_download_cache(rec.chat_id, rec.message_id)
            file_path = rec.save_path or rec.file_name or ""
            if file_path:
                if not _is_safe_download_file(file_path):
                    logger.warning(f"S-08 blocked batch_delete file outside save_path or symlink: {file_path}")
                    files_not_found += 1
                elif os.path.isfile(file_path):
                    try:
                        os.remove(file_path)
                        files_deleted += 1
                    except Exception:
                        files_not_found += 1
                else:
                    files_not_found += 1

    _active_sync_statuses = ("pending", "fetching", "downloading", "interrupted")
    sync_allowed = (
        _active_sync_statuses
        if allowed_statuses is None
        else tuple(s for s in allowed_statuses if s in _active_sync_statuses)
    )
    pre_delete_recs = {}
    if sync_allowed:
        try:
            storage_pre = get_storage()
            for tid in task_ids:
                tid_s = str(tid)
                rec = storage_pre.find_task(tid_s, allowed_statuses=sync_allowed)
                if rec is not None:
                    pre_delete_recs[tid_s] = rec
        except Exception:
            pass

    if allowed_statuses is not None:
        if allowed_statuses == ("failed",):
            total = batch_delete_failed(task_ids)
        else:
            total = batch_delete_tasks(task_ids, allowed_statuses=allowed_statuses)
    else:
        deleted_active = batch_delete_tasks(task_ids)
        deleted_failed = batch_delete_failed(task_ids)
        deleted_pending = batch_remove_tasks(task_ids)
        total = deleted_active + deleted_failed + deleted_pending
    if total > 0 and sync_allowed:
        try:
            from module.bot import cleanup_pending_task_memory, schedule_webui_card_sync
            storage = get_storage()
            for tid in task_ids:
                tid_s = str(tid)
                if allowed_statuses == ("pending", "interrupted"):
                    if storage.find_task(tid_s, allowed_statuses=("fetching", "downloading")) is not None:
                        continue
                if not runtime.call_soon_threadsafe(cleanup_pending_task_memory, tid):
                    cleanup_pending_task_memory(tid)
                if tid_s in pre_delete_recs or tid_s in active_dr_tids:
                    schedule_webui_card_sync("delete", tid, fallback_rec=pre_delete_recs.get(tid_s))
        except Exception:
            pass

    return jsonify({
        "code": "1",
        "message": f"deleted {total} tasks",
        "deleted": total,
        "files_deleted": files_deleted,
        "files_not_found": files_not_found,
    })


@_flask_app.route("/clear_completed", methods=["POST"])
def clear_completed():
    """Clear all completed download records from memory and persist, without touching disk files."""
    try:
        cleared = clear_completed_downloads()
        return jsonify({"code": "1", "cleared": cleared})
    except Exception as e:
        return jsonify({"code": "0", "message": str(e)})


@_flask_app.route("/retry_task", methods=["POST"])
def web_retry_task():
    """Retry a failed download task - re-download the file"""
    task_id = request.args.get("task_id")
    if not task_id:
        return jsonify({"code": "0", "message": "task_id required"})

    # PostgreSQL backend: atomic state-machine transition (failed -> pending), zero fake retry_ tasks
    storage = get_storage()
    if storage.backend_name == "postgres":
        retried = storage.retry_failed(str(task_id))
        if retried is None:
            return jsonify({"code": "0", "message": "任务不存在或已在下载队列中"})
        clear_cancelled_task(
            retried.composite_key,
            str(retried.effective_task_id),
            str(retried.display_id),
            str(task_id),
        )
        try:
            from module.bot import schedule_webui_card_sync
            schedule_webui_card_sync("retry_queued", retried.effective_task_id, fallback_rec=retried)
        except Exception:
            pass
        return jsonify({"code": "1", "message": "已加入重试队列"})

    # File backend: preserve exact existing retry flow
    # Find the failed entry to get chat_id + msg_id
    failed_list = get_failed_downloads()
    target = None
    for f in failed_list:
        if str(f.get("task_id", "")) == str(task_id):
            target = f
            break

    if not target:
        return jsonify({"code": "0", "message": "task not found in failed list"})

    chat_id = target.get("chat_id")
    msg_id = target.get("msg_id")
    from_user_id = target.get("from_user_id", "") or ""
    source_link = target.get("source_link", "") or ""
    reply_message_id = target.get("reply_message_id", 0) or 0
    reply_chat_id = target.get("reply_chat_id", "") or ""
    if not chat_id or not msg_id:
        return jsonify({"code": "0", "message": "incomplete task data (missing chat_id/msg_id)"})

    # M-05(4): Verify main event loop is running BEFORE mutating failed store
    if not (_app and _app.loop and _app.loop.is_running()):
        return jsonify({"code": "0", "message": "应用尚未初始化完成"})

    # Remove from failed list and submit async retry to the main event loop
    remove_failed_download(task_id)
    try:
        asyncio.run_coroutine_threadsafe(
            _async_retry_download(
                chat_id,
                msg_id,
                from_user_id,
                source_link=source_link,
                original_task_id=task_id,
                reply_message_id=reply_message_id,
                reply_chat_id=reply_chat_id,
            ),
            _app.loop,
        )
        return jsonify({"code": "1", "message": "已加入重试队列"})
    except Exception as e:
        # Roll back failed entry if scheduling failed
        add_failed_download(
            chat_id=chat_id,
            msg_id=msg_id,
            task_id=task_id,
            file_name=target.get("file_name", ""),
            error_message=target.get("error_message", f"重试调度失败: {e}"),
            total_size=target.get("total_size", 0),
            source_link=source_link,
            from_user_id=from_user_id,
            reply_message_id=reply_message_id,
            reply_chat_id=reply_chat_id,
        )
        return jsonify({"code": "0", "message": f"重试失败: {str(e)}"})


@_flask_app.route("/batch_retry", methods=["POST"])
def web_batch_retry():
    """Batch retry multiple failed downloads"""
    data = request.get_json(silent=True)
    if not data or "task_ids" not in data:
        return jsonify({"code": "0", "message": "task_ids required"})

    task_ids = data["task_ids"]
    if not isinstance(task_ids, list):
        return jsonify({"code": "0", "message": "task_ids must be a list"})

    # PostgreSQL backend: direct atomic state-machine transitions (no fake retry_ placeholders)
    storage = get_storage()
    if storage.backend_name == "postgres":
        queued = 0
        errors = []
        for task_id in task_ids:
            retried = storage.retry_failed(str(task_id))
            if retried is None:
                errors.append(f"{task_id}: not found or already active")
                continue
            clear_cancelled_task(
                retried.composite_key,
                str(retried.effective_task_id),
                str(retried.display_id),
                str(task_id),
            )
            try:
                from module.bot import schedule_webui_card_sync
                schedule_webui_card_sync("retry_queued", retried.effective_task_id, fallback_rec=retried)
            except Exception:
                pass
            queued += 1
        return jsonify({
            "code": "1",
            "message": f"已加入重试队列 {queued} 个任务" + (f"，{len(errors)} 个失败" if errors else ""),
            "queued": queued,
            "errors": errors,
        })

    # M-05(4): Verify _app and event loop are available BEFORE mutating store / writing placeholders
    if not (_app and _app.loop and _app.loop.is_running()):
        return jsonify({
            "code": "0",
            "message": "应用尚未初始化完成",
            "queued": 0,
            "errors": ["app loop not running"],
        })

    failed_list = get_failed_downloads()
    queued = 0
    errors = []

    from module.task_store import save_task as _save_placeholder

    for task_id in task_ids:
        target = None
        for f in failed_list:
            if str(f.get("task_id", "")) == str(task_id):
                target = f
                break

        if not target:
            errors.append(f"{task_id}: not found")
            continue

        chat_id = target.get("chat_id")
        msg_id = target.get("msg_id")
        from_user_id = target.get("from_user_id", "")
        source_link = target.get("source_link", "") or ""
        reply_message_id = target.get("reply_message_id", 0) or 0
        reply_chat_id = target.get("reply_chat_id", "") or ""
        if not chat_id or not msg_id:
            errors.append(f"{task_id}: incomplete data")
            continue

        if not (_app and _app.loop and _app.loop.is_running()):
            errors.append(f"{task_id}: app not initialized")
            continue

        placeholder_id = f"retry_{task_id}"
        parsed_cid = int(chat_id) if str(chat_id).lstrip("-").isdigit() else chat_id
        # Remove from failed list and immediately insert placeholder so WebUI sees it
        remove_failed_download(task_id)
        saved_ph = _save_placeholder(
            task_id=placeholder_id,
            chat_id=parsed_cid,
            url="",
            start_offset_id=0,
            end_offset_id=0,
            limit=1,
            download_filter=None,
            from_user_id=from_user_id or parsed_cid,
            task_type="retry",
            extra_data={"source_task_id": task_id, "message_id": msg_id, "pending": True},
        )
        if not saved_ph:
            # Already pending/downloading in task_store — do not schedule duplicate or leave ghost placeholder
            errors.append(f"{task_id}: already queued")
            continue

        # Submit async retry; roll back placeholder + failed entry if scheduling fails
        try:
            asyncio.run_coroutine_threadsafe(
                _async_retry_download(
                    chat_id,
                    msg_id,
                    from_user_id,
                    placeholder_task_id=placeholder_id,
                    source_link=source_link,
                    original_task_id=task_id,
                    reply_message_id=reply_message_id,
                    reply_chat_id=reply_chat_id,
                ),
                _app.loop,
            )
            queued += 1
        except Exception as e:
            remove_task(placeholder_id)
            add_failed_download(
                chat_id=chat_id,
                msg_id=msg_id,
                task_id=task_id,
                file_name=target.get("file_name", ""),
                error_message=target.get("error_message", f"重试调度失败: {e}"),
                total_size=target.get("total_size", 0),
                source_link=source_link,
                from_user_id=from_user_id,
                reply_message_id=reply_message_id,
                reply_chat_id=reply_chat_id,
            )
            errors.append(f"{task_id}: {str(e)}")

    return jsonify({
        "code": "1",
        "message": f"已加入重试队列 {queued} 个任务" + (f"，{len(errors)} 个失败" if errors else ""),
        "queued": queued,
        "errors": errors,
    })


@_flask_app.route("/get_pending_list")
def web_get_pending_list():
    """Get list of pending tasks (received but not started downloading)"""
    import time as _time
    offset = max(0, request.args.get("offset", 0, type=int))
    limit = request.args.get("limit", 100, type=int)
    # Filter out tasks already in _download_result (consumer created placeholder).
    # These will show up in the active download list — no need to duplicate in pending.
    _dr = snapshot_download_result()
    active_in_dr = set()
    for dr_cid, msgs in _dr.items():
        for dr_mid, dr_val in msgs.items():
            ex_total = dr_val.get("total_size", 0)
            ex_down = dr_val.get("down_byte", 0)
            if not (ex_total > 0 and ex_down >= ex_total):
                active_in_dr.add((_norm_id(dr_cid), _norm_id(dr_mid)))

    # Push pagination down to StorageBackend (avoids full-table PG fetch on every 5s poll)
    fetch_limit = (limit + len(active_in_dr)) if limit > 0 else 0
    rows, raw_total = get_storage().list_pending(offset=offset, limit=fetch_limit)
    pending = [r.to_legacy_bot_task_dict() for r in rows]

    result = []
    excluded_cnt = 0
    for task in pending:
        # M-01: 仅当 _download_result 中存在同 (chat_id, msg_id) 的“未完成”条目时才从 Pending 排除，
        # 避免重启后重下历史已完成消息被误隐藏。
        _cid = task.get("chat_id")
        _mid = task.get("extra_data", {}).get("message_id")
        if _cid is not None and _mid is not None:
            if (_norm_id(_cid), _norm_id(_mid)) in active_in_dr:
                excluded_cnt += 1
                continue

        task_id = task.get("task_id", "")
        created_at = task.get("created_at", 0)
        created_at_str = ""
        wait_time = ""
        if created_at:
            created_at_str = datetime.datetime.fromtimestamp(created_at).strftime("%m-%d %H:%M:%S")
            elapsed = int(_time.time() - created_at)
            h, m = divmod(elapsed // 60, 60)
            wait_time = f"{h}h{m:02d}m" if h > 0 else f"{m}m"

        # Try to get chat title from task data or URL
        chat_title = task.get("extra_data", {}).get("chat_title", "")
        url = task.get("url", "")

        # Determine source type
        source_type = task.get("task_type", "download")
        if source_type == "download":
            source_type = "频道消息"
        elif source_type == "forward":
            source_type = "转发消息"
        else:
            source_type = "消息"

        # Build filename from URL or extra_data
        filename = task.get("extra_data", {}).get("filename", "")
        if not filename and url:
            filename = url.split("/")[-1] if "/" in url else url
        if not filename:
            filename = f"task_{task_id}"

        total_size = task.get("extra_data", {}).get("total_size", "")
        if isinstance(total_size, (int, float)) and total_size > 0:
            total_size = format_byte(total_size)
        elif not total_size:
            total_size = "未知"

        task_id_display = task.get("extra_data", {}).get("task_id_display", str(task_id))

        # M10: Expose paused state on pending tasks (both File and PG backends)
        # so tasks paused before restart can be visibly identified and resumed.
        ckey = f"{_norm_id(_cid)}_{_norm_id(_mid)}" if (_cid is not None and _mid is not None) else ""
        paused = (
            bool(task.get("is_paused"))
            or is_task_paused(str(task_id))
            or (bool(ckey) and is_task_paused(ckey))
            or (bool(task_id_display) and is_task_paused(task_id_display))
        )
        queue_label = "已暂停" if paused else "等待中"

        pending_item = {
            "task_id": str(task_id),
            "task_id_display": task_id_display,
            "chat": str(task.get("chat_id", "")),
            "chat_title": chat_title,
            "filename": filename,
            "total_size": total_size,
            "url": url,
            "source_type": source_type,
            "created_at": created_at_str,
            "created_ts": created_at,
            "wait_time": wait_time,
            "queue_label": queue_label,
            "is_paused": paused,
        }
        dedupe_info = _build_optional_dedupe_field(task.get("extra_data"))
        if dedupe_info is not None:
            pending_item["dedupe"] = dedupe_info
        result.append(pending_item)

    # Sort by created_at ascending (earliest first)
    result.sort(key=lambda x: x.get("created_ts", 0))

    total = max(0, raw_total - excluded_cnt)
    page = result[:limit] if limit > 0 else result
    return jsonify({"tasks": page, "total": total})


@_flask_app.route("/remove_pending", methods=["POST"])
def web_remove_pending():
    """Remove a pending task from the queue"""
    task_id = request.args.get("task_id")
    if not task_id:
        return jsonify({"code": "0", "message": "task_id required"})
    # Try int conversion since task_store uses int task_ids
    try:
        task_id_int = int(task_id)
    except (ValueError, TypeError):
        task_id_int = task_id
    pre_remove_rec = None
    try:
        pre_remove_rec = get_storage().find_task(str(task_id_int), allowed_statuses=("pending", "interrupted"))
    except Exception:
        pre_remove_rec = None
    removed = delete_task(task_id_int, allowed_statuses=("pending", "interrupted"))
    if not removed:
        return jsonify({"code": "0", "message": "任务已开始下载或不存在"})
    try:
        from module.bot import cleanup_pending_task_memory, schedule_webui_card_sync
        if get_storage().find_task(str(task_id_int), allowed_statuses=("fetching", "downloading")) is None:
            if not runtime.call_soon_threadsafe(cleanup_pending_task_memory, task_id_int):
                cleanup_pending_task_memory(task_id_int)
        schedule_webui_card_sync("remove_pending", task_id_int, fallback_rec=pre_remove_rec)
    except Exception:
        pass
    return jsonify({"code": "1", "message": "removed"})


async def _async_retry_download(
    chat_id,
    msg_id,
    from_user_id="",
    placeholder_task_id="",
    source_link="",
    original_task_id="",
    reply_message_id=0,
    reply_chat_id="",
):
    """Async helper: fetch the message and re-add to download queue

    Args:
        source_link: If provided, use parse_link → get_messages to get a fresh
                     message copy. This is more reliable than direct get_messages
                     because it resolves the link the same way download_from_link does.
        original_task_id: The original failed task_id, used to restore the failed
                          entry if retry fails. Without this, the task "disappears"
                          from the failed list.
    """
    logger = logging.getLogger("web.retry")

    def _restore_failed(reason):
        """Re-add to failed list if retry can't even start downloading."""
        try:
            from module.download_stat import add_failed_download
            add_failed_download(
                chat_id=chat_id,
                msg_id=msg_id,
                task_id=original_task_id or placeholder_task_id or "",
                file_name="",
                error_message=reason,
                total_size=0,
                source_link=source_link or "",
                from_user_id=str(from_user_id) if from_user_id else "",
                reply_message_id=reply_message_id,
                reply_chat_id=reply_chat_id,
            )
        except Exception:
            pass
        # 清理 placeholder 和 task node，避免残留在 bot_tasks.json
        try:
            if placeholder_task_id:
                from module.task_store import remove_task
                remove_task(placeholder_task_id)
        except Exception:
            pass

    try:
        try:
            cid = int(chat_id)
        except (ValueError, TypeError):
            cid = chat_id

        from module.bot import _bot

        client = _bot.client
        if not client:
            logger.error("Retry failed: _bot.client is not available")
            _restore_failed("重试失败: client不可用")
            return

        # M-05(3): Preserve original cid/msg_id parameters for notification & _restore_failed;
        # use independent target_cid/target_msg_id when Strategy 1 (source_link) resolves a fresh copy.
        notify_user_id = from_user_id or cid
        target_cid = cid
        target_msg_id = int(msg_id) if str(msg_id).isdigit() else msg_id

        msg = None

        # Strategy 1: If we have a source_link, use parse_link to get a fresh
        # message. This mirrors the download_from_link path and is more reliable
        # for forwarded messages with stale file references.
        if source_link:
            try:
                from module.pyrogram_extension import parse_link
                link_chat_id, link_msg_id, _ = await parse_link(client, source_link)
                if link_chat_id and link_msg_id:
                    link_msg = await client.get_messages(link_chat_id, link_msg_id)
                    if link_msg and not link_msg.empty:
                        msg = link_msg
                        target_cid = msg.chat.id if msg.chat else link_chat_id
                        target_msg_id = msg.id
                        logger.info(
                            f"Retry: source_link parse succeeded, "
                            f"got msg {target_msg_id} from chat {target_cid}"
                        )
                    else:
                        logger.warning(
                            f"Retry: source_link got empty message for "
                            f"{link_chat_id}/{link_msg_id}, falling back to direct get_messages"
                        )
            except Exception as e:
                logger.warning(
                    f"Retry: source_link parse failed ({source_link}): {e}, "
                    f"falling back to direct get_messages"
                )

        # Strategy 2: Fallback to direct get_messages with original chat_id/msg_id
        if not msg:
            msg = await client.get_messages(cid, int(msg_id))

        if not msg or msg.empty:
            logger.error(f"Retry failed: message {msg_id} not found in chat {cid}")
            _restore_failed("重试失败: 消息不存在或已删除")
            return

        from module.app import TaskNode
        from module.notify import TaskPhase, edit_html, render_duplicate_task, task_notifier

        # 优先复用原失败任务卡（内存 old_node → 调用方传入的 target 字段 → 存储 failed 记录），避免重试双发卡片
        reused_reply_mid = 0
        reused_reply_cid = notify_user_id
        if original_task_id:
            old_node = _bot.find_task_node(original_task_id)
            if old_node is not None:
                if getattr(old_node, "reply_message_id", 0):
                    reused_reply_mid = int(old_node.reply_message_id)
                    reused_reply_cid = getattr(old_node, "reply_chat_id", 0) or old_node.from_user_id or notify_user_id
                # 命中旧节点时立即取消其未完成终态补偿并移除，防止旧补偿反写新卡
                task_notifier.cancel_pending_final(old_node.task_id)
                _bot.remove_task_node(old_node.task_id)

        if not reused_reply_mid and reply_message_id:
            try:
                parsed_rmid = int(reply_message_id)
                if parsed_rmid > 0:
                    reused_reply_mid = parsed_rmid
            except (TypeError, ValueError):
                pass
        if reply_chat_id not in (None, "", 0) and (not reused_reply_cid or reused_reply_cid == notify_user_id):
            reused_reply_cid = reply_chat_id

        if not reused_reply_mid:
            try:
                st = get_storage()
                rec = None
                for ident in (original_task_id, f"{cid}_{msg_id}"):
                    if ident:
                        rec = st.find_task(str(ident), allowed_statuses=("failed",))
                        if rec is not None:
                            break
                if rec is not None and isinstance(rec.extra_data, dict):
                    rmid = rec.extra_data.get("reply_message_id")
                    rcid = rec.extra_data.get("reply_chat_id")
                    if rmid:
                        parsed_rmid = int(rmid)
                        if parsed_rmid > 0:
                            reused_reply_mid = parsed_rmid
                    if rcid not in (None, "", 0):
                        reused_reply_cid = rcid
            except Exception:
                pass

        node = TaskNode(
            chat_id=target_cid,
            from_user_id=notify_user_id,
            reply_message_id=reused_reply_mid,
            replay_message="WebUI retry",
            limit=1,
            bot=_bot.bot,
            task_id=_bot.gen_task_id(),
            task_id_display=get_storage().next_display_id(),
        )
        node.source_chat_id = target_cid
        node.source_message_id = target_msg_id
        node.source_chat_title = getattr(msg.chat, "title", "") or ""
        node.reply_chat_id = reused_reply_cid
        node.is_retry = True
        node.bypass_dedupe = True

        # 先准备/复用任务卡并拿到 reply_message_id，再 save_task 与 node.is_running=True，
        # 彻底消除与 _pending_consumer_loop 竞态双发第二张卡的问题
        sent_new_card = False
        touched_card = False
        if (from_user_id or reused_reply_mid) and _bot and _bot.bot:
            try:
                if node.reply_message_id:
                    task_notifier.reset_for_retry(node)
                    edited_ok = await task_notifier.refresh_task_card(
                        node, force=True, force_phase=TaskPhase.QUEUED, bot=_bot.bot
                    )
                    if getattr(node, "card_deleted", False):
                        node.reply_message_id = 0
                        if from_user_id:
                            await task_notifier.send_initial_card(
                                _bot.bot,
                                int(from_user_id),
                                node,
                                TaskPhase.QUEUED,
                            )
                            sent_new_card = bool(node.reply_message_id)
                            touched_card = sent_new_card
                    elif edited_ok:
                        touched_card = True
                elif from_user_id:
                    await task_notifier.send_initial_card(
                        _bot.bot,
                        int(from_user_id),
                        node,
                        TaskPhase.QUEUED,
                    )
                    sent_new_card = bool(node.reply_message_id)
                    touched_card = sent_new_card
            except Exception as e:
                logger.warning(f"Retry notification failed for user {from_user_id}: {e}")

        # S-01: Persist FIRST with atomic replace_task_id; only add TaskNode if save_task succeeds
        from module.task_store import save_task as _save_task
        saved_ok = _save_task(
            task_id=node.task_id,
            chat_id=target_cid,
            url=source_link or "",
            start_offset_id=0,
            end_offset_id=0,
            limit=1,
            download_filter=None,
            from_user_id=notify_user_id,
            task_type="download",
            extra_data={
                "task_id_display": node.task_id_display,
                "message_id": target_msg_id,
                "source_chat_id": target_cid,
                "source_message_id": target_msg_id,
                "source_chat_title": node.source_chat_title,
                "reply_message_id": node.reply_message_id,
                "reply_chat_id": node.reply_chat_id,
                "bypass_dedupe": True,
            },
            replace_task_id=placeholder_task_id or None,
        )
        if not saved_ok:
            logger.warning(f"Retry skipped: save_task refused (duplicate) chat={target_cid} msg={target_msg_id}")
            if placeholder_task_id:
                try:
                    remove_task(placeholder_task_id)
                except Exception:
                    pass
            if (sent_new_card or touched_card) and node.reply_message_id and _bot and _bot.bot:
                existing_did = ""
                existing_reply_mid = 0
                try:
                    existing_rec = get_storage().find_task(
                        f"{target_cid}_{target_msg_id}",
                        allowed_statuses=("pending", "fetching", "downloading"),
                    )
                    if existing_rec:
                        existing_did = existing_rec.display_id or ""
                        ex_extra = getattr(existing_rec, "extra_data", None) or {}
                        if isinstance(ex_extra, dict) and ex_extra.get("reply_message_id"):
                            try:
                                existing_reply_mid = int(ex_extra.get("reply_message_id") or 0)
                            except (ValueError, TypeError):
                                existing_reply_mid = 0
                except Exception:
                    pass
                if int(node.reply_message_id) != existing_reply_mid:
                    try:
                        await edit_html(
                            _bot.bot,
                            node.reply_chat_id or (int(from_user_id) if from_user_id else 0),
                            node.reply_message_id,
                            render_duplicate_task(existing_did),
                            reply_markup=None,
                        )
                    except Exception:
                        pass
            return

        _bot.add_task_node(node)

        # Clear any stale cancelled flag before re-queuing (L-04(3))
        clear_cancelled_task(
            f"{target_cid}_{target_msg_id}",
            f"{cid}_{msg_id}",
            str(original_task_id),
            str(node.task_id),
        )

        # Cache message in bounded LRU and trigger consumer — same flow as direct_download (L-04(4))
        _bot.cache_message(node.task_id, msg)
        node.is_running = True

        logger.info(f"Retry: queued message {target_msg_id} from chat {target_cid} as task {node.task_id_display}")

        # Do NOT trigger _consume_one_pending directly — let the periodic
        # _pending_consumer_loop (every 2s) pick it up. This ensures the
        # concurrency guard is always respected, preventing over-fill when
        # many retries are submitted simultaneously.
    except Exception as e:
        logger.error(f"Retry failed for chat={chat_id} msg={msg_id}: {e}", exc_info=True)
        _restore_failed(f"重试失败: {e}")
