#!/usr/bin/env python3
"""Unit & contract tests for POST /restart_container and WebUI restart flow.

Covers:
1. Global CSRF before_request guard remains enforced on POST /restart_container
   (blocks missing headers & cross-origin Origin, allows same-origin / X-Requested-With: fetch).
2. Missing /var/run/docker.sock or PermissionError returns code="0" with clear message
   "容器无重启权限（docker.sock 未挂载）" without raising exceptions.
3. Pure stdlib AF_UNIX HTTP/1.1 path schedules delayed (~1s) restart for /etc/hostname ONLY
   and ignores any client-supplied container_id/name parameters.
4. Docker CLI path is preferred when `docker` binary is available on PATH.
5. WebUI index.html includes header restart buttons, M3 confirmation modal, and recovery polling.
"""

from __future__ import annotations

import os
import socket
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def _load_web_module():
    """Import module.web using real Flask if available, or minimal stdlib stub otherwise."""
    try:
        import flask  # noqa: F401
        has_real_flask = True
    except ImportError:
        has_real_flask = False
        from scripts.test_round6_regressions import _ensure_optional_runtime_stubs

        _ensure_optional_runtime_stubs()
        if "flask" not in sys.modules:
            flask_mod = types.ModuleType("flask")

            class _StubFlask:
                def __init__(self, *args, **kwargs):
                    self.secret_key = ""
                    self.config = {}
                    self.jinja_env = types.SimpleNamespace(auto_reload=False)
                    self._routes = {}
                    self._before = []

                def route(self, rule, **options):
                    def _dec(fn):
                        self._routes[rule] = fn
                        return fn

                    return _dec

                def before_request(self, fn):
                    self._before.append(fn)
                    return fn

                def run(self, *args, **kwargs):
                    pass

            flask_mod.Flask = _StubFlask
            flask_mod.jsonify = lambda payload=None, **kw: payload if payload is not None else kw
            flask_mod.make_response = lambda payload: payload
            flask_mod.render_template = lambda *a, **kw: ""
            flask_mod.request = types.SimpleNamespace(
                method="POST",
                host="localhost:5000",
                headers={},
                args={},
                remote_addr="127.0.0.1",
                get_json=lambda silent=True: None,
            )
            sys.modules["flask"] = flask_mod

    import module.web as web_mod

    has_test_client = hasattr(web_mod.get_flask_app(), "test_client")
    return web_mod, has_test_client


class _FakeTimer:
    """Captures delayed restart timer invocations without sleeping."""

    created: list["_FakeTimer"] = []

    def __init__(self, interval, function, args=None, kwargs=None):
        self.interval = interval
        self.function = function
        self.args = tuple(args or ())
        self.kwargs = dict(kwargs or {})
        self.daemon = False
        self.started = False
        self.cancelled = False
        _FakeTimer.created.append(self)

    def start(self):
        self.started = True

    def cancel(self):
        self.cancelled = True

    def fire(self):
        return self.function(*self.args, **self.kwargs)


class _FakeUnixSocket:
    """In-memory mock for AF_UNIX socket.socket."""

    instances: list["_FakeUnixSocket"] = []
    connect_exc = None
    response_bytes = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"

    def __init__(self, family, sock_type):
        self.family = family
        self.sock_type = sock_type
        self.timeout = None
        self.connected_to = None
        self.sent = bytearray()
        self.closed = False
        _FakeUnixSocket.instances.append(self)

    def settimeout(self, timeout):
        self.timeout = timeout

    def connect(self, address):
        if _FakeUnixSocket.connect_exc is not None:
            raise _FakeUnixSocket.connect_exc
        self.connected_to = address

    def sendall(self, data):
        self.sent.extend(data)

    def recv(self, _bufsize):
        return _FakeUnixSocket.response_bytes

    def close(self):
        self.closed = True


class TestRestartContainerEndpoint(unittest.TestCase):
    def setUp(self):
        self.web_mod, self.has_real_flask = _load_web_module()
        self._tmpdir = tempfile.TemporaryDirectory()
        self.hostname_file = os.path.join(self._tmpdir.name, "hostname")
        with open(self.hostname_file, "w", encoding="utf-8") as fp:
            fp.write("  abc123def456 \n")

        _FakeTimer.created.clear()
        _FakeUnixSocket.instances.clear()
        _FakeUnixSocket.connect_exc = None
        _FakeUnixSocket.response_bytes = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"

        self.client = self.web_mod.get_flask_app().test_client() if self.has_real_flask else None

    def tearDown(self):
        self._tmpdir.cleanup()

    def _get_capabilities(self):
        if self.has_real_flask:
            resp = self.client.get("/get_capabilities")
            return resp.status_code, resp.get_json()
        res = self.web_mod.web_get_capabilities()
        if isinstance(res, tuple):
            return res[1], res[0]
        return 200, res

    def _post_restart(self, query="", headers=None, json_body=None):
        headers = headers or {}
        if self.has_real_flask:
            resp = self.client.post(
                f"/restart_container{query}",
                headers=headers,
                json=json_body,
            )
            return resp.status_code, resp.get_json()

        # Pure stdlib fallback: run before_request CSRF guard then route handler
        fake_req = types.SimpleNamespace(
            method="POST",
            host=headers.get("Host", "localhost"),
            headers=headers,
            args={},
            remote_addr="127.0.0.1",
            get_json=lambda silent=True: json_body,
        )
        with mock.patch.object(self.web_mod, "request", fake_req):
            guard_res = self.web_mod._csrf_same_origin_guard()
            if guard_res is not None:
                if isinstance(guard_res, tuple):
                    return guard_res[1], guard_res[0]
                return 403, guard_res
            res = self.web_mod.web_restart_container()
            if isinstance(res, tuple):
                return res[1], res[0]
            return 200, res

    def test_csrf_guard_enforced_on_restart_endpoint(self):
        # 1) Missing Origin/Referer/X-Requested-With -> 403
        status, body = self._post_restart()
        self.assertEqual(status, 403)
        self.assertEqual(str(body["code"]), "0")

        # 2) Cross-origin Origin blocked even when X-Requested-With is set -> 403
        status2, body2 = self._post_restart(
            headers={"Origin": "https://evil.example", "X-Requested-With": "fetch"}
        )
        self.assertEqual(status2, 403)
        self.assertEqual(str(body2["code"]), "0")
        self.assertEqual(len(_FakeTimer.created), 0)

    def test_missing_docker_sock_returns_code_0(self):
        with (
            mock.patch.object(self.web_mod, "_CONTAINER_HOSTNAME_PATH", self.hostname_file),
            mock.patch.object(self.web_mod.shutil, "which", return_value=None),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=False),
            mock.patch.object(self.web_mod.threading, "Timer", _FakeTimer),
        ):
            status, body = self._post_restart(headers={"X-Requested-With": "fetch"})
        self.assertEqual(status, 200)
        self.assertEqual(str(body["code"]), "0")
        self.assertEqual(body["message"], "容器无重启权限（docker.sock 未挂载）")
        self.assertEqual(len(_FakeTimer.created), 0)

    def test_permission_error_on_unix_socket_returns_code_0(self):
        _FakeUnixSocket.connect_exc = PermissionError(13, "Permission denied")
        af_unix_val = getattr(socket, "AF_UNIX", 1)
        with (
            mock.patch.object(self.web_mod, "_CONTAINER_HOSTNAME_PATH", self.hostname_file),
            mock.patch.object(self.web_mod.shutil, "which", return_value=None),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.socket, "AF_UNIX", af_unix_val, create=True),
            mock.patch.object(self.web_mod.socket, "socket", _FakeUnixSocket),
            mock.patch.object(self.web_mod.threading, "Timer", _FakeTimer),
        ):
            status, body = self._post_restart(headers={"X-Requested-With": "fetch"})
        self.assertEqual(status, 200)
        self.assertEqual(str(body["code"]), "0")
        self.assertEqual(body["message"], "容器无重启权限（docker.sock 未挂载）")
        self.assertEqual(len(_FakeTimer.created), 0)

    def test_permission_error_when_docker_cli_present_returns_code_0(self):
        with (
            mock.patch.object(self.web_mod, "_CONTAINER_HOSTNAME_PATH", self.hostname_file),
            mock.patch.object(self.web_mod.shutil, "which", return_value="/usr/bin/docker"),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.os, "access", return_value=False),
            mock.patch.object(self.web_mod.threading, "Timer", _FakeTimer),
        ):
            status, body = self._post_restart(headers={"X-Requested-With": "fetch"})
        self.assertEqual(status, 200)
        self.assertEqual(str(body["code"]), "0")
        self.assertEqual(body["message"], "容器无重启权限（docker.sock 未挂载）")
        self.assertEqual(len(_FakeTimer.created), 0)

    def test_unix_socket_delayed_restart_uses_etc_hostname_only(self):
        af_unix_val = getattr(socket, "AF_UNIX", 1)
        with (
            mock.patch.object(self.web_mod, "_CONTAINER_HOSTNAME_PATH", self.hostname_file),
            mock.patch.object(self.web_mod.shutil, "which", return_value=None),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.socket, "AF_UNIX", af_unix_val, create=True),
            mock.patch.object(self.web_mod.socket, "socket", _FakeUnixSocket),
            mock.patch.object(self.web_mod.threading, "Timer", _FakeTimer),
        ):
            # Attacker tries to inject another container ID via query + JSON body
            status, body = self._post_restart(
                query="?container_id=other_victim&id=other2",
                headers={"X-Requested-With": "fetch"},
                json_body={"container_id": "evil_other", "name": "postgres"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(str(body["code"]), "1")
            self.assertIn("重启", body["message"])

            # Verify delayed background timer was scheduled & started before response returned
            self.assertEqual(len(_FakeTimer.created), 1)
            timer = _FakeTimer.created[0]
            self.assertTrue(timer.started)
            self.assertTrue(timer.daemon)
            self.assertGreaterEqual(timer.interval, 0.5)
            self.assertEqual(timer.args, ("abc123def456",))

            # Before firing timer, only probe socket connected (no HTTP POST sent yet)
            self.assertEqual(len(_FakeUnixSocket.instances), 1)
            self.assertEqual(bytes(_FakeUnixSocket.instances[0].sent), b"")

            # Fire delayed callback -> sends HTTP/1.1 POST /containers/abc123def456/restart?t=5
            timer.fire()
            self.assertEqual(len(_FakeUnixSocket.instances), 2)
            api_sock = _FakeUnixSocket.instances[1]
            self.assertEqual(api_sock.connected_to, "/var/run/docker.sock")
            self.assertTrue(api_sock.closed)
            sent_text = api_sock.sent.decode("ascii")
            self.assertTrue(sent_text.startswith("POST /containers/abc123def456/restart?t=5 HTTP/1.1\r\n"))
            self.assertIn("Host: localhost\r\n", sent_text)
            self.assertNotIn("other_victim", sent_text)
            self.assertNotIn("evil_other", sent_text)

    def test_docker_cli_preferred_when_available(self):
        with open(self.hostname_file, "w", encoding="utf-8") as fp:
            fp.write("deadbeef1234\n")

        fake_proc = types.SimpleNamespace(returncode=0, stdout="deadbeef1234\n", stderr="")
        with (
            mock.patch.object(self.web_mod, "_CONTAINER_HOSTNAME_PATH", self.hostname_file),
            mock.patch.object(self.web_mod.shutil, "which", return_value="/usr/bin/docker"),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.os, "access", return_value=True),
            mock.patch.object(self.web_mod.subprocess, "run", return_value=fake_proc) as mock_run,
            mock.patch.object(self.web_mod.threading, "Timer", _FakeTimer),
        ):
            status, body = self._post_restart(
                headers={"Origin": "http://localhost", "Host": "localhost"}
            )
            self.assertEqual(status, 200)
            self.assertEqual(str(body["code"]), "1")
            self.assertEqual(len(_FakeTimer.created), 1)
            mock_run.assert_not_called()

            _FakeTimer.created[0].fire()
            mock_run.assert_called_once()
            cmd = mock_run.call_args[0][0]
            self.assertEqual(cmd, ["/usr/bin/docker", "restart", "-t", "5", "deadbeef1234"])

    def test_get_capabilities_reflects_docker_sock_availability(self):
        # 1) Missing docker.sock -> can_restart=False
        with (
            mock.patch.object(self.web_mod.shutil, "which", return_value=None),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=False),
        ):
            status, body = self._get_capabilities()
        self.assertEqual(status, 200)
        self.assertEqual(body, {"can_restart": False})

        # 2) PermissionError on AF_UNIX connect -> can_restart=False
        _FakeUnixSocket.connect_exc = PermissionError(13, "Permission denied")
        af_unix_val = getattr(socket, "AF_UNIX", 1)
        with (
            mock.patch.object(self.web_mod.shutil, "which", return_value=None),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.socket, "AF_UNIX", af_unix_val, create=True),
            mock.patch.object(self.web_mod.socket, "socket", _FakeUnixSocket),
        ):
            status2, body2 = self._get_capabilities()
        self.assertEqual(status2, 200)
        self.assertEqual(body2, {"can_restart": False})

        # 3) Accessible AF_UNIX docker.sock -> can_restart=True
        _FakeUnixSocket.connect_exc = None
        with (
            mock.patch.object(self.web_mod.shutil, "which", return_value=None),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.socket, "AF_UNIX", af_unix_val, create=True),
            mock.patch.object(self.web_mod.socket, "socket", _FakeUnixSocket),
        ):
            status3, body3 = self._get_capabilities()
        self.assertEqual(status3, 200)
        self.assertEqual(body3, {"can_restart": True})

        # 4) Docker CLI present & sock R/W accessible -> can_restart=True
        with (
            mock.patch.object(self.web_mod.shutil, "which", return_value="/usr/bin/docker"),
            mock.patch.object(self.web_mod.os.path, "exists", return_value=True),
            mock.patch.object(self.web_mod.os, "access", return_value=True),
        ):
            status4, body4 = self._get_capabilities()
        self.assertEqual(status4, 200)
        self.assertEqual(body4, {"can_restart": True})

    def test_index_html_restart_ui_and_m3_tokens_present(self):
        html = (_REPO_ROOT / "module" / "templates" / "index.html").read_text(encoding="utf-8")
        for needle in (
            'id="deskRestartBtn"',
            'id="mobRestartBtn"',
            'id="restartModalScrim"',
            "重启期间下载任务会暂停，约 10-20 秒后自动恢复，断点续传不受影响",
            "/get_capabilities",
            "can_restart",
            "fetchCapabilities",
            "applyCapabilities",
            "el.hidden = !canRestart",
            "/restart_container",
            "/get_app_version",
            "容器重启中…",
            "请手动刷新",
            "--md-primary:",
            "--md-surface-container:",
            "--md-inverse-surface:",
            "--md-state-hover:",
            "--md-type-headline-sm:",
        ):
            self.assertIn(needle, html, f"Missing expected marker in index.html: {needle}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
