"""Isolated loopback tests for the installer HTTP boundary, without real jobs or probes."""

from http.client import HTTPConnection
import json
import socket
import sys
import threading
from unittest.mock import Mock

import pytest

from setup.installer import master_installer, web


@pytest.fixture
def wizard(monkeypatch, tmp_path):
    """Run a short-lived local handler with all privileged actions replaced."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(web, "_JOBS", {})
    monkeypatch.setattr(web, "local_prerequisite_status", lambda: {"missing": []})
    monkeypatch.setattr(web, "inspect_local_master_install", Mock(return_value={"installed": False}))
    monkeypatch.setattr(web, "detect_public_ip", Mock(return_value="192.0.2.1"))
    monkeypatch.setattr(web, "probe_ssh_host_key", Mock(return_value={"known": True}))
    monkeypatch.setattr(web, "_install_networkmanager_profile", Mock(return_value={"ok": True}))

    def fake_job(payload, *, owner):
        """Produce only synthetic output under the isolated test directory."""
        profile = tmp_path / "fixture.ovpn"
        profile.write_text("fixture-profile")
        qr = tmp_path / "fixture.txt"
        qr.write_text("fixture-qr")
        web._JOBS["example"] = {"owner": owner, "logs": [], "status": "done",
                                "result": {"ovpn_local": str(profile), "totp_qr_local": str(qr),
                                           "totp_qr_text": "fixture-qr"}}
        return "example"

    monkeypatch.setattr(web, "_new_job", Mock(side_effect=fake_job))
    with web.InstallerServer("127.0.0.1", 0) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def request(server, path="/", *, method="GET", headers=(), body=b"", cookie=None):
    """Allow duplicate headers to check strict request handling."""
    client = HTTPConnection(server.server_address[0], server.server_port, timeout=4)
    try:
        client.putrequest(method, path, skip_host=True)
        for key, value in headers:
            client.putheader(key, value)
        if not any(key.lower() == "host" for key, _ in headers):
            client.putheader("Host", server.authority)
        if cookie:
            client.putheader("Cookie", cookie)
        if method == "POST" and not any(key.lower() == "content-length" for key, _ in headers):
            client.putheader("Content-Length", str(len(body)))
        client.endheaders(body)
        response = client.getresponse()
        assert response.headers["Cache-Control"] == "no-store"
        assert response.headers["X-Frame-Options"] == "DENY"
        assert response.headers["X-Content-Type-Options"] == "nosniff"
        return response.status, response.headers, response.read()
    finally:
        client.close()


def session(server):
    """Open the landing page with no browser credentials in the URL or HTML."""
    status, headers, body = request(server)
    assert status == 200
    assert "script-src 'sha256-" in headers["Content-Security-Policy"]
    cookie = headers["Set-Cookie"]
    assert "HttpOnly" in cookie and "SameSite=Strict" in cookie
    assert cookie.split(";")[0].encode() not in body
    return cookie.split(";")[0]


@pytest.mark.parametrize("host", ["0.0.0.0", "::", "192.0.2.1", "example.invalid", "127.0.0.1.example"])
def test_reject_nonlocal_listener(host, monkeypatch):
    """Reject names and non-loopback addresses before opening any socket."""
    monkeypatch.setattr(web.ThreadingHTTPServer, "__init__", lambda *args: pytest.fail("unexpected bind"))
    with pytest.raises(ValueError, match="loopback"):
        web.InstallerServer(host, 0)


def test_host_and_navigation_checked_before_render(wizard):
    """Do not inspect the machine for another authority or a cross-site navigation."""
    for headers in [[("Host", "unrelated.test")], [("Host", "127.0.0.1:1")],
                    [("Host", wizard.authority)] * 2, [("Origin", "null")],
                    [("Sec-Fetch-Site", "cross-site")], [("Referer", wizard.origin + ".example/")]]:
        assert request(wizard, headers=headers)[0] == 403
    web.inspect_local_master_install.assert_not_called()


@pytest.mark.parametrize("path", ["/api/public-ip", "/api/local-master-status", "/api/ssh-host-key?host=fixture",
                                  "/api/status?job=example", "/download/ovpn?job=example", "/download/totp?job=example"])
def test_reads_require_session_and_origin_evidence(wizard, path):
    """Protect probes, job data and downloads before any side effect."""
    cookie = session(wizard)
    web.inspect_local_master_install.reset_mock()
    for headers, value in [([], cookie), ([("Sec-Fetch-Site", "same-origin")], None),
                           ([("Origin", wizard.origin)], cookie + "1"),
                           ([("Sec-Fetch-Site", "same-site")], cookie),
                           ([("Origin", "http://127.0.0.1:1")], cookie)]:
        assert request(wizard, path, headers=headers, cookie=value)[0] == 403
    web.detect_public_ip.assert_not_called()
    web.probe_ssh_host_key.assert_not_called()
    web.inspect_local_master_install.assert_not_called()


@pytest.mark.parametrize("path", ["/api/install", "/api/networkmanager/import"])
def test_writes_rejected_before_actions(wizard, path):
    """A session alone, ambiguous metadata or malformed JSON cannot authorize a write."""
    cookie = session(wizard)
    origin = ("Origin", wizard.origin)
    content = ("Content-Type", "application/json")
    for headers, body, expected in [
        ([content], b"{}", 403), ([origin, origin, content], b"{}", 403),
        ([("Origin", "null"), content], b"{}", 403),
        ([("Origin", "http://other.test"), content], b"{}", 403),
        ([origin, content, ("Sec-Fetch-Site", "cross-site")], b"{}", 403),
        ([origin, ("Content-Type", "text/plain")], b"{}", 415),
        ([origin, content, content], b"{}", 415), ([origin, content], b"[]", 400),
        ([origin, content], b"{", 400), ([origin, content, ("Content-Length", "-1")], b"", 400),
        ([origin, content, ("Content-Length", "1048577")], b"", 413),
        ([origin, content, ("Content-Length", "2"), ("Content-Length", "2")], b"{}", 400),
    ]:
        assert request(wizard, path, method="POST", headers=headers, body=body, cookie=cookie)[0] == expected
    assert request(wizard, path, method="POST", headers=[origin, content], body=b"{}")[0] == 403
    web._new_job.assert_not_called()
    web._install_networkmanager_profile.assert_not_called()


def test_session_isolates_status_artifacts_and_import(wizard):
    """A second wizard browser cannot use a known job identifier."""
    first, second = session(wizard), session(wizard)
    headers = [("Origin", wizard.origin), ("Content-Type", "application/json; charset=UTF-8")]
    status, _, body = request(wizard, "/api/install", method="POST", headers=headers, cookie=first, body=b"{}")
    assert status == 200 and json.loads(body)["job_id"] == "example"
    assert "Set-Cookie" not in request(wizard, cookie=first)[1]
    for path in ("/api/status", "/download/ovpn", "/download/totp"):
        url = path + "?job=example"
        status, _, body = request(wizard, url, cookie=first, headers=[("Sec-Fetch-Site", "same-origin")])
        assert status == 200 and b"fixture-" in body
        assert b'"owner"' not in body and b'"artifact_dir"' not in body
        status, _, body = request(wizard, url, cookie=second, headers=headers)
        assert status == 404 and b"fixture-" not in body
    for cookie, expected in ((second, 404), (first, 200)):
        assert request(wizard, "/api/networkmanager/import", method="POST", headers=headers,
                       cookie=cookie, body=b'{"job":"example"}')[0] == expected
    web._install_networkmanager_profile.assert_called_once_with("example")


def test_real_browser_wizard(wizard):
    """Run the real local page and CSP with no external probes or installations."""
    from browser_driver import sync_browser

    with sync_browser() as runner:
        browser = runner.chromium.launch(headless=True)
        try:
            page = browser.new_page()
            page.set_default_timeout(5000)
            page.goto(wizard.origin + "/")
            assert page.evaluate("() => document.getElementById('pbgui-password').value.length === 36")
            assert page.evaluate("() => !document.cookie.includes('pbgui_installer_')")
            assert page.evaluate("""async () => {
                const response = await fetch('/api/install', {method:'POST',
                    headers:{'Content-Type':'application/json'}, body:'{}'});
                return response.status;
            }""") == 200
            assert page.evaluate("async () => (await fetch('/api/status?job=example')).status") == 200
            page.reload()
            assert page.evaluate("async () => (await fetch('/download/ovpn?job=example')).status") == 200
        finally:
            browser.close()


@pytest.mark.parametrize("host, expected", [("localhost", "127.0.0.1"), ("::1", "[::1]")])
def test_wizard_uses_only_advertised_authority(host, expected, monkeypatch):
    """Bind literal loopback sockets and include IPv6 brackets and the real ephemeral port."""
    if host == "::1" and not socket.has_ipv6:
        pytest.skip("IPv6 unavailable")
    monkeypatch.setattr(web, "_html", lambda: "<script>void 0</script>")
    with web.InstallerServer(host, 0) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            assert server.origin == f"http://{expected}:{server.server_port}"
            assert session(server)
            assert request(server, headers=[("Host", f"localhost:{server.server_port}")])[0] == 403
        finally:
            server.shutdown()
            thread.join()


def test_installer_command_explains_public_bind_rejection(monkeypatch, capsys):
    """Refuse public listeners before opening the wizard and retain CLI mode."""
    monkeypatch.setattr(sys, "argv", ["master_installer.py", "--host", "0.0.0.0"])
    monkeypatch.setattr(web.webbrowser, "open", Mock(side_effect=AssertionError("unexpected browser")))
    with pytest.raises(SystemExit) as exc:
        master_installer.main()
    assert exc.value.code == 2
    assert "loopback" in capsys.readouterr().err
    monkeypatch.setattr(sys, "argv", ["master_installer.py", "--cli"])
    monkeypatch.setattr(master_installer.cli, "run_cli", lambda: 0)
    assert master_installer.main() == 0


def test_job_registration_precedes_worker_and_keeps_owner_private(tmp_path, monkeypatch):
    """Exercise the production registry without starting a worker or an installation."""
    monkeypatch.setattr(web, "_JOBS", {})
    monkeypatch.setattr(web.tempfile, "mkdtemp", lambda **kwargs: str(tmp_path))
    monkeypatch.setattr(web.threading, "Thread", Mock())
    identifiers = [web._new_job({}, owner="first") for _ in range(2)]
    assert identifiers[0] != identifiers[1]
    for job_id in identifiers:
        assert web._JOBS[job_id]["owner"] == "first"
