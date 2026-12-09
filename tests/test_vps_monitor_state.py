"""Field-delta transport, recovery, ownership and cached API log-list regressions."""

import asyncio
import copy
import json
from types import SimpleNamespace

import pytest

from master.vps_monitor_state import snapshot_hashes, state_response, validate_state_response
from master.vps_monitor_client import VPSMonitorProxy
from master.vps_monitor_daemon import VPSMonitorRPCDaemon
from tests.test_vps_monitor_rpc import FakeMonitor, FakeStreamer


def _full(*, revision=1, boot="boot-a", cpu=1):
    """Create a self-contained synthetic packet with a large stable metadata field."""
    packet = {"boot_id": boot, "code_serial": "fixture", "capabilities": ["state.field_delta"],
              "revision": revision, "pool": {}, "enabled_hosts": ["fixture"],
              "alert_settings": {}, "upstream_releases": {"state": "ok"},
              "store": {"timestamp": float(revision), "system": {"fixture": {"cpu": cpu}},
                        "v7_instances": {}, "v8_instances": {}, "v9_instances": {},
                        "host_meta": {"fixture": {"metadata": "x" * 20000}},
                        "local_logs": [f"fixture-{index}.log" for index in range(200)],
                        "ui_settings": {"debug_logging": "false"}}}
    packet["state_hashes"] = snapshot_hashes(packet)
    packet["state_delta"] = False
    return packet


def _conditional(packet):
    """Advertise exactly one prior packet's base without mutating it."""
    return {"boot_id": packet["boot_id"], "state_hashes": dict(packet["state_hashes"])}


def test_delta_omits_stable_metadata_and_preserves_live_timestamp():
    """A metric-only change sends a small verified update while old clients get full data."""
    first, second = _full(), _full(revision=2, cpu=12)
    before = copy.deepcopy(first)
    delta = state_response(second, _conditional(first))
    assert delta["state_delta"] is True
    assert set(delta["store"]) == {"timestamp", "system", "ui_settings"}
    assert delta["store"]["timestamp"] == 2
    assert "pool" not in delta
    assert len(json.dumps(delta)) < len(json.dumps(second)) / 4
    assert validate_state_response(delta, boot_id=first["boot_id"], known=first["state_hashes"]) == (second["state_hashes"], True)
    assert first == before
    assert state_response(second, {}) == second


@pytest.mark.parametrize("change", ["boot", "added_field", "removed_field"])
def test_restart_or_field_set_change_returns_full_snapshot(change):
    """A restarted daemon or changed schema cannot apply a delta to the wrong shape."""
    first, second = _full(), _full(revision=2)
    if change == "boot":
        second["boot_id"] = "boot-b"
    elif change == "added_field":
        second["store"]["new_field"] = {}
    else:
        second["store"].pop("local_logs")
    second["state_hashes"] = snapshot_hashes(second)
    result = state_response(second, _conditional(first))
    assert result["state_delta"] is False
    assert validate_state_response(result)[1] is False


@pytest.mark.parametrize("broken", ["hash", "base", "missing_change", "missing_header", "mode", "revision"])
def test_malformed_delta_is_rejected_before_hydration(broken):
    """Transport hashes, base binding and required changed fields are all checked."""
    first, second = _full(), _full(revision=2, cpu=7)
    delta = copy.deepcopy(state_response(second, _conditional(first)))
    if broken == "hash":
        delta["store"]["system"]["fixture"]["cpu"] = 999
    elif broken == "base":
        delta["base_state_hash"] = "0" * 64
    elif broken == "missing_change":
        delta["store"].pop("system")
    elif broken == "missing_header":
        delta.pop("code_serial")
    elif broken == "mode":
        delta["state_delta"] = "true"
    else:
        delta["revision"] = True
    with pytest.raises(ValueError):
        validate_state_response(delta, boot_id=first["boot_id"], known=first["state_hashes"])


@pytest.mark.parametrize("hashes", [[], {}, {"bad/field": "a" * 64}, {"store.system": "bad"},
                                    {f"store.field_{i}": "a" * 64 for i in range(129)}])
def test_conditional_metadata_is_bounded(hashes):
    """Malformed or oversized cursor maps never enter the state protocol."""
    with pytest.raises(ValueError):
        state_response(_full(), {"boot_id": "boot-a", "state_hashes": hashes})


def test_deleted_host_and_failed_ui_edit_are_applied():
    """Empty changed fields clear removed hosts; echoed settings undo failed optimistic edits."""
    packets = [_full(), _full(revision=2)]
    packets[1]["store"]["system"] = {}
    packets[1]["enabled_hosts"] = []
    packets[1]["state_hashes"] = snapshot_hashes(packets[1])

    class Client:
        """Return current conditional packets through a real JSON transport boundary."""

        index = 0

        async def call_async(self, method, params=None):
            """Expose the selected snapshot with the real conditional encoder."""
            return json.loads(json.dumps(state_response(packets[self.index], params or {})))

    client = Client()
    proxy = VPSMonitorProxy(client=client)

    async def exercise():
        """Apply deletions and a same-revision settings rollback without losing metadata."""
        assert await proxy._poll_once()
        metadata = proxy.store.host_meta
        client.index = 1
        assert await proxy._poll_once()
        assert proxy.store.system == {}
        assert proxy.enabled_hosts == set()
        assert proxy.store.host_meta is metadata
        assert proxy.upstream_release_capability is True
        proxy.store._ui_settings["debug_logging"] = "true"
        assert await proxy._poll_once()
        assert proxy.store._ui_settings["debug_logging"] == "false"
        assert proxy._debug_logging is False

    asyncio.run(exercise())


def test_bad_delta_preserves_data_and_next_poll_requests_full_state():
    """A broken update resets the cursor, retains last data and recovers automatically."""
    packet = _full()
    requests = []

    class Client:
        """Corrupt one response and then resume the normal daemon protocol."""

        corrupt = False

        async def call_async(self, method, params=None):
            """Record whether recovery advertises an untrusted base."""
            requests.append(copy.deepcopy(params))
            response = copy.deepcopy(state_response(packet, params or {}))
            if self.corrupt:
                response["store"]["system"] = {"fixture": {"cpu": 999}}
            return response

    client = Client()
    proxy = VPSMonitorProxy(client=client)

    async def exercise():
        """Verify failed state is never published and a full snapshot restores availability."""
        assert await proxy._poll_once()
        client.corrupt = True
        assert not await proxy._poll_once()
        assert proxy.store.system["fixture"].cpu == 1
        assert not proxy.available
        assert not proxy._state_hashes
        client.corrupt = False
        assert await proxy._poll_once()
        assert proxy.available
        assert requests[-1] is None

    asyncio.run(exercise())


def test_concurrent_polls_are_serial_and_old_revisions_cannot_overwrite_state():
    """Request order controls delta bases and a stale response cannot roll metrics back."""
    active, maximum, counter = 0, 0, 0

    class Client:
        """Yield during requests to expose accidental overlapping polls."""

        stale = False

        async def call_async(self, method, params=None):
            """Build each response from the request's explicit predecessor."""
            nonlocal active, maximum, counter
            active += 1
            maximum = max(maximum, active)
            await asyncio.sleep(0)
            counter += 1
            packet = _full(revision=1 if self.stale else counter, cpu=counter)
            active -= 1
            return state_response(packet, params or {})

    client = Client()
    proxy = VPSMonitorProxy(client=client)

    async def exercise():
        """Three simultaneous callers still apply exactly ordered snapshots."""
        assert all(await asyncio.gather(*(proxy._poll_once() for _ in range(3))))
        assert maximum == 1
        assert proxy.store.system["fixture"].cpu == 3
        client.stale = True
        assert not await proxy._poll_once()
        assert proxy.store.system["fixture"].cpu == 3

    asyncio.run(exercise())


def test_shutdown_rejects_late_state_and_releases_cursor():
    """An API-owned poll completing after shutdown cannot reactivate the monitor."""
    async def exercise():
        """Stop while a separately owned request is blocked, then release its response."""
        entered, release = asyncio.Event(), asyncio.Event()

        class Client:
            """Keep one request alive until after stop."""

            async def call_async(self, method, params=None):
                """Wait without touching sockets or any live monitor."""
                entered.set()
                await release.wait()
                return _full()

        proxy = VPSMonitorProxy(client=Client())
        poll = asyncio.create_task(proxy._poll_once())
        await entered.wait()
        await proxy.stop()
        release.set()
        assert not await poll
        assert not proxy.available
        assert not proxy._state_hashes
        assert not await proxy._poll_once()

    asyncio.run(exercise())


def test_restart_rejects_inflight_and_queued_polls_from_previous_owner():
    """Old requests and lock waiters cannot overwrite the restarted proxy's state."""
    async def exercise():
        """Restart while one request and one waiter still belong to the old generation."""
        entered, release = asyncio.Event(), asyncio.Event()

        class Client:
            """Hold the first request while subsequent requests use fresh state."""

            calls = 0

            async def call_async(self, method, params=None):
                """Return deliberately different metrics for old and new owners."""
                self.calls += 1
                if self.calls == 1:
                    entered.set()
                    await release.wait()
                    return _full(cpu=99)
                return _full(cpu=7)

        client = Client()
        proxy = VPSMonitorProxy(client=client, poll_interval=3600)
        old_request = asyncio.create_task(proxy._poll_once())
        await entered.wait()
        old_waiter = asyncio.create_task(proxy._poll_once())
        await asyncio.sleep(0)
        await proxy.stop()
        await proxy.start()
        release.set()
        assert await asyncio.gather(old_request, old_waiter) == [False, False]
        assert proxy.available
        assert proxy.store.system["fixture"].cpu == 7
        assert client.calls == 2
        await proxy.stop()

    asyncio.run(exercise())


def test_actual_daemon_and_proxy_support_deltas_and_reboot():
    """Use real snapshot construction, field hashing and hydration on an in-memory monitor."""
    monitor = FakeMonitor()
    daemon = VPSMonitorRPCDaemon(monitor=monitor, streamer=FakeStreamer())
    modes = []

    class Client:
        """Use the real daemon dispatch without opening SSH or sockets."""

        async def call_async(self, method, params=None):
            """Cross a JSON boundary before the API proxy sees a packet."""
            result = await daemon.dispatch(method, params or {})
            modes.append(result["state_delta"])
            return json.loads(json.dumps(result))

    proxy = VPSMonitorProxy(client=Client())

    async def exercise():
        """A changed metric uses a delta; a new daemon boot forces complete recovery."""
        assert await proxy._poll_once()
        monitor.store.system["vps-1"].cpu = 77
        assert await proxy._poll_once()
        assert proxy.store.system["vps-1"].cpu == 77
        daemon.boot_id = "replacement-daemon"
        daemon.revision = 0
        assert await proxy._poll_once()
        assert modes == [False, True, False]

    asyncio.run(exercise())


def test_api_state_reads_reuse_daemon_log_listing_and_fallback_on_outage(monkeypatch):
    """HTTP and WebSocket consumers share current daemon logs without repeated file scans."""
    from api import vps
    proxy = VPSMonitorProxy(client=SimpleNamespace())
    proxy.store.local_logs = ["fixture.log"]
    proxy.store.monitor_available = True
    scans = []
    monkeypatch.setattr(vps, "_monitor", proxy)
    monkeypatch.setattr(vps, "_streamer", SimpleNamespace(list_local_logs=lambda: scans.append(1) or ["fallback.log"]))
    assert vps.get_monitor_state_snapshot()["local_logs"] == ["fixture.log"]
    sent = []

    async def send_json(packet):
        """Capture one WebSocket response in memory."""
        sent.append(packet)

    asyncio.run(vps._send_full_state(SimpleNamespace(send_json=send_json)))
    assert sent[0]["data"]["local_logs"] == ["fixture.log"]
    assert scans == []
    proxy.store.get_local_log_snapshot().append("caller-only.log")
    assert proxy.store.local_logs == ["fixture.log"]
    proxy.store.monitor_available = False
    assert vps.get_monitor_state_snapshot()["local_logs"] == ["fallback.log"]
    assert scans == [1]
