"""OKX REST batches reuse verified transports without sharing sessions across workers."""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from backend.market import okx_best_1m as okx


class Response:
    """Return the unchanged OKX public JSON response contract."""

    def __init__(self, status=200):
        """Keep HTTP failures distinct from successful empty candle pages."""
        self.status_code = status

    def raise_for_status(self):
        """Successful fixtures need no error conversion."""
        assert self.status_code == 200

    def json(self):
        """An empty page remains a valid completed REST request."""
        return {'code': '0', 'data': []}


class Limiter:
    """Count request admission without delaying an offline test."""

    def __init__(self):
        """Protect admission counters shared by multiple worker threads."""
        self.calls = 0
        self.lock = threading.Lock()

    def wait(self):
        """Every attempt must still acquire the existing rate limiter."""
        with self.lock:
            self.calls += 1


@pytest.mark.parametrize('workers', [1, 2])
def test_batch_reuses_one_session_per_worker_and_closes_after_join(monkeypatch, workers):
    """Many pages must need only one transport per worker, with no concurrent sharing."""
    sessions, barrier = [], threading.Barrier(workers)
    class Session:
        """Fail if a mutable transport crosses worker threads or closes during a request."""
        def __init__(self):
            """Record the worker that owns this fresh verified session."""
            self.thread = threading.get_ident()
            self.closed, self.calls, self.verify = False, 0, True
            sessions.append(self)
        def get(self, url, **kwargs):
            """Preserve endpoint, headers, timeout and default certificate verification."""
            assert self.thread == threading.get_ident() and not self.closed and self.verify
            assert url == okx.OKX_BASE + okx.HISTORY_ENDPOINT
            assert kwargs['headers'] == okx._HEADERS and kwargs['timeout'] == 2.5
            assert 'verify' not in kwargs
            self.calls += 1
            if self.calls == 1:
                barrier.wait(timeout=3)
            return Response()
        def close(self):
            """The executor has joined before transports are released."""
            assert self.thread != threading.get_ident()
            self.closed = True
    monkeypatch.setattr(okx.requests, 'Session', Session)
    monkeypatch.setattr(okx.requests, 'get', lambda *_a, **_k: pytest.fail('batch bypassed its owned transport'))
    limiter = Limiter()
    buckets, pages, errors = okx._rest_fetch_range(
        'BTC', 0, 6 * okx.REST_LIMIT * okx.MS_PER_MINUTE,
        workers=workers, timeout_s=2.5, limiter=limiter,
    )
    assert (buckets, pages, errors) == ({}, 6, [])
    assert len(sessions) == workers and sum(session.calls for session in sessions) == 6
    assert limiter.calls == 6 and all(session.closed for session in sessions)
    assert getattr(okx._REST_REQUEST_CONTEXT, 'owner', None) is None


@pytest.mark.parametrize('failure', ['429', '500', 'transport', 'permanent', 'stop'])
def test_retry_failure_and_stop_paths_release_sessions(monkeypatch, failure):
    """Transport reuse must preserve retry/rate/cancellation behavior and cleanup."""
    sessions, stopped, waits = [], threading.Event(), []
    class Session:
        """Serve a selected first-attempt failure without contacting an exchange."""
        def __init__(self):
            """One worker gets one owned session through every retry."""
            self.calls, self.closed = 0, False
            sessions.append(self)
        def get(self, *_args, **_kwargs):
            """Inject failures at the same boundary as requests.Session.get."""
            self.calls += 1
            if failure == 'stop':
                stopped.set()
            if self.calls == 1 and failure == 'transport':
                raise okx.requests.ConnectionError('private-url-query')
            if self.calls == 1 and failure in ('429', '500', 'permanent'):
                return Response(400 if failure == 'permanent' else int(failure))
            return Response()
        def close(self):
            """Expose leaks after retry exhaustion or cancellation."""
            self.closed = True
    monkeypatch.setattr(okx.requests, 'Session', Session)
    monkeypatch.setattr(okx, '_wait_before_retry', lambda seconds, _stop: waits.append(seconds))
    limiter = Limiter()
    _buckets, pages, errors = okx._rest_fetch_range(
        'BTC', 0, okx.REST_LIMIT * okx.MS_PER_MINUTE,
        workers=1, limiter=limiter, stop_check=stopped.is_set,
    )
    assert len(sessions) == 1 and sessions[0].closed
    expected = 2 if failure in ('429', '500', 'transport') else 1
    assert sessions[0].calls == limiter.calls == expected
    assert bool(errors) == (failure == 'permanent')
    assert len(waits) == (1 if expected == 2 else 0)


def test_cleanup_closes_other_sessions_when_one_close_fails(monkeypatch):
    """One close error cannot skip another worker's resource or revive a closed owner."""
    sessions, logs, barrier = [], [], threading.Barrier(2)
    class Session:
        """Record that cleanup reached both worker transports."""
        def __init__(self):
            """Retain deterministic identity without opening any socket."""
            self.closed = False
            sessions.append(self)
        def close(self):
            """Model a failing adapter cleanup after marking the transport closed."""
            self.closed = True
            if self is sessions[0]:
                raise RuntimeError('private-error-details')
    monkeypatch.setattr(okx.requests, 'Session', Session)
    monkeypatch.setattr(okx, 'append_exchange_download_log', lambda *_a, **_k: logs.append(_a))
    owner = okx._RestBatchSessions()
    def acquire():
        """Force two distinct pool threads to acquire before either exits."""
        session = owner.get()
        barrier.wait(timeout=3)
        return session
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: acquire(), range(2)))
    owner.close(); owner.close()
    assert len(sessions) == 2 and all(session.closed for session in sessions)
    assert len(logs) == 1 and 'private-error-details' not in str(logs)
    with pytest.raises(RuntimeError, match='closed'):
        owner.get()


def test_reused_transport_preserves_candle_window_and_base_volume(monkeypatch):
    """Session reuse changes neither requested minute windows nor OKX volCcy interpretation."""
    monkeypatch.setattr(okx, 'REST_LIMIT', 1)
    class Session:
        """Return the last completed minute before each requested chunk boundary."""
        def get(self, _url, **kwargs):
            """Send realistic OKX string fields through the real response/row pipeline."""
            timestamp = int(kwargs['params']['after']) - okx.MS_PER_MINUTE
            response = Response()
            response.json = lambda: {'code': '0', 'data': [
                [str(timestamp), '1', '2', '0.5', '1.5', '999', '0.123', '20', '1'],
            ]}
            return response
        def close(self):
            """The fake owns no external resource."""
    monkeypatch.setattr(okx.requests, 'Session', Session)
    start = 1704067200000
    buckets, pages, errors = okx._rest_fetch_range(
        'BTC', start, start + 2 * okx.MS_PER_MINUTE, workers=1, limiter=Limiter(),
    )
    assert pages == 2 and errors == []
    assert set(buckets['2024-01-01']) == {0, 1}
    assert all(candle['v'] == .123 and candle['raw_vol'] == 999
               for candle in buckets['2024-01-01'].values())
