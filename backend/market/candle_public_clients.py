"""Explicitly owned, serialized public CCXT clients for one candle refresh cycle."""

from contextlib import contextmanager
import threading
import time

from backend.core.logging_helpers import human_log

SERVICE = "MarketData"


class PublicCandleClients:
    """Reuse public market metadata without sharing private clients or worker access."""

    def __init__(self, *, max_age_seconds=300):
        """Retain at most one client for each supported exchange until cycle cleanup."""
        self._clients = {}
        self._lock = threading.RLock()
        self._closed = False
        self._max_age = max_age_seconds

    @staticmethod
    def _close(client):
        """Close sync CCXT's requests session; other clients still close on failure."""
        session = getattr(client, "session", None)
        if session is not None:
            try:
                session.close()
            except Exception as exc:
                human_log(SERVICE, f"Candle HTTP session cleanup failed: {type(exc).__name__}", level="WARNING")

    @contextmanager
    def borrow(self, exchange, timeout_s):
        """Serialize the complete fetch and replace clients on timeout changes or expiry."""
        if exchange not in {"bybit", "binanceusdm"}:
            raise ValueError("Unsupported public candle exchange")
        timeout_ms = int(timeout_s * 1000)
        with self._lock:
            if self._closed:
                raise RuntimeError("Candle client owner is closed")
            now = time.monotonic()
            previous = self._clients.get(exchange)
            if previous is not None and (previous[1] != timeout_ms or now - previous[2] >= self._max_age):
                self._close(self._clients.pop(exchange)[0])
                previous = None
            if previous is None:
                import ccxt

                options = {"enableRateLimit": exchange != "bybit", "timeout": timeout_ms}
                if exchange == "bybit":
                    # These candle paths exclusively use USDT linear perpetuals.
                    options["options"] = {"fetchMarkets": {"types": ["linear"]}}
                client = getattr(ccxt, exchange)(options)
                previous = (client, timeout_ms, now)
                self._clients[exchange] = previous
            yield previous[0]

    def close(self):
        """Wait for active borrowing, close every session and reject late workers."""
        with self._lock:
            self._closed = True
            clients, self._clients = self._clients, {}
            for client, _, _ in clients.values():
                self._close(client)


@contextmanager
def public_candle_client(exchange, timeout_s, *, clients=None):
    """Borrow from an explicit cycle owner or close a standalone call's own client."""
    owner = clients if clients is not None else PublicCandleClients()
    try:
        with owner.borrow(exchange, timeout_s) as client:
            yield client
    finally:
        if clients is None:
            owner.close()
