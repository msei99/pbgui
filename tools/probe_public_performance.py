"""Probe public trading JSON endpoints without credentials or runtime data.

This verifies three fixed account responses, not homepage ranking or deployment.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from html.parser import HTMLParser
import json
import math
import os
from pathlib import Path
import tempfile
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.parse import urlencode

SERVICE = "PublicPerformanceProbe"
MAX_BYTES = 4_000_000
SAMPLES = (
    ("bybit", "HYPErQuantum", "https://api2.bybit.com/fapi/beehive/public/v1/common/leader-income?" + urlencode({"leaderMark": "EOoAZdiSUT1TNjg4m6wZeA=="})),
    ("binance", "manicpt", "https://www.binance.com/bapi/futures/v1/public/future/copy-trade/lead-portfolio/performance?" + urlencode({"portfolioId": "5294814363880493825", "timeRange": "90D"})),
    ("bybit_pro", "manicptpro", "https://api2.bybit.com/fapi/copypro/public/v1/fund/daily-yield-trend?" + urlencode({"fund_id": "f_bafee847-7949-4bce-a54b-f1ccb2f17a70", "day_cycle_type": "DAY_CYCLE_TYPE_NINETY_DAY", "period": "PERIOD_DAY"})),
)


def inspect_api(status: int, body: bytes, provider: str) -> dict:
    """Require application success and complete finite 90-day metrics."""
    result = {"http_status": status, "bytes_received": len(body), "metrics_verified": False}
    if status != 200 or not body:
        return {**result, "state": "http_error" if status != 200 else "empty_response"}
    try:
        payload = json.loads(body)
        if not isinstance(payload, dict):
            raise ValueError("Expected object")
        if provider == "binance":
            if payload.get("code") != "000000" or payload.get("success") is not True:
                return {**result, "state": "api_error"}
            data = payload["data"]
            if data["timeRange"] != "90D":
                return {**result, "state": "unexpected_period"}
            fields = (("roi_pct", "roi", 1), ("drawdown_pct", "mdd", 1),
                      ("pnl_usdt", "pnl", 1), ("sharpe", "sharpRatio", 1))
        else:
            if type(payload.get("retCode")) is not int or payload["retCode"] != 0:
                return {**result, "state": "api_error"}
            data = payload["result"]
            if provider == "bybit":
                fields = (("roi_pct", "ninetyDayYieldRateE4", 100),
                          ("drawdown_pct", "ninetyDayDrawDownE4", 100),
                          ("pnl_usdt", "ninetyDayProfitE8", 100000000),
                          ("sharpe", "ninetyDaySharpeRatioE4", 10000))
            elif provider == "bybit_pro":
                fields = (("roi_pct", "ninetyDayCumResetRoiE4", 100),
                          ("drawdown_pct", "ninetyDayDrawDownE4", 100),
                          ("sharpe", "ninetyDaySharpeRatioE4", 10000))
            else:
                raise ValueError("Unknown provider")
        if not isinstance(data, dict):
            raise ValueError("Expected metric object")
        metrics = {}
        for name, key, divisor in fields:
            raw = data[key]
            if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
                raise ValueError("Invalid metric")
            value = float(raw) / divisor
            if not math.isfinite(value) or (name == "sharpe" and abs(value) >= 9999):
                raise ValueError("Invalid metric or provider sentinel")
            metrics[name] = value
        if not 0 <= metrics["drawdown_pct"] <= 100:
            raise ValueError("Invalid drawdown")
    except (ValueError, KeyError, TypeError, OverflowError):
        return {**result, "state": "invalid_response"}
    return {**result, "state": "verified", "metrics_verified": True,
            "period": "90D", "metrics": metrics}


class _VisibleText(HTMLParser):
    """Ignore scripts and styles when checking server-delivered page text."""

    def __init__(self):
        """Initialize a bounded-document text collector."""
        super().__init__()
        self.hidden = 0
        self.parts = []

    def handle_starttag(self, tag, attrs):
        """Skip non-visible script and style content."""
        if tag in {"script", "style"}:
            self.hidden += 1

    def handle_endtag(self, tag):
        """Resume visible text after a script or style element."""
        if tag in {"script", "style"}:
            self.hidden = max(0, self.hidden - 1)

    def handle_data(self, data):
        """Collect text outside script and style elements."""
        if not self.hidden:
            self.parts.append(data)


def inspect_page(status: int, body: bytes, expected_name: str) -> dict:
    """Classify evidence conservatively without inventing missing metrics."""
    parser = _VisibleText()
    parser.feed(body.decode("utf-8", errors="replace"))
    text = " ".join(parser.parts).casefold()
    identity = expected_name.casefold() in text
    roi = "roi" in text
    drawdown = "drawdown" in text or "mdd" in text
    if not 200 <= status < 300:
        state = "http_error"
    elif not body:
        state = "empty_response"
    elif identity and roi and drawdown:
        state = "page_evidence_available"
    else:
        state = "missing_page_evidence"
    return {
        "http_status": status,
        "bytes_received": len(body),
        "state": state,
        "expected_name_in_page_text": identity,
        "roi_label_in_page_text": roi,
        "drawdown_label_in_page_text": drawdown,
        "metrics_verified": False,
    }


def probe_public_performance(opener=urlopen) -> dict:
    """Fetch exactly three fixed public pages, with bounded time and size."""
    results = []
    for provider, name, url in SAMPLES:
        row = {"provider": provider, "account_name": name, "public_url": url}
        request = Request(url, headers={"User-Agent": "PBGui-public-performance-probe/1.0"})
        try:
            with opener(request, timeout=15) as response:
                body = response.read(MAX_BYTES + 1)
                if len(body) > MAX_BYTES:
                    row.update(state="response_too_large", metrics_verified=False)
                else:
                    row.update(inspect_api(response.status, body, provider))
        except HTTPError as exc:
            row.update(state="http_error", http_status=exc.code, metrics_verified=False)
            exc.close()
        except (URLError, TimeoutError, OSError):
            # Do not export exception strings, response bodies, cookies or headers.
            row.update(state="network_error", metrics_verified=False)
        results.append(row)
    return {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "scope": "public_api_feasibility_only",
        "api_probe_succeeded": all(row["metrics_verified"] for row in results),
        "automatic_ranking_ready": False,
        "accounts": results,
    }


def main():
    """Write an isolated diagnostic report; never change homepage/runtime data."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = probe_public_performance()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.output.parent,
                                         delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(report, handle, indent=4)
            handle.write("\n")
        os.replace(temporary, args.output)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    for row in report["accounts"]:
        print(f"{row['provider']}: {row['state']}")
    print("API probe succeeded: " + str(report["api_probe_succeeded"]))
    raise SystemExit(0 if report["api_probe_succeeded"] else 1)


if __name__ == "__main__":
    main()
