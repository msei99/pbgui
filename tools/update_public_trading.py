"""Build a public-only trading snapshot for GitHub Pages, without account secrets."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import tempfile
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from tools.probe_public_performance import inspect_api

SERVICE = "PublicTradingSnapshot"
ROOT = Path(__file__).resolve().parents[1]
FIELDS = {"roi_pct", "drawdown_pct", "sharpe", "pnl_usdt"}
GROUPS = {"bybit": "classic", "binance": "available_history", "bybit_pro": "pro"}


def account_url(account: dict, *, api: bool = False) -> str:
    """Construct allowlisted public URLs; manifest values cannot select hosts."""
    provider, identifier = account["provider"], account["identifier"]
    if provider == "bybit":
        if not re.fullmatch(r"[A-Za-z0-9+/]{22}==", identifier):
            raise ValueError("Invalid public Bybit leader identifier")
        path = "https://api2.bybit.com/fapi/beehive/public/v1/common/leader-income" if api else "https://www.bybit.com/en/copyTrade/trade-center/detail"
        return path + "?" + urlencode({"leaderMark": identifier})
    if provider == "binance" and re.fullmatch(r"[0-9]{10,24}", identifier):
        if api:
            return "https://www.binance.com/bapi/futures/v1/public/future/copy-trade/lead-portfolio/performance?" + urlencode({"portfolioId": identifier, "timeRange": "90D"})
        return "https://www.binance.com/en/copy-trading/lead-details/" + identifier
    if provider == "bybit_pro" and re.fullmatch(r"f_[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", identifier):
        if api:
            return "https://api2.bybit.com/fapi/copypro/public/v1/fund/daily-yield-trend?" + urlencode({"fund_id": identifier, "day_cycle_type": "DAY_CYCLE_TYPE_NINETY_DAY", "period": "PERIOD_DAY"})
        return "https://www.bybit.com/en/copyPro/fund/profile?" + urlencode({"id": identifier})
    raise ValueError("Invalid provider or public account identifier")


def load_manifest(path: Path) -> list[dict]:
    """Read only explicitly listed public accounts, with no runtime discovery."""
    accounts = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(accounts, list) or not 1 <= len(accounts) <= 100:
        raise ValueError("Expected a bounded account list")
    seen = set()
    for account in accounts:
        if set(account) != {"name", "provider", "identifier"}:
            raise ValueError("Unexpected manifest fields")
        if not isinstance(account["name"], str) or not 1 <= len(account["name"]) <= 80 or any(ord(c) < 32 for c in account["name"]):
            raise ValueError("Invalid public account name")
        account_url(account)
        key = (account["provider"], account["identifier"])
        if key in seen:
            raise ValueError("Duplicate public account")
        seen.add(key)
    return accounts


def fetch_metrics(account: dict) -> dict:
    """Fetch a single bounded unauthenticated response and export no raw payload."""
    request = Request(account_url(account, api=True), headers={
        "User-Agent": "PBGui-public-trading/1.0", "Accept": "application/json",
    })
    try:
        with urlopen(request, timeout=15) as response:
            body = response.read(1_000_001)
            if len(body) > 1_000_000:
                return {"state": "response_too_large"}
            return inspect_api(response.status, body, account["provider"])
    except HTTPError as exc:
        exc.close()
        return {"state": "http_error"}
    except (URLError, TimeoutError, OSError):
        return {"state": "network_error"}


def previous_metrics(row: dict, now: datetime) -> tuple[dict, str] | None:
    """Accept only finite allowlisted metrics and a genuine past timestamp."""
    try:
        timestamp = row["verified_at"]
        verified = datetime.fromisoformat(timestamp)
        metrics = row["metrics"]
        if verified.tzinfo is None or verified > now or not isinstance(metrics, dict):
            return None
        if not {"roi_pct", "drawdown_pct", "sharpe"} <= metrics.keys() or not metrics.keys() <= FIELDS:
            return None
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in metrics.values()):
            return None
        if not 0 <= metrics["drawdown_pct"] <= 100 or abs(metrics["sharpe"]) >= 9999:
            return None
        return dict(metrics), timestamp
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def build_snapshot(accounts: list[dict], previous: dict, *, fetcher=fetch_metrics, now=None) -> dict:
    """Preserve each failed account's original verified timestamp and metrics."""
    now = now or datetime.now(timezone.utc)
    timestamp = now.isoformat()
    old = {(row.get("provider"), row.get("identifier")): row
           for row in previous.get("accounts", []) if isinstance(row, dict)
           and isinstance(row.get("provider"), str) and isinstance(row.get("identifier"), str)}
    with ThreadPoolExecutor(max_workers=4) as executor:
        responses = list(executor.map(fetcher, accounts))
    rows = []
    for account, response in zip(accounts, responses):
        row = {**account, "url": account_url(account), "group": GROUPS[account["provider"]],
               "period": "90D", "source_status": response["state"], "metrics": None,
               "verified_at": None}
        if response.get("metrics_verified") is True:
            candidate = previous_metrics({"metrics": response["metrics"], "verified_at": timestamp}, now)
        else:
            candidate = previous_metrics(old.get((account["provider"], account["identifier"]), {}), now)
        if candidate:
            row["metrics"], row["verified_at"] = candidate
        rows.append(row)
    # Only fresh, comparable figures participate in the leading rank.
    rows.sort(key=lambda row: (row["group"], row["source_status"] != "verified",
                              -(row["metrics"]["roi_pct"] if row["metrics"] else float("-inf")),
                              row["name"].casefold()))
    return {"schema_version": 1, "generated_at": timestamp, "accounts": rows}


def write_snapshot(path: Path, snapshot: dict) -> None:
    """Atomically replace one build-owned public artifact (no shared runtime state)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(snapshot, handle, indent=4, allow_nan=False)
            handle.write("\n")
        os.replace(temporary, path)
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)


def main():
    """Build a deployable snapshot, optionally retaining the last Pages artifact."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=ROOT / "site/data/trading-accounts.json")
    parser.add_argument("--output", type=Path, default=ROOT / "site/data/trading-performance.json")
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    previous = {}
    # An invalid/missing downloaded artifact falls back to the committed snapshot.
    for path in (args.output, args.previous):
        if path is None or not path.exists():
            continue
        try:
            candidate = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(candidate, dict) and isinstance(candidate.get("accounts"), list):
                previous = candidate
        except (OSError, ValueError):
            print("Ignoring unreadable previous public snapshot")
    snapshot = build_snapshot(load_manifest(args.manifest), previous)
    write_snapshot(args.output, snapshot)
    verified = sum(row["source_status"] == "verified" for row in snapshot["accounts"])
    print(f"Public accounts verified: {verified}/{len(snapshot['accounts'])}; other rows retain their original data age.")
    if not verified:
        print("::warning::All public performance sources unavailable; retained snapshot ages remain visible.")


if __name__ == "__main__":
    main()
