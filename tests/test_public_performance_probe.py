"""Offline checks for the public performance source feasibility probe."""
from io import BytesIO
from urllib.error import URLError

import pytest

from tools.probe_public_performance import MAX_BYTES, inspect_api, inspect_page, probe_public_performance


@pytest.mark.parametrize("status,body,state", [
    (202, b"", "empty_response"),
    (403, b"Forbidden", "http_error"),
    (200, b"<html><script>HYPErQuantum ROI Drawdown</script></html>", "missing_page_evidence"),
    (200, b"<h1>HYPErQuantum</h1><p>ROI +3.62% Max. Drawdown 13.36%</p>", "page_evidence_available"),
])
def test_page_evidence_never_claims_verified_metrics(status, body, state):
    """Distinguish reachable shells from evidence without claiming a ranking."""
    result = inspect_page(status, body, "HYPErQuantum")
    assert result["state"] == state
    assert result["metrics_verified"] is False
    assert "roi" not in result


def test_bounded_public_requests_and_partial_failure():
    """One failed provider cannot suppress the remaining diagnostic results."""
    requests = []

    def opener(request, timeout):
        """Serve isolated fixture responses and one network failure."""
        requests.append(request)
        assert timeout == 15
        assert not request.has_header("Authorization")
        assert not request.has_header("Cookie")
        if len(requests) == 2:
            raise URLError("not exported")
        response = BytesIO(b"x" * (MAX_BYTES + 1) if len(requests) == 3 else b"<html></html>")
        response.status = 200
        return response

    report = probe_public_performance(opener)
    assert len(requests) == 3
    assert [row["state"] for row in report["accounts"]] == [
        "invalid_response", "network_error", "response_too_large",
    ]
    assert report["automatic_ranking_ready"] is False
    assert "not exported" not in str(report)


@pytest.mark.parametrize("code", [10001, False, "0", None])
def test_api_error_placeholder_zero_values_are_rejected(code):
    """HTTP 200 with an application error never becomes zero performance."""
    import json
    payload = {"retCode": code, "result": {"ninetyDayCumResetRoiE4": "0",
               "ninetyDayDrawDownE4": "0", "ninetyDaySharpeRatioE4": "0"}}
    result = inspect_api(200, json.dumps(payload).encode(), "bybit_pro")
    assert result["state"] == "api_error"
    assert result["metrics_verified"] is False
    assert "metrics" not in result


@pytest.mark.parametrize("provider,payload,roi,drawdown,sharpe", [
    ("bybit", {"retCode": 0, "result": {"ninetyDayYieldRateE4": "362",
      "ninetyDayDrawDownE4": "1336", "ninetyDayProfitE8": "268903848",
      "ninetyDaySharpeRatioE4": "1780"}}, 3.62, 13.36, 0.178),
    ("bybit_pro", {"retCode": 0, "result": {"ninetyDayCumResetRoiE4": "-403",
      "ninetyDayDrawDownE4": "1061", "ninetyDaySharpeRatioE4": "-2903"}}, -4.03, 10.61, -0.2903),
    ("binance", {"code": "000000", "success": True, "data": {"timeRange": "90D",
      "roi": 55.2988873, "mdd": 12.059617, "pnl": 276.49443651,
      "sharpRatio": "5.57259367"}}, 55.2988873, 12.059617, 5.57259367),
])
def test_verified_api_units(provider, payload, roi, drawdown, sharpe):
    """Normalize live-response fixture units without changing their periods."""
    import json
    result = inspect_api(200, json.dumps(payload).encode(), provider)
    assert result["state"] == "verified"
    assert result["metrics"]["roi_pct"] == pytest.approx(roi)
    assert result["metrics"]["drawdown_pct"] == pytest.approx(drawdown)
    assert result["metrics"]["sharpe"] == pytest.approx(sharpe)


@pytest.mark.parametrize("raw", [None, True, "NaN", "Infinity", "99990000"])
def test_invalid_api_metric_is_rejected(raw):
    """Reject absent, boolean, nonfinite and sentinel-valued statistics."""
    import json
    payload = {"retCode": 0, "result": {"ninetyDayCumResetRoiE4": "-403",
               "ninetyDayDrawDownE4": "1061", "ninetyDaySharpeRatioE4": raw}}
    assert inspect_api(200, json.dumps(payload).encode(), "bybit_pro")["state"] == "invalid_response"
