"""Unit tests for scripts/simulate.py error formatting and zero-sample invariant failure."""

from __future__ import annotations

import json
import secrets
from typing import Any

import httpx
import pytest

from scripts import simulate


def test_format_exc_includes_exception_type() -> None:
    assert simulate._format_exc(httpx.ReadTimeout("")) == "ReadTimeout"
    assert simulate._format_exc(TimeoutError()) == "TimeoutError"
    assert simulate._format_exc(ValueError("bad value")) == "ValueError: bad value"


async def test_simulator_fails_when_db_invariant_samples_is_zero(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Running without DB invariant samples must fail non-zero with zero_db_invariant_samples."""

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/eval/actors":
            return httpx.Response(
                200,
                json={
                    "riders": [{"id": "r1", "token": "t-r1", "capacity": 2}],
                    "restaurants": [{"id": "rest1", "token": "t-rest1"}],
                    "customers": [{"id": "c1", "token": "t-c1"}],
                },
            )
        if request.url.path == "/api/riders/r1/location":
            return httpx.Response(200, json={"rider_id": "r1"})
        if request.url.path == "/api/riders/r1/offers":
            return httpx.Response(200, json={"offers": []})
        if request.url.path == "/api/orders":
            return httpx.Response(201, json={"id": "o1", "status": "PLACED", "total": 200})
        if request.url.path == "/api/payments/webhook":
            return httpx.Response(200, json={"status": "processed"})
        if request.url.path == "/api/orders/o1/status":
            body = json.loads(request.content)
            return httpx.Response(
                200,
                json={"id": "o1", "status": body["status"], "total": 200},
            )
        return httpx.Response(404, json={})

    real_async_client = httpx.AsyncClient

    def _mock_client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs["transport"] = httpx.MockTransport(_handler)
        return real_async_client(*args, **kwargs)

    monkeypatch.setattr(simulate.httpx, "AsyncClient", _mock_client)
    monkeypatch.delenv("DATABASE_URL", raising=False)

    args = simulate._build_parser().parse_args(
        [
            "--base-url",
            "http://mock",
            "--webhook-secret",
            secrets.token_hex(8),
            "--riders",
            "1",
            "--restaurants",
            "1",
            "--customers",
            "1",
            "--orders",
            "1",
            "--duration-seconds",
            "0.0",
            "--drain-timeout-seconds",
            "0.2",
        ]
    )
    rc = await simulate._run_simulation(args)
    out = capsys.readouterr().out
    assert rc == 1
    summary = json.loads(out)
    assert summary["db_invariant_samples"] == 0
    assert "zero_db_invariant_samples" in summary["invariant_failures"]
