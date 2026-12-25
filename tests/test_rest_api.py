"""Tests for REST API extractor pagination, retry/backoff, auth headers, and mock API server."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import requests

from lakehouse.config import AuthConfig, PaginationConfig, RestApiSourceConfig, RetryConfig
from lakehouse.sources.mock_api import MockSupplierApiServer
from lakehouse.sources.rest_api import RestApiError, RestApiExtractor


class _FakeResponse:
    def __init__(self, status_code: int, payload: Any = None, headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.headers = headers or {}
        self.text = str(self._payload)

    def json(self) -> Any:
        return self._payload


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse | Exception]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, params: dict, headers: dict, timeout: float) -> _FakeResponse:
        self.calls.append({"method": method, "url": url, "params": dict(params), "headers": dict(headers), "timeout": timeout})
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_page_pagination_and_retries_with_retry_after() -> None:
    sleeps: list[float] = []
    session = _FakeSession(
        [
            _FakeResponse(200, {"data": [{"id": 1}, {"id": 2}], "has_more": True}),
            _FakeResponse(429, {"error": "rate limit"}, headers={"Retry-After": "1.5"}),
            _FakeResponse(503, {"error": "unavailable"}),
            _FakeResponse(200, {"data": [{"id": 3}], "has_more": False}),
        ]
    )
    cfg = RestApiSourceConfig(
        url="https://api.example.com/items",
        pagination=PaginationConfig(strategy="page", page_size=2),
        retry=RetryConfig(max_retries=3, backoff_factor=0.5),
    )
    result = RestApiExtractor(cfg, session=session, sleep_fn=sleeps.append).fetch_all()
    assert result.records == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert result.pages_fetched == 2
    assert result.requests_made == 4
    assert result.retries_performed == 2
    assert result.status_history == [200, 429, 503, 200]
    # First retry respects Retry-After=1.5; second uses backoff_factor * 2**1 = 1.0
    assert sleeps == [1.5, 1.0]


def test_cursor_pagination_and_bearer_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MY_API_TOKEN", "secret-token-123")
    session = _FakeSession(
        [
            _FakeResponse(200, {"items": [{"id": "a"}], "next_cursor": "cur_2"}),
            _FakeResponse(200, {"items": [{"id": "b"}], "next_cursor": None}),
        ]
    )
    cfg = RestApiSourceConfig(
        url="https://api.example.com/v2/items",
        records_key="items",
        auth=AuthConfig(type="bearer", token_env="MY_API_TOKEN"),
        pagination=PaginationConfig(strategy="cursor", page_size=1, next_cursor_key="next_cursor"),
    )
    result = RestApiExtractor(cfg, session=session, sleep_fn=lambda _: None).fetch_all()
    assert result.records == [{"id": "a"}, {"id": "b"}]
    assert result.pages_fetched == 2
    assert session.calls[0]["headers"]["Authorization"] == "Bearer secret-token-123"
    assert session.calls[1]["params"]["cursor"] == "cur_2"


def test_timeout_retry_and_exhaustion_raises() -> None:
    sleeps: list[float] = []
    session = _FakeSession(
        [
            requests.Timeout("timed out 1"),
            requests.ConnectionError("conn reset"),
            requests.Timeout("timed out 3"),
        ]
    )
    cfg = RestApiSourceConfig(
        url="https://api.example.com/flaky",
        retry=RetryConfig(max_retries=2, backoff_factor=0.1),
    )
    with pytest.raises(RestApiError, match="after 3 attempts"):
        RestApiExtractor(cfg, session=session, sleep_fn=sleeps.append).fetch_all()
    assert sleeps == [0.1, 0.2]


def test_non_retryable_400_fails_immediately() -> None:
    session = _FakeSession([_FakeResponse(400, {"error": "bad query"})])
    cfg = RestApiSourceConfig(url="https://api.example.com/items", retry=RetryConfig(max_retries=3))
    with pytest.raises(RestApiError, match="HTTP 400"):
        RestApiExtractor(cfg, session=session, sleep_fn=lambda _: None).fetch_all()
    assert len(session.calls) == 1


def test_live_mock_supplier_api_pagination_and_fault_recovery(repo_root: Path) -> None:
    fixture = repo_root / "data" / "sample" / "mock_api" / "supplier_compliance.json"
    with MockSupplierApiServer.from_json_file(fixture, inject_transient_faults=True) as server:
        cfg = RestApiSourceConfig(
            url=server.url,
            pagination=PaginationConfig(strategy="page", page_size=5),
            retry=RetryConfig(max_retries=4, backoff_factor=0.05),
        )
        res = RestApiExtractor(cfg).fetch_all()
    assert len(res.records) == 16
    assert res.pages_fetched == 4
    assert res.retries_performed == 2
    assert 429 in res.status_history
    assert 503 in res.status_history
