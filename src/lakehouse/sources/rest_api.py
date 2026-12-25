"""REST API extractor supporting pagination, auth, Retry-After, and exponential backoff."""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import requests

from lakehouse.config import RestApiSourceConfig

logger = logging.getLogger(__name__)


class RestApiError(RuntimeError):
    """Raised when a REST API request fails after exhausting configured retries."""


@dataclass
class RestApiFetchResult:
    records: list[dict[str, Any]]
    pages_fetched: int
    requests_made: int
    retries_performed: int
    endpoint_url: str
    status_history: list[int] = field(default_factory=list)


def _extract_nested_key(payload: Any, dotted_key: str | None) -> Any:
    if dotted_key is None or dotted_key == "":
        return payload
    current = payload
    for part in dotted_key.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None
    return current


class RestApiExtractor:
    """Fetches paginated JSON records with configurable retries and exponential backoff."""

    def __init__(
        self,
        config: RestApiSourceConfig,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config
        self.session = session or requests.Session()
        self.sleep_fn = sleep_fn

    def _build_headers(self) -> dict[str, str]:
        headers = dict(self.config.headers)
        auth = self.config.auth
        if auth.type == "none" or not auth.token_env:
            return headers

        token = os.environ.get(auth.token_env, "").strip()
        if not token:
            if auth.type in ("bearer", "api_key"):
                raise RestApiError(
                    f"Auth type '{auth.type}' requires env var '{auth.token_env}' to be set."
                )
            return headers

        if auth.type in ("bearer", "bearer_optional"):
            headers["Authorization"] = f"Bearer {token}"
        elif auth.type == "api_key":
            headers[auth.header_name] = token
        return headers

    def _request_with_retry(
        self,
        params: dict[str, Any],
        headers: dict[str, str],
        status_history: list[int],
    ) -> tuple[Any, int, int]:
        retry_cfg = self.config.retry
        requests_made = 0
        retries = 0
        last_error: str | None = None

        for attempt in range(retry_cfg.max_retries + 1):
            requests_made += 1
            try:
                response = self.session.request(
                    method=self.config.method,
                    url=self.config.url,
                    params=params,
                    headers=headers,
                    timeout=retry_cfg.timeout_seconds,
                )
                status_history.append(response.status_code)

                if 200 <= response.status_code < 300:
                    return response.json(), requests_made, retries

                if response.status_code in retry_cfg.retry_statuses and attempt < retry_cfg.max_retries:
                    retry_after = response.headers.get("Retry-After")
                    delay = self._compute_delay(attempt, retry_after)
                    retries += 1
                    logger.warning(
                        "HTTP %s from %s (attempt %d/%d); retrying in %.2fs",
                        response.status_code,
                        self.config.url,
                        attempt + 1,
                        retry_cfg.max_retries + 1,
                        delay,
                    )
                    self.sleep_fn(delay)
                    continue

                raise RestApiError(
                    f"HTTP {response.status_code} from {self.config.url}: {response.text[:300]}"
                )
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt < retry_cfg.max_retries:
                    delay = self._compute_delay(attempt, None)
                    retries += 1
                    logger.warning(
                        "Transient error %s on %s (attempt %d/%d); retrying in %.2fs",
                        last_error,
                        self.config.url,
                        attempt + 1,
                        retry_cfg.max_retries + 1,
                        delay,
                    )
                    self.sleep_fn(delay)
                    continue
                raise RestApiError(
                    f"Failed to fetch {self.config.url} after {retry_cfg.max_retries + 1} attempts: {last_error}"
                ) from exc

        raise RestApiError(f"Exhausted retries for {self.config.url}: {last_error}")

    def _compute_delay(self, attempt: int, retry_after: str | None) -> float:
        if retry_after is not None:
            try:
                parsed = float(retry_after)
                if parsed >= 0:
                    return parsed
            except ValueError:
                pass
        return self.config.retry.backoff_factor * (2**attempt)

    def fetch_all(self, extra_params: dict[str, Any] | None = None) -> RestApiFetchResult:
        headers = self._build_headers()
        pag = self.config.pagination
        all_records: list[dict[str, Any]] = []
        status_history: list[int] = []
        pages_fetched = 0
        total_requests = 0
        total_retries = 0

        page = pag.start_page
        cursor: str | None = None
        seen_cursors: set[str] = set()

        while pages_fetched < pag.max_pages:
            params = dict(self.config.query_params)
            if extra_params:
                params.update(extra_params)

            if pag.strategy == "page":
                params[pag.page_param] = page
                params[pag.page_size_param] = pag.page_size
            elif pag.strategy == "cursor":
                params[pag.page_size_param] = pag.page_size
                if cursor is not None:
                    params[pag.cursor_param] = cursor

            payload, reqs, retries = self._request_with_retry(params, headers, status_history)
            total_requests += reqs
            total_retries += retries
            pages_fetched += 1

            records = _extract_nested_key(payload, self.config.records_key)
            if records is None:
                if isinstance(payload, list):
                    records = payload
                else:
                    raise RestApiError(
                        f"Response payload missing records key '{self.config.records_key}'"
                    )
            if not isinstance(records, list):
                raise RestApiError(
                    f"Expected list at records key '{self.config.records_key}', got {type(records).__name__}"
                )

            all_records.extend(records)

            if pag.strategy == "none":
                break

            if pag.strategy == "page":
                has_more = _extract_nested_key(payload, pag.has_more_key)
                if has_more is False:
                    break
                if has_more is None and len(records) < pag.page_size:
                    break
                if not records:
                    break
                page += 1
            elif pag.strategy == "cursor":
                next_cursor = _extract_nested_key(payload, pag.next_cursor_key)
                if not next_cursor or next_cursor in seen_cursors:
                    break
                seen_cursors.add(str(next_cursor))
                cursor = str(next_cursor)

        return RestApiFetchResult(
            records=all_records,
            pages_fetched=pages_fetched,
            requests_made=total_requests,
            retries_performed=total_retries,
            endpoint_url=self.config.url,
            status_history=status_history,
        )
