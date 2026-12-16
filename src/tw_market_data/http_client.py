"""Sequential, per-domain throttled HTTP client with strict retry and block-stop rules."""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Callable, Dict, Optional, Sequence
from urllib.parse import urlsplit

import requests

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": "tw-market-data/1.0",
    "Accept": "application/json",
}
# 52x are Cloudflare edge errors (origin down / unreachable / SSL handshake failed / timeout);
# TPEx sits behind Cloudflare and intermittently returns 521/523/525, which usually clear on retry.
RETRYABLE_STATUSES = frozenset({502, 503, 504, 520, 521, 522, 523, 524, 525})
BLOCKED_STATUSES = frozenset({403, 429})


class UpstreamResponseError(RuntimeError):
    """Raised when an upstream response is empty, unexpected, or unparseable."""


class DomainBlockedError(UpstreamResponseError):
    """Raised when a base domain returns 403, 429, or HTML and is halted for this run."""


class CsvDegradationError(UpstreamResponseError):
    """Raised when TAIFEX OpenAPI intermittently degrades to CSV instead of JSON."""


def domain_key(url: str) -> str:
    """Base domain grouping: last 3 labels (twse.com.tw, tpex.org.tw, taifex.com.tw)."""
    host = (urlsplit(url).hostname or "").lower()
    parts = host.split(".")
    return ".".join(parts[-3:]) if len(parts) >= 3 else host


def _looks_like_html(content: bytes) -> bool:
    head = content.lstrip(b"\xef\xbb\xbf \t\r\n")
    return head[:1] == b"<"


def _looks_like_csv(text: str) -> bool:
    stripped = text.lstrip("\ufeff \t\r\n")
    if not stripped or stripped[0] in "{[<":
        return False
    first_line = stripped.splitlines()[0]
    return "," in first_line


class DomainThrottledClient:
    """Single-request-at-a-time HTTP client enforcing:

    - >= min_domain_interval_sec between any two requests to the same base domain (failures included)
    - Pause batch_pause_sec after every batch_pause_every requests to the same base domain
    - Retry ONLY on connection/timeout errors and HTTP 502/503/504/520-525, max 2 times with backoff [2s, 4s]
    - Stop hitting a domain for the rest of the run upon 403, 429, or unexpected HTML
    """

    def __init__(
        self,
        *,
        min_domain_interval: float = 3.0,
        batch_pause_every: int = 100,
        batch_pause_sec: float = 60.0,
        timeout: float = 30.0,
        max_retries: int = 2,
        retry_backoffs: Sequence[float] = (2.0, 4.0),
        session: Optional[requests.Session] = None,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.min_domain_interval = min_domain_interval
        self.batch_pause_every = batch_pause_every
        self.batch_pause_sec = batch_pause_sec
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_backoffs = tuple(retry_backoffs)
        self._session = session or requests.Session()
        self._clock = clock
        self._sleep = sleeper
        self._last_request_at: Dict[str, float] = {}
        self.request_counts: Dict[str, int] = {}
        self.blocked_domains: set[str] = set()

    def _throttle(self, domain: str) -> None:
        last = self._last_request_at.get(domain)
        if last is None:
            return
        count = self.request_counts.get(domain, 0)
        needs_batch_pause = (
            self.batch_pause_every > 0
            and count > 0
            and (count % self.batch_pause_every == 0)
        )
        interval = (
            max(self.min_domain_interval, self.batch_pause_sec)
            if needs_batch_pause
            else self.min_domain_interval
        )
        wait = interval - (self._clock() - last)
        if wait > 0:
            if needs_batch_pause:
                logger.info(
                    "[throttle] %s 已完成 %d 次請求，暫停 %.1f 秒",
                    domain,
                    count,
                    wait,
                )
            self._sleep(wait)

    def _mark_blocked(self, domain: str, reason: str) -> DomainBlockedError:
        self.blocked_domains.add(domain)
        count = self.request_counts.get(domain, 0)
        logger.error("Stopping domain %s for this run (request #%d): %s", domain, count, reason)
        return DomainBlockedError(f"{domain} 已停止本次存取（第 {count} 次請求）：{reason}")

    def _send(
        self,
        method: str,
        url: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> requests.Response:
        domain = domain_key(url)
        if domain in self.blocked_domains:
            raise DomainBlockedError(f"{domain} 本次執行已因封鎖或 HTML 回應停止存取")

        last_exc: Optional[BaseException] = None
        for attempt in range(self.max_retries + 1):
            if attempt > 0:
                backoff = self.retry_backoffs[min(attempt - 1, len(self.retry_backoffs) - 1)]
                logger.warning("Retry %d/%d for %s after %.1fs", attempt, self.max_retries, url, backoff)
                self._sleep(backoff)

            self._throttle(domain)
            try:
                resp = self._session.request(
                    method,
                    url,
                    params=params,
                    data=data,
                    headers=headers or DEFAULT_HEADERS,
                    timeout=self.timeout,
                )
            except (
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                requests.exceptions.ChunkedEncodingError,
            ) as exc:
                last_exc = exc
                logger.warning("Transport error on %s (attempt %d): %s", url, attempt + 1, exc)
                continue
            finally:
                self._last_request_at[domain] = self._clock()
                self.request_counts[domain] = self.request_counts.get(domain, 0) + 1
                self._session.cookies.clear()

            if resp.status_code in BLOCKED_STATUSES:
                raise self._mark_blocked(domain, f"HTTP {resp.status_code} ({url})")

            if resp.status_code in RETRYABLE_STATUSES:
                last_exc = requests.HTTPError(f"HTTP {resp.status_code} for {url}", response=resp)
                logger.warning("HTTP %d on %s (attempt %d)", resp.status_code, url, attempt + 1)
                continue

            if resp.status_code >= 400:
                raise UpstreamResponseError(f"HTTP {resp.status_code} for {url}")

            return resp

        raise UpstreamResponseError(f"請求失敗（重試 {self.max_retries} 次後仍失敗）{url}: {last_exc}")

    def fetch_json(
        self,
        url: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        retry_once_on_csv: bool = False,
    ) -> Any:
        domain = domain_key(url)
        csv_attempts = 2 if retry_once_on_csv else 1
        for csv_try in range(csv_attempts):
            resp = self._send("GET", url, params=params, headers=headers)
            content = resp.content
            if not content or not content.strip():
                raise UpstreamResponseError(f"空白回應: {url}")
            if _looks_like_html(content):
                preview = " ".join(content[:200].decode("utf-8", errors="replace").split())
                raise self._mark_blocked(domain, f"預期 JSON 卻收到 HTML ({url}) preview={preview!r}")

            text = content.decode("utf-8", errors="replace")
            try:
                return json.loads(text.lstrip("\ufeff"))
            except ValueError as exc:
                if _looks_like_csv(text):
                    if csv_try + 1 < csv_attempts:
                        logger.warning("CSV degradation on %s; retrying once...", url)
                        continue
                    raise CsvDegradationError(f"端點退化成 CSV 而非 JSON: {url}") from exc
                raise UpstreamResponseError(f"JSON 解析失敗 ({url}): {exc}") from exc
        raise UpstreamResponseError(f"無法取得 JSON: {url}")

    def fetch_bytes(
        self,
        url: str,
        *,
        method: str = "GET",
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        stop_domain_on_html: bool = False,
    ) -> bytes:
        domain = domain_key(url)
        resp = self._send(method, url, params=params, data=data, headers=headers)
        content = resp.content
        if not content or not content.strip():
            raise UpstreamResponseError(f"空白回應: {url}")
        if stop_domain_on_html and _looks_like_html(content):
            preview = " ".join(content[:200].decode("utf-8", errors="replace").split())
            raise self._mark_blocked(domain, f"收到 HTML 頁面 ({url}) preview={preview!r}")
        return content
