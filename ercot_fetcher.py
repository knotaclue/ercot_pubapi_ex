"""
ercot_fetcher.py
================
Pulls data from the ERCOT Public API on configurable intervals.

Key behaviours:
  - Bearer token is acquired via OAuth2 (username/password) and auto-refreshed
    before expiry.
  - A rolling 1-hour bandwidth tracker enforces the 128 MB/hr threshold; lower-
    priority feeds are skipped first when the budget runs low.
  - Each endpoint request is split into small time-window "chunks" so no single
    call transfers a large payload.
  - New endpoints are added in endpoints.yaml without touching this file.

Usage:
  cp .env.example .env          # fill in your credentials
  pip install -r requirements.txt
  python ercot_fetcher.py       # runs indefinitely, polling every 15 minutes
"""

import csv
import io
import json
import logging
import os
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock
from typing import Any

import requests
import schedule
import yaml
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

load_dotenv()

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("ercot_fetcher")

BANDWIDTH_LIMIT_BYTES = 128 * 1024 * 1024   # 128 MB per rolling hour
BANDWIDTH_WARN_PCT    = 0.80                  # warn + skip low-priority at 80 %
BANDWIDTH_HARD_PCT    = 0.95                  # hard stop at 95 %

OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", "./data"))
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

ENDPOINTS_FILE = Path(__file__).with_name("endpoints.yaml")

# ---------------------------------------------------------------------------
# Token Manager
# ---------------------------------------------------------------------------

class TokenManager:
    """Acquires and caches an OAuth2 bearer token; refreshes before expiry."""

    def __init__(self):
        self._token: str | None = None
        self._expires_at: datetime = datetime.min.replace(tzinfo=timezone.utc)
        self._lock = Lock()

        self._token_url   = os.environ["ERCOT_TOKEN_URL"]
        self._client_id   = os.environ["ERCOT_CLIENT_ID"]
        self._username    = os.environ["ERCOT_USERNAME"]
        self._password    = os.environ["ERCOT_PASSWORD"]
        self._sub_key     = os.environ["ERCOT_SUBSCRIPTION_KEY"]

    @property
    def subscription_key(self) -> str:
        return self._sub_key

    def get_token(self) -> str:
        with self._lock:
            # Refresh if expiring within the next 2 minutes
            if datetime.now(timezone.utc) >= self._expires_at - timedelta(minutes=2):
                self._refresh()
            return self._token  # type: ignore[return-value]

    def _refresh(self) -> None:
        log.info("Acquiring new bearer token …")
        payload = {
            "grant_type": "password",
            "username":    self._username,
            "password":    self._password,
            "client_id":   self._client_id,
            "scope":       f"openid {self._client_id} offline_access",
            "response_type": "id_token",
        }
        resp = requests.post(self._token_url, data=payload, timeout=30)
        resp.raise_for_status()
        data = resp.json()

        self._token = data.get("access_token") or data.get("id_token")
        if not self._token:
            raise RuntimeError(f"Token response contained no access_token: {data}")

        expires_in = int(data.get("expires_in", 3600))
        self._expires_at = datetime.now(timezone.utc) + timedelta(seconds=expires_in)
        log.info("Token acquired; expires in %d seconds.", expires_in)


# ---------------------------------------------------------------------------
# Bandwidth Tracker
# ---------------------------------------------------------------------------

class BandwidthTracker:
    """
    Maintains a rolling 1-hour window of bytes transferred.
    Thread-safe via a lock.
    """

    def __init__(self, limit_bytes: int = BANDWIDTH_LIMIT_BYTES):
        self._limit = limit_bytes
        self._events: deque[tuple[float, int]] = deque()  # (timestamp, bytes)
        self._lock = Lock()

    def record(self, byte_count: int) -> None:
        with self._lock:
            self._prune()
            self._events.append((time.monotonic(), byte_count))

    def used_bytes(self) -> int:
        with self._lock:
            self._prune()
            return sum(b for _, b in self._events)

    def remaining_bytes(self) -> int:
        return max(0, self._limit - self.used_bytes())

    def usage_fraction(self) -> float:
        return self.used_bytes() / self._limit

    def _prune(self) -> None:
        cutoff = time.monotonic() - 3600
        while self._events and self._events[0][0] < cutoff:
            self._events.popleft()


# ---------------------------------------------------------------------------
# ERCOT API Client
# ---------------------------------------------------------------------------

class ERCOTClient:
    """
    Low-level HTTP wrapper.  Attaches auth headers, handles retries,
    and records bandwidth usage after every successful response.
    """

    MAX_RETRIES = 3
    RETRY_BACKOFF = [5, 15, 30]   # seconds between retries

    def __init__(self, token_mgr: TokenManager, bw_tracker: BandwidthTracker):
        self._tokens = token_mgr
        self._bw     = bw_tracker
        self._base   = os.environ["ERCOT_API_BASE_URL"].rstrip("/")
        self._session = requests.Session()

    def get(self, path: str, params: dict[str, Any]) -> list[dict]:
        """
        Issue a GET request and return the parsed list of records.
        Retries on transient errors (5xx, timeout).
        """
        url = f"{self._base}/{path.lstrip('/')}"
        for attempt in range(self.MAX_RETRIES):
            try:
                headers = {
                    "Authorization":           f"Bearer {self._tokens.get_token()}",
                    "Ocp-Apim-Subscription-Key": self._tokens.subscription_key,
                    "Accept": "application/json",
                }
                log.debug("GET %s  params=%s", url, params)
                resp = self._session.get(url, headers=headers, params=params, timeout=60)

                if resp.status_code == 429:
                    retry_after = int(resp.headers.get("Retry-After", 60))
                    log.warning("Rate-limited (429). Sleeping %d s …", retry_after)
                    time.sleep(retry_after)
                    continue

                resp.raise_for_status()
                byte_count = len(resp.content)
                self._bw.record(byte_count)
                log.debug("Response: %d bytes (%.2f MB used this hour)",
                          byte_count, self._bw.used_bytes() / 1024 / 1024)

                return self._parse(resp)

            except requests.exceptions.Timeout:
                log.warning("Request timed out (attempt %d/%d).", attempt + 1, self.MAX_RETRIES)
            except requests.exceptions.HTTPError as exc:
                if exc.response is not None and exc.response.status_code < 500:
                    raise   # 4xx — not a transient error
                log.warning("HTTP error %s (attempt %d/%d).",
                            exc, attempt + 1, self.MAX_RETRIES)

            if attempt < self.MAX_RETRIES - 1:
                sleep_secs = self.RETRY_BACKOFF[attempt]
                log.info("Retrying in %d s …", sleep_secs)
                time.sleep(sleep_secs)

        raise RuntimeError(f"All {self.MAX_RETRIES} attempts failed for {url}")

    @staticmethod
    def _parse(resp: requests.Response) -> list[dict]:
        """
        ERCOT API returns JSON with a top-level 'data' list and optional
        '_meta' / 'fields' keys.  Falls back gracefully.
        """
        ct = resp.headers.get("Content-Type", "")
        if "json" in ct:
            body = resp.json()
            if isinstance(body, list):
                return body
            if isinstance(body, dict):
                # Common shapes: {"data": [...]} or {"value": [...]}
                for key in ("data", "value", "items", "results"):
                    if key in body and isinstance(body[key], list):
                        return body[key]
            return [body] if body else []
        # CSV fallback
        reader = csv.DictReader(io.StringIO(resp.text))
        return list(reader)


# ---------------------------------------------------------------------------
# Data Fetcher (chunked, incremental)
# ---------------------------------------------------------------------------

class DataFetcher:
    """
    Fetches one endpoint's data in time-window chunks, picks up where it left
    off via a small state file, and writes output to CSV.
    """

    STATE_DIR = OUTPUT_DIR / ".state"

    def __init__(self, ep_cfg: dict, client: ERCOTClient, bw: BandwidthTracker):
        self._cfg    = ep_cfg
        self._client = client
        self._bw     = bw
        self.STATE_DIR.mkdir(parents=True, exist_ok=True)

    @property
    def name(self) -> str:
        return self._cfg["name"]

    @property
    def priority(self) -> int:
        return int(self._cfg.get("priority", 99))

    def fetch(self) -> None:
        bw_frac = self._bw.usage_fraction()
        if bw_frac >= BANDWIDTH_HARD_PCT:
            log.error("[%s] Bandwidth at %.0f%% — skipping entirely.", self.name, bw_frac * 100)
            return
        if bw_frac >= BANDWIDTH_WARN_PCT and self.priority > 1:
            log.warning("[%s] Bandwidth at %.0f%%, priority=%d — skipping.",
                        self.name, bw_frac * 100, self.priority)
            return

        since     = self._load_cursor()
        until     = datetime.now(timezone.utc)
        chunk_hrs = int(self._cfg.get("chunk_hours", 1))
        page_size = int(self._cfg.get("page_size", 1000))
        path      = self._cfg["path"]
        date_field = self._cfg.get("date_field", "SCEDTimestamp")
        static_params = self._cfg.get("params") or {}

        log.info("[%s] Fetching %s → %s (chunks=%dh, page=%d)",
                 self.name, since.isoformat(), until.isoformat(), chunk_hrs, page_size)

        all_records: list[dict] = []
        window_start = since

        while window_start < until:
            window_end = min(window_start + timedelta(hours=chunk_hrs), until)

            skip = 0
            while True:
                params = {
                    **static_params,
                    f"{date_field}From": _fmt_dt(window_start),
                    f"{date_field}To":   _fmt_dt(window_end),
                    "$top":  page_size,
                    "$skip": skip,
                }
                records = self._client.get(path, params)
                all_records.extend(records)

                log.debug("[%s] chunk %s→%s  skip=%d  got %d records",
                          self.name, _fmt_dt(window_start), _fmt_dt(window_end),
                          skip, len(records))

                if len(records) < page_size:
                    break   # last page
                skip += page_size

                # Re-check bandwidth between pages
                if self._bw.usage_fraction() >= BANDWIDTH_HARD_PCT:
                    log.error("[%s] Hit bandwidth hard limit mid-fetch; stopping.", self.name)
                    self._save_cursor(window_start)   # resume from this window next time
                    self._write_csv(all_records)
                    return

            window_start = window_end

        self._write_csv(all_records)
        self._save_cursor(until)
        log.info("[%s] Done. %d total records written.", self.name, len(all_records))

    # ------------------------------------------------------------------
    # State / cursor helpers
    # ------------------------------------------------------------------

    def _state_file(self) -> Path:
        safe = self.name.replace(" ", "_").replace("/", "-").replace("(", "").replace(")", "")
        return self.STATE_DIR / f"{safe}.json"

    def _load_cursor(self) -> datetime:
        sf = self._state_file()
        if sf.exists():
            try:
                data = json.loads(sf.read_text())
                return datetime.fromisoformat(data["last_fetched_to"])
            except Exception:
                pass
        # Default: look back 1 hour on first run
        return datetime.now(timezone.utc) - timedelta(hours=1)

    def _save_cursor(self, dt: datetime) -> None:
        self._state_file().write_text(json.dumps({"last_fetched_to": dt.isoformat()}))

    # ------------------------------------------------------------------
    # CSV output
    # ------------------------------------------------------------------

    def _write_csv(self, records: list[dict]) -> None:
        if not records:
            log.info("[%s] No records to write.", self.name)
            return
        ts_str  = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        safe    = self.name.replace(" ", "_").replace("/", "-").replace("(", "").replace(")", "")
        outfile = OUTPUT_DIR / f"{safe}_{ts_str}.csv"

        fieldnames = list(records[0].keys())
        with outfile.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(records)

        size_kb = outfile.stat().st_size / 1024
        log.info("[%s] Wrote %d records → %s (%.1f KB)", self.name, len(records), outfile, size_kb)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _fmt_dt(dt: datetime) -> str:
    """Format a datetime as ERCOT expects: ISO 8601 with Z."""
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _load_endpoints() -> list[dict]:
    with ENDPOINTS_FILE.open() as fh:
        cfg = yaml.safe_load(fh)
    return [ep for ep in cfg.get("endpoints", []) if ep.get("enabled", True)]


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------

def build_scheduler(fetchers: list[DataFetcher]) -> None:
    """Register each fetcher on its configured interval."""
    interval_map = {
        "15m":   lambda fn: schedule.every(15).minutes.do(fn),
        "1h":    lambda fn: schedule.every(1).hours.do(fn),
        "daily": lambda fn: schedule.every().day.at("00:05").do(fn),
    }

    for fetcher in fetchers:
        interval = fetcher._cfg.get("interval", "15m")
        register = interval_map.get(interval)
        if register is None:
            log.warning("[%s] Unknown interval '%s'; defaulting to 15m.", fetcher.name, interval)
            register = interval_map["15m"]
        register(fetcher.fetch)
        log.info("Scheduled [%s] every %s.", fetcher.name, interval)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def _check_env() -> None:
    required = [
        "ERCOT_USERNAME", "ERCOT_PASSWORD",
        "ERCOT_SUBSCRIPTION_KEY", "ERCOT_TOKEN_URL",
        "ERCOT_CLIENT_ID", "ERCOT_API_BASE_URL",
    ]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        log.error("Missing required environment variables: %s", ", ".join(missing))
        log.error("Copy .env.example → .env and fill in your credentials.")
        sys.exit(1)


def main() -> None:
    _check_env()

    token_mgr  = TokenManager()
    bw_tracker = BandwidthTracker()
    client     = ERCOTClient(token_mgr, bw_tracker)

    endpoints = _load_endpoints()
    if not endpoints:
        log.error("No enabled endpoints found in %s.", ENDPOINTS_FILE)
        sys.exit(1)

    fetchers = [DataFetcher(ep, client, bw_tracker) for ep in endpoints]

    log.info("Starting ERCOT fetcher.  %d endpoint(s) configured.", len(fetchers))
    log.info("Bandwidth limit: %.0f MB/hr.", BANDWIDTH_LIMIT_BYTES / 1024 / 1024)
    log.info("Output directory: %s", OUTPUT_DIR.resolve())

    # Run each fetcher once immediately on startup, then on schedule
    for fetcher in fetchers:
        try:
            fetcher.fetch()
        except Exception as exc:
            log.exception("[%s] Initial fetch failed: %s", fetcher.name, exc)

    build_scheduler(fetchers)

    log.info("Scheduler running.  Press Ctrl+C to stop.")
    while True:
        schedule.run_pending()
        time.sleep(10)


if __name__ == "__main__":
    main()
