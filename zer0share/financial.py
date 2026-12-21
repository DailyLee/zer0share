"""Tushare Pro financial statement fetcher, rate limiter, atomic storage, and checkpoint store.

Strictly uses non-VIP endpoints (income, balancesheet, cashflow, disclosure_date)
to stay within 3000-point account limits, with conservative sliding-window pacing
and a dedicated DuckDB checkpoint database so long backfills never lock db/meta.duckdb.
"""

from __future__ import annotations

import collections
import datetime as dt
import os
import threading
import time
from pathlib import Path
from typing import Callable, TypeVar
from uuid import uuid4

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from loguru import logger

import zer0share.dateutil as dateutil
from zer0share.financial_schema import (
    ALLOWED_FINANCIAL_ENDPOINTS,
    DISCLOSURE_DATE_COLS,
    STATEMENT_META_COLS,
    TABLE_COLUMNS,
)

T = TypeVar("T")

DEFAULT_RPM = 70
DEFAULT_RETRY_DELAYS = (5.0, 15.0, 45.0, 90.0)
STATEMENT_ROW_LIMIT = 5000
DISCLOSURE_PAGE_SIZE = 2000

_RATE_LIMIT_MARKERS = (
    "40203",
    "每分钟最多访问",
    "最多访问该接口",
    "访问频率",
    "rate limit",
    "too many requests",
)


class SlidingWindowRateLimiter:
    """Thread-safe sliding-window rate limiter enforcing max_calls per 60s window."""

    def __init__(self, max_calls_per_minute: int = DEFAULT_RPM, window_seconds: float = 60.0):
        if max_calls_per_minute <= 0:
            raise ValueError("max_calls_per_minute must be positive")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self._max_calls = int(max_calls_per_minute)
        self._window = float(window_seconds)
        self._min_interval = self._window / self._max_calls
        self._timestamps: collections.deque[float] = collections.deque()
        self._lock = threading.Lock()

    @property
    def max_calls_per_minute(self) -> int:
        return self._max_calls

    def acquire(self) -> float:
        """Block until a call slot is available; returns total seconds slept."""
        slept = 0.0
        while True:
            with self._lock:
                now = time.monotonic()
                cutoff = now - self._window
                while self._timestamps and self._timestamps[0] <= cutoff:
                    self._timestamps.popleft()

                wait_window = 0.0
                if len(self._timestamps) >= self._max_calls:
                    wait_window = self._timestamps[0] + self._window - now

                wait_spacing = 0.0
                if self._timestamps:
                    # Smooth spacing avoids bursts hitting Tushare's server-side limiter.
                    wait_spacing = (self._timestamps[-1] + self._min_interval) - now

                wait = max(wait_window, wait_spacing)
                if wait <= 0.0:
                    self._timestamps.append(now)
                    return slept

            time.sleep(wait)
            slept += wait


def is_rate_limit_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    if any(marker in msg for marker in _RATE_LIMIT_MARKERS):
        return True
    if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
        return exc.response.status_code == 429
    return False


def is_retryable_error(exc: BaseException) -> bool:
    if is_rate_limit_error(exc):
        return True
    if isinstance(
        exc,
        (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
        ),
    ):
        return True
    if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
        return exc.response.status_code in (429, 500, 502, 503, 504)
    return False


def call_with_retry(
    fn: Callable[[], T],
    *,
    label: str,
    retry_delays: tuple[float, ...] = DEFAULT_RETRY_DELAYS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> T:
    """Execute ``fn`` with exponential backoff on rate limits, timeouts, and transient errors."""
    last_exc: Exception | None = None
    for attempt, delay in enumerate((*retry_delays, None), start=1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if delay is None or not is_retryable_error(exc):
                raise
            wait = max(delay, 30.0) if is_rate_limit_error(exc) and attempt == 1 else delay
            logger.warning(
                f"{label}: attempt {attempt} failed ({type(exc).__name__}: {exc}); retry in {wait:.1f}s"
            )
            sleep_fn(wait)
    assert last_exc is not None
    raise last_exc


def _normalize_str_series(series: pd.Series) -> pd.Series:
    def _clean(val):
        if val is None or (isinstance(val, float) and pd.isna(val)) or pd.isna(val):
            return None
        s = str(val).strip()
        if not s or s.lower() in ("nan", "none", "nat"):
            return None
        if s.endswith(".0") and s[:-2].isdigit():
            s = s[:-2]
        return s

    return series.map(_clean).astype(object)


def arrow_schema_for_table(table_name: str) -> pa.Schema:
    cols = TABLE_COLUMNS[table_name]
    if table_name == "disclosure_date":
        return pa.schema([pa.field(c, pa.string()) for c in cols])
    meta_set = set(STATEMENT_META_COLS)
    return pa.schema([
        pa.field(c, pa.string() if c in meta_set else pa.float64())
        for c in cols
    ])


def empty_typed_dataframe(table_name: str) -> pd.DataFrame:
    cols = TABLE_COLUMNS[table_name]
    if table_name == "disclosure_date":
        return pd.DataFrame({c: pd.Series(dtype="object") for c in cols})
    meta_set = set(STATEMENT_META_COLS)
    return pd.DataFrame({
        c: pd.Series(dtype="object" if c in meta_set else "float64")
        for c in cols
    })


def normalize_financial_frame(table_name: str, df: pd.DataFrame | None) -> pd.DataFrame:
    """Ensure canonical column order and stable Arrow-compatible dtypes without dropping fields."""
    cols = TABLE_COLUMNS[table_name]
    if df is None or df.empty:
        return empty_typed_dataframe(table_name)

    data: dict[str, pd.Series] = {}
    meta_set = set(DISCLOSURE_DATE_COLS if table_name == "disclosure_date" else STATEMENT_META_COLS)
    for col in cols:
        if col not in df.columns:
            data[col] = pd.Series([None] * len(df), dtype="object") if col in meta_set else pd.Series(
                [float("nan")] * len(df), dtype="float64"
            )
        elif col in meta_set:
            data[col] = _normalize_str_series(df[col]).reset_index(drop=True)
        else:
            data[col] = pd.to_numeric(df[col], errors="coerce").astype("float64").reset_index(drop=True)

    # Preserve any unexpected extra public columns returned by Tushare rather than dropping them.
    for col in df.columns:
        if col not in data:
            data[col] = df[col].reset_index(drop=True)

    return pd.DataFrame(data)


def table_from_frame(table_name: str, df: pd.DataFrame) -> pa.Table:
    norm = normalize_financial_frame(table_name, df)
    base_schema = arrow_schema_for_table(table_name)
    if norm.empty:
        return pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in base_schema],
            schema=base_schema,
        )
    arrays = []
    fields = []
    base_types = {field.name: field.type for field in base_schema}
    for col in norm.columns:
        target_type = base_types.get(col)
        if target_type is not None:
            arrays.append(pa.array(norm[col], type=target_type, from_pandas=True))
            fields.append(pa.field(col, target_type))
        else:
            arr = pa.array(norm[col], from_pandas=True)
            arrays.append(arr)
            fields.append(pa.field(col, arr.type))
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def write_parquet_atomic(path: Path, table: pa.Table) -> None:
    """Write a PyArrow table atomically using a same-directory temporary file and os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{uuid4().hex}.tmp"
    try:
        pq.write_table(table, tmp_path)
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)


def read_parquet_if_exists(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pq.read_table(path).to_pandas()


def merge_raw_financial_frames(
    table_name: str,
    existing: pd.DataFrame,
    incoming: pd.DataFrame,
) -> pd.DataFrame:
    """Merge existing and incoming raw statement records while preserving all update_flag versions.

    Exact full-row duplicates are removed. Distinct rows with different update_flag,
    ann_date, f_ann_date, or values are preserved intact.
    """
    frames = [
        normalize_financial_frame(table_name, f)
        for f in (existing, incoming)
        if f is not None and not f.empty
    ]
    if not frames:
        return empty_typed_dataframe(table_name)
    combined = pd.concat(frames, ignore_index=True, sort=False)
    # Keep exact column order: canonical columns first, any extra columns after.
    canonical = [c for c in TABLE_COLUMNS[table_name] if c in combined.columns]
    extras = [c for c in combined.columns if c not in canonical]
    combined = combined[canonical + extras]
    combined = combined.drop_duplicates().reset_index(drop=True)
    sort_cols = [c for c in ("end_date", "ann_date", "f_ann_date", "update_flag") if c in combined.columns]
    if sort_cols:
        combined = combined.sort_values(sort_cols, kind="mergesort", na_position="last").reset_index(drop=True)
    return combined


def _midpoint_date(start: str, end: str) -> str:
    s = dateutil.parse_date(start)
    e = dateutil.parse_date(end)
    return (s + dt.timedelta(days=(e - s).days // 2)).strftime("%Y%m%d")


class FinancialFetcher:
    """Fetches A-share financial statements and disclosure dates from non-VIP Tushare endpoints."""

    def __init__(
        self,
        pro_client,
        *,
        rate_limiter: SlidingWindowRateLimiter | None = None,
        retry_delays: tuple[float, ...] = DEFAULT_RETRY_DELAYS,
        row_limit: int = STATEMENT_ROW_LIMIT,
        disclosure_page_size: int = DISCLOSURE_PAGE_SIZE,
    ):
        self._pro = pro_client
        self._limiter = rate_limiter or SlidingWindowRateLimiter(DEFAULT_RPM)
        self._retry_delays = retry_delays
        self._row_limit = row_limit
        self._disclosure_page_size = disclosure_page_size

    def _query(self, api_name: str, fields: str, **params) -> pd.DataFrame:
        if api_name not in ALLOWED_FINANCIAL_ENDPOINTS or api_name.endswith("_vip"):
            raise ValueError(f"Forbidden or unsupported financial endpoint: {api_name}")

        def _invoke() -> pd.DataFrame:
            self._limiter.acquire()
            df = self._pro.query(api_name, fields=fields, **params)
            if df is None:
                return pd.DataFrame()
            return df

        return call_with_retry(
            _invoke,
            label=f"{api_name}({params})",
            retry_delays=self._retry_delays,
        )

    def fetch_statement(
        self,
        table_name: str,
        ts_code: str,
        *,
        start_date: str,
        end_date: str,
        report_type: str = "1",
    ) -> pd.DataFrame:
        """Fetch a single stock's statement (report_type=1) with recursive window splitting if capped."""
        if table_name not in ("income", "balancesheet", "cashflow"):
            raise ValueError(f"Unsupported financial statement table: {table_name}")
        fields = ",".join(TABLE_COLUMNS[table_name])

        def _fetch_window(win_start: str, win_end: str) -> list[pd.DataFrame]:
            df = self._query(
                table_name,
                fields=fields,
                ts_code=ts_code,
                start_date=win_start,
                end_date=win_end,
                report_type=report_type,
            )
            if df.empty:
                return []
            if len(df) >= self._row_limit:
                if win_start >= win_end:
                    raise RuntimeError(
                        f"{table_name} {ts_code} hit row cap ({len(df)} >= {self._row_limit}) "
                        f"on single announcement date {win_start}; refusing truncated data"
                    )
                mid = _midpoint_date(win_start, win_end)
                next_start = dateutil.add_days(mid, 1)
                logger.warning(
                    f"{table_name} {ts_code}: {win_start}~{win_end} returned {len(df)} rows "
                    f"(>= {self._row_limit}), splitting into {win_start}~{mid} and {next_start}~{win_end}"
                )
                return _fetch_window(win_start, mid) + _fetch_window(next_start, win_end)
            return [df]

        chunks = _fetch_window(start_date, end_date)
        if not chunks:
            return empty_typed_dataframe(table_name)
        combined = pd.concat(chunks, ignore_index=True, sort=False)
        return merge_raw_financial_frames(table_name, pd.DataFrame(), combined)

    def fetch_disclosure_date(self, end_date: str) -> pd.DataFrame:
        """Fetch all rows of disclosure_date for a given report period with full pagination."""
        return self._fetch_disclosure_paginated(end_date=end_date)

    def fetch_disclosure_by_date(self, field_name: str, date_value: str) -> pd.DataFrame:
        """Fetch disclosure_date filtered by actual_date, modify_date, or ann_date with full pagination.

        Much faster for daily incremental updates: querying the last 3 days of actual_date
        and modify_date takes ~6 tiny API calls and catches historical restatements across
        ALL report periods, rather than pulling 30,000+ rows across 6 quarters.
        """
        if field_name not in ("actual_date", "modify_date", "ann_date"):
            raise ValueError(f"Unsupported disclosure_date filter field: {field_name}")
        return self._fetch_disclosure_paginated(**{field_name: date_value})

    def _fetch_disclosure_paginated(self, **filter_kwargs) -> pd.DataFrame:
        fields = ",".join(DISCLOSURE_DATE_COLS)
        pages: list[pd.DataFrame] = []
        offset = 0
        previous_sig: tuple[int, ...] | None = None
        while True:
            page = self._query(
                "disclosure_date",
                fields=fields,
                limit=self._disclosure_page_size,
                offset=offset,
                **filter_kwargs,
            )
            if page.empty:
                break
            norm = normalize_financial_frame("disclosure_date", page)
            sig = tuple(pd.util.hash_pandas_object(norm, index=False))
            if previous_sig is not None and sig == previous_sig:
                raise ValueError(
                    f"disclosure_date({filter_kwargs}) pagination did not advance at offset={offset}"
                )
            pages.append(norm)
            if len(norm) < self._disclosure_page_size:
                break
            offset += len(norm)
            previous_sig = sig

        if not pages:
            return empty_typed_dataframe("disclosure_date")
        result = pd.concat(pages, ignore_index=True, sort=False).drop_duplicates().reset_index(drop=True)
        sort_cols = [c for c in ("ts_code", "end_date", "ann_date", "actual_date", "modify_date") if c in result.columns]
        return result.sort_values(sort_cols, kind="mergesort", na_position="last").reset_index(drop=True)


class FinancialStatementStore:
    """Per-stock Parquet store under ``data/stock/<table>/ts_code=<CODE>/data.parquet``."""

    def __init__(self, table_dir: Path, table_name: str):
        self._dir = table_dir
        self._table_name = table_name

    def path_for(self, ts_code: str) -> Path:
        return self._dir / f"ts_code={ts_code}" / "data.parquet"

    def exists(self, ts_code: str) -> bool:
        return self.path_for(ts_code).exists()

    def read(self, ts_code: str) -> pd.DataFrame:
        return read_parquet_if_exists(self.path_for(ts_code))

    def write(self, ts_code: str, df: pd.DataFrame) -> int:
        table = table_from_frame(self._table_name, df)
        write_parquet_atomic(self.path_for(ts_code), table)
        return table.num_rows


class DisclosureDateStore:
    """Report-period Parquet store under ``data/stock/disclosure_date/end_date=<YYYYMMDD>/data.parquet``."""

    def __init__(self, table_dir: Path):
        self._dir = table_dir

    def path_for(self, end_date: str) -> Path:
        return self._dir / f"end_date={end_date}" / "data.parquet"

    def read(self, end_date: str) -> pd.DataFrame:
        return read_parquet_if_exists(self.path_for(end_date))

    def write(self, end_date: str, df: pd.DataFrame) -> int:
        table = table_from_frame("disclosure_date", df)
        write_parquet_atomic(self.path_for(end_date), table)
        return table.num_rows


class FinancialCheckpointStore:
    """Dedicated DuckDB checkpoint store to avoid write-lock conflicts with db/meta.duckdb."""

    def __init__(self, db_path: Path):
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(str(self._db_path))
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS financial_sync_status (
                table_name  VARCHAR,
                ts_code     VARCHAR,
                status      VARCHAR,
                row_count   INTEGER,
                start_date  VARCHAR,
                end_date    VARCHAR,
                synced_at   TIMESTAMP,
                error_msg   VARCHAR,
                PRIMARY KEY (table_name, ts_code)
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS disclosure_sync_status (
                end_date    VARCHAR PRIMARY KEY,
                row_count   INTEGER,
                synced_at   TIMESTAMP
            )
            """
        )

    def get_completed_codes(self, table_name: str) -> set[str]:
        rows = self._conn.execute(
            """
            SELECT ts_code FROM financial_sync_status
            WHERE table_name = ? AND status IN ('done', 'empty')
            """,
            [table_name],
        ).fetchall()
        return {r[0] for r in rows}

    def get_last_synced_dates(self, table_names: tuple[str, ...]) -> dict[str, str]:
        """Return earliest YYYYMMDD (UTC+8) synced_at across all requested tables per stock.

        Only stocks that have status IN ('done', 'empty') for EVERY table in ``table_names``
        are included; missing any table forces a re-pull.
        """
        if not table_names:
            return {}
        placeholders = ", ".join("?" for _ in table_names)
        rows = self._conn.execute(
            f"""
            SELECT
                ts_code,
                strftime(MIN(synced_at + INTERVAL 8 HOURS), '%Y%m%d') AS min_sync_date,
                COUNT(DISTINCT table_name) AS tbl_cnt
            FROM financial_sync_status
            WHERE table_name IN ({placeholders})
              AND status IN ('done', 'empty')
              AND synced_at IS NOT NULL
            GROUP BY ts_code
            HAVING COUNT(DISTINCT table_name) = ?
            """,
            [*table_names, len(set(table_names))],
        ).fetchall()
        return {str(code): str(sync_date) for code, sync_date, _ in rows}

    def mark_status(
        self,
        table_name: str,
        ts_code: str,
        *,
        status: str,
        row_count: int,
        start_date: str,
        end_date: str,
        error_msg: str | None = None,
    ) -> None:
        if status not in ("done", "empty", "failed"):
            raise ValueError(f"Invalid checkpoint status: {status}")
        self._conn.execute(
            """
            INSERT INTO financial_sync_status
                (table_name, ts_code, status, row_count, start_date, end_date, synced_at, error_msg)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (table_name, ts_code) DO UPDATE SET
                status = excluded.status,
                row_count = excluded.row_count,
                start_date = excluded.start_date,
                end_date = excluded.end_date,
                synced_at = excluded.synced_at,
                error_msg = excluded.error_msg
            """,
            [
                table_name,
                ts_code,
                status,
                int(row_count),
                start_date,
                end_date,
                dt.datetime.now(dt.timezone.utc).replace(tzinfo=None),
                error_msg,
            ],
        )

    def mark_disclosure_synced(self, end_date: str, row_count: int) -> None:
        self._conn.execute(
            """
            INSERT INTO disclosure_sync_status (end_date, row_count, synced_at)
            VALUES (?, ?, ?)
            ON CONFLICT (end_date) DO UPDATE SET
                row_count = excluded.row_count,
                synced_at = excluded.synced_at
            """,
            [end_date, int(row_count), dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)],
        )

    def get_latest_sync_date(self) -> str | None:
        """Return latest YYYYMMDD (UTC+8) across financial_sync_status and disclosure_sync_status."""
        row = self._conn.execute(
            """
            SELECT strftime(MAX(synced_at) + INTERVAL 8 HOURS, '%Y%m%d')
            FROM (
                SELECT synced_at FROM financial_sync_status WHERE status IN ('done', 'empty') AND synced_at IS NOT NULL
                UNION ALL
                SELECT synced_at FROM disclosure_sync_status WHERE synced_at IS NOT NULL
            )
            """
        ).fetchone()
        return str(row[0]) if row and row[0] else None

    def get_summary(self) -> dict[str, dict[str, int]]:
        rows = self._conn.execute(
            """
            SELECT table_name, status, COUNT(*) AS cnt
            FROM financial_sync_status
            GROUP BY table_name, status
            ORDER BY table_name, status
            """
        ).fetchall()
        summary: dict[str, dict[str, int]] = {}
        for table_name, status, cnt in rows:
            summary.setdefault(table_name, {})[status] = int(cnt)
        return summary

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "FinancialCheckpointStore":
        return self

    def __exit__(self, *_exc) -> bool:
        self.close()
        return False
