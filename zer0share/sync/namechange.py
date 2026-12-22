"""Historical stock namechange snapshot with yearly backfill and 60-day incremental refresh."""

import datetime as dt
import os
import time
from typing import Callable
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from zer0share import dateutil
from zer0share.query.repository import TableSpec
from zer0share.schema import NAMECHANGE_COLS
from zer0share.storage import SnapshotStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import _RETRY_DELAYS, SyncJob

NAMECHANGE_KEY_COLS = ["ts_code", "start_date"]
NAMECHANGE_SORT_COLS = ["ts_code", "start_date", "ann_date"]
NAMECHANGE_DATE_COLS = ("start_date", "end_date", "ann_date")
NAMECHANGE_LOOKBACK_DAYS = 60
NAMECHANGE_ARROW_SCHEMA = pa.schema([(col, pa.string()) for col in NAMECHANGE_COLS])


def year_ranges(start: str, end: str) -> list[tuple[str, str]]:
    """Split an inclusive YYYYMMDD range into calendar-year slices."""
    start_d = dateutil.parse_date(start)
    end_d = dateutil.parse_date(end)
    if start_d > end_d:
        raise ValueError(f"start_date {start} is after end_date {end}")
    ranges: list[tuple[str, str]] = []
    for year in range(start_d.year, end_d.year + 1):
        chunk_start = max(start_d, dt.date(year, 1, 1))
        chunk_end = min(end_d, dt.date(year, 12, 31))
        ranges.append((chunk_start.strftime("%Y%m%d"), chunk_end.strftime("%Y%m%d")))
    return ranges


def _clean_value(value, *, is_date: bool) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    if is_date and not text:
        return None
    return text


def normalize_namechange(df: pd.DataFrame | None) -> pd.DataFrame:
    """Normalize schema, deduplicate by (ts_code, start_date) keeping latest row, and sort."""
    if df is None or df.empty:
        return pd.DataFrame({col: pd.Series(dtype="object") for col in NAMECHANGE_COLS})

    normalized = df[NAMECHANGE_COLS].copy()
    for col in NAMECHANGE_COLS:
        is_date = col in NAMECHANGE_DATE_COLS
        normalized[col] = [_clean_value(v, is_date=is_date) for v in normalized[col]]

    normalized = normalized.sort_values(
        NAMECHANGE_SORT_COLS, na_position="first", kind="mergesort"
    )
    normalized = normalized.drop_duplicates(subset=NAMECHANGE_KEY_COLS, keep="last")
    normalized = normalized.sort_values(
        NAMECHANGE_SORT_COLS, na_position="last", kind="mergesort"
    ).reset_index(drop=True)
    return normalized


class NamechangeStore(SnapshotStore):
    """Atomic single-file snapshot store for stock/namechange/data.parquet."""

    def exists(self) -> bool:
        return self._path.exists()

    def write(self, df: pd.DataFrame) -> None:
        normalized = normalize_namechange(df)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._path.parent / f".{uuid4().hex}.tmp"
        table = pa.Table.from_pandas(
            normalized, schema=NAMECHANGE_ARROW_SCHEMA, preserve_index=False
        )
        try:
            pq.write_table(table, temporary)
            os.replace(temporary, self._path)
        finally:
            temporary.unlink(missing_ok=True)


class NamechangeSyncJob(SyncJob):
    """Syncs stock namechange history by ann_date year slices (full) or 60-day lookback."""

    def __init__(
        self,
        table_name: str,
        spec: TableSpec,
        fetch: Callable[[str, str], pd.DataFrame],
        store: NamechangeStore,
        lookback_days: int = NAMECHANGE_LOOKBACK_DAYS,
        supports_date_range: bool = True,
    ):
        self.table_name = table_name
        self.spec = spec
        self.fetch = fetch
        self.store = store
        self.lookback_days = lookback_days
        self.supports_date_range = supports_date_range

    def run(
        self,
        rt: SyncRuntime,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> None:
        today = rt.calendar.today()
        current_meta = rt.meta.get_last_date(self.spec.name)
        has_snapshot = self.store.exists()

        if start_date is not None:
            start = start_date
            end = end_date if end_date is not None else today
            if start > end:
                raise ValueError(f"start_date {start} is after end_date {end}")
            mode = "range"
        elif current_meta is None or not has_snapshot:
            start = self.spec.first_date
            end = today
            mode = "full"
        else:
            start = dateutil.add_days(current_meta, -self.lookback_days)
            if start > today:
                start = today
            end = today
            mode = "incremental"

        ranges = year_ranges(start, end)
        logger.info(
            f"{self.spec.name}: mode={mode} ann_date={start}~{end} chunks={len(ranges)}"
        )

        frames: list[pd.DataFrame] = []
        fetched_rows = 0
        for idx, (chunk_start, chunk_end) in enumerate(ranges):
            last_exc: Exception | None = None
            for attempt, delay in enumerate((*_RETRY_DELAYS, None), start=1):
                try:
                    df = self.fetch(chunk_start, chunk_end)
                    last_exc = None
                    break
                except ValueError as exc:
                    logger.error(
                        f"{self.spec.name}: fetch aborted on {chunk_start}~{chunk_end}: {exc}"
                    )
                    rt.notifier.send(
                        f"{self.spec.name} 同步失败\n"
                        f"ann_date：{chunk_start}~{chunk_end}｜{exc}"
                    )
                    raise
                except Exception as exc:
                    last_exc = exc
                    if delay is None:
                        break
                    logger.warning(
                        f"{self.spec.name}: fetch failed on {chunk_start}~{chunk_end} "
                        f"(attempt {attempt}), retry in {delay}s: {exc}"
                    )
                    time.sleep(delay)
            if last_exc is not None:
                logger.error(
                    f"{self.spec.name}: fetch failed on {chunk_start}~{chunk_end} "
                    f"after {attempt} attempts: {last_exc}"
                )
                rt.notifier.send(
                    f"{self.spec.name} 同步失败\n"
                    f"ann_date：{chunk_start}~{chunk_end}｜{last_exc}"
                )
                raise last_exc

            if df is not None and not df.empty:
                frames.append(df)
                fetched_rows += len(df)

            if idx + 1 < len(ranges):
                time.sleep(0.2)

        existing = self.store.read() if has_snapshot else pd.DataFrame(columns=NAMECHANGE_COLS)
        non_empty = [f for f in (existing, *frames) if f is not None and not f.empty]
        merged = (
            normalize_namechange(pd.concat(non_empty, ignore_index=True))
            if non_empty
            else normalize_namechange(None)
        )
        self.store.write(merged)

        if current_meta is None or end > current_meta:
            rt.meta.update_last_date(self.spec.name, end)

        logger.info(
            f"{self.spec.name}: done mode={mode} fetched={fetched_rows} total={len(merged)}"
        )
        rt.notifier.send(
            f"{self.spec.name} 同步完成\n"
            f"模式：{mode}｜ann_date：{start} ~ {end}\n"
            f"拉取 {fetched_rows} 条｜合并后共 {len(merged)} 条"
        )
