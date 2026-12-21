"""Orchestration for full historical backfill and disclosure-driven incremental financial sync."""

from __future__ import annotations

import datetime as dt
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from loguru import logger

import zer0share.dateutil as dateutil
from zer0share.financial import (
    DEFAULT_RPM,
    DisclosureDateStore,
    FinancialCheckpointStore,
    FinancialFetcher,
    FinancialStatementStore,
    SlidingWindowRateLimiter,
    merge_raw_financial_frames,
)
from zer0share.financial_schema import FINANCIAL_TABLES

PROGRESS_INTERVAL = 20
DEFAULT_START_DATE = "20120101"
DEFAULT_LOOKBACK_DAYS = 20
DEFAULT_DISCLOSURE_QUARTERS = 6


@dataclass(frozen=True)
class FinancialSyncSummary:
    mode: str
    tables: tuple[str, ...]
    total_codes: int
    start_date: str
    end_date: str
    done: dict[str, int]
    empty: dict[str, int]
    skipped: dict[str, int]
    failed: dict[str, int]
    disclosure_periods: tuple[str, ...]
    changed_codes: int
    elapsed_seconds: float
    gap_warning: str | None = None


def check_incremental_gap(
    last_sync_date: str | None,
    as_of_date: str,
    lookback_days: int,
) -> str | None:
    """Return a warning message if more than ``lookback_days`` elapsed since ``last_sync_date``."""
    if not last_sync_date:
        return None
    gap_days = (dateutil.parse_date(as_of_date) - dateutil.parse_date(last_sync_date)).days
    if gap_days > lookback_days:
        suggested_days = gap_days + 2
        return (
            f"财报增量同步断档告警：距上次同步 ({last_sync_date}) 已过 {gap_days} 天，"
            f"超过回看窗口 {lookback_days} 天，可能遗漏中间 {gap_days - lookback_days} 天的披露或修订。"
            f"建议立即补跑：uv run python main.py sync-financial --mode incremental "
            f"--lookback-days {suggested_days}（或显式指定 --disclosure-periods <报告期> 对账）"
        )
    return None


def _format_duration(seconds: float) -> str:
    total = max(0, int(seconds))
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _estimate_eta(elapsed: float, processed: int, total: int) -> str:
    if processed <= 0 or total <= processed:
        return "00:00:00"
    return _format_duration((elapsed / processed) * (total - processed))


def default_checkpoint_db_path(db_path: Path) -> Path:
    """Keep financial checkpoints in a sibling DuckDB file to avoid locking db/meta.duckdb."""
    return db_path.parent / "financial_meta.duckdb"


def load_stock_universe(
    data_dir: Path,
    *,
    exclude_bj: bool = False,
    ts_codes: list[str] | None = None,
) -> list[str]:
    """Load full L/D/P stock codes from local stock/basic snapshot (anti-survivorship-bias)."""
    if ts_codes is not None:
        codes = sorted({c.strip() for c in ts_codes if c and c.strip()})
        if exclude_bj:
            codes = [c for c in codes if not c.endswith(".BJ")]
        return codes

    basic_path = data_dir / "stock" / "basic" / "data.parquet"
    if not basic_path.exists():
        raise FileNotFoundError(
            f"本地股票基础表不存在: {basic_path}。请先运行 `uv run python main.py sync --table basic`"
        )
    df = pq.read_table(basic_path, columns=["ts_code", "list_status"]).to_pandas()
    mask = df["list_status"].isin(["L", "D", "P"])
    codes = sorted({str(c).strip() for c in df.loc[mask, "ts_code"].dropna()})
    if exclude_bj:
        codes = [c for c in codes if not c.endswith(".BJ")]
    return codes


def recent_report_periods(as_of_date: str, quarters: int = DEFAULT_DISCLOSURE_QUARTERS) -> list[str]:
    """Return the most recent ``quarters`` standard quarter-end dates (<= as_of_date)."""
    if quarters <= 0:
        return []
    as_of = dateutil.parse_date(as_of_date)
    quarter_ends = ((12, 31), (9, 30), (6, 30), (3, 31))
    periods: list[str] = []
    year = as_of.year
    while len(periods) < quarters:
        for month, day in quarter_ends:
            cand = dt.date(year, month, day)
            if cand <= as_of:
                periods.append(cand.strftime("%Y%m%d"))
                if len(periods) >= quarters:
                    break
        year -= 1
    return sorted(periods)


def _row_keys_for_diff(df: pd.DataFrame) -> dict[str, tuple]:
    if df is None or df.empty:
        return {}
    result: dict[str, tuple] = {}
    for row in df.itertuples(index=False):
        code = getattr(row, "ts_code", None)
        if not code:
            continue
        sig = (
            getattr(row, "ann_date", None),
            getattr(row, "pre_date", None),
            getattr(row, "actual_date", None),
            getattr(row, "modify_date", None),
        )
        result[str(code)] = sig
    return result


def sync_disclosure_dates(
    fetcher: FinancialFetcher,
    store: DisclosureDateStore,
    checkpoint: FinancialCheckpointStore,
    periods: list[str],
    *,
    as_of_date: str,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    reconcile_buffer_days: int = 2,
    last_synced_dates: dict[str, str] | None = None,
    universe_set: set[str] | None = None,
) -> list[str]:
    """Sync ``disclosure_date`` for given report periods and return stocks needing a refresh.

    A stock is selected if:
    - its disclosure row is new or changed relative to the previous local snapshot; OR
    - ``actual_date`` or ``modify_date`` falls within ``[as_of_date - lookback_days, as_of_date]``
      AND it has NOT already been synced on/after ``max(actual_date, modify_date) + reconcile_buffer_days``.
      This avoids re-pulling 5,000+ April filers every single day throughout May while still
      giving Tushare a buffer window for late ingestion.
    """
    cutoff = dateutil.add_days(as_of_date, -lookback_days)
    synced_map = last_synced_dates or {}
    changed: set[str] = set()
    skipped_already_settled = 0

    for end_date in periods:
        prior = store.read(end_date)
        prior_map = _row_keys_for_diff(prior)

        fresh = fetcher.fetch_disclosure_date(end_date)
        written = store.write(end_date, fresh)
        checkpoint.mark_disclosure_synced(end_date, written)

        fresh_map = _row_keys_for_diff(fresh)
        period_changed = 0
        for code, sig in fresh_map.items():
            if universe_set is not None and code not in universe_set:
                continue
            actual_date = sig[2]
            modify_date = sig[3]
            is_recent_actual = actual_date is not None and cutoff <= actual_date <= as_of_date
            is_recent_modify = modify_date is not None and cutoff <= modify_date <= as_of_date
            is_diff = prior_map.get(code) != sig
            if is_diff:
                changed.add(code)
                period_changed += 1
            elif is_recent_actual or is_recent_modify:
                event_candidates = [d for d in (actual_date, modify_date) if d is not None]
                event_date = max(event_candidates)
                settle_date = dateutil.add_days(event_date, reconcile_buffer_days)
                last_sync = synced_map.get(code)
                if last_sync is not None and last_sync >= settle_date:
                    skipped_already_settled += 1
                    continue
                changed.add(code)
                period_changed += 1

        logger.info(
            f"disclosure_date {end_date}: fetched={written}, "
            f"selected={period_changed}, skipped_settled={skipped_already_settled} (cutoff={cutoff})"
        )

    return sorted(changed)


def discover_updated_codes_by_date(
    fetcher: FinancialFetcher,
    *,
    as_of_date: str,
    lookback_days: int = 3,
    reconcile_buffer_days: int = 2,
    last_synced_dates: dict[str, str] | None = None,
    universe_set: set[str] | None = None,
) -> list[str]:
    """Fast daily discovery via disclosure_date(actual_date=...) and disclosure_date(modify_date=...).

    For a 3-day window this issues only ~6 tiny API calls (instead of 18 calls / 33,000 rows
    across 6 full report periods) AND catches historical restatements across ALL report periods.
    """
    synced_map = last_synced_dates or {}
    changed: set[str] = set()
    skipped_settled = 0

    cur = dateutil.add_days(as_of_date, -max(0, lookback_days - 1))
    dates: list[str] = []
    while cur <= as_of_date:
        dates.append(cur)
        cur = dateutil.add_days(cur, 1)

    for d in dates:
        settle_date = dateutil.add_days(d, reconcile_buffer_days)
        for field_name in ("actual_date", "modify_date"):
            df = fetcher.fetch_disclosure_by_date(field_name, d)
            if df.empty:
                continue
            for code in df["ts_code"].dropna().astype(str):
                if universe_set is not None and code not in universe_set:
                    continue
                last_sync = synced_map.get(code)
                if last_sync is not None and last_sync >= settle_date:
                    skipped_settled += 1
                    continue
                changed.add(code)

    logger.info(
        f"disclosure_date by_date ({dates[0]}~{dates[-1]}): "
        f"selected={len(changed)}, skipped_settled={skipped_settled}"
    )
    return sorted(changed)


def sync_financial_statements(
    *,
    data_dir: Path,
    checkpoint_db_path: Path,
    pro_client,
    mode: str = "full",
    tables: tuple[str, ...] = FINANCIAL_TABLES,
    start_date: str = DEFAULT_START_DATE,
    end_date: str | None = None,
    rpm: int = DEFAULT_RPM,
    exclude_bj: bool = False,
    ts_codes: list[str] | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    disclosure_quarters: int = DEFAULT_DISCLOSURE_QUARTERS,
    disclosure_periods: list[str] | None = None,
    force_refresh: bool = False,
    last_sync_date: str | None = None,
    rate_limiter: SlidingWindowRateLimiter | None = None,
    checkpoint: FinancialCheckpointStore | None = None,
) -> FinancialSyncSummary:
    """Run full checkpointed backfill or disclosure-driven incremental sync for financial tables."""
    if mode not in ("full", "incremental"):
        raise ValueError(f"Unsupported mode: {mode}")
    for t in tables:
        if t not in FINANCIAL_TABLES:
            raise ValueError(f"Unsupported financial table: {t}")

    effective_end = end_date or dateutil.today()
    universe = load_stock_universe(data_dir, exclude_bj=exclude_bj, ts_codes=ts_codes)
    if not universe:
        raise ValueError("待同步股票名单为空")

    limiter = rate_limiter or SlidingWindowRateLimiter(rpm)
    fetcher = FinancialFetcher(pro_client, rate_limiter=limiter)
    disclosure_store = DisclosureDateStore(data_dir / "stock" / "disclosure_date")

    own_ckpt = checkpoint is None
    ckpt = checkpoint or FinancialCheckpointStore(checkpoint_db_path)

    started_at = time.monotonic()
    done_counts = {t: 0 for t in tables}
    empty_counts = {t: 0 for t in tables}
    skipped_counts = {t: 0 for t in tables}
    failed_counts = {t: 0 for t in tables}
    used_periods: list[str] = []
    target_codes = universe
    gap_warning: str | None = None

    try:
        if mode == "incremental":
            effective_last = last_sync_date or ckpt.get_latest_sync_date()
            if not disclosure_periods:
                gap_warning = check_incremental_gap(effective_last, effective_end, lookback_days)
                if gap_warning is not None:
                    logger.warning(gap_warning)
            last_synced_dates = None if force_refresh else ckpt.get_last_synced_dates(tables)
            universe_set = set(universe) if ts_codes is not None or exclude_bj else None
            if disclosure_periods:
                used_periods = sorted(set(disclosure_periods))
                target_codes = sync_disclosure_dates(
                    fetcher,
                    disclosure_store,
                    ckpt,
                    used_periods,
                    as_of_date=effective_end,
                    lookback_days=lookback_days,
                    last_synced_dates=last_synced_dates,
                    universe_set=universe_set,
                )
            else:
                # Default fast path: query disclosure_date by actual_date & modify_date for recent days.
                used_periods = []
                recent_days = max(lookback_days, 1)
                target_codes = discover_updated_codes_by_date(
                    fetcher,
                    as_of_date=effective_end,
                    lookback_days=recent_days,
                    last_synced_dates=last_synced_dates,
                    universe_set=universe_set,
                )
            if not target_codes:
                elapsed = time.monotonic() - started_at
                logger.info("financial incremental: 无近期新增/变更披露的股票，跳过三大表拉取")
                return FinancialSyncSummary(
                    mode=mode,
                    tables=tables,
                    total_codes=len(universe),
                    start_date=start_date,
                    end_date=effective_end,
                    done=done_counts,
                    empty=empty_counts,
                    skipped=skipped_counts,
                    failed=failed_counts,
                    disclosure_periods=tuple(used_periods),
                    changed_codes=0,
                    elapsed_seconds=elapsed,
                    gap_warning=gap_warning,
                )
            logger.info(
                f"financial incremental: {len(target_codes)} 只股票需定向重拉三大表 "
                f"(periods={used_periods}, lookback_days={lookback_days})"
            )

        logger.info(
            f"financial sync start: mode={mode} tables={list(tables)} "
            f"codes={len(target_codes)} range={start_date}~{effective_end} "
            f"rpm={limiter.max_calls_per_minute} force_refresh={force_refresh}"
        )

        # In full mode with checkpoint resume, skip already completed (done/empty) codes.
        completed_by_table = {
            t: (set() if (mode == "incremental" or force_refresh) else ckpt.get_completed_codes(t))
            for t in tables
        }

        total_tasks = len(target_codes) * len(tables)
        processed = 0

        for idx, ts_code in enumerate(target_codes, start=1):
            for table_name in tables:
                if ts_code in completed_by_table[table_name]:
                    skipped_counts[table_name] += 1
                    processed += 1
                    continue

                store = FinancialStatementStore(data_dir / "stock" / table_name, table_name)
                try:
                    incoming = fetcher.fetch_statement(
                        table_name,
                        ts_code,
                        start_date=start_date,
                        end_date=effective_end,
                        report_type="1",
                    )
                    # Preserve historical update_flag versions if we already have local rows.
                    existing = store.read(ts_code) if store.exists(ts_code) else pd.DataFrame()
                    merged = merge_raw_financial_frames(table_name, existing, incoming)
                    row_count = store.write(ts_code, merged)
                    status = "done" if row_count > 0 else "empty"
                    ckpt.mark_status(
                        table_name,
                        ts_code,
                        status=status,
                        row_count=row_count,
                        start_date=start_date,
                        end_date=effective_end,
                    )
                    if status == "done":
                        done_counts[table_name] += 1
                    else:
                        empty_counts[table_name] += 1
                except Exception as exc:
                    failed_counts[table_name] += 1
                    ckpt.mark_status(
                        table_name,
                        ts_code,
                        status="failed",
                        row_count=0,
                        start_date=start_date,
                        end_date=effective_end,
                        error_msg=str(exc)[:1000],
                    )
                    logger.error(f"{table_name} {ts_code} failed: {exc}")
                finally:
                    processed += 1

            if idx % PROGRESS_INTERVAL == 0 or idx == len(target_codes):
                elapsed = time.monotonic() - started_at
                pct = processed / total_tasks * 100.0 if total_tasks else 100.0
                logger.info(
                    f"financial sync progress: stocks={idx}/{len(target_codes)} "
                    f"tasks={processed}/{total_tasks} ({pct:.1f}%) "
                    f"done={sum(done_counts.values())} empty={sum(empty_counts.values())} "
                    f"skipped={sum(skipped_counts.values())} failed={sum(failed_counts.values())} "
                    f"elapsed={_format_duration(elapsed)} eta={_estimate_eta(elapsed, processed, total_tasks)}"
                )

        elapsed = time.monotonic() - started_at
        return FinancialSyncSummary(
            mode=mode,
            tables=tables,
            total_codes=len(universe),
            start_date=start_date,
            end_date=effective_end,
            done=done_counts,
            empty=empty_counts,
            skipped=skipped_counts,
            failed=failed_counts,
            disclosure_periods=tuple(used_periods),
            changed_codes=len(target_codes),
            elapsed_seconds=elapsed,
            gap_warning=gap_warning,
        )
    finally:
        if own_ckpt:
            ckpt.close()


from zer0share.sync._jobs import SyncJob


class FinancialPitSyncJob(SyncJob):
    """Daily incremental sync for income/balancesheet/cashflow + PIT long table rebuild."""

    table_name = "financial_pit"
    supports_date_range = True

    def __init__(
        self,
        *,
        data_dir: Path,
        db_path: Path,
        fetcher,
        start_date: str = "20110101",
        lookback_days: int = 20,
        disclosure_quarters: int = DEFAULT_DISCLOSURE_QUARTERS,
        rpm: int = DEFAULT_RPM,
        min_year: int = 2011,
        max_year: int = 2026,
    ):
        self._data_dir = Path(data_dir)
        self._db_path = Path(db_path)
        self._fetcher = fetcher
        self._start_date = start_date
        self._lookback_days = lookback_days
        self._disclosure_quarters = disclosure_quarters
        self._rpm = rpm
        self._min_year = min_year
        self._max_year = max_year

    def run(
        self,
        rt,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> None:
        today = rt.calendar.today()
        last = rt.meta.get_last_date(self.table_name)
        if start_date is None and last is not None and last >= today:
            logger.info(f"{self.table_name}: 已是最新 (last={last})")
            return

        eff_start = start_date or self._start_date
        eff_end = end_date or today
        summary = sync_financial_statements(
            data_dir=self._data_dir,
            checkpoint_db_path=default_checkpoint_db_path(self._db_path),
            pro_client=self._fetcher._pro,
            mode="incremental",
            tables=FINANCIAL_TABLES,
            start_date=eff_start,
            end_date=eff_end,
            rpm=self._rpm,
            lookback_days=self._lookback_days,
            disclosure_quarters=self._disclosure_quarters,
            last_sync_date=last,
        )
        if summary.gap_warning is not None:
            rt.notifier.send(summary.gap_warning)
        total_failed = sum(summary.failed.values())
        if total_failed > 0:
            msg = (
                f"{self.table_name} 增量同步存在失败\n"
                f"failed={summary.failed}｜changed={summary.changed_codes}"
            )
            rt.notifier.send(msg)
            raise RuntimeError(msg)

        pit_path = self._data_dir / "stock" / "financial_pit" / "values.parquet"
        rebuilt = False
        audit_line = "PIT 长表未重建（无新增变更）"
        if sum(summary.done.values()) > 0 or not pit_path.exists():
            from zer0share.financial_pit import build_financial_pit

            audit = build_financial_pit(
                self._data_dir,
                output_path=pit_path,
                min_year=self._min_year,
                max_year=self._max_year,
            )
            rebuilt = True
            audit_line = (
                f"PIT 重建完成：{audit['total_rows']:,} 行 / {audit['covered_stocks']} 股"
                f"（异常 {audit.get('anomalies_total', 0)} 条）"
            )

        rt.meta.update_last_date(self.table_name, eff_end)
        rt.notifier.send(
            f"{self.table_name} 同步完成\n"
            f"变更股票：{summary.changed_codes}｜done={summary.done}｜empty={summary.empty}\n"
            f"{audit_line}"
        )
        logger.info(
            f"{self.table_name}: done changed={summary.changed_codes} "
            f"rebuilt={rebuilt} elapsed={_format_duration(summary.elapsed_seconds)}"
        )


def build_jobs(cfg, fetcher) -> list[SyncJob]:
    return [
        FinancialPitSyncJob(
            data_dir=cfg.data_dir,
            db_path=cfg.db_path,
            fetcher=fetcher,
        )
    ]
