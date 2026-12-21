"""Unit tests for financial statement fetcher, rate limiter, checkpointing, and incremental sync."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow.parquet as pq
import pytest

from zer0share.financial import (
    DisclosureDateStore,
    FinancialCheckpointStore,
    FinancialFetcher,
    FinancialStatementStore,
    SlidingWindowRateLimiter,
    call_with_retry,
    merge_raw_financial_frames,
    write_parquet_atomic,
)
from zer0share.financial_schema import (
    BALANCE_SHEET_COLS,
    CASHFLOW_COLS,
    DISCLOSURE_DATE_COLS,
    INCOME_COLS,
)
from zer0share.sync.financial import (
    load_stock_universe,
    recent_report_periods,
    sync_disclosure_dates,
    sync_financial_statements,
)


def _income_row(
    ts_code="000001.SZ",
    end_date="20241231",
    ann_date="20250315",
    f_ann_date="20250315",
    update_flag="0",
    revenue=100.0,
    report_type="1",
):
    row = {c: None for c in INCOME_COLS}
    row.update({
        "ts_code": ts_code,
        "end_date": end_date,
        "ann_date": ann_date,
        "f_ann_date": f_ann_date,
        "report_type": report_type,
        "update_flag": update_flag,
        "revenue": revenue,
        "total_revenue": revenue,
    })
    return row


def test_rate_limiter_enforces_spacing():
    limiter = SlidingWindowRateLimiter(max_calls_per_minute=60, window_seconds=60.0)
    sleeps: list[float] = []
    clock = [100.0]

    def fake_monotonic():
        return clock[0]

    def fake_sleep(s):
        sleeps.append(s)
        clock[0] += s

    with (
        patch("zer0share.financial.time.monotonic", side_effect=fake_monotonic),
        patch("zer0share.financial.time.sleep", side_effect=fake_sleep),
    ):
        assert limiter.acquire() == 0.0
        slept = limiter.acquire()
        assert slept == pytest.approx(1.0)
        assert sleeps == [pytest.approx(1.0)]


def test_call_with_retry_handles_rate_limit_and_fails_fast_on_non_retryable():
    sleeps: list[float] = []
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("Tushare code=40203: 每分钟最多访问该接口80次")
        return "ok"

    assert call_with_retry(flaky, label="test", retry_delays=(5.0, 15.0), sleep_fn=sleeps.append) == "ok"
    assert sleeps == [30.0]

    def fatal():
        raise ValueError("bad params")

    with pytest.raises(ValueError, match="bad params"):
        call_with_retry(fatal, label="fatal", retry_delays=(1.0,), sleep_fn=sleeps.append)


def test_fetcher_forbids_vip_and_uses_explicit_fields():
    pro = MagicMock()
    pro.query.return_value = pd.DataFrame([_income_row()])
    fetcher = FinancialFetcher(pro, rate_limiter=SlidingWindowRateLimiter(6000))

    with pytest.raises(ValueError, match="Forbidden"):
        fetcher._query("income_vip", fields="ts_code")

    df = fetcher.fetch_statement("income", "000001.SZ", start_date="20240101", end_date="20250601")
    assert len(df) == 1
    args, kwargs = pro.query.call_args
    assert args[0] == "income"
    assert "rd_exp" in kwargs["fields"].split(",")
    assert "credit_impa_loss" in kwargs["fields"].split(",")
    assert "update_flag" in kwargs["fields"].split(",")
    assert kwargs["report_type"] == "1"


def test_fetcher_splits_window_when_statement_hits_row_limit():
    pro = MagicMock()
    # First call (20240101~20240103) returns 2 rows (hits row_limit=2), forcing split.
    pro.query.side_effect = [
        pd.DataFrame([_income_row(ann_date="20240101"), _income_row(ann_date="20240103")]),
        pd.DataFrame([_income_row(ann_date="20240101")]),  # 20240101~20240102
        pd.DataFrame([_income_row(ann_date="20240103")]),  # 20240103~20240103
    ]
    fetcher = FinancialFetcher(pro, rate_limiter=SlidingWindowRateLimiter(6000), row_limit=2)
    df = fetcher.fetch_statement("income", "000001.SZ", start_date="20240101", end_date="20240103")
    assert len(df) == 2
    assert pro.query.call_count == 3


def test_disclosure_date_paginates_and_requests_modify_date():
    page1 = pd.DataFrame([
        {
            "ts_code": f"{i:06d}.SZ",
            "ann_date": "20250101",
            "end_date": "20241231",
            "pre_date": "20250315",
            "actual_date": "20250315",
            "modify_date": None,
        }
        for i in range(2)
    ])
    page2 = pd.DataFrame([
        {
            "ts_code": "000003.SZ",
            "ann_date": "20250101",
            "end_date": "20241231",
            "pre_date": "20250320",
            "actual_date": "20250320",
            "modify_date": "20250401",
        }
    ])
    pro = MagicMock()
    pro.query.side_effect = [page1, page2]
    fetcher = FinancialFetcher(
        pro,
        rate_limiter=SlidingWindowRateLimiter(6000),
        disclosure_page_size=2,
    )
    df = fetcher.fetch_disclosure_date("20241231")
    assert len(df) == 3
    assert "modify_date" in pro.query.call_args.kwargs["fields"].split(",")
    assert pro.query.call_args_list[1].kwargs["offset"] == 2
    assert list(df.columns) == list(DISCLOSURE_DATE_COLS)


def test_merge_preserves_all_update_flag_versions():
    old = pd.DataFrame([_income_row(update_flag="0", revenue=100.0)])
    new = pd.DataFrame([
        _income_row(update_flag="0", revenue=100.0),
        _income_row(update_flag="1", f_ann_date="20250420", revenue=105.0),
    ])
    merged = merge_raw_financial_frames("income", old, new)
    assert len(merged) == 2
    assert merged["update_flag"].tolist() == ["0", "1"]
    assert merged["revenue"].tolist() == [100.0, 105.0]


def test_empty_statement_writes_typed_schema_and_atomic_write_preserves_prior(tmp_path: Path):
    store = FinancialStatementStore(tmp_path / "income", "income")
    assert store.write("000001.SZ", pd.DataFrame()) == 0
    empty_table = pq.read_table(store.path_for("000001.SZ"))
    assert empty_table.num_rows == 0
    assert empty_table.column_names == list(INCOME_COLS)

    # Atomic write failure leaves previous file intact.
    store.write("000001.SZ", pd.DataFrame([_income_row()]))
    target = store.path_for("000001.SZ")
    prior = target.read_bytes()
    with patch("zer0share.financial.pq.write_table", side_effect=OSError("disk full")):
        with pytest.raises(OSError):
            write_parquet_atomic(target, empty_table)
    assert target.read_bytes() == prior
    assert not list(target.parent.glob("*.tmp"))


def test_universe_includes_L_D_P_and_supports_exclude_bj(tmp_path: Path):
    basic_dir = tmp_path / "stock" / "basic"
    basic_dir.mkdir(parents=True)
    df = pd.DataFrame([
        {"ts_code": "000001.SZ", "list_status": "L"},
        {"ts_code": "600001.SH", "list_status": "D"},
        {"ts_code": "600002.SH", "list_status": "P"},
        {"ts_code": "830001.BJ", "list_status": "L"},
        {"ts_code": "999999.SZ", "list_status": "G"},
    ])
    df.to_parquet(basic_dir / "data.parquet", index=False)

    assert load_stock_universe(tmp_path) == ["000001.SZ", "600001.SH", "600002.SH", "830001.BJ"]
    assert load_stock_universe(tmp_path, exclude_bj=True) == ["000001.SZ", "600001.SH", "600002.SH"]


def test_checkpoint_resume_skips_done_and_empty(tmp_path: Path):
    basic_dir = tmp_path / "stock" / "basic"
    basic_dir.mkdir(parents=True)
    pd.DataFrame([
        {"ts_code": "000001.SZ", "list_status": "L"},
        {"ts_code": "000002.SZ", "list_status": "D"},
    ]).to_parquet(basic_dir / "data.parquet", index=False)

    pro = MagicMock()

    def fake_query(api_name, fields="", **kwargs):
        if kwargs["ts_code"] == "000001.SZ":
            return pd.DataFrame([_income_row(ts_code="000001.SZ")])
        return pd.DataFrame()

    pro.query.side_effect = fake_query
    ckpt_path = tmp_path / "financial_meta.duckdb"
    limiter = SlidingWindowRateLimiter(6000)

    s1 = sync_financial_statements(
        data_dir=tmp_path,
        checkpoint_db_path=ckpt_path,
        pro_client=pro,
        mode="full",
        tables=("income",),
        start_date="20240101",
        end_date="20250601",
        rate_limiter=limiter,
    )
    assert s1.done == {"income": 1}
    assert s1.empty == {"income": 1}
    assert pro.query.call_count == 2

    # Second run must skip both done and empty with zero API calls.
    pro.query.reset_mock()
    s2 = sync_financial_statements(
        data_dir=tmp_path,
        checkpoint_db_path=ckpt_path,
        pro_client=pro,
        mode="full",
        tables=("income",),
        start_date="20240101",
        end_date="20250601",
        rate_limiter=limiter,
    )
    assert s2.skipped == {"income": 2}
    assert pro.query.call_count == 0


def test_incremental_uses_disclosure_actual_modify_and_diff(tmp_path: Path):
    store = DisclosureDateStore(tmp_path / "stock" / "disclosure_date")
    store.write(
        "20241231",
        pd.DataFrame([
            {
                "ts_code": "000001.SZ",
                "ann_date": "20250101",
                "end_date": "20241231",
                "pre_date": "20250315",
                "actual_date": "20250315",
                "modify_date": None,
            },
            {
                "ts_code": "000002.SZ",
                "ann_date": "20250101",
                "end_date": "20241231",
                "pre_date": "20250315",
                "actual_date": "20250315",
                "modify_date": None,
            },
        ]),
    )
    pro = MagicMock()
    pro.query.return_value = pd.DataFrame([
        {
            "ts_code": "000001.SZ",
            "ann_date": "20250101",
            "end_date": "20241231",
            "pre_date": "20250315",
            "actual_date": "20250315",
            "modify_date": None,
        },
        {
            "ts_code": "000002.SZ",
            "ann_date": "20250101",
            "end_date": "20241231",
            "pre_date": "20250315",
            "actual_date": "20250315",
            "modify_date": "20250601",  # modified within lookback window
        },
        {
            "ts_code": "000003.SZ",
            "ann_date": "20250101",
            "end_date": "20241231",
            "pre_date": "20250401",
            "actual_date": "20250401",  # new row diff
            "modify_date": None,
        },
    ])
    fetcher = FinancialFetcher(pro, rate_limiter=SlidingWindowRateLimiter(6000))
    with FinancialCheckpointStore(tmp_path / "financial_meta.duckdb") as ckpt:
        changed = sync_disclosure_dates(
            fetcher,
            store,
            ckpt,
            ["20241231"],
            as_of_date="20250610",
            lookback_days=30,
        )
    assert changed == ["000002.SZ", "000003.SZ"]
    assert recent_report_periods("20261220", quarters=4) == [
        "20251231",
        "20260331",
        "20260630",
        "20260930",
    ]


def test_incremental_skips_already_settled_recent_filers(tmp_path: Path):
    """Avoid re-pulling April filers every single day throughout May once settled past buffer."""
    store = DisclosureDateStore(tmp_path / "stock" / "disclosure_date")
    row = {
        "ts_code": "000001.SZ",
        "ann_date": "20250101",
        "end_date": "20241231",
        "pre_date": "20250428",
        "actual_date": "20250428",
        "modify_date": None,
    }
    store.write("20241231", pd.DataFrame([row]))
    pro = MagicMock()
    pro.query.return_value = pd.DataFrame([row])
    fetcher = FinancialFetcher(pro, rate_limiter=SlidingWindowRateLimiter(6000))

    with FinancialCheckpointStore(tmp_path / "financial_meta.duckdb") as ckpt:
        # Synced on 20250430 (>= 20250428 + 2 days buffer) -> must skip on 20250515
        skipped = sync_disclosure_dates(
            fetcher,
            store,
            ckpt,
            ["20241231"],
            as_of_date="20250515",
            lookback_days=30,
            reconcile_buffer_days=2,
            last_synced_dates={"000001.SZ": "20250430"},
        )
        assert skipped == []

        # Synced only on 20250429 (< 20250428 + 2 days buffer) -> must re-pull once
        selected = sync_disclosure_dates(
            fetcher,
            store,
            ckpt,
            ["20241231"],
            as_of_date="20250515",
            lookback_days=30,
            reconcile_buffer_days=2,
            last_synced_dates={"000001.SZ": "20250429"},
        )
        assert selected == ["000001.SZ"]


def test_discover_updated_codes_by_date_uses_actual_and_modify_and_respects_settled():
    from zer0share.sync.financial import discover_updated_codes_by_date

    pro = MagicMock()

    def fake_query(api_name, fields="", **kwargs):
        assert api_name == "disclosure_date"
        if kwargs.get("actual_date") == "20261220":
            return pd.DataFrame([
                {"ts_code": "000001.SZ", "ann_date": "20261220", "end_date": "20260930", "pre_date": None, "actual_date": "20261220", "modify_date": None},
            ])
        if kwargs.get("modify_date") == "20261219":
            return pd.DataFrame([
                # Historical restatement of 2023 annual report caught automatically!
                {"ts_code": "600519.SH", "ann_date": "20240101", "end_date": "20231231", "pre_date": None, "actual_date": "20240402", "modify_date": "20261219"},
                # Already settled after 20261219 + 2 days buffer -> skip
                {"ts_code": "000858.SZ", "ann_date": "20240101", "end_date": "20231231", "pre_date": None, "actual_date": "20240402", "modify_date": "20261219"},
            ])
        return pd.DataFrame()

    pro.query.side_effect = fake_query
    fetcher = FinancialFetcher(pro, rate_limiter=SlidingWindowRateLimiter(6000))
    codes = discover_updated_codes_by_date(
        fetcher,
        as_of_date="20261220",
        lookback_days=3,
        reconcile_buffer_days=2,
        last_synced_dates={"000858.SZ": "20261221", "000001.SZ": "20261210"},
    )
    assert codes == ["000001.SZ", "600519.SH"]
    assert pro.query.call_count == 6  # 3 days * (actual_date, modify_date)


def test_incremental_gap_warning_triggers_above_20_days():
    from zer0share.sync.financial import check_incremental_gap

    assert check_incremental_gap(None, "20261221", 20) is None
    assert check_incremental_gap("20261201", "20261221", 20) is None  # exactly 20 days -> no warning
    warn = check_incremental_gap("20261125", "20261221", 20)  # 26 days -> warning
    assert warn is not None
    assert "26 天" in warn
    assert "--lookback-days 28" in warn
