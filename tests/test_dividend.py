from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from zer0share.api import LocalPro
from zer0share.catalog import DIVIDEND_SPEC
from zer0share.fetcher import TushareFetcher
from zer0share.schema import DIVIDEND_COLS
from zer0share.sync.dividend import DividendStore, DividendSyncJob

from tests.test_jobs import _make_runtime


def _frame(date="20240102", count=1):
    frame = pd.DataFrame({column: [None] * count for column in DIVIDEND_COLS})
    frame["ts_code"] = [f"{600000 + i}.SH" for i in range(count)]
    frame["ex_date"] = date
    frame["ann_date"] = "20231201"
    frame["record_date"] = "20231229"
    frame["imp_ann_date"] = "20231225"
    frame["div_proc"] = "实施"
    frame["cash_div_tax"] = 1.0
    frame["pay_date"] = date
    return frame


def test_fetch_dividend_paginates_and_preserves_event_fields():
    fetcher = TushareFetcher("test-token")
    fetcher._pro = MagicMock()
    fetcher._pro.dividend.side_effect = [_frame(count=2000), _frame(count=1)]
    result = fetcher.fetch_dividend("20240102")
    assert len(result) == 2000  # The repeated row is deduplicated after complete pagination.
    assert fetcher._pro.dividend.call_args.kwargs["offset"] == 2000
    assert list(result) == DIVIDEND_COLS


def test_fetch_dividend_refuses_ignored_pagination_or_date():
    fetcher = TushareFetcher("test-token")
    fetcher._pro = MagicMock()
    fetcher._pro.dividend.return_value = _frame(count=2000)
    with pytest.raises(ValueError, match="pagination"):
        fetcher.fetch_dividend("20240102")
    fetcher._pro.dividend.return_value = _frame("20240103")
    with pytest.raises(ValueError, match="ex_date"):
        fetcher.fetch_dividend("20240102")


def test_empty_dividend_day_is_written_and_can_be_verified(tmp_path):
    rt, meta = _make_runtime(tmp_path)
    store = DividendStore(tmp_path / "stock" / "dividend")
    job = DividendSyncJob("dividend", DIVIDEND_SPEC,
                          MagicMock(return_value=pd.DataFrame(columns=DIVIDEND_COLS)),
                          store, write_empty=True)
    with patch("zer0share.sync._jobs.time.sleep"):
        job.run(rt, "20240102", "20240102")
    assert store.exists("20240102")
    assert LocalPro(tmp_path).dividend(ex_date="20240102", require_complete=True).empty
    meta.close()


def test_local_dividend_filters_fields_and_reports_missing_partitions(tmp_path):
    rt, meta = _make_runtime(tmp_path)
    DividendStore(tmp_path / "stock" / "dividend").write("20240102", _frame())
    pro = LocalPro(tmp_path)
    frame = pro.dividend(ts_code="600000.SH", ex_date="20240102",
                         fields="ts_code,imp_ann_date,cash_div_tax", require_complete=True)
    assert frame.cash_div_tax.iloc[0] == 1
    assert frame.imp_ann_date.iloc[0] == "20231225"
    with pytest.raises(FileNotFoundError, match="not synchronized"):
        pro.dividend(start_date="20240102", end_date="20240104", require_complete=True)
    with pytest.raises(ValueError, match="invalid date"):
        pro.dividend(ex_date="2024/01/02")
    meta.close()


def test_incremental_dividend_refreshes_recent_pay_date_corrections(tmp_path):
    rt, meta = _make_runtime(tmp_path)
    meta.update_last_date("dividend", "20240102")
    store = DividendStore(tmp_path / "stock" / "dividend")
    store.write("20240102", _frame())
    fresh = _frame().assign(pay_date="20240104")
    fetch = MagicMock(return_value=fresh)
    job = DividendSyncJob("dividend", DIVIDEND_SPEC, fetch, store, write_empty=True)
    with patch("zer0share.sync._jobs.time.sleep"):
        job.run(rt)
    assert fetch.call_count == 1
    assert store.read("20240102").pay_date.iloc[0] == "20240104"
    assert store.refresh_from is None
    meta.close()


def test_failed_dividend_write_keeps_previous_partition(tmp_path):
    store = DividendStore(tmp_path / "dividend")
    store.write("20240102", _frame())
    target = Path(tmp_path / "dividend" / "date=20240102" / "data.parquet")
    prior = target.read_bytes()
    with patch("zer0share.sync.dividend.pq.write_table", side_effect=OSError("disk failure")):
        with pytest.raises(OSError):
            store.write("20240102", _frame().assign(cash_div_tax=2))
    assert target.read_bytes() == prior
    assert not list(target.parent.glob("*.tmp"))


def test_dividend_complete_guard_rejects_internal_calendar_holes(tmp_path):
    from zer0share.query.calendar import trade_cal

    rt, meta = _make_runtime(tmp_path)
    pro = LocalPro(tmp_path)
    calendar = trade_cal(pro._ctx)
    calendar = calendar.loc[calendar.cal_date.ne("20240103")]
    with patch("zer0share.query.calendar.trade_cal", return_value=calendar):
        with pytest.raises(FileNotFoundError, match="calendar does not cover"):
            pro.dividend(start_date="20240102", end_date="20240104", require_complete=True)
    meta.close()
