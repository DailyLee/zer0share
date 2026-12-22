from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from tests.test_jobs import _make_runtime
from zer0share.api import LocalPro
from zer0share.catalog import NAMECHANGE_SPEC
from zer0share.cli import cli
from zer0share.fetcher import NAMECHANGE_PAGE_LIMIT, TushareFetcher
from zer0share.schema import NAMECHANGE_COLS
from zer0share.sync.namechange import (
    NamechangeStore,
    NamechangeSyncJob,
    normalize_namechange,
    year_ranges,
)


def _frame(rows: list[tuple[str, str, str, str | None, str, str]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=NAMECHANGE_COLS)


def test_year_ranges_splits_multi_year_and_cross_year_windows():
    assert year_ranges("20231116", "20240115") == [
        ("20231116", "20231231"),
        ("20240101", "20240115"),
    ]
    assert year_ranges("20240301", "20240331") == [("20240301", "20240331")]
    with pytest.raises(ValueError, match="after end_date"):
        year_ranges("20240201", "20240101")


def test_normalize_namechange_dedups_and_sorts_canonically():
    df = _frame([
        ("300742.SZ", "越博退", "20240701", None, "20240621", "退市整理期"),
        ("002089.SZ", "新海退", "20240326", None, "20240319", "退市整理期"),
        ("002089.SZ", "新海退", "20240326", "20240417", "20240319", "退市整理期"),
        ("002089.SZ", "*ST新海", "20230118", "20240325", "20230117", "从ST变为*ST"),
    ])
    result = normalize_namechange(df)
    assert list(result.columns) == NAMECHANGE_COLS
    assert result[["ts_code", "start_date", "end_date"]].to_dict("records") == [
        {"ts_code": "002089.SZ", "start_date": "20230118", "end_date": "20240325"},
        {"ts_code": "002089.SZ", "start_date": "20240326", "end_date": "20240417"},
        {"ts_code": "300742.SZ", "start_date": "20240701", "end_date": None},
    ]


def test_fetch_namechange_rejects_page_limit_hit():
    fetcher = TushareFetcher("test-token")
    fetcher._pro = MagicMock()
    rows = [
        (f"{i:06d}.SZ", "测试", "20240102", None, "20240101", "其他")
        for i in range(NAMECHANGE_PAGE_LIMIT)
    ]
    fetcher._pro.namechange.return_value = _frame(rows)

    with pytest.raises(ValueError, match="page limit"):
        fetcher.fetch_namechange("20240101", "20241231")


def test_fetch_namechange_uses_ann_date_range_and_returns_expected_columns():
    fetcher = TushareFetcher("test-token")
    fetcher._pro = MagicMock()
    fetcher._pro.namechange.return_value = _frame([
        ("002089.SZ", "新海退", "20240326", None, "20240319", "退市整理期"),
    ])

    result = fetcher.fetch_namechange("20240101", "20241231", limit=100)

    fetcher._pro.namechange.assert_called_once_with(
        start_date="20240101",
        end_date="20241231",
        fields=",".join(NAMECHANGE_COLS),
        limit=100,
        offset=0,
    )
    assert list(result.columns) == NAMECHANGE_COLS
    assert len(result) == 1


def test_namechange_store_writes_all_string_schema_atomically(tmp_path):
    target = tmp_path / "stock" / "namechange" / "data.parquet"
    store = NamechangeStore(target)
    store.write(_frame([
        ("002089.SZ", "新海退", "20240326", None, "20240319", "退市整理期"),
    ]))

    schema = pq.read_schema(target)
    assert [field.name for field in schema] == NAMECHANGE_COLS
    assert all(pa.types.is_string(field.type) for field in schema)

    prior = target.read_bytes()
    with patch("zer0share.sync.namechange.pq.write_table", side_effect=OSError("disk full")):
        with pytest.raises(OSError, match="disk full"):
            store.write(_frame([
                ("300742.SZ", "越博退", "20240701", None, "20240621", "退市整理期"),
            ]))
    assert target.read_bytes() == prior
    assert not list(target.parent.glob("*.tmp"))


def test_namechange_store_empty_write_keeps_string_schema(tmp_path):
    target = tmp_path / "stock" / "namechange" / "data.parquet"
    store = NamechangeStore(target)
    store.write(pd.DataFrame(columns=NAMECHANGE_COLS))

    schema = pq.read_schema(target)
    assert [field.name for field in schema] == NAMECHANGE_COLS
    assert all(pa.types.is_string(field.type) for field in schema)
    assert store.read().empty


def test_full_sync_backfills_yearly_slices_from_1990(tmp_path):
    rt, meta = _make_runtime(tmp_path)
    rt.calendar._today_fn = lambda: "19910315"
    store = NamechangeStore(tmp_path / "stock" / "namechange" / "data.parquet")
    fetch = MagicMock(side_effect=[
        _frame([("000001.SZ", "深发展A", "19901201", None, "19901120", "其他")]),
        _frame([("600601.SH", "延中实业", "19910115", None, "19910110", "其他")]),
    ])
    job = NamechangeSyncJob("namechange", NAMECHANGE_SPEC, fetch, store)

    with patch("zer0share.sync.namechange.time.sleep") as mock_sleep:
        job.run(rt)

    assert [call.args for call in fetch.call_args_list] == [
        ("19900101", "19901231"),
        ("19910101", "19910315"),
    ]
    assert mock_sleep.call_count == 1
    assert meta.get_last_date("namechange") == "19910315"
    assert len(store.read()) == 2
    meta.close()


def test_incremental_sync_refetches_60_day_ann_date_window_and_merges(tmp_path):
    rt, meta = _make_runtime(tmp_path)
    rt.calendar._today_fn = lambda: "20240701"
    meta.update_last_date("namechange", "20240620")
    store = NamechangeStore(tmp_path / "stock" / "namechange" / "data.parquet")
    store.write(_frame([
        ("002089.SZ", "新海退", "20240326", None, "20240319", "退市整理期"),
        ("000002.SZ", "旧名", "20240510", None, "20240501", "其他"),
    ]))

    fresh = _frame([
        # Revised row within the 60-day lookback window
        ("000002.SZ", "旧名", "20240510", "20240625", "20240501", "其他"),
        # Newly announced delisting period entry
        ("300742.SZ", "越博退", "20240701", None, "20240621", "退市整理期"),
    ])
    fetch = MagicMock(return_value=fresh)
    job = NamechangeSyncJob("namechange", NAMECHANGE_SPEC, fetch, store)

    with patch("zer0share.sync.namechange.time.sleep"):
        job.run(rt)

    # 2024-06-20 minus 60 days = 2024-04-21
    fetch.assert_called_once_with("20240421", "20240701")
    result = store.read()
    assert len(result) == 3
    revised = result.loc[result["ts_code"] == "000002.SZ"].iloc[0]
    assert revised["end_date"] == "20240625"
    assert "300742.SZ" in set(result["ts_code"])
    assert meta.get_last_date("namechange") == "20240701"
    meta.close()


def test_sync_aborts_immediately_on_truncation_value_error(tmp_path):
    rt, meta = _make_runtime(tmp_path)
    rt.calendar._today_fn = lambda: "19901231"
    store = NamechangeStore(tmp_path / "stock" / "namechange" / "data.parquet")
    fetch = MagicMock(side_effect=ValueError("namechange response hit page limit"))
    job = NamechangeSyncJob("namechange", NAMECHANGE_SPEC, fetch, store)

    with patch("zer0share.sync.namechange.time.sleep") as mock_sleep:
        with pytest.raises(ValueError, match="page limit"):
            job.run(rt)

    assert fetch.call_count == 1
    mock_sleep.assert_not_called()
    assert not store.exists()
    assert meta.get_last_date("namechange") is None
    rt.notifier.send.assert_called_once()
    meta.close()


def test_local_pro_namechange_queries_by_code_ann_date_and_fields(tmp_path):
    store = NamechangeStore(tmp_path / "stock" / "namechange" / "data.parquet")
    store.write(_frame([
        ("002089.SZ", "*ST新海", "20230118", "20240325", "20230117", "从ST变为*ST"),
        ("002089.SZ", "新海退", "20240326", None, "20240319", "退市整理期"),
        ("300742.SZ", "越博退", "20240701", None, "20240621", "退市整理期"),
    ]))

    pro = LocalPro(tmp_path)
    full = pro.namechange(ts_code="002089.SZ")
    assert len(full) == 2
    assert list(full.columns) == NAMECHANGE_COLS
    assert full["start_date"].tolist() == ["20230118", "20240326"]

    filtered = pro.namechange(
        start_date="20240301",
        end_date="20240331",
        fields="ts_code,name,ann_date,change_reason",
    )
    assert filtered.to_dict("records") == [
        {
            "ts_code": "002089.SZ",
            "name": "新海退",
            "ann_date": "20240319",
            "change_reason": "退市整理期",
        }
    ]

    dispatched = pro.query("namechange", ts_code="300742.SZ", fields="ts_code,name")
    assert dispatched.to_dict("records") == [{"ts_code": "300742.SZ", "name": "越博退"}]

    with pytest.raises(ValueError, match="YYYYMMDD"):
        pro.namechange(start_date="2024-03-01")


def test_cli_sync_namechange_and_stock_group():
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False

    with patch("zer0share.cli._make_pipeline", return_value=pipeline):
        res_single = runner.invoke(cli, ["sync", "--table", "namechange"])
        assert res_single.exit_code == 0
        pipeline.run.assert_called_once_with("namechange", start_date=None, end_date=None)

        pipeline.reset_mock()
        res_stock = runner.invoke(cli, ["sync", "--stock"])
        assert res_stock.exit_code == 0
        called_tables = [call.args[0] for call in pipeline.run.call_args_list]
        assert "namechange" in called_tables
