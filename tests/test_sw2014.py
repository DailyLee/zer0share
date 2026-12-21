from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
from click.testing import CliRunner
from zer0share.api import LocalPro
from zer0share.cli import cli
from zer0share.schema import SW_MEMBER_COLS
from zer0share.storage import SnapshotStore
from zer0share.sw2014 import fetch_members
from zer0share.sync.sw2014 import Sw2014MemberSyncJob


def client_fixture():
    client = MagicMock()
    tax = {
        "L1": ["801020.SI", "210000", "Mining", "0"],
        "L2": ["801021.SI", "210100", "Oil", "210000"],
        "L3": ["850211.SI", "210101", "Extraction", "210100"],
    }
    client.index_classify.side_effect = lambda **kw: pd.DataFrame(
        [tax[kw["level"]]],
        columns=["index_code", "industry_code", "industry_name", "parent_code"],
    )
    client.index_member.return_value = pd.DataFrame({
        "index_code": ["850211.SI"], "con_code": ["600001.SH"],
        "con_name": ["Example"], "in_date": ["20100101"],
        "out_date": ["20211213"], "is_new": ["N"],
    })
    return client


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr("zer0share.sw2014.time.sleep", lambda _: None)


def test_legacy_members_are_resolved_through_sw2014_hierarchy():
    client = client_fixture()
    frame = fetch_members(client)
    assert frame.columns.tolist() == SW_MEMBER_COLS
    assert frame.iloc[0][["l1_code", "l2_code", "l3_code"]].tolist() == [
        "801020.SI", "801021.SI", "850211.SI",
    ]
    assert frame.ts_code.tolist() == ["600001.SH"]
    assert frame.attrs["source"]["classification"] == "SW2014"
    assert client.index_member_all.call_count == 0
    assert [c.kwargs["is_new"] for c in client.index_member.call_args_list] == ["Y", "N"]
    assert all(c.kwargs["src"] == "SW2014" for c in client.index_classify.call_args_list)


def test_members_paginate_and_reject_a_repeated_full_page(monkeypatch):
    monkeypatch.setattr("zer0share.sw2014.PAGE_SIZE", 1)
    client = client_fixture()
    row = client.index_member.return_value
    client.index_member.side_effect = [row, row.iloc[:0], row.iloc[:0]]
    assert len(fetch_members(client)) == 1
    assert [c.kwargs["offset"] for c in client.index_member.call_args_list] == [0, 1, 0]
    client = client_fixture()
    with pytest.raises(ValueError, match="repeated"):
        fetch_members(client)


@pytest.mark.parametrize("kind", ["empty", "parent", "industry", "dates"])
def test_invalid_fetch_never_returns_success(kind):
    client = client_fixture()
    if kind == "empty":
        client.index_member.return_value = client.index_member.return_value.iloc[:0]
    elif kind == "parent":
        original = client.index_classify.side_effect
        client.index_classify.side_effect = lambda **kw: original(**kw).assign(
            parent_code="missing"
        )
    elif kind == "industry":
        client.index_member.return_value["index_code"] = "850999.SI"
    else:
        client.index_member.return_value["out_date"] = "20090101"
    with pytest.raises(ValueError):
        fetch_members(client)


def test_empty_leaf_is_recorded_without_fabricated_members():
    client = client_fixture()
    original = client.index_classify.side_effect

    def classify(**kw):
        frame = original(**kw)
        if kw["level"] == "L3":
            frame = pd.concat([frame, frame.assign(index_code="850212.SI", industry_code="210102")])
        return frame

    row = client.index_member.return_value
    client.index_classify.side_effect = classify
    client.index_member.side_effect = lambda **kw: (
        row if kw["index_code"] == "850211.SI" else row.iloc[:0]
    )
    frame = fetch_members(client)
    assert frame.attrs["source"]["empty_l3_codes"] == ["850212.SI"]


def test_rate_limit_retries_but_other_api_errors_fail():
    client = client_fixture()
    row = client.index_member.return_value
    client.index_member.side_effect = [RuntimeError("code=40203"), row, row]
    assert len(fetch_members(client)) == 1
    client = client_fixture()
    client.index_member.side_effect = RuntimeError("permission denied")
    with pytest.raises(RuntimeError, match="permission"):
        fetch_members(client)
    assert client.index_member.call_count == 1


def test_raw_pages_and_invalid_intervals_are_preserved_separately(tmp_path):
    client = client_fixture()
    row = client.index_member.return_value
    bad = row.assign(con_code="600003.SH", out_date="20100101")
    client.index_member.return_value = pd.concat([row, bad], ignore_index=True)
    staging = tmp_path / "download"
    result = fetch_members(client, staging_dir=staging)
    assert result.ts_code.tolist() == ["600001.SH"]
    assert result.attrs["source"]["raw_rows"] == 4
    assert result.attrs["source"]["rejected_interval_rows"] == 1
    assert len(pd.read_parquet(staging / "raw-members.parquet")) == 4
    rejected = pd.read_parquet(staging / "rejected-intervals.parquet")
    assert rejected.ts_code.tolist() == ["600003.SH"]
    assert rejected.out_date.tolist() == ["20100101"]


def test_failed_download_retains_already_fetched_pages(tmp_path):
    client = client_fixture()
    row = client.index_member.return_value
    client.index_member.side_effect = [row, RuntimeError("permission denied")]
    staging = tmp_path / "download"
    with pytest.raises(RuntimeError, match="permission"):
        fetch_members(client, staging_dir=staging)
    assert len(pd.read_parquet(staging / "850211.SI-Y-0.parquet")) == 1
    assert not (staging / "raw-members.parquet").exists()


def test_query_src_selects_separate_snapshot_and_never_falls_back(tmp_path):
    frame = fetch_members(client_fixture())
    SnapshotStore(tmp_path / "stock/industry/sw_member/data.parquet").write(
        frame.assign(ts_code="600002.SH")
    )
    pro = LocalPro(tmp_path)
    with pytest.raises(FileNotFoundError, match="sw2014_member"):
        pro.index_member_all(src="SW2014")
    SnapshotStore(tmp_path / "stock/industry/sw2014_member/data.parquet").write(frame)
    assert pro.index_member_all(src="SW2014").ts_code.tolist() == ["600001.SH"]
    assert pro.index_member_all(src="SW2021").ts_code.tolist() == ["600002.SH"]
    assert pro.index_member_all().ts_code.tolist() == ["600002.SH"]
    with pytest.raises(ValueError, match="src"):
        pro.index_member_all(src="bad")


def test_sync_publishes_only_after_complete_fetch_and_preserves_existing(tmp_path):
    frame = fetch_members(client_fixture())
    rt = SimpleNamespace(calendar=MagicMock(), meta=MagicMock())
    rt.calendar.today.return_value = "20261030"
    directory = tmp_path / "sw2014_member"
    job = Sw2014MemberSyncJob(lambda **_: frame, directory)
    job.run(rt)
    before = (directory / "data.parquet").read_bytes()
    assert len(list(directory.glob("sync-*.json"))) == 1
    rt.meta.update_last_date.assert_called_once_with("sw2014_member", "20261030")
    job.fetch = MagicMock(side_effect=RuntimeError("network error"))
    with pytest.raises(RuntimeError, match="network"):
        job.run(rt)
    assert (directory / "data.parquet").read_bytes() == before
    with pytest.raises(ValueError, match="date range"):
        job.run(rt, "20140101")


def test_cli_exposes_explicit_sw2014_sync():
    from unittest.mock import patch

    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    with patch("zer0share.cli._make_pipeline", return_value=pipeline):
        result = CliRunner().invoke(cli, ["sync", "--table", "sw2014_member"])
    assert result.exit_code == 0, result.output
    pipeline.run.assert_called_once_with("sw2014_member", start_date=None, end_date=None)
