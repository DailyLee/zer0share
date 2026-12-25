"""Unit tests for PIT financial long table builder and invariant validation."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from zer0share.financial import FinancialStatementStore
from zer0share.financial_pit import build_financial_pit, validate_financial_pit_table
from zer0share.financial_schema import (
    BALANCE_SHEET_COLS,
    CASHFLOW_COLS,
    COMPANY_TYPE_ARROW_SCHEMA,
    FINANCIAL_PIT_ARROW_SCHEMA,
    INCOME_COLS,
    REVISION_ANOMALIES_ARROW_SCHEMA,
)


def _row(cols, **overrides):
    r = {c: None for c in cols}
    r.update(overrides)
    return r


def test_build_financial_pit_repairs_dates_assigns_revisions_and_validates(tmp_path: Path):
    # Prepare basic snapshot with 1 active + 1 delisted stock
    basic_dir = tmp_path / "stock" / "basic"
    basic_dir.mkdir(parents=True)
    pd.DataFrame([
        {"ts_code": "000001.SZ", "list_status": "L"},
        {"ts_code": "600001.SH", "list_status": "D"},
    ]).to_parquet(basic_dir / "data.parquet", index=False)

    inc_store = FinancialStatementStore(tmp_path / "stock" / "income", "income")
    bs_store = FinancialStatementStore(tmp_path / "stock" / "balancesheet", "balancesheet")
    cf_store = FinancialStatementStore(tmp_path / "stock" / "cashflow", "cashflow")

    inc_store.write(
        "000001.SZ",
        pd.DataFrame([
            # Normal initial report + restatement
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20241231", ann_date="20250315", f_ann_date="20250315", report_type="1", comp_type="2", update_flag="0", total_revenue=100.0, revenue=100.0),
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20241231", ann_date="20250315", f_ann_date="20250420", report_type="1", comp_type="2", update_flag="1", total_revenue=105.0, revenue=105.0),
            # Duplicate same key where one row has NULL and another has non-null value -> keep non-null
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20240930", ann_date="20241025", f_ann_date="20241025", report_type="1", update_flag="0", total_revenue=None, revenue=None),
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20240930", ann_date="20241025", f_ann_date="20241025", report_type="1", update_flag="0", total_revenue=75.0, revenue=75.0),
            # f_ann_date < ann_date -> repair f_ann_date = ann_date
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20240630", ann_date="20240825", f_ann_date="20240820", report_type="1", update_flag="0", total_revenue=50.0),
            # One date missing -> backfill from the other
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20240331", ann_date=None, f_ann_date="20240425", report_type="1", update_flag="0", total_revenue=25.0),
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20231231", ann_date="20240320", f_ann_date=None, report_type="1", update_flag="0", total_revenue=90.0),
            # Both dates missing -> drop
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20230930", ann_date=None, f_ann_date=None, report_type="1", update_flag="0", total_revenue=60.0),
            # ann_date before report_period -> drop
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20230630", ann_date="20230601", f_ann_date="20230601", report_type="1", update_flag="0", total_revenue=40.0),
            # Non-consolidated report_type -> ignore
            _row(INCOME_COLS, ts_code="000001.SZ", end_date="20241231", ann_date="20250315", f_ann_date="20250315", report_type="2", update_flag="0", total_revenue=999.0),
        ]),
    )
    # Empty file must be skipped gracefully
    inc_store.write("600001.SH", pd.DataFrame())
    bs_store.write(
        "600001.SH",
        pd.DataFrame([
            _row(BALANCE_SHEET_COLS, ts_code="600001.SH", end_date="20221231", ann_date="20230410", f_ann_date="20230410", report_type="1", update_flag="0", total_assets=500.0),
        ]),
    )
    cf_store.write(
        "000001.SZ",
        pd.DataFrame([
            _row(CASHFLOW_COLS, ts_code="000001.SZ", end_date="20241231", ann_date="20250315", f_ann_date="20250315", report_type="1", update_flag="0", n_cashflow_act=30.0),
        ]),
    )

    out_path = tmp_path / "stock" / "financial_pit" / "values.parquet"
    audit_path = tmp_path / "stock" / "financial_pit" / "audit_summary.json"
    audit = build_financial_pit(tmp_path, output_path=out_path, audit_path=audit_path)

    table = pq.read_table(out_path)
    validate_financial_pit_table(table)

    # Exact Arrow schema check
    assert table.column_names == [f.name for f in FINANCIAL_PIT_ARROW_SCHEMA]
    for field in FINANCIAL_PIT_ARROW_SCHEMA:
        assert table.schema.field(field.name).type == field.type

    df = table.to_pandas()
    assert (df["report_type"] == "consolidated").all()
    # Check restatement revision_seq & available_at in UTC (08:05:00Z)
    rev_rows = df[
        (df["ts_code"] == "000001.SZ")
        & (df["statement_type"] == "income")
        & (df["report_period"] == dt.date(2024, 12, 31))
        & (df["item_code"] == "total_revenue")
    ]
    assert rev_rows["revision_seq"].tolist() == [1, 2]
    assert rev_rows["value"].tolist() == [100.0, 105.0]
    assert rev_rows["f_ann_date"].tolist() == [dt.date(2025, 3, 15), dt.date(2025, 4, 20)]
    for ts in rev_rows["available_at"]:
        assert ts.tzinfo is not None
        ts_utc = ts.tz_convert("UTC")
        assert (ts_utc.hour, ts_utc.minute, ts_utc.second) == (8, 5, 0)

    # Check dedup kept non-null value 75.0
    q3_rows = df[
        (df["ts_code"] == "000001.SZ")
        & (df["report_period"] == dt.date(2024, 9, 30))
        & (df["item_code"] == "total_revenue")
    ]
    assert len(q3_rows) == 1
    assert q3_rows["value"].iloc[0] == 75.0

    # Check repaired f_ann_date < ann_date
    q2_rows = df[
        (df["ts_code"] == "000001.SZ")
        & (df["report_period"] == dt.date(2024, 6, 30))
        & (df["item_code"] == "total_revenue")
    ]
    assert q2_rows["f_ann_date"].iloc[0] == dt.date(2024, 8, 25)

    # Audit counts
    assert audit["covered_stocks"] == 2
    assert audit["covered_delisted_stocks"] == 1
    rs = audit["repair_stats"]
    assert rs["filtered_non_consolidated"] == 1
    assert rs["repaired_ann_from_f_ann"] == 1
    assert rs["repaired_f_ann_from_ann"] == 1
    assert rs["repaired_f_ann_before_ann"] == 1
    assert rs["dropped_both_ann_dates_missing"] == 1
    assert rs["dropped_ann_before_report_period"] == 1
    assert audit["total_revision_rows_gt_1"] == 10  # 10 income core items on 20241231
    assert audit["value_changed_revision_rows"] == 2  # total_revenue + revenue
    assert audit["by_comp_type"]["2"]["label"] == "bank"
    assert audit["by_comp_type"]["2"]["by_statement"]["income"]["stocks"] == 1
    assert json.loads(audit_path.read_text(encoding="utf-8"))["schema_version"] == "financial-pit-values@1"


def test_validate_rejects_early_available_at():
    bad = pa.table(
        {
            "ts_code": pa.array(["000001.SZ"], type=pa.string()),
            "item_code": pa.array(["revenue"], type=pa.string()),
            "statement_type": pa.array(["income"], type=pa.string()),
            "report_period": pa.array([dt.date(2024, 12, 31)], type=pa.date32()),
            "revision_seq": pa.array([1], type=pa.int64()),
            "ann_date": pa.array([dt.date(2025, 3, 15)], type=pa.date32()),
            "f_ann_date": pa.array([dt.date(2025, 3, 15)], type=pa.date32()),
            "value": pa.array([10.0], type=pa.float64()),
            # 00:05:00Z is before 01:30:00Z market open!
            "available_at": pa.array(
                [dt.datetime(2025, 3, 15, 0, 5, 0, tzinfo=dt.timezone.utc)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "report_type": pa.array(["consolidated"], type=pa.string()),
        },
        schema=FINANCIAL_PIT_ARROW_SCHEMA,
    )
    with pytest.raises(ValueError, match="available_at"):
        validate_financial_pit_table(bad)


def test_sidecars_company_type_conflict_and_revision_anomalies(tmp_path: Path):
    inc_store = FinancialStatementStore(tmp_path / "stock" / "income", "income")
    inc_store.write(
        "000001.SZ",
        pd.DataFrame([
            # Large jump (-50% on total_revenue), sign flip (operate_profit), value dropped to NULL (n_income)
            _row(
                INCOME_COLS,
                ts_code="000001.SZ",
                end_date="20250630",
                ann_date="20250820",
                f_ann_date="20250820",
                report_type="1",
                comp_type="1",
                update_flag="0",
                total_revenue=100.0,
                operate_profit=20.0,
                n_income=15.0,
                revenue=100.0,
            ),
            _row(
                INCOME_COLS,
                ts_code="000001.SZ",
                end_date="20250630",
                ann_date="20250820",
                f_ann_date="20251015",
                report_type="1",
                comp_type="2",  # conflicting comp_type in same report period
                update_flag="1",
                total_revenue=50.0,
                operate_profit=-5.0,
                n_income=None,
                revenue=102.0,  # +2% normal adjustment, should NOT be flagged
            ),
        ]),
    )

    out_path = tmp_path / "stock" / "financial_pit" / "values.parquet"
    audit = build_financial_pit(tmp_path, output_path=out_path, jump_threshold=0.30)

    ct_table = pq.read_table(tmp_path / "stock" / "financial_pit" / "company_type.parquet")
    assert ct_table.column_names == [f.name for f in COMPANY_TYPE_ARROW_SCHEMA]
    ct_df = ct_table.to_pandas()
    assert len(ct_df) == 1
    assert ct_df["comp_type"].iloc[0] == "2"
    assert ct_df["comp_type_label"].iloc[0] == "bank"
    assert bool(ct_df["is_financial"].iloc[0]) is True
    assert bool(ct_df["has_comp_type_conflict"].iloc[0]) is True

    anom_table = pq.read_table(tmp_path / "stock" / "financial_pit" / "revision_anomalies.parquet")
    assert anom_table.column_names == [f.name for f in REVISION_ANOMALIES_ARROW_SCHEMA]
    anom_df = anom_table.to_pandas().set_index("item_code")
    assert set(anom_df.index) == {"total_revenue", "operate_profit", "n_income"}
    assert anom_df.loc["total_revenue", "anomaly_type"] == "large_jump"
    assert anom_df.loc["total_revenue", "pct_change"] == pytest.approx(-0.5)
    assert anom_df.loc["operate_profit", "anomaly_type"] == "sign_flip"
    assert anom_df.loc["n_income", "anomaly_type"] == "value_dropped_to_null"

    assert audit["company_type_conflicts"] == 1
    assert audit["anomalies_total"] == 3
    assert audit["anomalies_by_type"] == {
        "large_jump": 1,
        "sign_flip": 1,
        "value_dropped_to_null": 1,
    }
