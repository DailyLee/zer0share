"""Build and strictly validate schema:financial-pit-values@1 Parquet long table for zer0factor.

Reads per-stock raw Tushare statements (income / balancesheet / cashflow) using
DuckDB native globbing + single-pass UNPIVOT + disk-spill temp storage + streaming
PyArrow ParquetWriter for low memory and high throughput.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from loguru import logger

from zer0share.financial_schema import (
    COMPANY_TYPE_ARROW_SCHEMA,
    FINANCIAL_PIT_ARROW_SCHEMA,
    FINANCIAL_PIT_CORE_ITEMS,
    FINANCIAL_PIT_KEY_COLS,
    FINANCIAL_PIT_SCHEMA_VERSION,
    REVISION_ANOMALIES_ARROW_SCHEMA,
    TABLE_TO_STATEMENT_TYPE,
)

# 08:05:00Z = 16:05 CST (post-close A-share market), strictly after 01:30:00Z (09:30 CST open).
AVAILABLE_HOUR_UTC = 8
AVAILABLE_MINUTE_UTC = 5
MIN_AVAILABLE_HOUR_UTC = 1
MIN_AVAILABLE_MINUTE_UTC = 30
VALID_STATEMENT_TYPES = frozenset({"income", "balance_sheet", "cash_flow"})

DEFAULT_JUMP_THRESHOLD = 0.30
STREAM_BATCH_SIZE = 250_000

COMP_TYPE_LABELS = {
    "1": "general_industrial",
    "2": "bank",
    "3": "insurance",
    "4": "securities",
}


def _first_parquet_file(table_dir: Path) -> Path | None:
    if not table_dir.exists():
        return None
    return next(table_dir.glob("ts_code=*/data.parquet"), None)


def _load_delisted_codes(data_dir: Path) -> set[str]:
    basic_path = data_dir / "stock" / "basic" / "data.parquet"
    if not basic_path.exists():
        return set()
    df = pq.read_table(basic_path, columns=["ts_code", "list_status"]).to_pandas()
    return {str(c) for c in df.loc[df["list_status"] == "D", "ts_code"].dropna()}


def _date_parse_sql(col: str) -> str:
    return (
        f"CASE "
        f"WHEN {col} IS NULL THEN NULL "
        f"WHEN regexp_full_match(TRIM(CAST({col} AS VARCHAR)), '^[0-9]{{8}}$') "
        f"THEN TRY_STRPTIME(TRIM(CAST({col} AS VARCHAR)), '%Y%m%d')::DATE "
        f"ELSE NULL "
        f"END"
    )


def _norm_report_type_sql(col: str = "report_type") -> str:
    return f"regexp_replace(TRIM(CAST({col} AS VARCHAR)), '\\.0$', '')"


def _norm_update_flag_sql(col: str = "update_flag") -> str:
    return (
        f"COALESCE("
        f"TRY_CAST(regexp_replace(TRIM(CAST({col} AS VARCHAR)), '\\.0$', '') AS INTEGER), "
        f"-1)"
    )


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{uuid4().hex}.tmp"
    try:
        tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)


def _create_empty_table(schema: pa.Schema) -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in schema],
        schema=schema,
    )


def _write_table_atomic(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{uuid4().hex}.tmp"
    try:
        pq.write_table(table, tmp_path, compression="zstd")
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)


def _write_query_parquet_atomic(
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    path: Path,
    schema: pa.Schema,
    *,
    batch_size: int = STREAM_BATCH_SIZE,
) -> int:
    """Stream a DuckDB query result straight into a ZSTD Parquet with exact Arrow schema & metadata."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".{path.name}.{uuid4().hex}.tmp"
    total_rows = 0
    writer: pq.ParquetWriter | None = None
    try:
        writer = pq.ParquetWriter(tmp_path, schema, compression="zstd")
        reader = conn.execute(sql).to_arrow_reader(batch_size=batch_size)
        for batch in reader:
            if batch.num_rows == 0:
                continue
            tbl = pa.Table.from_batches([batch]).cast(schema).replace_schema_metadata(schema.metadata)
            writer.write_table(tbl)
            total_rows += tbl.num_rows
        writer.close()
        writer = None
        os.replace(tmp_path, path)
        return total_rows
    finally:
        if writer is not None:
            writer.close()
        tmp_path.unlink(missing_ok=True)


def _validate_pit_in_duckdb(conn: duckdb.DuckDBPyConnection, table_name: str = "pit_with_meta") -> None:
    """Validate all PIT invariants directly inside DuckDB without copying 10M rows back to Python."""
    null_checks = conn.execute(
        f"""
        SELECT
            SUM(CASE WHEN ts_code IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN item_code IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN statement_type IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN report_period IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN revision_seq IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN ann_date IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN f_ann_date IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN report_type IS NULL THEN 1 ELSE 0 END)
        FROM {table_name}
        """
    ).fetchone()
    non_null_cols = ("ts_code", "item_code", "statement_type", "report_period", "revision_seq", "ann_date", "f_ann_date", "report_type")
    for col_name, null_cnt in zip(non_null_cols, null_checks):
        if null_cnt:
            raise ValueError(f"PIT non-null violation: {col_name} has {null_cnt} nulls")

    total_rows = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    if total_rows == 0:
        return

    bad_stmts = conn.execute(
        f"""
        SELECT DISTINCT statement_type FROM {table_name}
        WHERE statement_type NOT IN ('income', 'balance_sheet', 'cash_flow')
        """
    ).fetchall()
    if bad_stmts:
        raise ValueError(f"PIT invalid statement_type values: {[r[0] for r in bad_stmts]}")

    bad_rts = conn.execute(
        f"""
        SELECT DISTINCT report_type FROM {table_name}
        WHERE report_type NOT IN ('consolidated', 'parent')
        """
    ).fetchall()
    if bad_rts:
        raise ValueError(f"PIT invalid report_type values: {[r[0] for r in bad_rts]}")

    min_rev, lt_ann, lt_rp_f, lt_rp_a, early_avail, bad_wall_clock = conn.execute(
        f"""
        SELECT
            MIN(revision_seq),
            SUM(CASE WHEN f_ann_date < ann_date THEN 1 ELSE 0 END),
            SUM(CASE WHEN f_ann_date < report_period THEN 1 ELSE 0 END),
            SUM(CASE WHEN ann_date < report_period THEN 1 ELSE 0 END),
            SUM(CASE WHEN available_at IS NOT NULL AND available_at < (
                CAST(f_ann_date AS TIMESTAMP)
                + INTERVAL {MIN_AVAILABLE_HOUR_UTC} HOURS
                + INTERVAL {MIN_AVAILABLE_MINUTE_UTC} MINUTES
            ) AT TIME ZONE 'UTC' THEN 1 ELSE 0 END),
            SUM(CASE WHEN available_at IS NOT NULL AND (
                EXTRACT(HOUR FROM (available_at AT TIME ZONE 'UTC')) != {AVAILABLE_HOUR_UTC}
                OR EXTRACT(MINUTE FROM (available_at AT TIME ZONE 'UTC')) != {AVAILABLE_MINUTE_UTC}
            ) THEN 1 ELSE 0 END)
        FROM {table_name}
        """
    ).fetchone()
    if min_rev < 1:
        raise ValueError(f"PIT revision_seq must be >= 1, got min={min_rev}")
    if lt_ann:
        raise ValueError(f"PIT invariant violated: found {lt_ann} rows with f_ann_date < ann_date")
    if lt_rp_f:
        raise ValueError(f"PIT invariant violated: found {lt_rp_f} rows with f_ann_date < report_period")
    if lt_rp_a:
        raise ValueError(f"PIT invariant violated: found {lt_rp_a} rows with ann_date < report_period")
    if early_avail:
        raise ValueError(f"PIT invariant violated: found {early_avail} rows with available_at < f_ann_date 01:30:00Z")
    if bad_wall_clock:
        raise ValueError(f"PIT invariant violated: found {bad_wall_clock} rows not at 08:05:00Z UTC")

    dup_cnt = conn.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT 1 FROM {table_name}
            GROUP BY ts_code, statement_type, report_period, item_code, revision_seq
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]
    if dup_cnt > 0:
        raise ValueError(f"PIT primary key violation: {dup_cnt} duplicate keys")

    bad_seq_groups = conn.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT ts_code, statement_type, report_period, item_code,
                   MIN(revision_seq) AS min_r,
                   MAX(revision_seq) AS max_r,
                   COUNT(*) AS cnt
            FROM {table_name}
            GROUP BY ts_code, statement_type, report_period, item_code
            HAVING min_r != 1 OR max_r != cnt
        )
        """
    ).fetchone()[0]
    if bad_seq_groups > 0:
        raise ValueError(f"PIT revision_seq contiguity violated in {bad_seq_groups} groups")


def validate_financial_pit_table(table: pa.Table) -> None:
    """Strictly validate Arrow schema, non-nulls, PIT date ordering, availability, uniqueness, and sort."""
    expected_names = [f.name for f in FINANCIAL_PIT_ARROW_SCHEMA]
    if table.column_names != expected_names:
        raise ValueError(f"PIT column mismatch: got {table.column_names}, expected {expected_names}")

    for expected_field in FINANCIAL_PIT_ARROW_SCHEMA:
        actual_field = table.schema.field(expected_field.name)
        if actual_field.type != expected_field.type:
            raise ValueError(
                f"PIT type mismatch for {expected_field.name}: "
                f"got {actual_field.type}, expected {expected_field.type}"
            )

    for col_name in ("ts_code", "item_code", "statement_type", "report_period", "revision_seq", "ann_date", "f_ann_date", "report_type"):
        null_count = table[col_name].null_count
        if null_count > 0:
            raise ValueError(f"PIT non-null violation: {col_name} has {null_count} nulls")

    if table.num_rows == 0:
        return

    stmt_values = set(pc.unique(table["statement_type"]).to_pylist())
    invalid_stmts = stmt_values - VALID_STATEMENT_TYPES
    if invalid_stmts:
        raise ValueError(f"PIT invalid statement_type values: {sorted(invalid_stmts)}")

    min_rev = pc.min(table["revision_seq"]).as_py()
    if min_rev < 1:
        raise ValueError(f"PIT revision_seq must be >= 1, got min={min_rev}")

    if pc.any(pc.less(table["f_ann_date"], table["ann_date"])).as_py():
        raise ValueError("PIT invariant violated: found f_ann_date < ann_date")
    if pc.any(pc.less(table["f_ann_date"], table["report_period"])).as_py():
        raise ValueError("PIT invariant violated: found f_ann_date < report_period")
    if pc.any(pc.less(table["ann_date"], table["report_period"])).as_py():
        raise ValueError("PIT invariant violated: found ann_date < report_period")

    avail = table["available_at"]
    non_null_mask = pc.is_valid(avail)
    avail_nn = pc.filter(avail, non_null_mask)
    if len(avail_nn) > 0:
        f_ann_nn = pc.filter(table["f_ann_date"], non_null_mask)
        f_ann_utc_midnight = pc.cast(f_ann_nn, pa.timestamp("us", tz="UTC"))
        min_allowed = pc.add(
            f_ann_utc_midnight,
            pa.scalar(dt.timedelta(hours=MIN_AVAILABLE_HOUR_UTC, minutes=MIN_AVAILABLE_MINUTE_UTC)),
        )
        if pc.any(pc.less(avail_nn, min_allowed)).as_py():
            raise ValueError("PIT invariant violated: found available_at < f_ann_date 01:30:00Z")

        hours = pc.hour(avail_nn)
        minutes = pc.minute(avail_nn)
        if pc.any(pc.not_equal(hours, AVAILABLE_HOUR_UTC)).as_py() or pc.any(
            pc.not_equal(minutes, AVAILABLE_MINUTE_UTC)
        ).as_py():
            raise ValueError("PIT invariant violated: available_at must be 08:05:00Z UTC")

    conn = duckdb.connect(":memory:")
    try:
        conn.register("pit_check", table)
        _validate_pit_in_duckdb(conn, "pit_check")
        out_of_order = conn.execute(
            """
            WITH ordered AS (
                SELECT
                    ts_code, statement_type, report_period, item_code, revision_seq,
                    LAG(ts_code) OVER () AS p_code,
                    LAG(statement_type) OVER () AS p_stmt,
                    LAG(report_period) OVER () AS p_rp,
                    LAG(item_code) OVER () AS p_item,
                    LAG(revision_seq) OVER () AS p_rev
                FROM pit_check
            )
            SELECT COUNT(*) FROM ordered
            WHERE p_code IS NOT NULL AND (
                (ts_code, statement_type, report_period, item_code, revision_seq)
                <= (p_code, p_stmt, p_rp, p_item, p_rev)
            )
            """
        ).fetchone()[0]
        if out_of_order > 0:
            raise ValueError(f"PIT sort order violated at {out_of_order} row transitions")
    finally:
        conn.close()


def build_financial_pit(
    data_dir: Path,
    *,
    output_path: Path | None = None,
    audit_path: Path | None = None,
    company_type_path: Path | None = None,
    anomalies_path: Path | None = None,
    items_config: dict[str, tuple[str, ...]] | None = None,
    min_year: int = 2012,
    max_year: int = 2026,
    jump_threshold: float = DEFAULT_JUMP_THRESHOLD,
) -> dict[str, Any]:
    """Build schema:financial-pit-values@1 Parquet, companion sidecars, and JSON audit summary."""
    if jump_threshold < 0:
        raise ValueError("jump_threshold must be non-negative")

    out_path = output_path or (data_dir / "stock" / "financial_pit" / "values.parquet")
    aud_path = audit_path or (out_path.parent / "audit_summary.json")
    ct_path = company_type_path or (out_path.parent / "company_type.parquet")
    anom_path = anomalies_path or (out_path.parent / "revision_anomalies.parquet")
    items_map = items_config or FINANCIAL_PIT_CORE_ITEMS

    delisted_codes = _load_delisted_codes(data_dir)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    duck_temp_dir = out_path.parent / f".duckdb_tmp_{uuid4().hex}"
    duck_temp_dir.mkdir(parents=True, exist_ok=True)

    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET TimeZone = 'UTC'")
        temp_posix = duck_temp_dir.as_posix().replace("'", "''")
        conn.execute(f"SET temp_directory = '{temp_posix}'")

        repair_stats: dict[str, int] = {
            "raw_rows_total": 0,
            "filtered_non_consolidated": 0,
            "dropped_invalid_report_period": 0,
            "dropped_both_ann_dates_missing": 0,
            "repaired_ann_from_f_ann": 0,
            "repaired_f_ann_from_ann": 0,
            "repaired_f_ann_before_ann": 0,
            "dropped_ann_before_report_period": 0,
            "missing_update_flag_rows": 0,
            "unpivoted_rows": 0,
            "dedup_same_key_rows_dropped": 0,
            "dedup_value_conflicts": 0,
        }
        anomaly_samples: list[dict[str, Any]] = []
        stage_tables: list[str] = []

        for table_name in ("income", "balancesheet", "cashflow"):
            statement_type = TABLE_TO_STATEMENT_TYPE[table_name]
            item_cols = tuple(items_map.get(table_name, ()))
            if not item_cols:
                continue
            table_dir = data_dir / "stock" / table_name
            first_file = _first_parquet_file(table_dir)
            if first_file is None:
                logger.warning(f"build-financial-pit: 未找到 {table_name} 原始文件")
                continue

            # Inspect schema on a single file (0.005s) instead of DESCRIBE over 5,897 globbed files.
            sample_schema = pq.read_schema(first_file)
            raw_cols = set(sample_schema.names)
            comp_type_expr = _norm_report_type_sql("comp_type") if "comp_type" in raw_cols else "NULL"
            value_exprs = [
                (
                    f"CASE WHEN isnan(TRY_CAST({col} AS DOUBLE)) THEN NULL "
                    f"ELSE TRY_CAST({col} AS DOUBLE) END AS \"{col}\""
                )
                if col in raw_cols
                else f"CAST(NULL AS DOUBLE) AS \"{col}\""
                for col in item_cols
            ]

            glob_pattern = (table_dir / "ts_code=*" / "data.parquet").as_posix().replace("'", "''")
            # Single projected scan over all per-stock parquet files into a temp table.
            base_tbl = f"base_{table_name}"
            conn.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {base_tbl} AS
                SELECT
                    TRIM(CAST(ts_code AS VARCHAR)) AS ts_code,
                    {_norm_report_type_sql('report_type')} AS norm_report_type,
                    {comp_type_expr} AS norm_comp_type,
                    {_date_parse_sql('end_date')} AS report_period,
                    {_date_parse_sql('ann_date')} AS raw_ann_date,
                    {_date_parse_sql('f_ann_date')} AS raw_f_ann_date,
                    {_norm_update_flag_sql('update_flag')} AS update_flag_num,
                    {', '.join(value_exprs)}
                FROM read_parquet('{glob_pattern}', union_by_name=true, hive_partitioning=false)
                WHERE ts_code IS NOT NULL AND TRIM(CAST(ts_code AS VARCHAR)) != ''
                """
            )

            # Gather raw filtering & repair counts from the materialized table (zero extra file scans).
            raw_cnt, non_cons, inv_rp, both_missing = conn.execute(
                f"""
                SELECT
                    COUNT(*),
                    SUM(CASE WHEN COALESCE(norm_report_type, '') != '1' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN norm_report_type = '1' AND report_period IS NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN norm_report_type = '1'
                              AND report_period IS NOT NULL
                              AND raw_ann_date IS NULL
                              AND raw_f_ann_date IS NULL THEN 1 ELSE 0 END)
                FROM {base_tbl}
                """
            ).fetchone()

            cleaned_tbl = f"cleaned_{table_name}"
            conn.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {cleaned_tbl} AS
                WITH step1 AS (
                    SELECT
                        *,
                        COALESCE(raw_ann_date, raw_f_ann_date) AS filled_ann_date,
                        COALESCE(raw_f_ann_date, raw_ann_date) AS filled_f_ann_date
                    FROM {base_tbl}
                    WHERE norm_report_type = '1'
                ),
                step2 AS (
                    SELECT
                        *,
                        filled_ann_date AS final_ann_date,
                        CASE
                            WHEN filled_f_ann_date < filled_ann_date THEN filled_ann_date
                            ELSE filled_f_ann_date
                        END AS final_f_ann_date
                    FROM step1
                    WHERE report_period IS NOT NULL
                      AND filled_ann_date IS NOT NULL
                      AND filled_f_ann_date IS NOT NULL
                )
                SELECT
                    *,
                    (final_ann_date < report_period OR final_f_ann_date < report_period) AS is_before_period
                FROM step2
                """
            )
            conn.execute(f"DROP TABLE {base_tbl}")

            rep_ann, rep_f_ann, rep_lt, before_rp, miss_uf = conn.execute(
                f"""
                SELECT
                    SUM(CASE WHEN raw_ann_date IS NULL AND raw_f_ann_date IS NOT NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN raw_f_ann_date IS NULL AND raw_ann_date IS NOT NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN raw_ann_date IS NOT NULL AND raw_f_ann_date IS NOT NULL AND raw_f_ann_date < raw_ann_date THEN 1 ELSE 0 END),
                    SUM(CASE WHEN is_before_period THEN 1 ELSE 0 END),
                    SUM(CASE WHEN update_flag_num = -1 THEN 1 ELSE 0 END)
                FROM {cleaned_tbl}
                """
            ).fetchone()

            repair_stats["raw_rows_total"] += int(raw_cnt or 0)
            repair_stats["filtered_non_consolidated"] += int(non_cons or 0)
            repair_stats["dropped_invalid_report_period"] += int(inv_rp or 0)
            repair_stats["dropped_both_ann_dates_missing"] += int(both_missing or 0)
            repair_stats["repaired_ann_from_f_ann"] += int(rep_ann or 0)
            repair_stats["repaired_f_ann_from_ann"] += int(rep_f_ann or 0)
            repair_stats["repaired_f_ann_before_ann"] += int(rep_lt or 0)
            repair_stats["dropped_ann_before_report_period"] += int(before_rp or 0)
            repair_stats["missing_update_flag_rows"] += int(miss_uf or 0)

            if before_rp and len(anomaly_samples) < 20:
                samples = conn.execute(
                    f"""
                    SELECT ts_code, report_period, raw_ann_date, raw_f_ann_date, update_flag_num
                    FROM {cleaned_tbl}
                    WHERE is_before_period
                    LIMIT {20 - len(anomaly_samples)}
                    """
                ).fetchall()
                for s in samples:
                    anomaly_samples.append({
                        "statement_type": statement_type,
                        "ts_code": s[0],
                        "report_period": str(s[1]),
                        "ann_date": str(s[2]) if s[2] is not None else None,
                        "f_ann_date": str(s[3]) if s[3] is not None else None,
                        "update_flag": s[4],
                        "reason": "ann_or_f_ann_before_report_period",
                    })

            # Single-pass native DuckDB UNPIVOT (replaces N separate UNION ALL scans).
            quoted_items = ", ".join(f'"{col}"' for col in item_cols)
            long_tbl = f"long_{table_name}"
            conn.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {long_tbl} AS
                SELECT
                    ts_code,
                    item_code,
                    '{statement_type}' AS statement_type,
                    norm_comp_type AS comp_type,
                    report_period,
                    final_ann_date AS ann_date,
                    final_f_ann_date AS f_ann_date,
                    update_flag_num,
                    value
                FROM (
                    SELECT
                        ts_code, norm_comp_type, report_period,
                        final_ann_date, final_f_ann_date, update_flag_num,
                        {', '.join(f'"{col}"' for col in item_cols)}
                    FROM {cleaned_tbl}
                    WHERE NOT is_before_period
                )
                UNPIVOT INCLUDE NULLS (
                    value FOR item_code IN ({quoted_items})
                )
                """
            )
            stage_tables.append(long_tbl)
            conn.execute(f"DROP TABLE {cleaned_tbl}")

        if not stage_tables:
            _write_table_atomic(out_path, _create_empty_table(FINANCIAL_PIT_ARROW_SCHEMA))
            _write_table_atomic(ct_path, _create_empty_table(COMPANY_TYPE_ARROW_SCHEMA))
            _write_table_atomic(anom_path, _create_empty_table(REVISION_ANOMALIES_ARROW_SCHEMA))
            audit = {
                "schema_version": FINANCIAL_PIT_SCHEMA_VERSION,
                "output_path": str(out_path),
                "company_type_path": str(ct_path),
                "company_type_rows": 0,
                "company_type_conflicts": 0,
                "anomalies_path": str(anom_path),
                "anomalies_total": 0,
                "anomalies_by_type": {},
                "anomaly_jump_threshold": jump_threshold,
                "total_rows": 0,
                "covered_stocks": 0,
                "covered_delisted_stocks": 0,
                "repair_stats": repair_stats,
                "anomaly_samples": anomaly_samples,
                "revision_anomaly_samples": [],
            }
            _write_json_atomic(aud_path, audit)
            return audit

        conn.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE all_long AS
            {' UNION ALL '.join(f'SELECT * FROM {t}' for t in stage_tables)}
            """
        )
        for t in stage_tables:
            conn.execute(f"DROP TABLE {t}")

        unpivoted_cnt = conn.execute("SELECT COUNT(*) FROM all_long").fetchone()[0]
        repair_stats["unpivoted_rows"] = int(unpivoted_cnt)

        conflict_cnt = conn.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT 1 FROM all_long
                WHERE value IS NOT NULL
                GROUP BY ts_code, statement_type, report_period, item_code, f_ann_date, update_flag_num
                HAVING COUNT(DISTINCT value) > 1
            )
            """
        ).fetchone()[0]
        repair_stats["dedup_value_conflicts"] = int(conflict_cnt)

        # Single combined table: dedup + revision_seq + UTC available_at + sort (eliminates pit_final copy).
        conn.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE pit_with_meta AS
            WITH deduped AS (
                SELECT
                    ts_code,
                    item_code,
                    statement_type,
                    comp_type,
                    report_period,
                    ann_date,
                    f_ann_date,
                    update_flag_num,
                    value,
                    ROW_NUMBER() OVER (
                        PARTITION BY ts_code, statement_type, report_period, item_code, f_ann_date, update_flag_num
                        ORDER BY
                            CASE WHEN value IS NOT NULL THEN 0 ELSE 1 END,
                            ann_date DESC,
                            value DESC NULLS LAST,
                            COALESCE(NULLIF(comp_type, ''), 'unknown') ASC
                    ) AS rn
                FROM all_long
            )
            SELECT
                CAST(ts_code AS VARCHAR) AS ts_code,
                CAST(item_code AS VARCHAR) AS item_code,
                CAST(statement_type AS VARCHAR) AS statement_type,
                COALESCE(NULLIF(comp_type, ''), 'unknown') AS comp_type,
                CAST(report_period AS DATE) AS report_period,
                CAST(
                    ROW_NUMBER() OVER (
                        PARTITION BY ts_code, statement_type, report_period, item_code
                        ORDER BY f_ann_date ASC, ann_date ASC, update_flag_num ASC
                    ) AS BIGINT
                ) AS revision_seq,
                CAST(ann_date AS DATE) AS ann_date,
                CAST(f_ann_date AS DATE) AS f_ann_date,
                CAST(value AS DOUBLE) AS value,
                (
                    CAST(f_ann_date AS TIMESTAMP)
                    + INTERVAL {AVAILABLE_HOUR_UTC} HOURS
                    + INTERVAL {AVAILABLE_MINUTE_UTC} MINUTES
                ) AT TIME ZONE 'UTC' AS available_at,
                CAST('consolidated' AS VARCHAR) AS report_type
            FROM deduped
            WHERE rn = 1
            ORDER BY ts_code ASC, statement_type ASC, report_period ASC, item_code ASC, revision_seq ASC
            """
        )
        conn.execute("DROP TABLE all_long")

        dedup_cnt = conn.execute("SELECT COUNT(*) FROM pit_with_meta").fetchone()[0]
        repair_stats["dedup_same_key_rows_dropped"] = int(unpivoted_cnt - dedup_cnt)

        # Validate directly in DuckDB (zero copying 10M rows back into Python).
        _validate_pit_in_duckdb(conn, "pit_with_meta")

        # Companion sidecar 1: company_type.parquet
        conn.execute(
            """
            CREATE OR REPLACE TEMP TABLE company_type_sidecar AS
            WITH ranked AS (
                SELECT
                    ts_code,
                    statement_type,
                    report_period,
                    comp_type,
                    COUNT(DISTINCT CASE WHEN comp_type != 'unknown' THEN comp_type END)
                        OVER (PARTITION BY ts_code, statement_type, report_period) > 1 AS has_comp_type_conflict,
                    ROW_NUMBER() OVER (
                        PARTITION BY ts_code, statement_type, report_period
                        ORDER BY
                            CASE WHEN comp_type != 'unknown' THEN 0 ELSE 1 END,
                            f_ann_date DESC,
                            ann_date DESC,
                            revision_seq DESC
                    ) AS rn
                FROM pit_with_meta
            )
            SELECT
                CAST(ts_code AS VARCHAR) AS ts_code,
                CAST(statement_type AS VARCHAR) AS statement_type,
                CAST(report_period AS DATE) AS report_period,
                CAST(comp_type AS VARCHAR) AS comp_type,
                CAST(
                    CASE comp_type
                        WHEN '1' THEN 'general_industrial'
                        WHEN '2' THEN 'bank'
                        WHEN '3' THEN 'insurance'
                        WHEN '4' THEN 'securities'
                        ELSE 'other'
                    END AS VARCHAR
                ) AS comp_type_label,
                CAST(comp_type IN ('2', '3', '4') AS BOOLEAN) AS is_financial,
                CAST(COALESCE(has_comp_type_conflict, FALSE) AS BOOLEAN) AS has_comp_type_conflict
            FROM ranked
            WHERE rn = 1
            ORDER BY ts_code ASC, statement_type ASC, report_period ASC
            """
        )

        # Companion sidecar 2: revision_anomalies.parquet
        threshold_val = float(jump_threshold)
        conn.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE revision_anomalies_sidecar AS
            WITH lagged AS (
                SELECT
                    ts_code,
                    statement_type,
                    report_period,
                    item_code,
                    LAG(revision_seq) OVER w AS prev_revision_seq,
                    revision_seq AS new_revision_seq,
                    LAG(f_ann_date) OVER w AS prev_f_ann_date,
                    f_ann_date AS new_f_ann_date,
                    LAG(value) OVER w AS prev_value,
                    value AS new_value
                FROM pit_with_meta
                WINDOW w AS (
                    PARTITION BY ts_code, statement_type, report_period, item_code
                    ORDER BY revision_seq ASC
                )
            ),
            classified AS (
                SELECT
                    ts_code,
                    statement_type,
                    report_period,
                    item_code,
                    prev_revision_seq,
                    new_revision_seq,
                    prev_f_ann_date,
                    new_f_ann_date,
                    prev_value,
                    new_value,
                    CASE
                        WHEN prev_value IS NOT NULL AND new_value IS NOT NULL AND ABS(prev_value) > 0
                        THEN (new_value - prev_value) / ABS(prev_value)
                        ELSE NULL
                    END AS pct_change,
                    CASE
                        WHEN prev_value IS NOT NULL AND new_value IS NULL
                            THEN 'value_dropped_to_null'
                        WHEN prev_value IS NOT NULL AND new_value IS NOT NULL AND prev_value * new_value < 0
                            THEN 'sign_flip'
                        WHEN prev_value IS NOT NULL AND new_value IS NOT NULL
                             AND ABS(new_value - prev_value) / GREATEST(ABS(prev_value), 1.0) >= {threshold_val}
                            THEN 'large_jump'
                        ELSE NULL
                    END AS anomaly_type
                FROM lagged
                WHERE prev_revision_seq IS NOT NULL
            )
            SELECT
                CAST(ts_code AS VARCHAR) AS ts_code,
                CAST(statement_type AS VARCHAR) AS statement_type,
                CAST(report_period AS DATE) AS report_period,
                CAST(item_code AS VARCHAR) AS item_code,
                CAST(prev_revision_seq AS BIGINT) AS prev_revision_seq,
                CAST(new_revision_seq AS BIGINT) AS new_revision_seq,
                CAST(prev_f_ann_date AS DATE) AS prev_f_ann_date,
                CAST(new_f_ann_date AS DATE) AS new_f_ann_date,
                CAST(prev_value AS DOUBLE) AS prev_value,
                CAST(new_value AS DOUBLE) AS new_value,
                CAST(pct_change AS DOUBLE) AS pct_change,
                CAST(anomaly_type AS VARCHAR) AS anomaly_type
            FROM classified
            WHERE anomaly_type IS NOT NULL
            ORDER BY ts_code ASC, statement_type ASC, report_period ASC, item_code ASC, new_revision_seq ASC
            """
        )

        # Stream main PIT table and sidecars atomically (already sorted during table creation).
        _write_query_parquet_atomic(
            conn,
            """
            SELECT
                ts_code, item_code, statement_type, report_period,
                revision_seq, ann_date, f_ann_date, value, available_at, report_type
            FROM pit_with_meta
            """,
            out_path,
            FINANCIAL_PIT_ARROW_SCHEMA,
        )
        _write_query_parquet_atomic(
            conn,
            "SELECT * FROM company_type_sidecar",
            ct_path,
            COMPANY_TYPE_ARROW_SCHEMA,
        )
        _write_query_parquet_atomic(
            conn,
            "SELECT * FROM revision_anomalies_sidecar",
            anom_path,
            REVISION_ANOMALIES_ARROW_SCHEMA,
        )

        audit = _build_audit_summary(
            conn=conn,
            out_path=out_path,
            ct_path=ct_path,
            anom_path=anom_path,
            jump_threshold=jump_threshold,
            delisted_codes=delisted_codes,
            repair_stats=repair_stats,
            anomaly_samples=anomaly_samples,
            min_year=min_year,
            max_year=max_year,
        )
        _write_json_atomic(aud_path, audit)
        return audit
    finally:
        conn.close()
        shutil.rmtree(duck_temp_dir, ignore_errors=True)


def _build_audit_summary(
    *,
    conn: duckdb.DuckDBPyConnection,
    out_path: Path,
    ct_path: Path,
    anom_path: Path,
    jump_threshold: float,
    delisted_codes: set[str],
    repair_stats: dict[str, int],
    anomaly_samples: list[dict[str, Any]],
    min_year: int,
    max_year: int,
) -> dict[str, Any]:
    total_rows, covered_stocks = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT ts_code) FROM pit_with_meta"
    ).fetchone()
    covered_codes = {
        r[0] for r in conn.execute("SELECT DISTINCT ts_code FROM pit_with_meta").fetchall()
    }
    covered_delisted = len(covered_codes & delisted_codes)

    stmt_rows = conn.execute(
        """
        SELECT
            statement_type,
            COUNT(*) AS rows,
            COUNT(DISTINCT ts_code) AS stocks,
            SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS null_rows,
            SUM(CASE WHEN revision_seq > 1 THEN 1 ELSE 0 END) AS revision_rows
        FROM pit_with_meta
        GROUP BY statement_type
        ORDER BY statement_type
        """
    ).fetchall()
    by_statement: dict[str, dict[str, Any]] = {}
    for stmt, rows, stocks, null_rows, rev_rows in stmt_rows:
        by_statement[stmt] = {
            "rows": int(rows),
            "stocks": int(stocks),
            "null_rows": int(null_rows),
            "null_rate": round(float(null_rows) / float(rows), 6) if rows else 0.0,
            "revision_rows_gt_1": int(rev_rows),
        }

    rev_total, rev_changed = conn.execute(
        """
        WITH lagged AS (
            SELECT
                revision_seq,
                value,
                LAG(value) OVER (
                    PARTITION BY ts_code, statement_type, report_period, item_code
                    ORDER BY revision_seq
                ) AS prev_value
            FROM pit_with_meta
        )
        SELECT
            SUM(CASE WHEN revision_seq > 1 THEN 1 ELSE 0 END),
            SUM(CASE WHEN revision_seq > 1 AND value IS DISTINCT FROM prev_value THEN 1 ELSE 0 END)
        FROM lagged
        """
    ).fetchone()

    year_rows = conn.execute(
        f"""
        SELECT
            EXTRACT(YEAR FROM report_period)::INTEGER AS yr,
            COUNT(DISTINCT ts_code) AS stocks,
            COUNT(*) AS rows
        FROM pit_with_meta
        WHERE EXTRACT(YEAR FROM report_period) BETWEEN {int(min_year)} AND {int(max_year)}
        GROUP BY yr
        ORDER BY yr
        """
    ).fetchall()
    by_year = {
        str(yr): {"stocks": int(stocks), "rows": int(rows)}
        for yr, stocks, rows in year_rows
    }

    item_rows = conn.execute(
        """
        SELECT
            statement_type,
            item_code,
            COUNT(*) AS rows,
            SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS null_rows
        FROM pit_with_meta
        GROUP BY statement_type, item_code
        ORDER BY statement_type, item_code
        """
    ).fetchall()
    by_item: dict[str, dict[str, Any]] = {}
    for stmt, item, rows, null_rows in item_rows:
        by_item[f"{stmt}.{item}"] = {
            "rows": int(rows),
            "null_rows": int(null_rows),
            "null_rate": round(float(null_rows) / float(rows), 6) if rows else 0.0,
        }

    comp_rows = conn.execute(
        """
        SELECT
            comp_type,
            statement_type,
            COUNT(DISTINCT ts_code) AS stocks,
            COUNT(*) AS rows,
            SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS null_rows
        FROM pit_with_meta
        GROUP BY comp_type, statement_type
        ORDER BY comp_type, statement_type
        """
    ).fetchall()
    by_comp_type: dict[str, dict[str, Any]] = {}
    for ct, stmt, stocks, rows, null_rows in comp_rows:
        key = str(ct)
        entry = by_comp_type.setdefault(
            key,
            {"label": COMP_TYPE_LABELS.get(key, "other"), "by_statement": {}},
        )
        entry["by_statement"][stmt] = {
            "stocks": int(stocks),
            "rows": int(rows),
            "null_rows": int(null_rows),
            "null_rate": round(float(null_rows) / float(rows), 6) if rows else 0.0,
        }

    ct_rows, ct_financial_rows, ct_conflicts = conn.execute(
        """
        SELECT
            COUNT(*),
            SUM(CASE WHEN is_financial THEN 1 ELSE 0 END),
            SUM(CASE WHEN has_comp_type_conflict THEN 1 ELSE 0 END)
        FROM company_type_sidecar
        """
    ).fetchone()

    anom_total = conn.execute("SELECT COUNT(*) FROM revision_anomalies_sidecar").fetchone()[0]
    anom_type_rows = conn.execute(
        """
        SELECT anomaly_type, COUNT(*)
        FROM revision_anomalies_sidecar
        GROUP BY anomaly_type
        ORDER BY anomaly_type
        """
    ).fetchall()
    anomalies_by_type = {str(t): int(c) for t, c in anom_type_rows}
    anom_samples_rows = conn.execute(
        """
        SELECT
            ts_code, statement_type, report_period, item_code,
            prev_revision_seq, new_revision_seq, prev_f_ann_date, new_f_ann_date,
            prev_value, new_value, pct_change, anomaly_type
        FROM revision_anomalies_sidecar
        ORDER BY ABS(COALESCE(pct_change, 0.0)) DESC, ts_code ASC
        LIMIT 20
        """
    ).fetchall()
    revision_anomaly_samples = [
        {
            "ts_code": r[0],
            "statement_type": r[1],
            "report_period": str(r[2]),
            "item_code": r[3],
            "prev_revision_seq": int(r[4]),
            "new_revision_seq": int(r[5]),
            "prev_f_ann_date": str(r[6]),
            "new_f_ann_date": str(r[7]),
            "prev_value": r[8],
            "new_value": r[9],
            "pct_change": round(float(r[10]), 6) if r[10] is not None else None,
            "anomaly_type": r[11],
        }
        for r in anom_samples_rows
    ]

    return {
        "schema_version": FINANCIAL_PIT_SCHEMA_VERSION,
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "output_path": str(out_path),
        "company_type_path": str(ct_path),
        "company_type_rows": int(ct_rows or 0),
        "company_type_financial_rows": int(ct_financial_rows or 0),
        "company_type_conflicts": int(ct_conflicts or 0),
        "anomalies_path": str(anom_path),
        "anomaly_jump_threshold": float(jump_threshold),
        "anomalies_total": int(anom_total or 0),
        "anomalies_by_type": anomalies_by_type,
        "primary_key": list(FINANCIAL_PIT_KEY_COLS),
        "total_rows": int(total_rows),
        "covered_stocks": int(covered_stocks),
        "covered_delisted_stocks": int(covered_delisted),
        "total_revision_rows_gt_1": int(rev_total or 0),
        "value_changed_revision_rows": int(rev_changed or 0),
        "by_statement": by_statement,
        "by_comp_type": by_comp_type,
        "by_year": by_year,
        "by_item": by_item,
        "repair_stats": repair_stats,
        "anomaly_samples": anomaly_samples,
        "revision_anomaly_samples": revision_anomaly_samples,
    }


def format_pit_audit_summary(audit: dict[str, Any]) -> str:
    """Format a concise console summary of the PIT build audit."""
    lines = [
        f"Schema: {audit['schema_version']}",
        f"Output: {audit['output_path']}",
        (
            f"Rows: {audit['total_rows']:,} | Stocks: {audit['covered_stocks']} "
            f"(delisted: {audit['covered_delisted_stocks']})"
        ),
        (
            f"Revisions (seq>1): {audit.get('total_revision_rows_gt_1', 0):,} "
            f"(value changed: {audit.get('value_changed_revision_rows', 0):,})"
        ),
    ]
    for stmt, stats in audit.get("by_statement", {}).items():
        lines.append(
            f"  - {stmt}: rows={stats['rows']:,}, stocks={stats['stocks']}, "
            f"null_rate={stats['null_rate']:.2%}, rev>1={stats['revision_rows_gt_1']:,}"
        )
    if "company_type_path" in audit:
        lines.append(
            f"CompanyType sidecar: {audit['company_type_path']} "
            f"(rows={audit.get('company_type_rows', 0):,}, "
            f"financial_rows={audit.get('company_type_financial_rows', 0):,}, "
            f"conflicts={audit.get('company_type_conflicts', 0)})"
        )
    if "anomalies_path" in audit:
        lines.append(
            f"RevisionAnomalies sidecar: {audit['anomalies_path']} "
            f"(total={audit.get('anomalies_total', 0)}, "
            f"threshold={audit.get('anomaly_jump_threshold', DEFAULT_JUMP_THRESHOLD):.0%}, "
            f"by_type={audit.get('anomalies_by_type', {})})"
        )
        for sample in audit.get("revision_anomaly_samples", [])[:5]:
            pct = f"{sample['pct_change']:+.1%}" if sample["pct_change"] is not None else "N/A"
            lines.append(
                f"  ! [{sample['anomaly_type']}] {sample['ts_code']} {sample['statement_type']} "
                f"{sample['report_period']} {sample['item_code']} "
                f"r{sample['prev_revision_seq']}->{sample['new_revision_seq']} "
                f"({sample['prev_value']} -> {sample['new_value']}, {pct})"
            )
    rs = audit.get("repair_stats", {})
    lines.append(
        "Repairs/Drops: "
        f"ann<-f_ann={rs.get('repaired_ann_from_f_ann', 0)}, "
        f"f_ann<-ann={rs.get('repaired_f_ann_from_ann', 0)}, "
        f"f_ann<ann={rs.get('repaired_f_ann_before_ann', 0)}, "
        f"dropped_both_null={rs.get('dropped_both_ann_dates_missing', 0)}, "
        f"dropped_before_rp={rs.get('dropped_ann_before_report_period', 0)}, "
        f"dropped_inv_rp={rs.get('dropped_invalid_report_period', 0)}, "
        f"dedup_conflicts={rs.get('dedup_value_conflicts', 0)}"
    )
    return "\n".join(lines)
