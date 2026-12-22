import pandas as pd

from zer0share.catalog import (
    ADJ_FACTOR_SPEC,
    BASIC_SPEC,
    DAILY_BASIC_SPEC,
    DAILY_KLINE_SPEC,
    DIVIDEND_SPEC,
    NAMECHANGE_SPEC,
    STK_LIMIT_SPEC,
    STOCK_ST_SPEC,
    SUSPEND_D_SPEC,
)
from zer0share.query import QueryContext
from zer0share.query._helpers import format_date_columns
from zer0share.query.repository import (
    BaseParquetRepository,
    DailyPartitionRepository,
    SqlFilter,
    TableSpec,
    date_range_filters,
    eq_filter,
    in_filter,
)

UNIVERSE_COLS = ["trade_date", "universe", "ts_code"]


def _base_repo(ctx: QueryContext, spec) -> BaseParquetRepository:
    return BaseParquetRepository(ctx, spec)


def _daily_repo(ctx: QueryContext, spec) -> DailyPartitionRepository:
    return DailyPartitionRepository(ctx, spec)


def stock_basic(ctx: QueryContext, ts_code=None, name=None, market=None,
                list_status="L", exchange=None, is_hs=None, fields=None,
                limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query stock basic info (name, market, list_status, etc.)."""
    repo = _base_repo(ctx, BASIC_SPEC)
    filters = []
    if ts_code is not None:
        filters.append(eq_filter("ts_code", ts_code, BASIC_SPEC.columns))
    if name is not None:
        filters.append(eq_filter("name", name, BASIC_SPEC.columns))
    if market is not None:
        filters.append(eq_filter("market", market, BASIC_SPEC.columns))
    if list_status is not None:
        filters.append(eq_filter("list_status", list_status, BASIC_SPEC.columns))
    if exchange is not None:
        filters.append(eq_filter("exchange", exchange, BASIC_SPEC.columns))
    if is_hs is not None:
        filters.append(eq_filter("is_hs", is_hs, BASIC_SPEC.columns))
    return repo.query(fields=fields, filters=filters, limit=limit, offset=offset)


def namechange(ctx: QueryContext, ts_code=None, start_date=None,
               end_date=None, fields=None,
               limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query historical stock name changes (start_date/end_date filter ann_date)."""
    repo = _base_repo(ctx, NAMECHANGE_SPEC)
    filters: list[SqlFilter] = []
    if ts_code is not None:
        filters.append(in_filter("ts_code", ts_code, NAMECHANGE_SPEC.columns))
    filters.extend(
        date_range_filters("ann_date", None, start_date, end_date, NAMECHANGE_SPEC.columns)
    )
    return repo.query(fields=fields, filters=filters, limit=limit, offset=offset)


def daily(ctx: QueryContext, ts_code=None, trade_date=None,
          start_date=None, end_date=None, fields=None,
          limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily OHLCV bar data (open, high, low, close, vol, amount)."""
    return _daily_repo(ctx, DAILY_KLINE_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def adj_factor(ctx: QueryContext, ts_code=None, trade_date=None,
               start_date=None, end_date=None, fields=None,
               limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query back-adjustment factors for split/dividend-adjusted price calculation."""
    return _daily_repo(ctx, ADJ_FACTOR_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def daily_basic(ctx: QueryContext, ts_code=None, trade_date=None,
                start_date=None, end_date=None, fields=None,
                limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily fundamental indicators (PE, PB, market cap, turnover rate, etc.)."""
    return _daily_repo(ctx, DAILY_BASIC_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def dividend(ctx: QueryContext, ts_code=None, ex_date=None, start_date=None, end_date=None,
             ann_date=None, record_date=None, imp_ann_date=None, div_proc=None, fields=None,
             limit=None, offset=None, require_complete=False) -> pd.DataFrame:
    """History of executed distributions, partitioned and range-filtered by ex_date."""
    repo = _daily_repo(ctx, DIVIDEND_SPEC)
    filters = [eq_filter(key, value, DIVIDEND_SPEC.columns)
               for key, value in (("ann_date", ann_date), ("record_date", record_date),
                                  ("imp_ann_date", imp_ann_date), ("div_proc", div_proc))
               if value is not None]
    if require_complete:
        from zer0share.query.calendar import trade_cal

        start, end = ex_date or start_date, ex_date or end_date
        if start is None or end is None:
            raise ValueError("require_complete needs ex_date or bounded start/end dates")
        calendar = trade_cal(ctx, start_date=start, end_date=end, fields="cal_date,is_open")
        if calendar.empty:
            raise FileNotFoundError("dividend coverage needs a complete local trading calendar")
        dates = pd.to_datetime(calendar.cal_date).dt.strftime("%Y%m%d")
        expected = set(pd.date_range(start, end).strftime("%Y%m%d"))
        if set(dates) != expected:
            raise FileNotFoundError(
                "local trading calendar does not cover requested dividend dates"
            )
        missing = [date for date in dates.loc[calendar.is_open.astype(bool)]
                   if not (repo.table_dir / f"date={date}" / "data.parquet").exists()]
        if missing:
            raise FileNotFoundError(f"dividend partitions not synchronized: {missing[:10]} "
                                    f"({len(missing)} missing)")
    return repo.query(ts_code, ex_date, start_date, end_date, fields,
                      filters=filters, limit=limit, offset=offset)


def stock_st(ctx: QueryContext, ts_code=None, trade_date=None,
             start_date=None, end_date=None, fields=None,
             limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query ST/ST*/delisting-risk flag history per stock per trading day."""
    return _daily_repo(ctx, STOCK_ST_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def suspend_d(ctx: QueryContext, ts_code=None, trade_date=None,
              start_date=None, end_date=None, fields=None,
              limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily suspension records (stock halted from trading)."""
    return _daily_repo(ctx, SUSPEND_D_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def stk_limit(ctx: QueryContext, ts_code=None, trade_date=None,
              start_date=None, end_date=None, fields=None,
              limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily price limits (up_limit, down_limit, pre_close) per stock."""
    return _daily_repo(ctx, STK_LIMIT_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def universe(ctx: QueryContext, universe=None, ts_code=None, trade_date=None,
             start_date=None, end_date=None, fields=None,
             limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query universe membership snapshots (which stocks belong to which universe on each date)."""
    repo = _base_repo(
        ctx,
        TableSpec(
            name="universe",
            path_parts=("stock", "universe"),
            columns=UNIVERSE_COLS,
            parquet_pattern="name=*/date=*/data.parquet",
            sync_table="build-universe",
            order_by="universe, ts_code, trade_date",
            hive_partitioning=True,
            union_by_name=True,
        ),
    )
    filters: list[SqlFilter] = []
    if universe is not None:
        filters.append(eq_filter("universe", universe, UNIVERSE_COLS))
    if ts_code is not None:
        filters.append(in_filter("ts_code", ts_code, UNIVERSE_COLS))
    filters.extend(date_range_filters("trade_date", trade_date, start_date, end_date, UNIVERSE_COLS))
    df = repo.query(fields=fields, filters=filters, limit=limit, offset=offset)
    return format_date_columns(df, ["trade_date"])


def pro_bar(ctx: QueryContext, ts_code: str, start_date=None, end_date=None,
            asset: str = "E", adj=None, freq: str = "D", trade_date=None,
            ma=None, limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query adjusted OHLCV bars; adj='qfq' for forward-adjusted, 'hfq' for back-adjusted."""
    if asset != "E":
        raise NotImplementedError("local pro_bar currently only supports asset='E'")
    if freq != "D":
        raise NotImplementedError("local pro_bar currently only supports freq='D'")
    if ma:
        raise NotImplementedError("local pro_bar does not support ma yet")
    if adj not in (None, "qfq", "hfq"):
        raise ValueError("adj must be one of None, 'qfq', or 'hfq'")

    daily_df = daily(ctx, ts_code=ts_code, trade_date=trade_date,
                     start_date=start_date, end_date=end_date)
    if adj is None or daily_df.empty:
        result = daily_df
    else:
        factors = adj_factor(ctx, ts_code=ts_code, trade_date=trade_date,
                             start_date=start_date, end_date=end_date)
        if factors.empty:
            raise ValueError("same-date adj_factor data is required for adjusted bars")
        else:
            result = daily_df.merge(
                factors[["ts_code", "trade_date", "adj_factor"]],
                on=["ts_code", "trade_date"], how="left",
            ).sort_values(["ts_code", "trade_date"])
            missing = result["adj_factor"].isna()
            if missing.any():
                sample = result.loc[missing, ["ts_code", "trade_date"]].iloc[0]
                raise ValueError(
                    "missing same-date adj_factor for "
                    f"{sample['ts_code']} on {sample['trade_date']}"
                )
            invalid = result["adj_factor"] <= 0
            if invalid.any():
                sample = result.loc[invalid, ["ts_code", "trade_date"]].iloc[0]
                raise ValueError(
                    "non-positive same-date adj_factor for "
                    f"{sample['ts_code']} on {sample['trade_date']}"
                )
            price_columns = ["open", "high", "low", "close", "pre_close"]
            if adj == "qfq":
                base_factor = result.groupby("ts_code")["adj_factor"].transform("last")
                multiplier = result["adj_factor"] / base_factor
            else:
                multiplier = result["adj_factor"]
            for col in price_columns:
                result[col] = (result[col] * multiplier).round(2)
            result["change"] = (result["close"] - result["pre_close"]).round(2)
            result["pct_chg"] = (result["change"] / result["pre_close"] * 100).round(2)
            result = result.drop(columns=["adj_factor"])

    if offset is not None:
        result = result.iloc[offset:]
    if limit is not None:
        result = result.iloc[:limit]
    return result
