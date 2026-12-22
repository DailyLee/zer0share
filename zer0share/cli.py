import datetime as dt
from pathlib import Path

import click

from zer0share.config import load_config
from zer0share.logging import init_logger
from zer0share.notifier import build_notifier
from zer0share.pipeline import Pipeline
from zer0share.quality.models import QualityRunOptions
from zer0share.quality.reporter import QualityReporter, format_summary
from zer0share.quality.runner import QualityRunner
from zer0share.quality.targets import select_targets
from zer0share.sources import DataSources, RiceQuantFetcher, TushareFetcher
from zer0share.storage import MetaStore
from zer0share.universe import build_universes, build_universes_range


def _validate_date(ctx, param, value):
    if value is None:
        return None
    try:
        dt.datetime.strptime(value, "%Y%m%d")
        return value
    except ValueError:
        raise click.BadParameter("格式应为 YYYYMMDD，例如 20240102")


def _parse_date(s: str):
    return dt.datetime.strptime(s, "%Y%m%d").date()


def _make_pipeline(config_path: str = "config/settings.toml") -> Pipeline:
    cfg = load_config(Path(config_path))
    init_logger(cfg.log_path)
    sources = DataSources(
        tushare=TushareFetcher(cfg.tushare_token),
        ricequant=(
            RiceQuantFetcher(
                username=cfg.ricequant.username,
                password=cfg.ricequant.password,
                license_key=cfg.ricequant.license_key,
            )
            if cfg.ricequant.enabled
            else None
        ),
    )
    notifier = build_notifier(cfg.notifier)
    return Pipeline(cfg, sources, notifier)


@click.group()
def cli():
    pass


FUTURES_TABLES = [
    "fut_basic",
    "fut_daily",
    "fut_holding",
    "fut_wsr",
    "fut_settle",
    "fut_mapping",
    "ft_limit",
    "fut_weekly",
    "fut_monthly",
    "fut_index_daily",
    "fut_weekly_detail",
]

OPTIONS_TABLES = [
    "opt_basic",
    "opt_daily",
]

ETF_TABLES = [
    "fund_daily",
    "fund_adj",
    "etf_share_size",
    "etf_sh_cons",
    "etf_basic",
    "etf_index",
]

STOCK_TABLES = [
    "basic",
    "namechange",
    "trade_cal",
    "daily_kline",
    "adj_factor",
    "dividend",
    "financial_pit",
    "daily_basic",
    "stock_st",
    "suspend_d",
    "stk_limit",
    "index_daily",
    "index_weight",
    "idx_anns",
    "industry",
    "sw2014_member",
    "sw_daily",
    "ci_member",
]

RICEQUANT_TABLES = [
    "ricequant_basic",
    "ricequant_stock_minute",
    "ricequant_etf_basic",
    "ricequant_etf_minute",
]

SYNC_TABLES = [
    *STOCK_TABLES,
    *FUTURES_TABLES,
    *OPTIONS_TABLES,
    *ETF_TABLES,
    *RICEQUANT_TABLES,
]


@cli.command()
@click.option(
    "--table",
    type=click.Choice(SYNC_TABLES),
    default=None,
)
@click.option("--all", "sync_all", is_flag=True, default=False)
@click.option("--stock", "sync_stock", is_flag=True, default=False)
@click.option("--futures", "sync_futures", is_flag=True, default=False)
@click.option("--options", "sync_options", is_flag=True, default=False)
@click.option("--etf", "sync_etf", is_flag=True, default=False)
@click.option("--ricequant", "sync_ricequant", is_flag=True, default=False)
@click.option("--start-date", default=None, callback=_validate_date)
@click.option("--end-date", default=None, callback=_validate_date)
def sync(
    table: str | None,
    sync_all: bool,
    sync_stock: bool,
    sync_futures: bool,
    sync_options: bool,
    sync_etf: bool,
    sync_ricequant: bool,
    start_date: str | None,
    end_date: str | None,
) -> None:
    """同步数据。"""
    if end_date is not None and start_date is None:
        raise click.UsageError("--end-date requires --start-date")
    if start_date is not None and end_date is not None and end_date < start_date:
        raise click.UsageError("--end-date must be on or after --start-date")

    with _make_pipeline() as pipeline:
        if table is not None and (start_date is not None or end_date is not None):
            job = pipeline.registry.get(table)
            if job is not None and not job.supports_date_range:
                raise click.UsageError("date range options are only supported for daily partitioned tables")

        if sync_all:
            pipeline.run_all(start_date=start_date, end_date=end_date)
        elif sync_stock:
            for t in STOCK_TABLES:
                pipeline.run(t, start_date=start_date, end_date=end_date)
        elif sync_futures:
            for t in FUTURES_TABLES:
                pipeline.run(t, start_date=start_date, end_date=end_date)
        elif sync_options:
            for t in OPTIONS_TABLES:
                pipeline.run(t, start_date=start_date, end_date=end_date)
        elif sync_etf:
            for t in ETF_TABLES:
                pipeline.run(t, start_date=start_date, end_date=end_date)
        elif sync_ricequant:
            for t in RICEQUANT_TABLES:
                pipeline.run(t, start_date=start_date, end_date=end_date)
        elif table is not None:
            pipeline.run(table, start_date=start_date, end_date=end_date)
        else:
            raise click.UsageError("需要指定 --table、--stock、--futures、--options、--etf、--ricequant 或 --all")


@cli.group()
def quality():
    """数据质检。"""


@quality.command("check")
@click.option("--table", "table_name", default=None)
@click.option(
    "--market",
    type=click.Choice(["stock", "index", "etf", "futures", "options"]),
    default=None,
)
@click.option("--all", "all_targets", is_flag=True, default=False)
@click.option(
    "--mode",
    type=click.Choice(["full", "daily"]),
    default="daily",
    show_default=True,
)
@click.option("--start-date", default=None, callback=_validate_date)
@click.option("--end-date", default=None, callback=_validate_date)
@click.option("--date", "single_date", default=None, callback=_validate_date)
def quality_check(
    table_name: str | None,
    market: str | None,
    all_targets: bool,
    mode: str,
    start_date: str | None,
    end_date: str | None,
    single_date: str | None,
) -> None:
    """检查本地 Parquet 数据质量。"""
    if mode == "full" and (start_date is None or end_date is None):
        raise click.UsageError("full mode requires --start-date and --end-date")
    if mode == "daily" and (start_date is not None or end_date is not None):
        raise click.UsageError("daily mode uses --date, not --start-date/--end-date")
    if mode == "full" and single_date is not None:
        raise click.UsageError("full mode does not use --date")

    try:
        targets = select_targets(table=table_name, market=market, all_targets=all_targets)
    except ValueError as exc:
        raise click.UsageError(str(exc)) from exc

    cfg = load_config(Path("config/settings.toml"))
    options = QualityRunOptions(
        mode=mode,
        tables=tuple(target.table for target in targets),
        start_date=start_date,
        end_date=end_date,
        date=single_date,
    )
    report = QualityRunner(cfg.data_dir).run(options)
    QualityReporter(Path("reports") / "quality").write(report)
    click.echo(format_summary(report))
    if report.fail_count > 0:
        raise click.exceptions.Exit(1)


@cli.command("build-universe")
@click.option("--date", "trade_date", default=None, callback=_validate_date)
@click.option("--start-date", default=None, callback=_validate_date)
@click.option("--end-date", default=None, callback=_validate_date)
@click.option(
    "--allow-degraded-universe/--strict-pit",
    default=True,
    show_default=True,
    help="默认允许缺少 stock_st 时降级；--strict-pit 可要求完整历史 ST 数据",
)
def build_universe_cmd(
    trade_date: str | None,
    start_date: str | None,
    end_date: str | None,
    allow_degraded_universe: bool,
) -> None:
    """构建股票池。"""
    if trade_date is not None and (start_date is not None or end_date is not None):
        raise click.UsageError("--date cannot be used with --start-date or --end-date")

    cfg = load_config(Path("config/settings.toml"))
    init_logger(cfg.log_path)
    if trade_date is not None:
        counts = build_universes(
            cfg.data_dir,
            _parse_date(trade_date),
            allow_degraded_universe=allow_degraded_universe,
        )
        for name, count in counts.items():
            click.echo(f"{name}: {count}")
        return

    summary = build_universes_range(
        cfg.data_dir,
        start_date=_parse_date(start_date) if start_date is not None else None,
        end_date=_parse_date(end_date) if end_date is not None else None,
        allow_degraded_universe=allow_degraded_universe,
    )
    click.echo(
        f"range: {summary['start_date']} ~ {summary['end_date']}, "
        f"trading_days: {summary['trading_days']}, "
        f"built: {summary['built_days']}, skipped: {summary['skipped_days']}"
    )
    for name, count in summary["counts"].items():
        click.echo(f"{name}: {count}")


@cli.command()
def status() -> None:
    """显示各表最后更新时间。"""
    cfg = load_config(Path("config/settings.toml"))
    with MetaStore(cfg.db_path) as store:
        for table in SYNC_TABLES:
            last = store.get_last_date(table)
            click.echo(f"{table}: {last or '从未同步'}")


@cli.command("scheduler")
@click.argument("action", type=click.Choice(["start"]))
def scheduler_cmd(action: str) -> None:
    """启动定时调度。"""
    from zer0share.scheduler import start_scheduler

    start_scheduler()


@cli.command("sync-financial")
@click.option(
    "--mode",
    type=click.Choice(["full", "incremental"]),
    default="full",
    show_default=True,
    help="full: 按 ts_code 断点续传全历史拉取；incremental: 基于 disclosure_date 定向重拉",
)
@click.option(
    "--tables",
    default="income,balancesheet,cashflow",
    show_default=True,
    help="逗号分隔的财务报表名（仅支持 income,balancesheet,cashflow）",
)
@click.option("--start-date", default="20120101", show_default=True, callback=_validate_date)
@click.option("--end-date", default=None, callback=_validate_date)
@click.option("--rpm", type=int, default=70, show_default=True, help="每分钟最大请求数（默认 70，低于 80 硬限）")
@click.option("--exclude-bj", is_flag=True, default=False, help="排除北交所 .BJ 代码")
@click.option("--ts-codes", default=None, help="逗号分隔的指定股票代码（如冒烟测试）")
@click.option("--lookback-days", type=int, default=20, show_default=True, help="增量模式回看天数")
@click.option("--disclosure-quarters", type=int, default=6, show_default=True, help="增量模式同步最近几个报告期")
@click.option("--disclosure-periods", default=None, help="增量模式显式指定报告期 end_date，逗号分隔")
@click.option("--force-refresh", is_flag=True, default=False, help="忽略已完成断点强制重拉")
@click.option("--config", "config_path", default="config/settings.toml", show_default=True)
def sync_financial_cmd(
    mode: str,
    tables: str,
    start_date: str,
    end_date: str | None,
    rpm: int,
    exclude_bj: bool,
    ts_codes: str | None,
    lookback_days: int,
    disclosure_quarters: int,
    disclosure_periods: str | None,
    force_refresh: bool,
    config_path: str,
) -> None:
    """同步 A 股三大财务报表及 disclosure_date（非 VIP 接口，支持断点续传）。"""
    from zer0share.fetcher import TushareProClient
    from zer0share.financial_schema import FINANCIAL_TABLES
    from zer0share.sync.financial import default_checkpoint_db_path, sync_financial_statements

    parsed_tables = tuple(t.strip() for t in tables.split(",") if t.strip())
    if not parsed_tables or any(t not in FINANCIAL_TABLES for t in parsed_tables):
        raise click.UsageError(f"--tables 仅支持 {','.join(FINANCIAL_TABLES)}")
    if end_date is not None and end_date < start_date:
        raise click.UsageError("--end-date must be on or after --start-date")
    if rpm <= 0:
        raise click.UsageError("--rpm must be positive")

    parsed_codes = [c.strip() for c in ts_codes.split(",") if c.strip()] if ts_codes else None
    parsed_periods = (
        [p.strip() for p in disclosure_periods.split(",") if p.strip()]
        if disclosure_periods
        else None
    )

    cfg = load_config(Path(config_path))
    init_logger(cfg.log_path)
    pro_client = TushareProClient(cfg.tushare_token)
    ckpt_path = default_checkpoint_db_path(cfg.db_path)

    summary = sync_financial_statements(
        data_dir=cfg.data_dir,
        checkpoint_db_path=ckpt_path,
        pro_client=pro_client,
        mode=mode,
        tables=parsed_tables,
        start_date=start_date,
        end_date=end_date,
        rpm=rpm,
        exclude_bj=exclude_bj,
        ts_codes=parsed_codes,
        lookback_days=lookback_days,
        disclosure_quarters=disclosure_quarters,
        disclosure_periods=parsed_periods,
        force_refresh=force_refresh,
    )
    if summary.gap_warning is not None:
        click.echo(f"WARNING: {summary.gap_warning}", err=True)
    click.echo(
        f"mode={summary.mode} codes={summary.changed_codes}/{summary.total_codes} "
        f"done={summary.done} empty={summary.empty} skipped={summary.skipped} "
        f"failed={summary.failed} elapsed={summary.elapsed_seconds:.1f}s"
    )
    if sum(summary.failed.values()) > 0:
        raise click.exceptions.Exit(1)


@cli.command("build-financial-pit")
@click.option("--output", "output_path", default=None, help="输出 PIT Parquet 路径（默认 data/stock/financial_pit/values.parquet）")
@click.option("--audit-output", "audit_path", default=None, help="审计摘要 JSON 路径")
@click.option("--jump-threshold", type=float, default=0.30, show_default=True, help="重述异常跳变阈值（如 0.30 表示 >=30%）")
@click.option("--strict-anomalies", is_flag=True, default=False, help="发现重述异常时返回非零退出码（用于自动化门禁）")
@click.option("--min-year", type=int, default=2012, show_default=True)
@click.option("--max-year", type=int, default=2026, show_default=True)
@click.option("--config", "config_path", default="config/settings.toml", show_default=True)
def build_financial_pit_cmd(
    output_path: str | None,
    audit_path: str | None,
    jump_threshold: float,
    strict_anomalies: bool,
    min_year: int,
    max_year: int,
    config_path: str,
) -> None:
    """构建并强校验 downstream schema:financial-pit-values@1 长表及配套 sidecar。"""
    from zer0share.financial_pit import build_financial_pit, format_pit_audit_summary

    cfg = load_config(Path(config_path))
    init_logger(cfg.log_path)
    audit = build_financial_pit(
        cfg.data_dir,
        output_path=Path(output_path) if output_path else None,
        audit_path=Path(audit_path) if audit_path else None,
        min_year=min_year,
        max_year=max_year,
        jump_threshold=jump_threshold,
    )
    click.echo(format_pit_audit_summary(audit))
    if strict_anomalies and audit.get("anomalies_total", 0) > 0:
        raise click.exceptions.Exit(1)
