---
name: zer0share-local-data
description: 教任意 AI 智能体如何使用 zer0share 本地化的 A 股 / ETF / 指数 / 行业 / 期货 / 期权数据。数据已由 zer0share 同步到本地 Parquet + DuckDB，通过 `from zer0share import pro_api` 用 Tushare-like 接口查询，全程离线、不访问在线 Tushare、不消耗积分。当用户用中文或英文请求本地行情、复权价格、每日指标、指数成分、行业分类、股票池、期货/期权数据，或问“这些本地数据怎么用”时使用本技能。
---

# zer0share-local-data

用本地 zer0share 数据回答金融数据请求。查询接口刻意做成和 Tushare Pro 一样，但**数据源是本地 Parquet 文件、经 DuckDB 查询**，不联网、不消耗 Tushare 积分。

## 何时用 / 不用

- ✅ 用户想查已同步到本地的 A 股/ETF/指数/行业/期货/期权行情、复权价、每日指标、成分股、股票池。
- ✅ 用户在做回测、选股、因子研究，需要可复现的历史快照。
- ❌ 不要用在线 Tushare 来完成查询任务；不要为本地查询要求 `TUSHARE_TOKEN`。
- ❌ 本地没有的领域（财报、宏观、实时行情、新闻公告、港美股、非 ETF 基金）不要编造，直接说明本地不支持。

## 黄金规则

1. 入口固定用 `from zer0share import pro_api`。
2. 日期一律 `YYYYMMDD` 字符串（如 `"20240131"`）。
3. `trade_date`（某一天）**不要**和 `start_date`/`end_date`（区间）同时传。
4. 先小范围试探（少量字段 + 短区间），需要时再扩大。
5. 复权行情默认前复权：`pro_bar(..., adj="qfq")`；用户要后复权用 `hfq`，要不复权则不传 `adj`。
6. 空结果不一定是错误——先判断原因（未同步 / 非交易日 / 未上市 / 过滤过窄 / 接口未实现）再回答。
7. 假设数据必须已在本地。缺表时，明确告诉用户需要跑哪条同步命令（见“排障”）。

## 环境自检

查询前先确认能导入 zer0share：

```bash
uv run python -c "from zer0share import pro_api; print(type(pro_api()).__name__)"
```

- 报导入/配置错误 → 直接反馈错误，别继续查询。
- 能导入但查询抛 `FileNotFoundError` → 该表还没同步（见“排障”）。

## 两种查询方式

### 方式一：Python（推荐）

```python
from zer0share import pro_api

pro = pro_api()  # 默认读 config/settings.toml 的 data_dir

# 直接按接口名调用
daily = pro.daily(ts_code="000001.SZ", start_date="20240101", end_date="20240131")

# 或动态分发接口名
daily = pro.query("daily", ts_code="000001.SZ", start_date="20240101", end_date="20240131")
```

### 方式二：命令行脚本（适合快速看一眼）

```bash
uv run python skills/zer0share-data/scripts/query_local.py daily \
  --params '{"ts_code":"000001.SZ","start_date":"20240101","end_date":"20240131"}' \
  --head 10
```

## 中文意图 → 本地接口

| 用户想要 | 用哪个接口 |
|---|---|
| 股票基础资料（名称/上市状态/行业） | `stock_basic` |
| 交易日历 | `trade_cal` |
| 股票日线行情 | `daily`；要复权用 `pro_bar` |
| 复权因子 | `adj_factor` |
| 估值/每日指标（总市值、流通市值、PE、换手率…） | `daily_basic` |
| ST / 停牌 / 涨跌停 | `stock_st` / `suspend_d` / `stk_limit` |
| 宽基指数日线 | `index_daily` |
| 指数成分与权重（沪深300/中证500/1000） | `index_weight` |
| 申万行业分类 / 成分 | `index_classify` / `index_member_all` |
| 中信行业成分 | `ci_index_member` |
| 申万行业指数日线 | `sw_daily` |
| 股票池（研究池/交易池/300/500/1000/小盘） | `universe` |
| ETF 基础/日线/复权/份额/持仓 | `etf_basic` / `fund_daily` / `fund_adj` / `etf_share_size` / `etf_sh_cons` |
| 期货合约/日线/持仓/仓单/结算/主连/涨跌停/周月线 | `fut_basic` / `fut_daily` / `fut_holding` / `fut_wsr` / `fut_settle` / `fut_mapping` / `ft_limit` / `fut_weekly` / `fut_monthly` / `fut_index_daily` / `fut_weekly_detail` |
| 期权合约/日线 | `opt_basic` / `opt_daily` |

完整参数、可选字段和全部接口清单见 `skills/zer0share-data/references/api.md`。

## 常用配方

```python
from zer0share import pro_api
pro = pro_api()

# 1) 单只股票前复权日线（研究最常用）
qfq = pro.pro_bar(ts_code="000001.SZ", start_date="20240101", end_date="20240630", adj="qfq")

# 2) 某天全市场每日指标，只取市值列
mv = pro.daily_basic(trade_date="20240131", fields="ts_code,trade_date,total_mv,circ_mv,pe,turnover_rate")

# 3) 剔除 ST：先查当天 ST 名单，再从股票池/行情里排除
st = pro.stock_st(trade_date="20240131")          # 含 ST 标记的股票
st_codes = set(st["ts_code"]) if not st.empty else set()

# 4) 沪深300 当日成分与权重
hs300 = pro.index_weight(index_code="399300.SZ", start_date="20240101", end_date="20240131")

# 5) 某只股票所属申万行业（可含历史变更）
ind = pro.index_member_all(ts_code="000001.SZ", is_new="Y")

# 6) 已构建的交易股票池（需先 build-universe）
pool = pro.universe("univ_trade_hs300", trade_date="20240131")
```

## 日期与默认值

- “最近走势”：用本地可得的最近约 20 个交易日；若不确定本地覆盖范围，先小范围试探或直接问用户要区间。
- “今年以来”：本年 1 月 1 日 至 本地最新可得日期。
- “这段时间”未给区间：默认约 3 个月。
- 拿不准本地数据到哪天：先查 `trade_cal` 或对目标表做一次小区间查询，确认覆盖范围。

## 输出约定

除非用户只要原始数据，否则回答应包含：

1. 一句话结论。
2. 数据区间 + 用到的本地接口。
3. 关键表格或指标。
4. 注意事项：未同步的表、空结果、非交易日、不支持的接口、本地快照的局限。

## 排障

**查询抛 `FileNotFoundError` 或结果为空且怀疑没数据** → 该表还没同步。告诉用户在项目根目录执行对应命令（`--start-date` 可限定回填起点，如近 10 年用 `20160101`；不带则从各表起始日全量）：

```bash
uv run python main.py sync --table trade_cal                       # 交易日历（其它日频表的前置，必须先有）
uv run python main.py sync --table basic                           # 股票基础信息
uv run python main.py sync --table daily_kline --start-date 20160101
uv run python main.py sync --table adj_factor  --start-date 20160101
uv run python main.py sync --table daily_basic --start-date 20160101
uv run python main.py sync --stock             --start-date 20160101   # 一次同步整个股票专题
uv run python main.py build-universe                               # 构建股票池
uv run python main.py status                                       # 查看各表已同步到哪天
```

**空 DataFrame 的常见原因**（不都是错误）：表未同步该区间 / 当天非交易日 / 该标的当时未上市 / 过滤条件过窄 / 该接口本地未实现。

**同步时遇到网络异常**：本地同步在请求异常（HTTP 502、频率超限等）时会**主动抛错并在终端/`logs/pipeline.log` 记录**（日频表会自动重试 5s→15s→45s，仍失败才中断），不会静默把失败当成“无数据”。企业微信/飞书告警仅在 `config/settings.toml` 里 `[notifier] enabled = true` 且配置了 webhook 时才推送。

## 本地不支持的领域

财报三大表、宏观数据、实时行情、新闻公告、港股、美股、非 ETF 基金等，zer0share 本地当前不提供。用户问到时，明确说明无法用本地数据回答，不要编造。
