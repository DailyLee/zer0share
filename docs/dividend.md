# 分红送转准备

来源为 [Tushare dividend](https://tushare.pro/document/2?doc_id=103)，16 个公开字段完整落地至
`data/stock/dividend/date=YYYYMMDD/data.parquet`，按 `ex_date` 分区。按交易日调用、分页、原始记录去重，
空结果也落盘以证明已经同步。写入采用临时文件和原子替换；历史任务可断点续传，默认增量回看最近
90 天，更新后来修订的到账和上市日期。分红同步已纳入 stock/all 及调度注册。

```powershell
uv run python main.py sync --table dividend --start-date 20111013 --end-date 20261002
```

```python
from zer0share import pro_api
pro = pro_api()
events = pro.dividend(start_date="20250101", end_date="20251231", require_complete=True)
```

本地区间按除权日过滤，`require_complete=True` 必须指定有界区间并核实本地交易日历及每个开市日的
分区；不把缺失分区作为无分红。还支持股票代码、登记日、实施公告日、预案公告日、状态和 fields。
原始表保留预案及冲突记录；消费者必须筛选已实施记录、按经济事件去重并核验日期，不能全表逐行派息。
`cash_div_tax` 是税前每股现金红利；个人税率随持有期限变化，不应将 `cash_div` 当作账户实际税后金额。
当前历史记录不证明供应商逐日归档的公告版本，也不提供账户级零碎送股分配或个股应税面值。
