# ClickHouse 普通视图

在源表所在数据库执行对应 SQL。例如米筐融资融券视图：

```bash
clickhouse-client --database default < tushare_integration/sql/views/dwdview_ricequant_stock_securities_margin.sql
```

`dwdview_ricequant_stock_securities_margin` 的 23 列名称、顺序和类型均与 `dwd_stock_margin_trading` 一致。重复执行 SQL 会更新视图定义。

- `ts_code`、`source_code`、`instrument_id` 和 `exchange` 使用 `SH`、`SZ`、`BJ` 交易所代码。`source_code` 与 `ts_code` 的值相同，其余血缘字段保留米筐原值。
- `available_trade_date` 为 `Date32`。读取该字段时如遇源数据的可用日为空，查询会报错。
- 金额单位为元。沪深历史和近期同日同证券的抽查表明，`rqyl`、`rqchl`、`rqmcl` 的米筐股数可直接映射。早期沪市 `rqye`、`rzrqye` 存在精度及个别源值差异，深市个别 `rqchl` 有源值差异，均保留米筐原值和空值。
- `name` 取米筐证券主表同日采集的简称，缺少同日采集记录时为 `NULL`。历史补录快照可能带有后来的简称，简称也可能与 Tushare 的交易所显示名不同。
- 行覆盖随米筐源表变化。2026-12-16 米筐覆盖 3,540 条沪深记录，Tushare 覆盖 4,493 条记录，其中北交所 356 条。
