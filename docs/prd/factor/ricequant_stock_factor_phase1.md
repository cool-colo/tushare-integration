# 米筐股票因子一期采集需求

## 目标和交付范围

为后续建设米筐单源版 `dws_stock_factor_wide` 提供日频因子原始数据。一期开发 **71 个 `get_factor` 因子**的按需采集、历史回补、日常增量和覆盖查询。全部因子按米筐名称和 API 原值写入 `ricequant_stock_factor_daily`。本期验收限于采集链路，Tushare 口径对齐、宽表加工与切换、生产全量回补另行安排。

历史回补面向沪深 A 股，包含历史退市股票。全历史从 **2015-01-05** 起算，截止到请求范围内最近已就绪的交易日。覆盖查询采用同一历史起点。

[因子清单来源和候选目标列](../../reports/dws_stock_factor_wide_ricequant_coverage.csv) · [米筐因子文档](https://www.ricequant.com/doc/rqdata/python/stock-mod#rqdata-API-factors)

## 一期下载清单

`get_factor` 按因子名请求，可在同一请求中传入多个分类的名称。`type` 用于因子目录和任务配置。白名单共 **71 个**，包括重新采集的 `eod_indicator` 41 个、新增的 `other` 6 个、`operational_indicator` 10 个和 `financial_indicator` 14 个。全部 71 个支持历史回补及增量。

### 重新采集的 41 个 `eod_indicator` 因子

重采范围以现有 `ricequant_stock_valuation` 的 41 个因子为准。回补任务通过 `get_factor` 重新请求这 41 个因子的历史数据，将 API 响应写入新长表。

| 指标 | 数量 | `get_factor` 因子名 |
|---|---:|---|
| 市盈率及盈利收益率 | 4 | `pe_ratio_lyr`、`pe_ratio_ttm`、`ep_ratio_lyr`、`ep_ratio_ttm` |
| 市现率及现金流收益率 | 6 | `pcf_ratio_total_lyr`、`pcf_ratio_total_ttm`、`pcf_ratio_lyr`、`pcf_ratio_ttm`、`cfp_ratio_lyr`、`cfp_ratio_ttm` |
| 市净率及账面市值比 | 9 | `pb_ratio_lyr`、`pb_ratio_ttm`、`pb_ratio_lf`、`pb_ratio_1_lyr`、`pb_ratio_1_ttm`、`pb_ratio_1_lf`、`book_to_market_ratio_lyr`、`book_to_market_ratio_ttm`、`book_to_market_ratio_lf` |
| 股息率及 PEG | 3 | `dividend_yield_ttm`、`peg_ratio_lyr`、`peg_ratio_ttm` |
| 市销率及销售收入市值比 | 4 | `ps_ratio_lyr`、`ps_ratio_ttm`、`sp_ratio_lyr`、`sp_ratio_ttm` |
| 市值 | 5 | `market_cap`、`market_cap_2`、`market_cap_3`、`a_share_market_val_3`、`a_share_market_val_in_circulation` |
| 企业价值及倍数 | 10 | `ev_lyr`、`ev_ttm`、`ev_lf`、`ev_no_cash_lyr`、`ev_no_cash_ttm`、`ev_no_cash_lf`、`ev_to_ebitda_lyr`、`ev_to_ebitda_ttm`、`ev_no_cash_to_ebit_lyr`、`ev_no_cash_to_ebit_ttm` |

[现有估值采集字段定义](../../../ricequant_integration/matrix_sources.py#L51)

### 新增采集的 30 个因子

候选目标列仅记录选入采集清单的用途。本期以因子名为准采集原值，`return_on_equity` 同样纳入回补和增量开发。

| 米筐 `type` | `get_factor` 因子名 | `dws_stock_factor_wide` 候选目标列 |
|---|---|---|
| `other` | `return_on_asset` | `roa` |
| `other` | `return_on_invested_capital` | `roic` |
| `other` | `return_on_equity` | `q_roe` |
| `other` | `total_asset_turnover` | `assets_turn` |
| `other` | `inventory_turnover` | `inv_turn` |
| `other` | `account_receivable_turnover_rate` | `ar_turn` |
| `operational_indicator` | `account_receivable_turnover_days_lyr` | `arturn_days_lyr` |
| `operational_indicator` | `account_receivable_turnover_days_ttm` | `arturn_days_ttm` |
| `operational_indicator` | `account_receivable_turnover_rate_lyr` | `ar_turn_lyr` |
| `operational_indicator` | `account_receivable_turnover_rate_ttm` | `ar_turn_ttm` |
| `operational_indicator` | `inventory_turnover_lyr` | `inv_turn_lyr` |
| `operational_indicator` | `inventory_turnover_ttm` | `inv_turn_ttm` |
| `operational_indicator` | `operating_cycle_lyr` | `turn_days_lyr_0` |
| `operational_indicator` | `operating_cycle_ttm` | `turn_days_ttm_0` |
| `operational_indicator` | `total_asset_turnover_lyr` | `assets_turn_lyr` |
| `operational_indicator` | `total_asset_turnover_ttm` | `assets_turn_ttm` |
| `financial_indicator` | `interest_bearing_debt_lf` | `interestdebt_lf` |
| `financial_indicator` | `interest_bearing_debt_lyr` | `interestdebt_lyr` |
| `financial_indicator` | `interest_bearing_debt_ttm` | `interestdebt_ttm` |
| `financial_indicator` | `invested_capital_lf` | `invest_capital_lf` |
| `financial_indicator` | `invested_capital_lyr` | `invest_capital_lyr` |
| `financial_indicator` | `invested_capital_ttm` | `invest_capital_ttm` |
| `financial_indicator` | `net_debt_lyr` | `netdebt_lyr` |
| `financial_indicator` | `net_debt_ttm` | `netdebt_ttm` |
| `financial_indicator` | `non_interest_bearing_current_debt_lf` | `current_exint_lf` |
| `financial_indicator` | `non_interest_bearing_current_debt_lyr` | `current_exint_lyr` |
| `financial_indicator` | `non_interest_bearing_current_debt_ttm` | `current_exint_ttm` |
| `financial_indicator` | `non_interest_bearing_non_current_debt_lf` | `noncurrent_exint_lf` |
| `financial_indicator` | `non_interest_bearing_non_current_debt_lyr` | `noncurrent_exint_lyr` |
| `financial_indicator` | `non_interest_bearing_non_current_debt_ttm` | `noncurrent_exint_ttm` |

## v2 可复用的 `get_factor` 因子

v2 本期复用同一份 71 个因子白名单，优先使用上表 `other` 分类下的六个无后缀因子作为候选输入。后续也可从同一长表读取 `account_receivable_turnover_days_lyr`、`account_receivable_turnover_rate_lyr` 和 `interest_bearing_debt_lyr`，分别作为 `arturn_days_lyr_0`、`ar_turn_lyr_0` 和 `interestdebt_lyr_0` 的候选输入。

## 采集和发布

- **事实表。** 通用表名 `ricequant_stock_factor_daily`。业务键为 `(factor_name, trading_date, order_book_id)`，按同一顺序排序，按 `(toYYYYMM(trading_date), cityHash64(factor_name) % 16)` 分区。固定16桶，分区数不随因子数增长；2015—2026年最多约2304个非空分区。因子名用 `LowCardinality(String)`，值用 `Nullable(Float64)`，保留 `_batch_id` 和 `_ingest_time`。米筐和 `get_factor` 记在表级元数据里，因子分类、单位和启用范围记在小型目录里。行级内容核对使用批次或切片行数及摘要。
- **请求范围。** 在现有 RiceQuant CLI 增加 `stock_factor_daily` 和可重复的 `--factor`。回补支持 `--start`、`--end`、`--instrument`，历史回补须显式选择因子。增量默认读取配置中已启用的因子，各自从已完成覆盖边界回看 7 个自然日。按月组织请求，并复用股票批次、现有配额预检、暂停续传和运行日志。临时样本股票范围使用独立覆盖记录。
- **写入和生效。** 每个切片按因子、日期区间和证券范围持久暂存；按固定桶合成完整月份分区，再原子 `REPLACE PARTITION`。正式表只保留当前值，不增加发布清单、版本列或当前视图。API实际返回的业务键覆盖旧记录，返回NULL同样覆盖；未请求因子、日期、证券和本次未返回的旧业务键保留。一个月内合并更新同桶的因子，避免逐因子反复替换同桶。完成标记在原子替换后记录，失败可从持久暂存幂等恢复。coverage只记录进度，不控制数据可见性。各桶独立原子生效，不承诺全部71个因子同时生效。
- **异常和缺值。** 有效零保留，返回行中的 NaN 归为 NULL。出现无穷值时保留源观测并告警。请求失败、因子响应缺列、同键冲突和越界数据均作为未完成处理。成功返回的无记录、明确的 NULL 和未完成请求在覆盖记录中分别可查。只有得到源端撤回的明确信号时才作废已有值；当前get_factor没有此类标记，不从缺行或NULL推断撤回。
- **原值和时间。** 因子按 API 原值入库。因子目录记录米筐的单位和因子名称。`trading_date` 为米筐因子观察日，`_ingest_time` 为本地入库时间。日频接口未逐条返回财报公告日。
- **覆盖查询。** 按因子、月份和请求证券范围展示请求状态、覆盖起止日期、返回行数和有限值数量。需能查出返回 NULL、正负无穷、成功空响应以及未完成请求。

## 开发验收

1. **因子目录和原值写入。** 核对 71 个请求名称及分类，使用沪深股票的小样本覆盖全部因子，检查 API 返回与长表的因子名、观察日、证券代码和原值。对 41 个 `eod_indicator` 确认写入的数据来自本次 API 请求。覆盖有限值、有效零、NULL、正负无穷、空响应和缺列等情形。
2. **回补和增量。** 用同一因子、月份和证券范围重复回补，正式表业务键唯一且数值一致。模拟配额暂停、替换后完成标记前中断、旧值被源显式修订为 NULL，以及仅补一个新因子。核对同桶其他因子、未请求日期、未请求股票和缺行旧值及覆盖记录。验证增加因子不会改变已有桶归属。
3. **查询和试运行。** 在隔离环境用小范围样本验证整月与部分月份的切片，覆盖 2015 年起点和近期交易日。检查按因子、日期和证券范围查询的结果及覆盖统计，记录请求次数、配额、写入行数、查询扫描行数和耗时。
