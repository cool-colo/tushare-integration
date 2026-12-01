# source_matrix 待下载数据接入

本次处理 `docs/reports/v3_ricequant_source_assessment/source_matrix.csv` 中 **7 项“需开发下载”**，
拆为下列10个独立接口数据集。评估报告及其 CSV 保持不变；“已接入待适配”、DWS 派生、
研报“接口待核”及“继续依赖 Tushare”的项目不在这次下载开发范围，不切换 v2/v3 生产来源。

## 数据集及表

所有 DWD 名称均为 `dwd_` 加上表中 ODS 名称，保留原字段，不伪装为 Tushare 同名表。

| 数据集 | API | ODS 表 | 日期筛选 |
| --- | --- | --- | --- |
| `stock_turnover_rate` | `get_turnover_rate` | `ricequant_stock_turnover_rate` | 交易日 |
| `stock_shares` | `get_shares` | `ricequant_stock_shares` | 交易日；SDK展开值 |
| `stock_valuation` | `get_factor` | `ricequant_stock_valuation` | 交易日 |
| `stock_connect` | `get_stock_connect` | `ricequant_stock_connect` | 持股交易日 |
| `stock_securities_margin` | `get_securities_margin` | `ricequant_stock_securities_margin` | 交易日 |
| `stock_holder_number` | `get_holder_number` | `ricequant_stock_holder_number` | 公告日 `info_date` |
| `stock_abnormal` | `get_abnormal_stocks` | `ricequant_stock_abnormal` | 上榜日期 |
| `stock_abnormal_detail` | `get_abnormal_stocks_detail` | `ricequant_stock_abnormal_detail` | 上榜日期 |
| `stock_main_shareholder` | `get_main_shareholder(is_total=True)` | `ricequant_stock_main_shareholder` | 公告日 `info_date` |
| `stock_main_floatholder` | `get_main_shareholder(is_total=False)` | `ricequant_stock_main_floatholder` | 公告日 `info_date` |

`matrix_start_date` 默认 **2015-01-01**，`matrix_batch_size` 默认200。它们独立于既有行情、财务及分红的起点。
公告接口按2015年起的公告窗口查询，因此可包含2014年报告期；不将报告截止日期错误地用作接口筛选日期。
起点是请求边界，不保证接口在2015年已有数据；无源数据的历史切片保持空，不从 Tushare 补值。
可用股票范围来自 `all_instruments(type='CS', market='cn')`，包含退市股，排除200/900开头的B股。
不以 Tushare 自动替补当前米筐账号不支持的北交所股票域。

## 字段及时间语义

- 换手率保留 `today/week/month/year/current_year` 的源百分数，窗口平均定义不混用。
- 股本保留六个源字段，单位股。`get_shares` 的公共 SDK 会向交易日展开，并可能对优先股字段补0；
  我们不再次补值，不能把展开日期当原始股本变动日或公开公告日。
- 估值固定下载已经验证的 `eod_indicator` 类别41个字段，不抓13,677个全部因子。
  市值及EV保留元，比率保留原尺度（股息率等不自动乘100）；供应商成品TTM只原样保存，不代替三大报表加工。
  官方定义的30个商型比率在 ODS 和 DWD 均保留源 `inf/-inf`，不转 NULL、补零、封顶或删除整行。
  白名单见 `VALUATION_RATIO_FIELDS`；11个市值/EV金额及其他数据集仍拒绝无穷值，新增字段不自动放行。
  每个含无穷值的批次输出 `source_infinity_preserved` WARNING，包含字段、正负计数及最多3个证券/日期样本。
  源缺失值仍保持 NULL；无穷值与有限值、NULL及不同符号的无穷值的记录哈希彼此区分，同键冲突仍拒收。
- 北向汇总与参与者明细是不同粒度，独立保存。融资融券的源金额按元、数量按股保存；
  沪深接口字段覆盖有差异，缺失余额不以其他金额或数量推算。
- 股东总户数、A股户数、各户均指标分别保存。两类十大股东独立保存源比例、属性、质押及冻结股数；
  接口不提供 `hold_amount/hold_change`，不得推算或跨源填补这些缺项。
- 龙虎榜事件身份包括类型、起止窗口和原因；机构明细身份包括类型、方向、排名、机构及原因。
  `cum` 不是买卖总和。SDK 3.8.1 把上榜事件的 `abnormal_e_date` 设置为上榜日期；
  机构明细未提供完整窗口时，不补造窗口字段，不把金额直接映射为 Tushare 的净买卖因子。

公告型 DWD 用 `event_date=end_date`，公开可用日取 `info_date` 之后严格下一交易日。
日频 DWD 用 `event_date=trading_date`，按项目约定取观察日后下一交易日；这是代理规则，
不是源实际公告时间。缺失日历映射时可用日期保持 NULL，`availability_basis` 明确标注原因。
日历元数据查询到本次数据截止日后14天，不让其他行情采集器处理未来日期。
`rice_create_tm` 只表示供应商入库时间，不能用作公开可用日期。

这些源不提供完整历史修订链，ODS/DWD 保留**当前权威值**，并保留 `source_history_basis` 标签，
不把未来自行观察到的变化伪装成历史源版本。新的 DWD 使用 `source_current_values: true`，
直接投影唯一业务键，避免不必要的全表版本窗口排序；既有 Tushare/米筐 DWD 默认版本逻辑不变。

### 估值无穷值的证据及下游规则

[米筐估值指标定义](https://www.ricequant.com/doc/rqdata/python/stock-mod#financial_indicators-value)：
`ps_ratio_lyr = market_cap_3 / operating_revenue_lyr_0`，LYR 使用查询时点最近已披露的年报。
2026-11-30 实测 `000892.XSHE`：2015-04-21 分母为10,965,958.04元，市销率427.239122；
2015-04-22 起分母为0，市销率为 `inf`，销售收益率 `sp_ratio_lyr` 为0。
`get_pit_financials_ex(date='20150430', statements='all')` 返回2014q4的公告日为2015-04-22，营业收入为0。
官方文档没有另行定义 `inf` 的特殊业务标签；上述公式、因子和PIT接口结果支持该样本的分母为零解释，
不能把所有字段的无穷值都判定为有效业务数据。

ODS/DWD保留原值用于追溯及区分源缺失，ClickHouse `Nullable(Float64)` 不需要迁移类型。
DWS/模型若要求有限输入，应对相应指标显式用 `isFinite` 过滤或转 NULL，并记录其无穷值状态；
不可无条件加入均值、标准化等计算，也不以其他数据源替补。
这次只放宽此前拒收的源比率，不更改既有有限值、字段、键、时间口径或记录哈希算法，
因此保持原契约哈希及持久stage/游标，可直接恢复修复前失败的同一回补请求。

## 续传与按需回补

普通 MergeTree 按源日期月份分区，不使用 raw 表或后台去重。所有 API 请求经过统一 `_fetch`，
具有额度预检、用量观测、心跳和结束汇总。持久 staging 保存当前月份的已下载股票批次。

- 发布只替换请求日期范围及请求股票；月内其他日期、未请求股票都从原表保留。
- 同键完全相同行可去重；同键不同值、主键缺失、未映射新增字段均明确报错，不任意选值。
- 月游标绑定原始范围、股票目录、接口契约哈希及最后已写入股票。跨日先完成保存范围，再扩展。
- 同一未完成回补请求有 bundle 完成清单：重跑跳过已经完成的数据集和月份，只继续未完成部分。
  首次任务的数据截止日也被保存；若恢复时截止日已推进，原范围全部完成后按增量窗口补齐扩展。
- 一次**已全部成功**的 backfill 再次执行，视为有意刷新，重新请求；bootstrap 可跳过已完成相同范围。
- 指定几只股票的完成状态不能推进全市场的增量水位。独立区间请求和独立股票范围各自记录覆盖状态。
- 日频增量回看7个自然日；公告型回看365天的公告窗口，不按报告期回看。
  这能接住近期披露，不保证发现更早公告日期的静默修订；更早范围可以显式 backfill。

控制表里的 `bundle:`、`universe:` 行是协调元数据，不能当业务月份或数据行数统计。
后续更改源字段、键或时间语义时，先迁移目标表及持久stage；契约变更不能继续使用旧游标并声称完整。

## 构建、验证与运行

```bash
sudo docker build --build-arg PIP_SOURCE=https://pypi.tuna.tsinghua.edu.cn/simple \
  -t tushare-integration:ricequant-matrix .

sudo docker run --rm --net=host --env-file "$PWD/ricequant.env" \
  tushare-integration:ricequant-matrix python -m scripts.verify_ricequant_matrix
```

验证脚本用自己的临时数据库测试10个接口、重复下载、源哈希、DWD严格校验及部分区间/股票保留，
随后删除该临时库；不写生产数据。小样本用于验证接口，不代表全市场历史已经回补。
估值样本覆盖2015-04-21..22的 `000892.XSHE`，逐字段核对源、ODS和DWD的有限值、NULL及无穷值，
不仅比较随行复制的哈希，避免驱动转换后原值丢失而哈希检查仍通过。

一次回补全部新数据，并在源下载成功后构建这10张 DWD：

```bash
scripts/run_ricequant_matrix_backfill.sh --end 2026-11-30
```

这个**新入口**的默认镜像为 `tushare-integration:ricequant-matrix`，不需要export；
不会修改其他脚本的默认镜像。`--end` 必填，达限后次日保持同一条命令续传；`--start` 可覆盖默认2015年。
如设过 `RICEQUANT_IMAGE` / `RICEQUANT_DWD_IMAGE`，需确保它们指向包含新代码的镜像。
源下载失败或达限时不会启动 DWD。

单独回补某张表或指定股票：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-matrix \
  scripts/run_ricequant_jobs.sh backfill --dataset stock_holder_number \
  --start 2015-01-01 --end 2026-11-30

RICEQUANT_IMAGE=tushare-integration:ricequant-matrix \
  scripts/run_ricequant_dwd.sh --table dwd_ricequant_stock_holder_number
```

完成历史回补后，启用新日常任务：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-matrix RICEQUANT_INCLUDE_MATRIX=1 \
  scripts/run_ricequant_incremental.sh
```

crontab 同样显式设置这两个变量；如使用单独DWD镜像也须更新。
`RICEQUANT_INCLUDE_MATRIX` 默认0，原日常数据集和原三张 DWD 继续照常运行，
宿主机脚本升级不会要求旧生产镜像识别新接口。开关设1后才加入10个新数据集和对应DWD。
不覆盖运行中的容器，不修改 Tushare 调度，也未启动生产全量回补。
