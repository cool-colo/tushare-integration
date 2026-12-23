# RiceQuant（米筐）数据接入设计与开发指南

Consensus研报与一致预期已新增独立采集及DWD，默认2015年起、研报按供应商入库时间回补，
一致预期分别保存report_range 0/3，采用当前值宽表及原子月分区替换。
每日入口默认关闭，日期轴、续传、源PIT限制及命令见
[Consensus开发规则](ricequant_consensus_development.md)。

## 1. 范围与不变量

本实现是独立的 `ricequant_integration` 包、CLI、配置、状态表和 CronJob。它与现有 Tushare
任务可以并行运行，但同一时刻只允许一个 RiceQuant 历史下载 runner。
[实时分钟订阅程序](ricequant_realtime.md) 使用独立锁，可以与下载任务并行运行。现有 Tushare Spider、Pipeline、表模板和
Job 均未改变。

已接入数据包括核心指数行情/成份/权重、全 A 股 Tick、从 2015 年开始的未复权日线、从 2020 年开始的
未复权 1 分钟线、独立复权/拆分因子，以及最近一周的概念和行业快照；交易日历和按交易日的证券快照
作为依赖一并采集。财务数据通过 `get_pit_financials_ex` 按官方字段组拆成利润表、资产负债表、现金流量表
和独立财务指标四张表。期权从 2019 年开始采集全部境内合约快照和日线行情，ETF 期权另存每日动态
合约属性。所有物理表以 `ricequant_` 开头。不同来源之间不做字段回退、
`coalesce` 或自动优先级选择。尤其深证成指、创业板指、中小板指的成交量/成交额口径可能与其他来源
不同，使用时必须保留来源并单独核对。

## 2. 时间模型与覆盖清单

每个数据集声明一种主时间语义：

| 语义 | 切片与覆盖依据 | 示例 |
| --- | --- | --- |
| `trading_date` | 米筐交易日历 | 指数日行情、成份、Tick |
| `calendar_date` | 自然日 | 交易日历 |
| `report_period` | 报告期 | 四类 PIT 财务数据 |
| `source_update_time` | 源更新时间 | 公告修订流 |
| `snapshot` | 快照时点 | 权重、证券列表 |

`ricequant_coverage_event` 是追加式事件清单。每条事件有唯一 `event_id`，保存 dataset、slice、起止范围、
状态、游标、分区、行数和内容哈希。当前状态通过 `(event_time, event_id)` 的 `argMax` 得出；增量边界来自
该清单，而不是目标表的 `max(date)`。因此空结果、配额暂停和部分完成也可表达，任意时间段都可以后补。

财务报表不伪造交易日：源 `quarter` 显式转换为季度末 `report_period`，`info_date` 是源公告发布日期，
`rice_create_tm` 是米筐记录创建时间；二者均原样保存，缺失保持 NULL。每次请求还保存调用的
`query_date` 与本地完成观察时间 `observed_at`。`available_trade_date` 只能在后续 DWD 中用米筐自己的
交易日历派生，而且应至少晚于公告日，避免公告当日盘前/盘后不明确造成前视。仅选择财务数据集运行时
不会请求或依赖交易日历；季度边界完全由自然季度计算。

财务接口固定使用 `statements='all'`，保留截止 `query_date` 可见的全部披露版本。非空
`source_version_id` 由 `order_book_id + quarter + info_date + if_adjusted + rice_create_tm` 稳定生成；它允许
源时间字段保持 NULL，同时防止重拉产生重复。增量任务重扫最近 `financial_rescan_days`（默认 1100 天）
覆盖比较期披露和源修订；更老报告期通过显式 backfill 复查。历史查询只能表达米筐当前返回的历史披露
版本，若源事后补录且没有新的源版本时间，不能声称该记录此前已被本系统观察到，此限制必须传递给
DWD/DWS 血缘。

### 双时间与 PIT 规则

所有新数据集都必须区分“源数据表示的生效/快照时间”和“本系统实际观察到该值的时间”：

- 源接口提供日期参数时，保存请求的 `snapshot_date`，并同时保存 `observation_date`、`observed_at`；
- 源接口不提供日期参数时，只保存 `observation_date`、`observed_at`，禁止把下载日命名为源生效日；
- 每个观察日是独立版本，同一观察日重跑原子替换，跨观察日不得覆盖旧版本；
- 同一逻辑快照只使用一个 `observed_at`，取整张快照组装完成、准备原子发布的时间；禁止按 API
  分页或成员逐行赋不同观察时间，避免 PIT 查询得到半张快照；
- DWD/DWS 的 PIT 连接只能使用 `observed_at <= 计算时点` 的最新版本；
- 历史日期查询若没有源公告时间或版本时间，只能证明“下载时看到的历史归属”，不能证明该结果在历史
  当时已知。该限制必须随字段血缘传递到宽表；
- 源提供的 `announcement_date`、`rice_create_tm` 等时间原样保留，NULL 不推断、不用其他来源补齐。

上述规则适用于以后接入的财务、分类、成份、标签等所有可能修订的数据，不仅限于概念和板块。

## 3. 表、键和原子发布

最终表全部使用普通 `MergeTree`，不使用 `ReplacingMergeTree`，也没有 raw 表：

| 表 | 业务键 | 分区 |
| --- | --- | --- |
| `ricequant_trading_calendar` | `calendar_date` | 年 |
| `ricequant_instrument` | `snapshot_date, order_book_id` | 快照日 |
| `ricequant_option_instrument` | `observation_date, snapshot_date, order_book_id` | 观察日、源快照日 |
| `ricequant_option_contract_property` | `trading_date, order_book_id` | 交易日 |
| `ricequant_option_daily` | `trading_date, order_book_id` | 交易日 |
| `ricequant_index_daily` | `order_book_id, trading_date` | 指数、月 |
| `ricequant_index_component` | `index_id, trading_date, component_id` | 指数、月 |
| `ricequant_index_weight` | `index_id, snapshot_date, component_id` | 指数、月 |
| `ricequant_index_weight_ex` | `index_id, trading_date, component_id` | 指数、月 |
| `ricequant_stock_daily` | `trading_date, order_book_id` | 交易日 |
| `ricequant_stock_open_auction` | `trading_date, order_book_id` | 交易日 |
| `ricequant_stock_performance_forecast` | `order_book_id, info_date, end_date, forecast_description` | 公告日 |
| `ricequant_stock_current_performance` | `order_book_id, info_date, end_date` | 公告日 |
| `ricequant_stock_minute` | `trading_date, order_book_id, datetime` | 交易日 |
| `ricequant_stock_ex_factor` | `order_book_id, ex_date` | 股票 |
| `ricequant_stock_split` | `order_book_id, ex_dividend_date, book_closure_date` | 股票 |
| `ricequant_stock_dividend_info` | `order_book_id, effective_date, sequence_num` | 股票 |
| `ricequant_income_statement` | `order_book_id, report_period, source_version_id` | 股票 |
| `ricequant_balance_sheet` | `order_book_id, report_period, source_version_id` | 股票 |
| `ricequant_cashflow_statement` | `order_book_id, report_period, source_version_id` | 股票 |
| `ricequant_financial_metric` | `order_book_id, report_period, source_version_id` | 股票 |
| `ricequant_stock_connect_holding_detail` | `trade_date, order_book_id, participant_number` | 交易日 |
| `ricequant_fund_holding` | `fund_id, report_date, release_date_key, held_order_book_id, asset_type_key, category_key, region_key, symbol_key` | 报告月 |
| `ricequant_concept_snapshot` | `observation_date, snapshot_date, concept_name, order_book_id` | 观察日、源快照日 |
| `ricequant_industry_snapshot` | `observation_date, snapshot_date, source_name, industry_level, order_book_id` | 观察日、源快照日 |
| `ricequant_sector_snapshot` | `observation_date, sector_code, order_book_id` | 观察日 |
| `ricequant_stock_tick` | `trading_date, order_book_id, datetime, tick_sequence` | 交易日 |

普通数据先写同结构临时表，验证主键非空和无重复后，通过 `REPLACE PARTITION` 原子替换。更新月分区中的
一天时，先在服务端复制该分区的其他日期，再加入新数据，避免覆盖历史。指定半个月做 backfill 也使用
相同的范围排除逻辑。

`ricequant_index_weight` 保存 `index_weights` 的月末源权重快照；`ricequant_index_weight_ex` 保存
`index_weights_ex` 从 2015 年开始的日度动态权重。后者是米筐基于上月末成份和 ETF 申赎清单计算的
动态结果，并非前者的简单日频版本。两者独立保留 API lineage，不做 `coalesce`、回填或自动优先级选择。
`index_weights_ex` 不使用 YAML 的 `indexes` 配置，而是逐一调用 rqdatac 官方固定支持的9个指数。

Tick 是特殊的两级提交：一个交易日只有一张持久 staging 表；每只股票写入前先同步删除该股票旧数据，
所以“写成功、游标未提交”的崩溃也能安全重放。每 25 只股票记录一次游标。全市场股票都处理完、日期和
主键检查通过后，才替换最终日分区；查询最终表永远看不到半天数据。阶段数据最多保留一个尚未完成的
交易日。

同一时间戳的合法多笔 Tick 用源返回顺序的 `cumcount` 形成稳定 `tick_sequence`，重拉时键保持一致。

日线和分钟线固定请求 `adjust_type='none'`、`skip_suspended=True`。复权因子与拆分因子独立落表；当前
源层不生成前/后复权副本。后续 DWD/DWS 按明确的基准日和 PIT 截止时间合成：价格使用综合累计复权因子，
若需完全复刻米筐默认 `pre/post` 的成交量语义则使用拆分累计因子。复权算法上线前必须在分红、送转和
停牌样本上与米筐四种复权模式逐字段核对。

分钟线与 Tick 一样按日 staging、按股票批次记录游标，整日完成后发布。概念和中信/申万行业仅下载最近
一周的日期快照；`sector()` 无日期参数，只能从接入日起保留每日观察版本，不能回补或伪造历史快照。

`ricequant_stock_capital_flow_minute` 保存 `rqdatac.get_capital_flow(frequency="1m", market="cn")`
的股票分钟资金流。按交易日证券快照请求股票，业务键为 `(trading_date, order_book_id, datetime)`。
`datetime` 保留米筐的上海时间分钟标签。`buy_volume`、`sell_volume` 为主动买卖股数，
`buy_value`、`sell_value` 为对应金额，沪深样本与分钟行情核对为元。四列保留 SDK 的 Float64 源值，
保留零和 NULL，缺失分钟无记录。米筐按自身规则判定主动买卖方向，接口粒度为每分钟汇总，
可用于供应商口径的分钟资金流。

该表按交易日原子发布。整日无返回时保留现有分区，任务报错供排查源历史覆盖或权限。
配额续传绑定同一交易日的股票集合，历史起点配置默认 `2015-01-01`，可变窗口为 3 个自然日。
源接口返回查询时的当前值和分钟时间戳，入库时间记录本地观测时间。
分钟资金流的时间戳异常按股票隔离，正常范围仍原子发布；待补缺口放在既有
`ricequant_coverage_event`的`gap:交易日:股票`记录中，状态为`gap_pending/gap_resolved`。
整日有缺口时为`published_with_gaps`而非`complete`，后续任务只补缺口并自动纳入历史遗漏日。
缺口原日期不改写，不跨源补值；正常发布后清理大stage，只保留小型状态。
查看命令及续跑约定见[分钟资金流待补缺口](ricequant_capital_flow_gaps.md)。

四组财务业务字段来自 rqdatac 3.8.1 官方常量，分别为 94、194、74、32 个且互不重叠。独立指标表的
32 列由 `MAINDATA_FIELDS`（2）、`TTM_FIELDS`（23）和研发支出字段（7）组成。每组独立调用接口、独立
记录 coverage 和额度、独立断点；不会与 Tushare 的 income/balancesheet/cashflow/fina_indicator 合并，
也不会跨来源补值。表按股票分区，一批 API 返回按股票拆分后，用报告期范围原子替换；已完成股票在相同
bootstrap 范围内直接跳过。四类财务数据的统一历史起点为 `2015-01-01`；显式请求更早日期也会被该边界
限制。进程若在请求后、发布前崩溃，最多重拉当前小批次，不会重复最终表记录。

北向席位持股明细调用 `get_stock_connect_holding_details`，从 `2015-01-01` 开始按交易日、股票批次写入
持久 staging，整日完成后原子发布。源接口只有持仓交易日，没有公告时间或修订版本字段。ODS 只保留
当前权威值；DWD 按明确约定设置 `event_date=trade_date`、
`available_trade_date=trade_date+1`，并用 `availability_basis='trade_date_plus_one'` 标明这是本项目的可用
日规则，而不是米筐返回的 PIT 字段。短窗口重拉只能覆盖窗口内当前值，无法发现窗口外的静默历史修订。

基金持仓调用独立扩展包 `rqdatac-fund==1.0.44` 的 `fund.get_holdings`，从 `2015-01-01` 开始保留股票、
债券、基金、期货等全部源资产类别。接口的 `date/start_date/end_date` 选择报告期，并非 PIT 截止日；
PIT 只能使用响应中的 `release_date`。DWD 设置 `event_date=report_date`，并通过
`ricequant_trading_calendar` 取得公告日之后严格的下一交易日。`release_date` 缺失时
`available_trade_date` 保持 NULL，禁止进入 PIT 宽表。`availability_basis` 仅是推导血缘标签：
`release_date_next_trade_day`、`missing_release_date` 或 `missing_calendar_date`，不是源字段。
米筐对部分海外证券会返回相同的裸 ticker，但以不同 `symbol` 表示不同资产，例如 `SAN` 同时代表
“赛诺菲”和“桑坦德”；因此 `symbol_key` 是业务键的一部分。DWD 对带交易所后缀的标准代码保持原统一
ID，对无后缀代码追加 `symbol_key`，避免把不同海外证券错误合并。

基金接口没有独立修订版本号，因此 ODS 月分区同样只保存当前权威值，不根据本地抓取时间虚构历史修订。
增量任务默认回看 365 天的报告期，是为了接住近期报告期的延迟/新增披露；它不保证发现更老报告期的
静默改值，也不能把当前回拉值声称为历史当时可见值。需要审计更老当前值时必须显式 backfill，并在
下游血缘中保留这一限制。由于最终表按报告月原子替换，任意历史月的部分日期回补都会扩展为完整自然月；
当前月最多扩展到运行日，绝不请求未来日期。未完成 staging 的游标同时绑定查询起止日和基金全集哈希；
范围或全集变化时丢弃该 staging 并重拉整月，防止把不同权威范围拼接后误报 complete。

### A 股分红与 DWD

`stock_dividend_info` 调用 `get_dividend_info`，ODS 表为 `ricequant_stock_dividend_info`，DWD 表为
`dwd_ricequant_stock_dividend_info`。独立配置 `stock_dividend_start_date` 默认 `2015-01-01`，
`stock_dividend_batch_size` 默认 100。不带日期的 `all_instruments(type='CS', market='cn')` 提供包含
历史退市股票的目录；排除 200/900 开头的 B 股。`--instrument` 可用于小批量指定 A 股验证。

接口的 `start_date/end_date` 按 **effective_date**（含边界）筛选，不按 `info_date` 筛选：
常规分红对应所属财政期，特殊分红对应股权登记日，不统一称为报告季度。每日 incremental 从独立起点
重新查询至数据截止日，历史 coverage complete 不会抑制下一轮更新；显式指定起止日期只替换该区间，
保留同股票区间外数据。完全相同行可去重，同键不同值、缺失主键或新未映射字段必须报错而不是择值。
普通 MergeTree 通过股票分区 staging 原子替换保证重拉无重复，失败响应不当空响应发布。

每轮刷新用 coverage 的 `refresh:` 游标保存原区间、cycle_id 和最后成功发布股票；排序股票列表只在
`universe:<cycle_id>` manifest 中保存一次，避免每只股票的检查点重复写入全市场目录。
达限/中断后重复同一命令继续剩余股票；跨日恢复先完成旧区间，再开始扩展后的全历史刷新，不把旧游标
解释成新上界的完整覆盖。发布后、游标前崩溃最多重拉当前小批次，但不会重复业务数据。
bootstrap 可跳过相同已完成区间；backfill 和 incremental 的新一轮会重新查询。监控实际股票进度
应排除 `refresh:` 和 `universe:` 的 coverage 行；这两类行只是协调状态，不代表业务分区。

金额与送转比例保持每10股源尺度；NaN 保留 NULL，不补零、不换算为每股或生成复权价格。
保留 `event_procedure`、`dividend_base`、`proposal_announcement_date`、`if_dividend`、
`rice_create_tm`；`dividend_base` 单位未核实前不换算。
DWD 使用 `event_date=effective_date`，`available_trade_date` 为 `info_date` **之后严格下一交易日**。
缺失公告日期或日历映射时保持 NULL；`availability_basis` 标注 `missing_info_date`、
`missing_calendar_date` 或 `info_date_next_trade_day`。一次日历请求覆盖分红历史（含未完成轮次）和普通数据集所需范围，
并延伸至本次数据截止日后14天，用于最新公告的下一交易日映射。其他数据集仍按自身常规窗口消费交易日，
不会因分红混跑而扩大历史回扫范围或请求未来日期。

预案公告日期不能让当前实施方案提前可见，`rice_create_tm` 是米筐入库时间而非公开可用时间。
接口未证明提供全部修订版本，ODS/DWD 均只保存源当前权威值，DWD 标注
`source_history_basis='source_current_disclosure_dated'`，不能宣称完整历史版本 PIT。
全历史回查能捕获历史期间的源当前值变化，但无法重建源未返回的旧方案；不得跨来源填补或补造版本。

先构建独立候选镜像，再在临时数据库验证4只股票（含退市股）、重复下载、源记录哈希与 DWD 严格校验：

```bash
sudo docker build --build-arg PIP_SOURCE=https://pypi.tuna.tsinghua.edu.cn/simple \
  -t tushare-integration:ricequant-dividend .
sudo docker run --rm --net=host --env-file "$PWD/ricequant.env" \
  tushare-integration:ricequant-dividend python -m scripts.verify_ricequant_dividends
```

验证脚本仅创建并删除自己生成的 `rq_dividend_verify_<uuid>` 临时数据库，不写生产表。
启用候选镜像后的回补命令如下；回补命令本身不调用 DWD，成功后独立运行米筐 DWD 脚本：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-dividend \
  scripts/run_ricequant_jobs.sh backfill --dataset stock_dividend_info \
  --start 2015-01-01 --end 2026-11-27
RICEQUANT_IMAGE=tushare-integration:ricequant-dividend scripts/run_ricequant_dwd.sh
```

`backfill` 必须同时提供 `--start` 和 `--end`。上述结束日期为示例，启动时填写目标日期；
达限或中断后重复同一条命令，保持两个边界不变，再由每日 incremental 处理后续新增。

更新每日任务使用的 `RICEQUANT_IMAGE` 后，现有 Docker+crontab 增量脚本会自动调度分红和对应 DWD。
不要替换正在运行的容器。配置文件挂载生效无需重建，但新增代码必须使用包含此实现的镜像。

期权使用三条独立链路，不扩展股票 `ricequant_instrument`。`option_instruments` 调用
`all_instruments(type='Option', date=...)`，保留源快照日期和本系统观察时间；米筐说明该接口的合约详情
可能是最新状态，因此历史 ETF 行权价和乘数必须以 `options.get_contract_property` 为准。动态属性表只
包含该接口支持的交易所 ETF 期权；期权日线通过 `get_price(frequency='1d', adjust_type='none')` 覆盖
ETF、股指和商品期权。行情和属性按月规划、按合约游标续传、按交易日原子发布，统一历史下限为
`2019-01-01`。已完成月份在重复 backfill 时跳过，未完成月份从持久 staging 和最后合约代码恢复。

## 4. 配额、断点与每日增量

每次 API 调用前读取 `rqdatac.user.get_quota()` 的 `bytes_limit` 与 `bytes_used`。剩余额度不大于
`max(256 MiB, 最近同类切片 P80 估算 × 1.5)` 时停止。配额暂停是预期状态，CLI 返回 0，调度器不会立即
失败重试；第二个配额日从 coverage 游标继续。消耗量按调用记录到 `ricequant_quota_observation`，估算随
实际数据自动校正。`time_slice` 不用于省配额，因为该参数仍会下载完整数据。

每日 T+1 运行顺序如下：

1. 每日数据就绪时间（默认上海时间 18:00）后，从米筐交易日历与 coverage 清单确定所有已结束但未完成的交易日；
2. 更新指数行情、成份；普通权重按每月最后交易日快照更新，`index_weights_ex` 更新日度动态权重；
3. 取得当日证券快照，按股票恢复 Tick；
4. 完成全市场后发布 Tick 日分区并把 slice 标为 complete。

历史首拉用月切片；`backfill --start/--end` 可补任意旧区间。每日增量会重扫指数最近 7 天以接住源修订，
但原子重建键范围，不会重复。若单日全市场 Tick 长期超过每日 5GB，系统会持续呈现 backlog/lag 并跨日
续传，不跳过数据，也不虚报完成。

## 5. 使用方式

复制 `ricequant.example.yaml` 为 `ricequant.yaml`，数据库配置写入该文件。米筐只提供一段不透明的
RQSDK License/token，不需要用户名和密码。实现会在进程内将它包装为官方要求的 `RQDATAC_CONF`，再调用
`rqdatac.init()`；用户不需要自行拼接连接 URI。token 只通过环境变量或 Kubernetes Secret 提供：

```bash
export RQDATA_TOKEN='米筐提供的完整许可证字符串'
python -m ricequant_integration --config ricequant.yaml init-db
python -m ricequant_integration --config ricequant.yaml bootstrap
python -m ricequant_integration --config ricequant.yaml incremental
python -m ricequant_integration --config ricequant.yaml backfill --dataset index_daily --start 2010-01-01 --end 2019-12-31
python -m ricequant_integration --config ricequant.yaml status
python -m ricequant_integration --config ricequant.yaml quota
```

手动采集分钟资金流时，指定 `--dataset stock_capital_flow_minute`。首次下载使用带日期范围的
`bootstrap`，配额暂停后重复原命令会跳过完整交易日并继续未完成日。指定日期重拉使用 `backfill`。

```bash
scripts/run_ricequant_jobs.sh bootstrap --dataset stock_capital_flow_minute --start 2015-01-01 --end 2015-01-09
scripts/run_ricequant_jobs.sh incremental --dataset stock_capital_flow_minute
```

`quota` 只调用米筐的额度查询接口，不访问 ClickHouse，也不触发下载。输出保留服务端返回的精确字节数，
并附带 GiB、使用百分比、框架最小预留额度以及扣除最小预留后的可用字节数。通过 Docker 脚本执行时，
额度查询不会占用下载任务锁，因此可以在 bootstrap 或 incremental 运行期间查看：

```bash
scripts/run_ricequant_jobs.sh quota
```

Kubernetes 中可创建只包含该 token 的 Secret（请勿把真实值写进 values 或提交到仓库）：

```bash
kubectl create secret generic ricequant-credentials \
  --from-literal=RQDATA_TOKEN='米筐提供的完整许可证字符串'
```

`bootstrap` 可重复执行，已完成月切片从清单跳过；`incremental` 适合每天调度；`backfill` 是按需补历史的
统一入口。对快照数据显式执行 `backfill --start/--end` 会重新采集并原子替换同观察日、同源快照日的
版本，可用于验证源修订或修复采集逻辑；普通 `bootstrap/incremental` 仍跳过当天已经完成的版本，避免
无意重复消耗额度。独立 Helm Chart 位于 `deploy/ricequant-integration`，使用 `concurrencyPolicy: Forbid`，不会与
Tushare Job 混在一个 CronJob 中。

### Docker + crontab 部署

非 Kubernetes 环境使用 `scripts/run_ricequant_jobs.sh`。脚本与现有 Tushare 宿主机调度方式一致：每次
启动一个 `--net=host` 的短生命周期容器，同时使用米筐独立的容器名、锁文件和日志。配置挂载自
`ricequant.yaml`，token 由权限为 `600` 的 `ricequant.env` 通过 Docker `--env-file` 注入：

```bash
cp ricequant.example.yaml ricequant.yaml
cp ricequant.env.example ricequant.env
chmod 600 ricequant.env
docker build -t tushare-integration:ricequant-v1 .

scripts/run_ricequant_jobs.sh init-db
scripts/run_ricequant_jobs.sh bootstrap --dataset index_daily --dataset index_components --dataset index_weights
scripts/run_ricequant_jobs.sh bootstrap --dataset tick
scripts/run_ricequant_jobs.sh backfill --dataset option_instruments --dataset option_contract_property --dataset option_daily --start 2019-01-01 --end "$(date +%F)"
scripts/run_ricequant_jobs.sh bootstrap --dataset financial_income --dataset financial_balance --dataset financial_cashflow --dataset financial_metric
scripts/run_ricequant_jobs.sh backfill --dataset financial_income --instrument 000001.XSHE --start 2024-01-01 --end 2024-12-31
scripts/run_ricequant_jobs.sh backfill --dataset stock_connect_holding_details --dataset fund_holdings --start 2015-01-01 --end "$(date +%F)"
scripts/run_ricequant_dwd.sh
scripts/run_ricequant_incremental.sh
```

额度暂停时，第二天重复相同的 `bootstrap` 命令即可恢复。历史首拉完成后，在宿主机 crontab 中配置：

```cron
30 18 * * 1-5 /data/flc/code/quant/tushare-integration/scripts/run_ricequant_incremental.sh
```

`run_ricequant_incremental.sh` 显式调度股票日线、分钟线、复权/拆股、
北向席位持股、基金持仓、分红、指数、期权合约/动态属性/日线、概念、行业、板块、四类财务数据、[10 项 Matrix 数据](ricequant_source_matrix_implementation.md)和 Tick。交易日历及证券列表由依赖解析自动加入。脚本先采集分钟线和 Tick 以外的 ODS，再执行
`run_ricequant_dwd.sh` 构建两张持仓、分红和 10 张 Matrix DWD，然后依次采集股票分钟线、可选的分钟资金流和 Tick。
各阶段在上一阶段退出码为 0 时启动。可在 crontab 命令前设置 `RICEQUANT_INCLUDE_CAPITAL_FLOW=1` 启用分钟资金流、
`RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY=1` 启用日频因子、`RICEQUANT_INCLUDE_CONSENSUS=1` 启用一致预期采集及其 DWD。
Tick 默认开启且可能消耗较多额度，可通过 `RICEQUANT_INCLUDE_TICK=0` 关闭。
普通股票分钟线（`stock_minute`）的日常增量从最后完成日期的下一交易日开始，不自动重拉已完成日期；源数据修订可用显式起止日期补采。分钟资金流的回扫和历史缺口重试不受此规则影响。

股票日线（`stock_daily`）日常增量保留原 7 个自然日的覆盖检查窗口：跳过已记录为完整发布的交易日，补采缺日或续跑未完成的交易日。已发布日期仍可通过显式指定日期的补采刷新。

**业绩预告与快报**：`stock_performance_forecast`、`stock_current_performance` 分别调用 `performance_forecast` 和 `current_performance`。两者使用 `earnings_batch_size`（默认 1000），不改变财务报表的 `financial_batch_size`。沪深北 A 股排除 B 股，每个目标自然日的股票池都必须有沪、深两市，2021-11-15 起缺北交所只告警；不要求每个市场当天都有公告。预告的 `forecast_description` 区分累计收入、利润等口径。源指标保留原单位与 NULL，不与 Tushare 换算或互补。

`incremental` 按自然日查询当天股票池，只保留 `info_date` 等于请求日的记录。首次日常任务只查询目标日，以后回扫最近 7 个自然日并补停跑缺口。显式 `--start` 重放仍逐日查询，不推进日常进度。

`bootstrap` 跳过已完成公告日，`backfill` 强制刷新。历史下限为 `financial_start_date`（默认 2015-01-01）。从全量证券目录按上市日（含）至退市日（不含）筛选，保留区间内退市股票；两种历史模式均不推进日常进度。

- 预告按报告期 `end_date` 查询，每个公告年度覆盖上年末和当年四个季末，相邻年度共享的年末只查询一次。按实际 `info_date` 筛选，保留提前预告和不同公告日的修订。更早报告期的迟报、非季末报告期不在此查询范围内。
- 快报按股票从最后一个待补日在市日期倒查 `info_date`，相同截止日合批；取得公告后跳到该公告之前的待补日，直到没有记录或到达下界。不能用季度区间代替，按报告期去重会丢失初版。两个接口都不能保证恢复源端已覆盖的同日修订。

历史批次写入独立暂存表，全部完成后校验行数、主键和日期，禁止将已有非空日刷空，再逐公告日替换分区并记录覆盖。空公告日只记录覆盖。配额暂停后用同一模式、固定 `--start`、`--end` 和批量大小重跑；待补日期、在市范围或暂存行数变化则重新采集未完成范围。例：`python -m ricequant_integration --config ricequant.yaml bootstrap --dataset stock_performance_forecast --dataset stock_current_performance --start 2015-01-01 --end 2026-12-22`。

两张同名 `dwd_` 前缀表以 `end_date` 为报告期，按米筐日历取公告日后首个交易日，可早于报告期末。缺下一交易日则可用日为 NULL 并告警。`rice_create_tm` 为米筐创建时间，不是可用时间；`sys_from` 为本地实际观察时间，仅表示当前值。

**股票开盘集合竞价（`stock_open_auction`，仅 ODS）** 使用 `get_open_auction_info` 读取撮合后的 Level 1 快照。
按米筐交易日和当日 `all_instruments(type="CS")` 快照选择沪深股票，排除 200、900 开头的 B 股。
按 `stock_daily_batch_size` 分批，起止日期均为当日。每股每天最多一行，保留源 `datetime`（上海时区、毫秒精度），
不固定为 09:25，也不把快照时间当成入库或策略可用时间。价格、成交量额、五档量价等 31 个字段按源单位写入
`Nullable(Float64)`，不复权、不换算、不用其他行情填补 NULL 或零值。部分证券无返回时记录缺失数量，
不合成停牌行；空池、空批、字段不符、日期错位、非请求证券或重复键均阻止替换正式日分区。

首次无 `--start` 的 `incremental` 只从目标日开始，后续检查最近 7 个自然日和停跑期间的缺口，跳过已完成日。
`daily_progress` 独立记录日常扫描边界；未完成日按股票池哈希和最后一只已处理证券续传，股票池变化时重建暂存分区。
`bootstrap` 跳过已完成日，`backfill` 或显式起止日期的 `incremental` 可刷新已完成日，均不推进日常边界。
`stock_open_auction_start_date` 默认 `2015-01-01`，是配置下限，不代表所有证券或账号都能取得该日起的历史。

```bash
python -m ricequant_integration --config ricequant.yaml bootstrap --dataset stock_open_auction --start 2015-01-05 --end 2015-01-06
python -m ricequant_integration --config ricequant.yaml backfill --dataset stock_open_auction --start 2026-12-21 --end 2026-12-21
```

wrapper 的标准输出、错误堆栈和最终退出码写入
`logs/ricequant-incremental-cron-YYYYMMDD.log`；底层任务仍保留自己的
`logs/ricequant-incremental-YYYYMMDD.log`。

增量 cron 批次发送钉钉开始和结束通知，结束通知包含阶段、退出码和日志路径，并区分失败、配额暂停和有缺口的完成。Webhook 优先取 `DINGTALK_WEBHOOK`，未设置则使用 `TUSHARE_CONFIG_FILE` 指定的配置（默认 `config.yaml`）中的 `dingtalk_webhook`。发送失败记录在批次日志中。各阶段继续按现有退出码规则调度。

默认日志写入 `logs/ricequant-<mode>-YYYYMMDD.log`。可使用 `RICEQUANT_IMAGE`、
`RICEQUANT_CONFIG_FILE`、`RICEQUANT_ENV_FILE` 和 `RICEQUANT_LOG_DIR` 覆盖默认路径。

## 6. 新增数据集流程

`source_matrix.csv` 的7项待下载数据已拆分接入10个独立 ODS/DWD。
接口契约、2015年历史边界、按月/按股票续传、源单位和安全启用开关见
[source_matrix 接入说明](ricequant_source_matrix_implementation.md)。已有表待适配与 DWS/v3 换源不在此次范围。

1. 先确认官方 API 的返回形态、配额量级、修订行为、字段单位和 PIT 含义；不得假定同名字段与 Tushare
   可互换。
2. 在 `specs.py` 声明时间语义、业务键、分区、频率、可变窗口和依赖。
3. 在 `schema.py` 增加带 `ricequant_` 前缀的普通 MergeTree 表；选择能完整原子重建的分区。
4. 在 `client.py` 增加一个薄 API 调用，在 `transform.py` 显式映射字段、类型、单位和稳定键。
5. 在 runner 中用 coverage 规划切片。所有源 API 请求必须经过统一 `_fetch`，不得绕过配额保护、用量
   观测和 `ProgressReporter`；这样新增数据集自动获得开始、周期性心跳、失败位置和结束汇总日志。
6. 所有最终写入经过 staging 发布。适配器只补充百分比、证券数等领域特有进度，不另造日志协议。
7. 添加以下测试：响应形态、空响应、同键重复、重拉、部分区间回填、配额边界、崩溃续传、可变窗口
   修订、PIT/NULL 时间，以及同一逻辑快照的 `observed_at` 唯一性。
8. 先在隔离数据库执行小区间 bootstrap/backfill，对源记录数和哈希；再执行两次相同命令确认键重复为
   0；最后运行完整 Tushare 回归测试后才启用独立 CronJob。
9. 必须实测日期参数筛选的是所属期、公告日还是查询截止日，不能凭参数名判断增量边界。
   不提供完整历史版本的源，只能标注当前值的公告日推导可用性，不能补造历史方案或用入库日冒充公告日。
   范围或股票列表可能跨日变化的续传，必须绑定保存的边界/范围，完成旧区间后再扩展。

## 7. 运维检查

关注 coverage 中长期 `partial/quota_paused` 的 Tick 日、最新 complete 日期与交易日历的差距、单切片配额
P80、最终表主键重复数，以及 staging 表的日期。禁止人工把 partial 改成 complete。源侧口径或历史值变化
应作为差异报告，不得用另一数据源自动填补。

