# 米筐 Consensus 采集与 DWD

## 数据与表

SDK 固定为 rqdatac 3.8.1，通过 `rq.consensus` 插件属性调用；不能依赖
`import rqdatac.consensus`。官方说明：
<https://www.ricequant.com/doc/rqdata/python/alternative-data>。

| 数据集 | API | ODS | DWD |
|---|---|---|---|
| stock_consensus_indicator | consensus.get_indicator | ricequant_stock_consensus_indicator | dwd_ricequant_stock_consensus_indicator |
| stock_consensus_comp_indicators | consensus.get_comp_indicators | ricequant_stock_consensus_comp_indicators | dwd_ricequant_stock_consensus_comp_indicators |

两表都是当前源值宽表，不新增 raw、发布清单、版本视图或本地修订链。
研报请求固定 60 个字段（53 个数值字段及7个非数值字段）与公共元数据，包含摘要。
一致预期口径0请求66个指标，口径3请求14个指标。同表用 `report_range` 区分，
口径3不支持的52个指标留NULL，不能从口径0补值。原始字段名及 t/t1/t2/t3/ftm 保留，
不按日期推算预测年度、不展开财务宽表、不自算一致预期、不和Tushare report_rc混用。
所有源指标保持原尺度，未证明的金额/比例单位按vendor native处理，不猜测换算。
数值NULL、零、正负无穷原样保存；无穷值告警，不作为缺失值或有限模型输入。

## 日期、身份及PIT限制

历史起点配置 `consensus_start_date` 默认为2015-01-01，独立于已有行情和财务起点。
股票范围沿用沪深A股（含退市）目录，排除200/900开头B股；账户不支持的股票不从其他源补值。
默认范围还严格限制.XSHG/.XSHE，不受RQDATAC_ENABLE_BJSE开关影响；显式--instrument也须属于
all_instruments(type='CS')的沪深普通A股目录，指数、基金、B股、北交所和不存在的代码均拒收。
同一bundle共用经校验的目录缓存。恢复旧manifest时校验市场范围、顺序及显式股票集合；不合规时
保留原stage和游标并拒绝续传，不静默删行后将不完整范围标成完成。业务键及原覆盖标识不变。

- 研报默认按 `rice_create_tm` 过滤，`--start/--end` 是供应商入库日期边界。
  `fiscal_year=None` 获取全部基准年度，响应中的 `date` 保存为 `report_date`。
  默认任务可能包含2015年前发布、2015年后才入库的研报，不能再按发布日期丢弃。
- `--consensus-date-rule rpt_dt` 仅用于研报历史bootstrap/backfill，按发布日期过滤。
  此日期轴的coverage与入库日期轴完全独立，不能推进每日入库增量水位。
- 官方明确2022-06-09之前 `rice_create_tm` 由 `create_tm` 填充；ODS保留源值，
  DWD用 `source_ingest_time_basis` 标记其代理性质，不冒充真实米筐历史入库时间。
- `report_main_id` 是报告主要股票/行业代码，不是研报ID。研报业务键为
  `(order_book_id, report_date, fiscal_year, report_key)`；report_key为机构、标题、作者、
  data_source、report_main_id的SHA-256。NULL与空字符串编码不同，预测值、摘要和入库时间不参与身份。
  身份信息改变无法自动识别为同篇修订。同一响应中同键记录先按rice_create_tm、并列时按
  create_tm（数据商入库时间）保留完整最新源行，
  包括财务预测NULL和原始摘要，不拼接旧行字段；告警记录原行数、丢弃行数、选择时间及差异字段。
  两级时间都并列且完整记录不同仍报错。存在冲突但任一米筐时间缺失时仍报错；
  仅在最新米筐时间组仍有不同记录时要求create_tm齐全，否则拒收。不借create_time或本地时间排序。
  完全相同的重复行可去重，无须根据时间猜测。选择前仍校验每条源记录的字段、类型及请求范围，
  不借最新选择隐藏旧行非法数值或越界。该口径是用户明确选择的当前源记录规则，不证明正式修订链或历史PIT。
  2021-12原失败批次、镜像更新及续传结果见[最新源记录验证](reports/ricequant_consensus_latest_verification.md)。
  2025-06并列米筐时间的二级排序及当前镜像见[二级源时间验证](reports/ricequant_consensus_provider_time_verification.md)。
- 一致预期业务键为 `(report_range, order_book_id, trading_date)`。源 `report_year_t`
  是最近年报年度，不能以交易日年份替代。0为可修复历史的完整口径；3为不考虑补录入的口径，
  并非逐篇财报公告PIT或完整源修订链。

DWD沿用现有 `source_current_values: true` 投影；事件日分别为report_date和trading_date。
`available_trade_date`取事件日之后严格下一交易日，日历缺失时保持NULL。
这是本项目的日期推导规则，不代表源披露的精确可用时刻。供应商入库时间不替代研报公开日期。
`source_history_basis`区分研报当前值、口径0当前值、口径3排除补录入的语义。
日历涵盖实际源事件日到就绪截止日后14天。DWD时间列可能以UTC显示，按入库日过滤时显式使用
`toDate(rice_create_tm, 'Asia/Shanghai')`，不能把UTC自然日误当北京时间自然日。

## 续传、修订与增量

所有请求经统一_fetch、QuotaGuard和ProgressReporter，阶段日志包含dataset、日期轴、口径、
月份、股票批次、行数和额度；日额度取当前账户返回值，不硬编码5GB。

按查询日期月份组织任务，固定100只股票一批；范围、股票目录和接口契约绑定持久游标。
staging保存成功批次，源返回的业务键覆盖已有记录，包括NULL；缺行或空响应不删除已有记录。
例外仅限用户确认的聚合口径3独立预测组和目标价组：整组未返回不等于明确NULL。
rqdatac 3.8.1将13个预测字段和目标价子响应按股票/日期合并；任一子响应缺失时，
可能省略整组列，也可能在混合批次的部分行产生占位NaN。采集使用固定版本的native响应适配器，
一次请求保留每个业务键的真实组存在性，沿用SDK的first-key-wins合并规则。
预测组仅返回部分字段、其他必需列缺失、未知列、非法标记仍拒收；两组均未返回也拒收，
不生成空网格记录。口径0和研报接口不放宽校验。

口径3的持久staging独有`_rq_con_targ_price_present`和`_rq_forecast_present` UInt8标记，
不进入ODS/DWD或业务哈希。1表示明确返回（包括NULL），0表示未返回。
发布时0标记的组读取**同一业务键、同一口径**正式表的现有值，没有旧行则留NULL；
1标记组覆盖旧值，包括明确NULL。预测组保留13个指标及其基准年`report_year_t`，
避免只收到目标价子响应的NULL基准年抹掉已有预测的年度；新行缺预测组时也不猜测基准年。
目标价明确返回NULL仍可覆盖，不受预测组是否返回影响。其余源字段仍正常更新。
解析发生在每次原子分区替换前，保证暂停后正式表发生更新、或替换确认丢失时重试，
都不会用缓存的旧值回退当前组值。恢复后重新计算物化业务行的`_record_hash`。
告警`consensus_target_price_omitted`和`consensus_forecast_group_omitted`记录未返回行数、
保留非空值数及预测基准年数；stage统计仍是请求源值统计，不把保留旧值冒充本次API返回。
该规则不是跨源/跨口径互补，也不证明逐字段历史PIT；源入库时间仍为本次响应时间，
不作为保留预测组的独立历史时间戳。2019-03实测目标价子响应含2021年的入库时间，
不能仅凭观察日2019就断言数据当时已知，DWD保持已有当前源值标签和日期推导规则。

旧任务恢复时仅给正在使用的stage添加技术列，旧已接受行默认标记1，保持旧解释；
已成功批次不重拉、不清空游标，原request签名与coverage契约保持不变。
旧SDK响应曾丢失的逐行字段存在性无法从NaN可靠重建，此修复不追溯恢复已发布的旧值，
也不把旧NULL猜成未返回。ODS/DWD表结构及Tushare采集均不变。
原失败批次、旧stage兼容、实际ODS/DWD和镜像结果见
[目标价存在性修复验证](reports/ricequant_consensus_target_presence_verification.md)。
预测组缺失、旧目标价标记stage续传及当前镜像见
[独立组存在性验证](reports/ricequant_consensus_group_presence_verification.md)。
正式表按事件日期月份分区，按业务键排序，普通MergeTree不依赖后台去重。
入库日期窗口可能涉及多个发布日期月份，逐月合成完整分区并原子REPLACE PARTITION，
保留该月份其他日期、股票、口径和本次未返回的旧记录。所有受影响分区完成后才记录coverage。
多个月份不承诺同时可见；发布中断从持久stage重试，不重新请求已下载完整切片。
stage丢失则重置该切片股票游标；合约或表结构不符明确拒收，不静默迁移。

研报正常发布采用同样两级排序：rice_create_tm更早不覆盖，更晚可覆盖；米筐时间相同时，
仅双方create_tm明确且传入时间更晚或相同才可覆盖（包括明确NULL值修正）。
新记录无接收时间时仍可新增，但无接收时间不能覆盖任何已有键，即使双方接收时间都为NULL。
已有米筐时间未知、新记录米筐时间明确时允许更新。米筐时间相同但任一数据商时间缺失，
保留已有记录，不猜测新旧；不借其他时间补齐。结束日补漏严格要求两级排序后更晚，
保留两个时间均相等的已有记录；聚合一致预期不套用研报时间保护规则。

coverage证明按日期轴、口径、股票范围及契约隔离，重叠区间不简单求和。
水位只推进从历史起点连续完成的区间，样本股票不推进全市场水位；未完成的旧刷新先恢复。
跨日先完成保存范围，再延伸；一个尚未完成的多表/多口径回补会跳过本次已完成的部分。
bootstrap重复相同完整切片可跳过，完全成功的backfill再执行代表主动刷新。

默认只处理到北京时间昨天，避免口径3夜间入库尚未完成；超出就绪截止日时裁剪并记录日志。
研报每日incremental固定rice_create_tm，两接口分别回看7个自然日。无连续覆盖时从2015年开始，
可能需要多个额度日。源不更新入库时间的静默修订和窗口外的历史修复不能由此保证发现，需显式回补。

新consensus任务遇额度暂停返回75，未完成时不构建DWD；次日重复原命令即可续传。
这只改变包含consensus的CLI任务，旧数据集的退出约定保持不变。
每日入口改为非tick采集成功→DWD成功→独立tick采集，tick不再加入第一阶段bundle。
非tick阶段失败或75暂停时不构建DWD、也不执行tick；DWD失败时不执行tick。
tick自身的暂停/失败不会撤销已完成的DWD；tick-only CLI仍保持原退出约定，未修改crontab。

### 2026-12-11结束日修复与旧任务续传

实测rice_create_tm筛选把end_date作为结束日零点，旧代码遗漏该日白天和夜间记录。
新版将API结束日延后一天，仅滤除有意多请求的下一自然日；仍拒绝其他越界日期、
未知字段、缺字段及未请求股票。rpt_dt以及一致预期接口不使用此修复。

字段、业务键和契约哈希保持不变，新增cursor标记end_boundary_policy=inclusive_shanghai_day_v2：

- 对旧版已完成窗口，只按原保存股票目录重查结束当天，完整暂存后发布，不整月重拉。
  已有同键记录的入库时间更晚或相等时保留旧记录，避免历史补漏回退当前值。
  原request_id保持不变，原backfill可以继续跳过已完成月份。
- 对旧版未完成staging，先为已处理股票补查结束当天，以业务键合并到stage，
  保留其较早日期记录和原last_id，再继续未处理股票。补漏本身也保存断点。
- 只有补漏全部发布后才把旧窗口标为已修复。coverage列出legacy_unverified_end_days，
  未修复窗口不计为连续完整覆盖。原响应行数/统计不冒充补漏后的全窗口统计，
  boundary_repair另记补漏统计。
- 普通bootstrap/backfill/incremental遇到旧窗口会自动执行上述补漏；也可先用专用脚本
  单独修复已完成窗口。专用脚本不处理当前未完成月份，不运行DWD。
- 成功返回零行的结束日仍需完成修复，不能因为非交易日就跳过（研报可能在周末入库）。
  ClickHouse空stage查询可能不带列名，数值统计按零行返回全零；非空数据仍严格要求全部数值字段。
  完成下载后、统计或发布确认前失败，只要stage仍存在，重启复用downloaded断点，不重查该日股票批次。

针对这次停止位置，先修复2015-01至2020-08的68个已完成窗口：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-consensus-fix \
scripts/run_ricequant_consensus_boundary_repair.sh --end 2020-08-31

# 原始回补边界必须不变；2020-09的stage会补查已处理股票的结束日后续传。
RICEQUANT_IMAGE=tushare-integration:ricequant-consensus-fix \
RICEQUANT_DWD_IMAGE=tushare-integration:ricequant-consensus-fix \
scripts/run_ricequant_consensus_backfill.sh --end 2026-12-10
```

两条命令顺序执行，不绕过共享锁。单独指定股票只匹配同一股票范围的旧coverage，
不能拿单股票补漏推进全市场窗口。

## 运行命令与安全启用

候选镜像 `tushare-integration:ricequant-consensus-fix`。旧版consensus镜像保留，不用于新采集。
以上是首轮结束日修复标签；2026-12-11 review 1/3/4/5修复后的最新候选为
`tushare-integration:ricequant-review-fix`。启用时将下文示例的RICEQUANT_IMAGE和RICEQUANT_DWD_IMAGE
均替换为此新标签；见[review验证记录](reports/ricequant_review_fixes_verification.md)。
以下命令是操作示例，不代表已执行生产回补。

```bash
# 两个数据集及0/3口径，从2015年起；成功后只构建它们的DWD。
scripts/run_ricequant_consensus_backfill.sh --end 2026-12-10

# 只回补研报，按发布日期选取范围，并构建研报DWD。
scripts/run_ricequant_consensus_backfill.sh \
  --dataset stock_consensus_indicator --consensus-date-rule rpt_dt \
  --start 2026-11-01 --end 2026-11-30

# 只回补一种一致预期口径。
scripts/run_ricequant_consensus_backfill.sh \
  --dataset stock_consensus_comp_indicators --consensus-report-range 3 \
  --start 2015-01-01 --end 2026-12-10

# 只读coverage不占用采集锁、不请求米筐，无需token。
RICEQUANT_IMAGE=tushare-integration:ricequant-consensus-fix \
  scripts/run_ricequant_jobs.sh coverage --dataset stock_consensus_comp_indicators \
  --start 2015-01-01 --end 2026-12-10

# 独立增量采集；run_ricequant_jobs.sh本身不构建DWD。
RICEQUANT_IMAGE=tushare-integration:ricequant-consensus-fix \
  scripts/run_ricequant_jobs.sh incremental \
  --dataset stock_consensus_indicator --dataset stock_consensus_comp_indicators

RICEQUANT_IMAGE=tushare-integration:ricequant-consensus-fix \
  scripts/run_ricequant_dwd.sh --table dwd_ricequant_stock_consensus_indicator \
  --table dwd_ricequant_stock_consensus_comp_indicators

# 历史覆盖和验证完成、获准启用后，才加入现有每日入口；默认开关为0。
RICEQUANT_IMAGE=tushare-integration:ricequant-consensus-fix \
RICEQUANT_INCLUDE_CONSENSUS=1 scripts/run_ricequant_incremental.sh
```

若设置了RICEQUANT_DWD_IMAGE，也必须包含上述DWD定义。现有RiceQuant共享锁不允许并行采集，
旧回补运行期间应等待结束，不自行绕过锁。本次不修改生产ricequant.yaml、config.yaml或crontab。

## 后续开发规则

新增一致预期字段/口径必须核对官方定义和SDK返回，更新固定字段契约、支持范围、schema及测试。
新增研报维度需重新评估身份键，不把主要股票代码或机构日组合当唯一ID。
公开日期、供应商时间、查询日期轴和预测年度必须分别验证；不得根据参数名猜测。
验证需覆盖源/API、ODS、DWD实际值，尤其NULL、无穷、部分回补、跨月入库、暂停和发布确认丢失。
隔离验证程序 `scripts/verify_ricequant_consensus.py` 强制开关并仅使用127.0.0.1:18123及唯一临时数据库，
测试结束删除自己的库；不访问生产库进行写入。
