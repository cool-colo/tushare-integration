# 日频因子接入与开发规则

## 当前实现边界

一期71个因子由 `ricequant_integration/factor_catalog.py` 固定，41个估值因子重新请求API。
正式表是当前值表：月份＋16固定桶，普通MergeTree，业务键唯一，直接查询；没有发布清单或版本视图。
因子目录表 `ricequant_stock_factor_catalog` 保存名称、分类、源单位与定义依据、启用标记。
六个other别名的完整定义和单位未证实，明确记为 `vendor_native_unspecified/unverified`，不据此映射Tushare。
目录预检只验证名称可请求，不把名称存在或少量成功样本当作全历史覆盖证明。

## 新增因子的开发流程

1. 核对官方目录、API参数、字段、单位、空响应和时间口径；只加入明确选择的因子，不自动下载全目录。
2. 更新名称及分类白名单和目录依据；标准分类的单位以官方公式为准，未经核实的尺度不换算。
3. 补充原值、NULL、零、正负无穷、缺列、同键冲突、越界等测试，不以其他数据源补缺。
4. 使用隔离ClickHouse和沪深样本，核对API与正式表实际值，以及同桶/同月未请求数据的保留。
5. 验证配额暂停、staging丢失、原子替换后标记失败和跨日截止范围扩展。新因子及样本范围不得推进其他水位。
6. 记录API次数、配额、行数、查询扫描量、parts数量及替换耗时；上线和生产全量回补另行安排。

固定桶数16是表契约，不能通过修改配置自动调整。已有表的分区或排序键不符时明确拒绝启动，
不静默迁移或清理数据。源代码更新与生产镜像/调度启用是不同动作。

## 空值、修订与PIT

源返回的NULL/NaN是新值，可覆盖旧值；源无记录不是撤回证据，保留旧业务键。
rqdatac 3.8.1的公开get_factor返回值会补齐股票×日期×因子网格，补齐NaN不能作为源返回NULL。
生产适配层使用固定3.8.1的get_factor_from_store原生序列，复用SDK股票/日期校验、交易日对齐
及上市区间过滤，只为实际返回的序列位置生成长表记录；不修改共享SDK连接，不重复拉同一次响应。
明确返回None/NaN仍写NULL；缺失序列或短序列未返回的尾部日期不产生行。
长序列尾部截取及日期映射与固定SDK一致，升级SDK必须先重新核验原生响应契约。
统计行数按实际返回的位置计数，不再把占位网格计入。原stock_valuation适配器本轮不改。
未知字段、缺列、同键冲突或越界响应不得发布。普通MergeTree不承担后台去重，完整分区发布前必须验证唯一键。
原子性限于单个桶月份。恢复时重新合成暂存，不直接追加正式表，因此不会因重试产生重复记录。
摘要用业务键、NULL标记和Float64位模式编码，不能使用会把Inf与NULL混为一谈的默认JSON摘要。

新month cursor记录source_presence_policy=native_returned_keys_v1。已有未完成stage若没有该标记，
无法辨认其中NULL是源值还是旧SDK占位，保留stage和last_id并拒绝发布；需发起新的明确范围backfill，
不能直接给旧stage补标记，也不自动删表或重置游标。旧已完成记录不会由修代码自动纠正，需先核查再定向回补。
本轮保持原按需增量起点和7日回看策略，不强制从2015年补齐未请求历史。

`trading_date`是米筐因子观察日，`_ingest_time`是本地采集时间；当前接口不逐条提供公告发布日期。
本表不保留被替换的旧值，不能伪装成本地完整修订链或原始财报披露PIT。
后续DWD/DWS如需公告时点或未公布快照的PIT，应核验源日期；缺少源日期的快照只能以实际下载日标记观察可用性。

## 操作示例

候选镜像：`tushare-integration:ricequant-factor-phase1`。默认旧镜像和旧任务不变。
该标签为原一期验收基线；2026-12-11 review修复后，新采集应显式使用
`tushare-integration:ricequant-review-fix`，不要继续用旧占位网格实现。
修复镜像、断点限制及测试结果见[review验证记录](reports/ricequant_review_fixes_verification.md)。

```bash
# 显式选择一期全部因子，默认从2015-01-05开始。未完成时重复原命令。
scripts/run_ricequant_stock_factor_backfill.sh --all-phase1 --end 2026-12-09

# 只拉某个因子的指定股票范围，不触发DWD。
scripts/run_ricequant_stock_factor_backfill.sh --factor return_on_equity \
  --start 2025-12-10 --end 2026-12-09 --instrument 600519.XSHG

# 只读覆盖查询。与样本下载相同的证券参数查询独立样本覆盖。
RICEQUANT_IMAGE=tushare-integration:ricequant-factor-phase1 \
  scripts/run_ricequant_jobs.sh coverage --factor return_on_equity \
  --start 2015-01-05 --end 2026-12-09

# 单独增量：无覆盖的新因子从本数据集历史起点开始，可能跨多个额度日。
RICEQUANT_IMAGE=tushare-integration:ricequant-factor-phase1 \
  scripts/run_ricequant_jobs.sh incremental --dataset stock_factor_daily

# 后续获准上线后，才显式开启每日入口。此命令并非本期自动执行项。
RICEQUANT_IMAGE=tushare-integration:ricequant-factor-phase1 \
RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY=1 scripts/run_ricequant_incremental.sh
```

coverage按因子、月份及请求证券范围展示实际区间；不同重叠回补分别展示，不简单求和。
有限值、零、NULL、正负无穷、成功空响应及未完成状态均可查。只有月份的一部分被请求时，
不能把它解释为整个月或2015年以来完整覆盖。
