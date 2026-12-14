# 一致预期独立组更新修复验证（2026-12-11）

## 原始问题及确认规则

任务 `rq-20261211T101822-85d75bc3` 在聚合一致预期口径3的2019-03窗口失败，
股票批次为 `605180.XSHG`～`688047.XSHG`，100只。实际原生响应只有5条目标价记录，
`con_targ_price`明确为NULL，13个预测字段均没有返回，`report_year_t`也为NULL。
之前仅处理目标价缺失，未覆盖这种只返回目标价子响应的反向情况。

用户确认：预测组和目标价组独立更新。未返回预测组时保留**同一业务键、同一口径**
已有的13个预测值及基准年，目标价明确NULL仍覆盖；新行缺失组留NULL，
不从其他日期、股票、口径或数据源补值。预测组仅返回部分字段仍拒收。

## 实现边界及兼容

- 固定rqdatac 3.8.1的native适配器，一次请求识别每个键的两组存在性，
  沿用SDK的first-key-wins字典合并；逐键预测组部分缺字段拒收，不能被其他股票的完整列掩盖。
- staging增加 `_rq_forecast_present`，保留已有 `_rq_con_targ_price_present`。
  1表示明确返回（包括NULL），0表示该组未返回。两组均未返回时拒收，不生成空网格行。
- 预测组为13个指标加 `report_year_t`；缺组时仅在发布阶段读取同键正式表的现有组。
  返回组覆盖旧值，明确NULL可以清除旧指标、基准年或目标价。
- 每次发布重试都重新读取当前ODS，不把暂停前缓存的组值覆盖较新的值；
  物化业务行重新计算 `_record_hash`，技术标记不进入ODS/DWD或业务哈希。
- 旧已接受stage的预测组确实经过原13列完整性校验，新增标记默认1；
  原目标价0/1标记保持不变。保留成功批次、股票游标、request签名和coverage契约，不要求重拉。
- ODS/DWD结构、月分区、普通MergeTree与原子分区替换不变；不新增raw、发布清单或版本视图。
  Tushare采集、生产调度及既有其他数据集未修改。

日志新增 `consensus_forecast_group_omitted`，记录未返回行数、保留非空预测值数及基准年数。
stage统计仍表示源响应，不把保留的旧值计为本次API返回。目标价缺失日志继续保留。

旧已发布NaN无法可靠重建历史字段存在性，本修复不追溯恢复旧值。入库时间仍保留本次源响应，
不作为保留预测组的逐字段历史时间戳；本次2019-03目标价响应含2021年的源入库时间，
不能凭2019观察日认定当时已知。DWD仍是带明确标签的当前源值投影，不构造虚假的历史PIT。

## 验证结果

```text
python -m pytest -q tests/test_ricequant*.py tests/test_quality_validation.py tests/test_quality_cli.py
686 passed, 4 skipped, 1 warning
```

警告来自已有SDK断线重连测试。新增测试覆盖整组缺失与明确NULL区分、混合子响应的逐键标记、
逐键部分预测字段拒收、未知列/非法标记/双组缺失拒收、同键基准年保留、跨口径隔离、
新行不猜测预测或基准年、额度暂停、替换确认丢失、coverage写入失败以及旧标记stage续传。

使用新镜像内Python 3.11.16、rqdatac 3.8.1和隔离ClickHouse 25.8.22.28（127.0.0.1:18123），
分别复核两次原失败批次：

| 原批次 | API行数 | 结果 |
|---|---:|---|
| 2019-03，605180.XSHG～688047.XSHG，只返回目标价 | 5 | 通过 |
| 2015-06，002774.XSHE～002881.XSHE，只返回预测 | 32 | 通过 |

实际ODS/DWD验证通过：

- 未返回组保留同键旧值；预测组连同基准年保留。
- 不从其他口径补齐，新行没有旧预测时维持NULL。
- 目标价非空值正常更新，明确NULL正常清除；明确预测NULL和NULL基准年也能清除旧值。
- 原stage不变，ODS组值更新后再次发布保留最新组值；重复发布幂等。
- 实际ODS哈希与物化业务值一致，DWD重复构建逐字段与ODS一致。
- 旧stage已有成功批次和目标价0标记就地升级、不丢数据；正式表无技术标记列。

验证脚本：`scripts/verify_ricequant_consensus_forecast_presence.py`及
`scripts/verify_ricequant_consensus_target_presence.py`。需要显式隔离环境开关，仅写随机命名测试库。
验证工具修正了可空UInt列表比较时NULL被pandas重新推断为NaN的问题，
并在期望哈希计算前规范基准年/口径的整数类型，未改变生产字段或NULL口径。

生产只读快照前后相同：2019-03 stage **41,227条**，`last_id=605179.XSHG`，
stage计数/哈希及checkpoint未改变。2015-06原工作已完成，stage已由原生产任务正常清理。
没有启动生产回补、清空游标、修改生产ODS/DWD或crontab。测试数据库和隔离容器已清理。

## 镜像与继续执行

镜像：`tushare-integration:ricequant-review-fix`。

```text
sha256:3e266eb38144c59f5c272e7f1d36bb0da194714054be1ceb132dd5750c7a694e
```

旧镜像备份：`tushare-integration:ricequant-review-fix-87d34b498444`。
清华PyPI源构建，独立构建上下文不包含真实凭据、实际配置和运行日志，`.dockerignore`未改。

重复原请求续传，不改变结束日期、数据集、股票范围及口径配置：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-review-fix \
RICEQUANT_DWD_IMAGE=tushare-integration:ricequant-review-fix \
scripts/run_ricequant_consensus_backfill.sh --end 2026-12-10
```

默认起点仍为2015-01-01。原bundle已完成的研报及口径0跳过，口径3从2019-03股票断点继续。
无需删表或手工清理stage；后续consensus任务应使用同一新版镜像，不交替使用旧版读写部分stage。
