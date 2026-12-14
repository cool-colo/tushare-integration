# 分钟资金流异常隔离和待补缺口

仅适用于 `stock_capital_flow_minute`，不改变Tushare、股票行情、tick或其他米筐数据的采集规则。

## 缺口放在哪里

使用已有的技术状态表 `ricequant_coverage_event`，不新增业务表、raw表或发布清单。
每个缺口按 `(dataset, trading_date, order_book_id)` 单独记录：

```text
dataset: stock_capital_flow_minute
slice_key: gap:2026-02-09:688799.XSHG
status: gap_pending / gap_resolved
cursor_json:
  trading_date, order_book_id, reason, returned_dates,
  invalid_rows, quarantined_rows, source_datetime_samples,
  attempts, first_detected_at, last_attempt_at, last_run_id,
  resolved_at, resolution_rows（解决后）
```

事件追加保存历史，读取时按已有的 `(event_time,event_id)` 排序取每个键最新状态。
`gap_pending`不代表业务表一定没行：旧ODS行可能被保留，但不能据此认为源已补齐。
`gap_resolved`仅在有效的非空同日响应成功发布后写入；空响应不能证明先前缺口已解决。

新代码续跑发现异常时自动写入缺口。部署代码和隔离测试不会提前修改生产状态。

## 隔离和发布

只隔离时间戳缺失、无法解析或超出请求交易日的股票。股票内哪怕只有部分分钟越界，
也隔离该股票本次全部响应，避免将部分数据当完整股票日。异常原日期不改写，不把次日数据
挪到请求日，不用其他数据源补值。未知股票、缺列、非法数值、无穷值及重复键等仍按原规则报错。

正常股票继续进入原按日staging，完成当前股票范围后，合成完整交易日分区并原子替换。
只替换本次校验成功的股票范围，缺口股票及未请求股票的旧ODS行原样保留。
每次用新的临时候选分区，保留下载stage直到事件提交完成，发布确认丢失不需重新请求成功批次。

交易日仍使用原键 `2026-02-09` 保存工作状态：

- `partial` / `quota_paused`：扫描或发布未完成，保留stage、股票游标及缺口列表。
- `published_with_gaps`：正常范围已发布，但仍有待补股票，不等于整日完整。
- `complete`：整个已规划交易日没有未解决缺口。

正常发布及状态提交后清理大stage，待补缺口只保存小型状态记录，避免长期存放重复分钟数据。
下次任务为该日建小stage，只请求未解决股票；原已解决股票和正常股票不重复下载。
对没有任何成功股票更新的失败重试不重新替换ODS分区、不扫描百万行分区哈希。

自动增量会纳入常规回看窗口之前尚未解决的缺口及未完成工作；显式 `--start/--end`
只处理指定范围。每次任务对同一缺口最多尝试一次，不在单次运行中不断重试源错误。
缺口重试仍绑定原交易日股票目录，目录不匹配或缺口股票不在目录时拒绝静默关闭缺口。

所有计划日期处理结束但仍有缺口时，run状态为 `complete_with_gaps`，日志明确报告缺口数，
不会报告全部覆盖完成。进程退出0表示本轮正常处理结束，不代表历史数据已无缺口；
下游使用ODS时需检查日覆盖/股票缺口状态，不能只用“表里有行”判断数据已就绪。
配额暂停保持原退出约定，断点及缺口记录不会丢失。

## 查看和继续下载

使用新镜像，查看当前待补缺口（只读，不请求米筐API、不消耗其额度，也不占下载锁）：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-capital-flow-fix \
scripts/run_ricequant_jobs.sh gaps \
  --dataset stock_capital_flow_minute --start 2026-02-09 --end 2026-02-09
```

可加 `--instrument 688799.XSHG`，`--include-resolved` 查看已解决记录，
或 `--limit 1000`（默认200条）。仅查询状态不需要有效RQData token；Docker包装脚本仍要求配置及env文件存在。

本次恢复使用bootstrap跳过已经完成的日期，保留当前日断点：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-capital-flow-fix \
scripts/run_ricequant_jobs.sh bootstrap \
  --dataset stock_capital_flow_minute --start 2024-01-01 --end 2026-12-11
```

保持原回补范围，不重复使用backfill刷新此前所有完整日期。后续日更新可使用
`incremental --dataset stock_capital_flow_minute`，同时会自动重试历史待补缺口。

## 当前源问题

2026-02-09请求中，688799.XSHG、688802.XSHG各返回240条2026-02-10记录。
单独请求仍复现，原生RPC时间字段就是20260210；两只股票02-09未停牌。
返回的02-10量额合计与同源02-10行情一致，因此不能简单将时间减一天。
应向米筐反馈该股票日缺失及查询越界问题，本功能只隔离和追踪，不伪造源修复。
