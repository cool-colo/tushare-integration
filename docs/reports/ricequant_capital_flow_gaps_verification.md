# 分钟资金流待补缺口验证（2026-12-13）

## 原问题

原任务 `rq-20261212T030443-dea28b9d` 在2026-02-09最后一批股票失败。
请求187只股票，响应43,920行，其中688799.XSHG、688802.XSHG各返回240条02-10记录。
原生RPC时间为20260210，单独请求仍复现，两只股票02-09均未停牌。
扩大请求范围后，返回的02-10量额合计与同源02-10行情一致，而非02-09。
因此不能仅改时间标签、静默过滤后宣告全日完整，或从其他数据源填充。

用户确认采用异常股票隔离、正常数据继续、明确追踪待补缺口的方案。

## 实现

- 原业务表及分区不变。`capital_flow_ingestion.py`只作用于分钟资金流，
  校验失败股票本次全部响应隔离；缺列、未知股票、重复键、非法数值等仍报错。
- 已有 `ricequant_coverage_event` 中新增 `gap:交易日:股票`记录，
  `gap_pending/gap_resolved`保存原因、原日期样本、次数、观测时间和run_id。
  不新增业务表、raw表、发布清单或跨源补值。
- 正常股票按已校验范围合成完整分区、原子替换；缺口及未请求股票的旧ODS行保持原样。
  旧行存在不表示缺口解决。每次发布用新的候选表，成功下载stage保留至状态提交完成。
- 交易日正常范围已发布但仍缺股票时为 `published_with_gaps`，不是 `complete`。
  后续任务只重试缺口；空响应不关闭旧缺口，有效非空响应发布后才记录解决。
- 自动增量包含常规水位之前的未解决缺口，显式日期范围不扩张。
  已成功/解决的股票不重复请求，失败的历史缺口重试不重新替换ODS或扫描百万行哈希。
- 状态提交后清理大stage，只保留小型缺口记录。计划工作处理结束但有缺口时
  run状态为 `complete_with_gaps`，进程退出0表示本轮处理结束，不证明全量覆盖完整。
- 新增只读 `gaps`命令，不调用米筐API、不消耗其额度、不占下载锁。
  Tushare、其他米筐数据集、生产配置和crontab未修改。

开发约定和操作说明见[待补缺口](../ricequant_capital_flow_gaps.md)。

## 测试

```text
python -m pytest -q tests/test_ricequant_capital_flow*.py
30 passed

python -m pytest -q tests/test_ricequant*.py tests/test_quality_validation.py tests/test_quality_cli.py
709 passed, 4 skipped, 1 warning
```

警告来自既有SDK断线重连测试。覆盖正常日期继续、整股票隔离、旧ODS行保留、
缺口唯一键和历史状态、空响应不解决、只重试未解决股票、额度暂停、stage丢失、
发布确认丢失、日状态提交失败及缺口解决事件提交失败后的不重复请求。
同时验证增量历史缺口纳入、显式范围隔离、无token只读查询及Docker查询绕过下载锁。

## 新镜像内的真实API与隔离ClickHouse验证

隔离端口127.0.0.1:18123，ClickHouse 25.8.22.28，镜像Python 3.11 / rqdatac 3.8.1。
验证脚本 `scripts/verify_ricequant_capital_flow_gaps.py`仅写随机命名测试库。

从生产只读取得原股票目录、游标和4只已成功股票的960条stage样本；
没有复制整个1,196,880行生产stage。以样本构造隔离旧stage，并模拟原游标跳过已完成股票。
真实请求原187只股票失败批次，另向隔离ODS加入明确标记的旧缺口股票样本，验证旧行不被误删。

| 检查 | 结果 |
|---|---|
| 原187只股票请求，43,920条源记录 | 通过 |
| 43,440条正常源记录逐值、逐哈希保留 | 通过 |
| 480条越界记录不进入业务表，写入两个待补缺口 | 通过 |
| 原已成功股票stage样本保留，正常范围原子发布 | 通过 |
| 旧缺口股票ODS样本不被删除或当作新返回值 | 通过 |
| 全日为published_with_gaps，不能标complete | 通过 |
| 再运行只请求两只缺口股票，失败不替换ODS | 通过 |
| 模拟未来有效同日响应后，解决记录及全日complete正确 | 通过 |
| 成功提交后大stage清理 | 通过 |

模拟有效响应仅验证将来的恢复流程，不代表米筐已修好真实缺失数据。
生产原stage计数/哈希和checkpoint验证前后完全一致：**1,196,880行**，
`last_order_book_id=688528.XSHG`，状态partial。没有启动生产回补或写入生产缺口记录。
新镜像直接查询生产 `gaps --start 2026-02-09 --end 2026-02-09` 返回 `[]`，
符合“恢复新代码后才自动生成缺口”的设计。隔离测试库和容器均已清理。

## 镜像与操作

新镜像 `tushare-integration:ricequant-capital-flow-fix`：

```text
sha256:4d48fb20872839515745785c4c1ef7793c9b7e77a9a47bc7a027031d34646651
```

使用清华PyPI源，构建上下文不包含真实凭据、实际配置和日志，`.dockerignore`未改。
原consensus镜像和当前Tushare容器未替换或停止。

恢复原范围，bootstrap跳过已完成日并继续原最后一批：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-capital-flow-fix \
scripts/run_ricequant_jobs.sh bootstrap \
  --dataset stock_capital_flow_minute --start 2024-01-01 --end 2026-12-11
```

下载过程中可并行查询待补缺口：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-capital-flow-fix \
scripts/run_ricequant_jobs.sh gaps \
  --dataset stock_capital_flow_minute --start 2026-02-09 --end 2026-02-09
```
