# 复权因子补采后核对

`scripts/audit_adj_factor_ricequant.py` 只读 ClickHouse，不请求 Tushare/米筐远端，不写因子表或重建 DWD。它比较 `adj_factor FINAL` 与 `ricequant_stock_ex_factor`，仅纳入米筐事件表实际有记录且 `stock_ex_factor` 采集覆盖连续、已完成的股票/日期。

在仓库目录执行：

```bash
.venv/bin/python scripts/audit_adj_factor_ricequant.py \
  --start-date 2015-01-01 --end-date 2026-11-27
```

默认把报告放在 `~/.local/state/tushare-integration/audits/adj-factor-post-replay-<UTC时间>`，路径在结束时输出。可通过 `--output-dir` 指定新目录，`--stock-batch-size` 调整每批股票数量（默认 150），或重复 `--ts-code` 只核对指定股票。省略结束日期时采用本地已有日期，且每只股票仍限制在米筐已完成的覆盖内。

米筐以 `ex_date` 当日起生效，`ex_end_date` 当日仍有效。初始累计因子 1 采用米筐 SDK 的同源规则，并验证首个因子和后续累计乘数；不会使用另一来源补值。事件区间发生重叠时，不选择新旧事件中的任意一个作为有效参照；影响实际待比较日期的重叠和缺口单独输出，排除其当前数值差异判定。没有待比较记录的非交易日间隙不会列为数据错误。

四位小数一致的绝对容差为 `0.000050001`，其余差异按 `<0.1%`、`0.1%–1%` 和 `≥1%` 分类。报告另列因子变化但米筐对应生效事件未变化的 ≥1% 候选。候选包含退市、停复牌、公司行动遗漏等可能，不能直接认定为错误或据此删除数据。

默认检测之前的审计目录：

`~/.local/state/tushare-integration/audits/adj-factor-ricequant-20261126`

也可显式指定 `--baseline-dir`。该旧审计必须包含 `manifest.json`、`comparison_intervals.csv`、`ricequant_events.json`、`coverage_ranges.json`。若没有旧目录，仅核对当前两表，不能量化补采前后改善。

有旧审计时，脚本从 raw 按旧审计的真实入库时间截止重建旧 Tushare 业务键及观测，并逐区间验证数量、因子、首末日期和采集批次。固定旧审计保存的米筐参照，在相同股票/日期上比较补采前后，避免把米筐更新、新增日期或缺失旧键算成改善。旧 raw 不完整或不匹配时，拒绝生成前后结论。外部临时表采用 RowBinary，以保留 Float64 的精确二进制值，避免文本解析舍入影响基线校验。

主要输出：

- `report.md`、`summary.json`：当前差异、共同业务键上的固定参照前后比较、分类转移和输入指纹。
- `stock_summary.csv`、`differences_ge_1pct.csv`：逐股票计数和当前大幅差异区间。
- `comparison_intervals.csv`：完整可比结果压缩为恒定值区间，保留双方原值、事件日和批次；`rows` 是实际已有日期数，并非自然日数。
- `non_event_changes_ge_1pct.csv`：无对应新米筐事件的大幅变化候选。
- `removed_non_event_changes_ge_1pct.csv`、`added_non_event_changes_ge_1pct.csv`：参照、样本相同时消失和新增的候选变化，包含范围起点造成的版本边界。
- `ricequant_reference_issues.csv`：米筐有效期重叠或缺口。
- 分批 `.sql`/`.json`：可复核的只读查询和结果，及核查前后指纹。

累计因子绝对倍率差不一定影响区间收益，应同时关注除权生效日和跨版本边界。核对不证明任一来源全历史绝对正确，也不修改历史时点的数据可得性；源间差异保持独立，不自动择源。
