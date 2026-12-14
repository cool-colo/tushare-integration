# 聚合一致预期目标价缺字段修复验证（2026-12-11）

后续已扩展为预测组和目标价组独立更新；当前镜像、旧stage兼容和最新验证结果见
[独立组存在性验证](ricequant_consensus_group_presence_verification.md)。本文保留当次历史验证记录。

## 问题与确认口径

原失败任务为 `rq-20261211T081331-a6e1ec5a`，数据集
`stock_consensus_comp_indicators`，`report_range=3`，2015-06-01～2015-06-30，
股票批次 `002774.XSHE`～`002881.XSHE`，共100只。

官方rqdatac 3.8.1将13个预测字段和独立的历史目标价字段分组响应，再按股票/日期合并。
原批次实测返回32条预测记录，所有原生字典都没有 `con_targ_price` 键；
单独请求这个字段返回 `None`。这不是明确返回NULL，也不是不支持该字段或额度耗尽。

用户确认的处理规则：未返回目标价时保留**同一业务键、同一口径**已有值；
新行没有旧值时留NULL；明确返回NULL时允许覆盖；其他源字段照常更新。
不从口径0、其他股票/日期或其他数据源补值，其他必需字段缺失仍报错。

## 实现与兼容

- `consensus_response.py`：固定SDK版本的native适配器，一次请求保留每个业务键的目标价存在性，
  沿用SDK的first-key-wins字典合并，不改变原有字段优先规则。
- `consensus_transform.py`：仅放宽口径3目标价整列缺失；校验逐行存在性，不将占位NaN当作明确NULL。
- `consensus_storage.py`：仅持久stage增加 `_rq_con_targ_price_present` UInt8；
  0为未返回、1为已返回。发布时重新读取同键正式表目标价，并重算物化业务行哈希。
- `consensus_ingestion.py`：旧stage就地增加技术列，保留成功批次、股票游标和原请求签名。
  普通MergeTree、月分区、原子分区替换及ODS/DWD结构不变，不改Tushare流程或调度。

发布重试重新解析未返回值，不缓存上一次发布时的旧目标价。技术标记不进入ODS/DWD或业务哈希。
stage统计仍表示源响应，保留的目标价不计为本次API返回值；日志
`consensus_target_price_omitted`记录未返回行数及保留非空值数。

旧已接受stage行默认标记1，保持原解释。旧SDK丢失的逐行存在性无法由NULL可靠重建，
本修复不追溯恢复过去已发布的旧值，也不把旧NULL猜成未返回。
续传及后续consensus任务应使用新镜像，不与旧版镜像交替读写新版部分stage。

## 测试结果

```text
python -m pytest -q tests/test_ricequant*.py tests/test_quality_validation.py tests/test_quality_cli.py
656 passed, 4 skipped, 1 warning
```

警告来自已有SDK断线重连测试。覆盖缺整列、逐行缺键、明确NULL、零和正负无穷，
未知字段/非法标记拒收、跨口径隔离、哈希一致性、额度暂停、分区替换确认丢失、
coverage写入失败及原股票游标续传。

隔离ClickHouse（25.8.22.28，127.0.0.1:18123）使用原失败的100只股票批次，
新镜像内Python 3.11.16、rqdatac 3.8.1实测：

| 检查 | 结果 |
|---|---|
| 原API批次32条无目标价记录正常解析，预测值原样保留 | 通过 |
| 同键已有目标价保留；另一个口径的值不用于补齐 | 通过 |
| 没有旧行的新记录目标价为NULL | 通过 |
| 原stage不变，正式表目标价更新后再次发布保留最新值 | 通过 |
| 明确NULL覆盖旧值，重复发布幂等 | 通过 |
| 实际ODS记录哈希与物化业务值一致 | 通过 |
| 含成功批次的旧结构stage就地升级、不丢已有行 | 通过 |
| DWD重复构建与ODS业务字段逐项一致 | 通过 |
| ODS/DWD不包含技术存在性列 | 通过 |

验证脚本：`scripts/verify_ricequant_consensus_target_presence.py`。
需要显式 `RICEQUANT_TARGET_VERIFY_ISOLATED=1`，只写独立随机命名测试数据库。
测试数据库和隔离容器已清理。

生产只读检查前后相同：2015-06工作仍为partial，stage **19,849条**，
`last_id=002773.XSHE`，生产stage计数/哈希及checkpoint未变。
没有启动生产回补、修改生产ODS/DWD、清空游标或修改crontab。

## 镜像与续传

镜像：`tushare-integration:ricequant-review-fix`。

```text
sha256:87d34b49844471afce0fd186ec1c4275e53cc48440dadaad8b001fc20b38d68c
```

旧镜像备份：`tushare-integration:ricequant-review-fix-21042f8e97dc`。
使用清理过的独立构建上下文和清华PyPI源；凭据、实际配置及运行日志未打入镜像，
未修改 `.dockerignore`。

保持原开始/结束日期、数据集、股票范围和口径配置续传：

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-review-fix \
RICEQUANT_DWD_IMAGE=tushare-integration:ricequant-review-fix \
scripts/run_ricequant_consensus_backfill.sh --end 2026-12-10
```

默认起点2015-01-01。原bundle中研报与口径0已完成，将跳过；不要为续传修改结束日、
只选口径3或只选聚合数据集，否则可能形成新的请求签名。
