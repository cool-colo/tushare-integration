# 米筐 Consensus 隔离验证（2026-12-11）

补充：后续生产回补发现重复源记录和入库日期结束日遗漏。本报告的原行数核对
没有覆盖结束日边界，不能作为完整窗口覆盖证明。最新修复与验证见
[修复报告](ricequant_consensus_fix_verification.md)，运行请使用consensus-fix镜像。

最终候选镜像：`tushare-integration:ricequant-consensus`。
镜像ID：`sha256:3ae5b816fbe8a040ad6a586175a0908defbaa49c91ff5292c4863f1764df9af4`。
构建使用清华PyPI镜像及临时受控上下文，不修改`.dockerignore`；检查确认不含
`.env`、`ricequant.env`、`ricequant.yaml`或`config.yaml`。

## 真实源、ODS和DWD

使用独立ClickHouse 25.8.22.28容器，绑定127.0.0.1:18123，所有写入均在唯一
`rq_consensus_verify_*`测试数据库。未向生产ClickHouse写数据，未启动生产历史回补。

以下每组均为000001.XSHE、600519.XSHG，重复下载两次。数值、文本、日期和源时间
逐字段比较API、ODS、DWD，不只比较复制的哈希；业务键唯一，coverage正确。

| 数据 | 日期轴 | 范围 | 每轮行数 |
|---|---|---|---:|
| 研报 | rice_create_tm | 2015-01-01..07 | 8 |
| 研报 | rice_create_tm | 2026-11-01..30 | 91 |
| 研报 | rpt_dt | 2026-11-01..02 | 25 |
| 一致预期0/3 | trading_date | 2015-01-05..06 | 8 |
| 一致预期0/3 | trading_date | 2026-12-08..09 | 8 |

最终镜像验证的consensus请求共14次，完整验证运行31.3秒。日历等依赖请求不计入此14次。
小样本耗时不是全市场历史耗时或额度预测，成功样本也不保证全部股票历史覆盖。

2015年研报样本包含此前发布、2015年才入库的研报，验证了两日期轴不等价。
按入库自然日查询ODS/DWD时显式指定Asia/Shanghai，避免DWD的UTC显示导致日期边界误判。
DWD的available_trade_date全部为事件日之后交易日，但这仅验证项目代理规则，不证明完整历史PIT。

## 人工数据及恢复测试

- 同月未请求股票、日期和另一report_range的记录保持不变。
- NULL、零、正负无穷保存正确；完整ODS到DWD投影不删除或替换这些源值。
- 实际REPLACE成功但确认丢失后，从持久stage重试，业务键不重复。
- 单元测试覆盖多月份发布、部分范围、成功空响应、目录及日期范围跨日固定、
  API额度暂停、stage丢失、发布后checkpoint失败、契约变更拒绝旧stage，以及时间精度拒绝静默截断。
- 默认每日开关关闭，显式启用才增加两个采集数据集及DWD；consensus额度暂停返回75，
  回补脚本不构建未完成DWD，旧数据集CLI退出约定保持不变。

## 自动化回归及边界

最终新增测试37项通过；RiceQuant与质量校验相关回归515项通过、4项跳过，
仅有SDK既有重连警告。编译、shell语法和git diff --check通过。

较广回归（未执行耗时的test_v2_scalar_extensions）817项通过、4项跳过、12项失败：
2项Tushare每日调度断言涉及缺少dwd_stock_suspend及旧DQC命令预期，
10项Tushare回放CLI涉及本机Typer/Click的make_metavar兼容问题。
这些失败与上一期因子验证记录一致；此前只有2项调度断言完成HEAD基线复现，
不能声称全部12项均在基线上复现。本次没有修改对应Tushare逻辑或修复这些失败。
最后增加的契约/精度保护及其测试由最终515项相关回归覆盖。

生产ricequant.yaml、config.yaml、crontab及正在运行的旧回补没有修改。
本次未改tushare_integration/dwd.py或quality.py，只新增两组ODS/DWD YAML。
验证程序finally删除自己的唯一测试数据库；测试容器及匿名测试卷在验证后清理。
三个本次临时构建上下文移入回收站，可恢复；最终候选镜像保留。

运行方式、单位与PIT限制见[开发规则](../ricequant_consensus_development.md)。
