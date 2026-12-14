# Consensus 同批次最新源记录口径修复（2026-12-11）

本报告为一级rice_create_tm排序的验收记录。同名镜像随后按用户批准增加create_tm二级排序，
当前规则、镜像ID和627项验证见[二级源时间验证](ricequant_consensus_provider_time_verification.md)。

用户明确批准：同键按最新rice_create_tm保留完整源记录，包括NULL，不从旧行补字段。
不据此断言源记录属于正式研报修订，也不构造本地历史版本或完整PIT。

已重建同名镜像：`tushare-integration:ricequant-review-fix`。
当前ID：`sha256:4098876de550514bd3749e5e3a0719f20b636a3813efd179af68e6691cb49700`。
原review镜像保留为`tushare-integration:ricequant-review-fix-170c4acf1eb9`。
使用清华PyPI源构建；不修改.dockerignore、生产配置或crontab，不自动启动生产任务。

## 原因与实现

2021-12批次000720.XSHE..000859.XSHE出现两只股票的同键源记录差异。
其中000786.XSHE的2021-12-27中银国际证券、陈浩武行业周报：

| rice_create_tm | net_profit_t原值 | eps_t | targ_price |
|---|---:|---:|---:|
| 2021-12-27 22:22:02 | 3,801,392,644.5 | 2.25 | 41.2003 |
| 2021-12-28 10:41:31 | NULL | NULL | NULL |

较晚记录的share_cap_chg_date和grade_coef也为NULL，summary存在分段换行差异。
旧规则只允许业务等价记录去重，因此在转换阶段拒收；之前的发布时间保护无法覆盖此阶段。

现在对每条源记录先执行字段、类型、精度、身份及请求范围校验，再处理同键组：

- 完全相同记录直接去重，无须时间排序。
- 存在不同记录时，全部rice_create_tm必须明确；任一缺失则拒收，不借create_tm、
  create_time或本地采集时间排序。
- 选择最大rice_create_tm对应的完整源行，保留其NULL、零、正负无穷、原始摘要和源时间。
- 最新时间并列且完整记录不同时仍拒收；最新重复行完全相同时可去重。
- 较早记录即使有实质差异也不拼接或覆盖当前源记录；较早时点的并列差异不影响唯一最新行。
- 告警consensus_latest_source_record_selected记录业务键、源行数、丢弃行数、选择时间和差异字段。

仅改变研报同批次去重规则；聚合一致预期的同键冲突仍拒收。
跨批次发布仍执行已验证的新旧接收时间保护，repair仍要求严格更晚。
表结构、业务键、契约哈希、范围标识及原bundle不变，无需迁移或清理stage。

## 验证

- 相关测试607项通过、4项跳过；较上一轮新增16项，仅既有SDK重连警告。
- 覆盖整行选择与NULL不补值、输入顺序不影响结果、北新建材实际身份、同时间冲突、
  相同最新重复行、旧时点并列、缺失时间、非法旧行仍拒收、聚合规则不变、配额续传及隔离开关。
- 编译、shell语法和git diff --check通过；不宣称全仓未运行的测试通过。

最终镜像连接127.0.0.1:18123独立ClickHouse，使用唯一临时数据库验证原失败批次：

- 100只原manifest股票，源返回323行，选择321行，丢弃2条较早记录。
- 000786.XSHE与000789.XSHE均选择2021-12-28 10:41:31的完整源记录。
- 全部选中字段与独立整行最新选择结果一致；北新建材5个指定字段NULL不被较早预测填充。
- 隔离ODS先放较早非NULL记录，再发布新批次，更新为正确NULL；重复发布不重复、不回退。
- 使用实际米筐交易日历构建隔离DWD，ODS/DWD全部源字段一致；重复构建通过。
- 只请求1次consensus原失败批次、1次日历；账户计数增加2,175,261字节，含依赖请求，
  不作为全量额度或耗时估计。

生产只读核查前后：2021-12 stage均835行，内容指纹、游标000719.XSHE及原request_id不变。
生产契约哈希仍为c3e95b9f46e6354ac52638abdb968a185005610ecb7872b49decbe4949224f09。
未写生产ODS、DWD、coverage或其他控制表；未启动生产回补。

可复用验证程序scripts/verify_ricequant_consensus_latest.py必须显式设置
RICEQUANT_LATEST_VERIFY_ISOLATED=1，仅写唯一localhost:18123临时数据库，
原生产连接仅用SELECT读取原manifest和断点指纹。finally删除自己的临时库。
验证后已删除专用测试容器及匿名测试卷；临时构建目录移入回收站，可恢复。
保留生产两个ClickHouse容器、新镜像及原镜像备份。

## 续传命令

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-review-fix \
RICEQUANT_DWD_IMAGE=tushare-integration:ricequant-review-fix \
scripts/run_ricequant_consensus_backfill.sh --end 2026-12-10
```

保持原起点、结束日和两个数据集，不再次repair，不清理原stage。
原2021-12前3批已保存，会从下一批继续；不重下已完成月份。
后续若遇最新时间并列冲突或缺失接收时间，仍需单独核查，不继续扩大去重规则。
