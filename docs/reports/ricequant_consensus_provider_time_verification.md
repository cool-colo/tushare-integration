# Consensus 二级源时间排序修复（2026-12-11）

用户批准：先比较rice_create_tm，并列时比较create_tm（数据商入库时间）；
保留完整源行，不按非NULL优先、不拼接字段、不使用create_time或本地采集时间排序。

同名镜像已重建：`tushare-integration:ricequant-review-fix`。
当前ID：`sha256:21042f8e97dcd141c7ac8cfc1bdf2c32aea7cc59abc7bbd065e52fdbdba3b64c`。
上一版保留为`tushare-integration:ricequant-review-fix-4098876de550`。
使用清华PyPI源构建，不改.dockerignore；未自动启动生产采集，未改配置或crontab。

## 原始问题

000568.XSHE，2025-06-01，华鑫证券、孙山山行业周报的两条源记录：

| rice_create_tm | create_tm | create_time（不参与排序） | net_profit_t原值 | eps_t |
|---|---|---|---:|---:|
| 2025-06-02 18:08:40 | 2025-06-02 17:13:10 | 2025-06-02 10:52:54 | NULL | NULL |
| 2025-06-02 18:08:40 | 2025-06-02 17:14:26 | 2025-06-02 10:46:38 | 13,644,990,432.81 | 9.27 |

原规则只有一级时间，无法判定两条记录先后。两个下游源时间的方向相反，
因此不能任意添加所有时间排序，也不能依据预测是否为空挑选。

## 实现规则

- 同批次仍先校验每条记录的字段、类型、精度、身份与请求范围。
- 完全相同的重复行直接去重；有不同记录时，rice_create_tm必须齐全。
- 只在最大rice_create_tm组内仍有不同记录时，要求create_tm齐全，再选择最大create_tm。
- 最后两个时间都并列且完整记录不同时继续报错；缺少必要比较时间也报错。
- 唯一的最新米筐记录不必拥有数据商时间；完全相同的最新重复行也不需猜测时间。
- 告警同时包含selected_rice_create_tm、selected_create_tm、排序规则和差异字段。

正常分区发布采用相同顺序：

- 未存在业务键可新增；已有米筐时间未知、传入米筐时间明确时可更新。
- 新米筐时间更晚可更新，不受次级时间更早或缺失影响；更早不得覆盖。
- 相同米筐时间仅当双方create_tm明确且新数据商时间更晚或相等时可更新。
- 相同米筐时间但任一数据商时间缺失时保留已有行，不猜测或补齐。
- 普通刷新允许两个时间都相等的单条源修正；repair要求两级排序后严格更晚。
- 聚合一致预期保持原采集/发布口径，不采用研报二级规则。

业务键、schema、契约哈希、原bundle及分区方案不变，不新增raw表、发布清单或历史修订链。
这是用户明确选择的当前源记录排序，不宣称完整研报版本链或严格历史PIT。

## 验证结果

- 相关回归627项通过、4项跳过；比上一版增加20项，只有既有SDK重连警告。
- 覆盖二级排序、NULL完整行、反转输入、主时间优先、第三时间方向相反、必要时间缺失、
  唯一主时间允许次级缺失、相等时间元组正常修正、旧数据商时间回放及repair严格比较。
- 编译、shell语法、git diff --check通过；不宣称全仓未运行测试通过。

最终镜像在127.0.0.1:18123独立ClickHouse、唯一临时数据库验证原失败批次：

- 原manifest的100只股票（000421.XSHE..000596.XSHE），源返回231行，选择229行，丢弃2行。
- 000568.XSHE与000596.XSHE均选择2025-06-02 18:08:40 / 17:14:26的完整源记录。
- 所有字段与独立两级排序的完整最新源记录一致，包含NULL、原始摘要和相反方向的create_time。
- 隔离ODS先放较早源行，再发布完整批次；重复发布保持唯一业务键。
- 再回放同米筐时间、较早create_tm的记录，ODS不回退；实际米筐日历构建的DWD字段逐项一致。
- 仅请求1次consensus原失败批次、1次交易日历，账户计数增加2,175,261字节，含依赖请求，
  不作为全量额度或耗时估计。

另一隔离库直接运行实际发布SQL：同米筐时间下，更早/相等/更晚/缺失create_tm、repair
严格元组和新米筐时间优先均通过。合成当前值序列为9.9、NULL、2.5、2.5、2.5、2.5、NULL、0。
不调用米筐API、不向生产表写入这些合成数据。

生产只读核查前后：2025-06 stage仍188行、内容指纹及原request_id不变，last_id仍000420.XSHE。
未写生产ODS、DWD、coverage或控制表，不清理生产stage，不重新下载已完成月份。
专用测试库、测试容器及匿名测试卷已清理；临时构建目录移入回收站，可恢复。

## 续传

```bash
RICEQUANT_IMAGE=tushare-integration:ricequant-review-fix \
RICEQUANT_DWD_IMAGE=tushare-integration:ricequant-review-fix \
scripts/run_ricequant_consensus_backfill.sh --end 2026-12-10
```

保持原始起点、截止日和两个数据集，不再repair、不清stage。
2025-06第一批已保存，从第二批继续；后续两个时间仍完全并列的实质冲突不能无条件绕过。

可复用验证：scripts/verify_ricequant_consensus_latest.py --case lzlj，必须显式启用
RICEQUANT_LATEST_VERIFY_ISOLATED=1，仅写唯一localhost:18123临时数据库。
--case bxjc保留上一批次验证；原生产连接只用SELECT读取manifest和断点指纹。
