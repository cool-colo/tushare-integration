# RiceQuant review 1/3/4/5 修复与验证（2026-12-11）

本报告记录首轮review镜像与591项回归。同名镜像后续已按用户批准增加同批次最新源记录选择，
当前镜像ID及607项验证见[最新源记录验证](ricequant_consensus_latest_verification.md)。
后续二级时间排序及当前627项验证见[二级源时间验证](ricequant_consensus_provider_time_verification.md)。

候选镜像：`tushare-integration:ricequant-review-fix`。
镜像ID：`sha256:170c4acf1eb9ed490205bb8fb8ceb0bc5d297e4700ccd58491b78551644dee13`。
使用清华PyPI源构建，保留旧镜像，不修改.dockerignore；镜像检查不含真实.env、ricequant.env、
ricequant.yaml或config.yaml。生产配置文件和crontab未修改，未自动启动或重启生产采集。

## 修复范围

1. 因子采集改为固定rqdatac 3.8.1原生get_factor_from_store序列适配，复用SDK股票/日期校验、
   日期对齐和上市区间过滤，只为实际返回位置生成长表行，不创建占位NaN。
   明确None/NaN可更新NULL；无序列、空序列及短序列未返回位置不覆盖已有键。
   不修改共享SDK连接，不为同一次数据请求重复下载。原stock_valuation适配器不变。
2. 研报常规发布按rice_create_tm保护当前值：更早不覆盖，相同或更晚可修正。
   NULL接收时间不能覆盖已有键；已存在NULL时间、传入明确时间可更新；新键可保留NULL时间。
   不借其他时间字段补值。结束日repair仍使用严格更晚规则；聚合一致预期保持原发布语义。
3. 每日入口采用非tick采集→DWD→tick。非tick失败或75暂停不执行DWD和tick；DWD失败不执行tick。
   后续tick失败/暂停不影响已完成DWD，不引入通用依赖调度，也不改变旧CLI退出约定。
4. 默认/显式股票范围统一限定沪深普通A股目录，排除北交所、B股、指数和不存在的证券。
   bundle缓存目录，旧manifest校验市场、顺序及显式范围；不合规时保留stage和游标、明确拒绝续传。

第2条review的因子增量起点策略本轮不改：按需近期回补后不强制自动补齐2015年以来全部历史。
没有改表结构、业务键、原契约哈希或Tushare采集/DWD/质量代码。

## 断点与历史数据

正常的新因子stage和原有合规研报stage仍可续传。因子month cursor新增
source_presence_policy=native_returned_keys_v1；旧未完成stage没有来源存在性信息，
无法可靠辨别其中NULL是否为SDK占位，因此保留stage/last_id并拒绝发布，不自动删表或补标记。
这种情况需用新明确范围请求回补受影响月份，不宣称能复用旧stage中的未知来源NULL。

旧已完成数据不会因为更新代码自动纠正。是否曾受占位NULL或旧研报覆盖影响需另行核查，
再定向回补；本轮没有清理或回写生产数据。

## 验证结果

- 相关回归591项通过、4项跳过，新增47项；仅SDK既有重连警告。不宣称全仓未运行的Tushare测试通过。
- 覆盖稀疏原生响应、明确空值、短/空序列、首条空序列后仍有数据、尾部截取、上市过滤、
  同键冲突、旧stage拒绝发布、正常配额续传及返回行数统计。
- 覆盖两种研报日期轴的旧回放、同时间NULL修正、未知时间保护、已知时间替换未知时间、
  repair严格比较、聚合接口不采用研报策略。
- 覆盖北交所、B股、目录中的非CS记录、显式指数/不存在代码、目录缓存、旧manifest与stage保留。
- 覆盖core/DWD/tick的成功、失败、75暂停和禁用tick，共7种脚本执行顺序及退出码场景。
- 编译、shell语法和git diff --check通过。

最终镜像在127.0.0.1:18123独立ClickHouse、唯一临时数据库验证：

- 8条旧因子记录中仅一条实际返回NULL的键被更新，其余7条保留，stage统计1行，重复发布幂等。
- 研报依次收到更早、同时间、未知时间和更晚记录，ODS及DWD值依次为9.9、NULL、NULL、4.5。
- 既有结束日stage合并、更晚ODS保护、聚合表NULL/零/正负无穷与确认丢失恢复仍通过。
- 两张空consensus stage实际返回0行0列，统计和发布仍正常，不改已有ODS。
- 真实样本为2015-01-05..06、两只沪深股票、两个因子。原生与公开SDK各一次数据请求，
  原生8行与公开网格8行的实际值一致，原生响应写入隔离ODS后逐值一致。
  共2次factor数据请求，账户额度计数增加2,175,261字节，包含依赖请求，不用作全量额度或耗时估计。
  真实稀疏/明确NULL的来源区别由固定SDK原生响应模拟回归验证；不冒充该正常样本也出现了稀疏响应。

可复用验证程序为scripts/verify_ricequant_review_fixes.py，必须显式启用
RICEQUANT_REVIEW_VERIFY_ISOLATED=1，仅使用127.0.0.1:18123和唯一临时数据库；
RICEQUANT_REVIEW_VERIFY_API=1才调用真实米筐样本，并保留至少512MiB账户余量。
程序finally删除自己的数据库。测试容器及匿名测试卷已清理；两个构建目录移入回收站，可恢复。
保留生产ClickHouse容器和新候选镜像。

## 使用修复镜像

现有脚本默认镜像标签不自动切换，启用前显式设置：

```bash
export RICEQUANT_IMAGE=tushare-integration:ricequant-review-fix
export RICEQUANT_DWD_IMAGE=tushare-integration:ricequant-review-fix
```

之后使用原采集命令即可。原consensus多表回补续传必须保留原始日期范围与选择，
本次原请求仍为2015-01-01..2026-12-10，不因换镜像改变其范围。
已启动容器不会因源代码或镜像构建改变；任务切换另行安排，不绕过共享锁。
