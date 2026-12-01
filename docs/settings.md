# 配置文件

与标准的scrapy项目不同，项目的配置文件不是 `settings.py`，而是 `config.yaml`，并提供了基于环境变量的配置方式。

### 注意事项

- 环境变量的优先级高于配置文件
- 部分配置项未在文档中列举，意味着不建议修改

### jobs.yaml

项目支持使用jobs.yaml配置文件来简化采集配置，一个job中可以包含多个spider，可以通过定制jobs.yaml文件来按批次采集数据。  
**项目本身并不支持使用Cron表达式自动进行定时采集，需要用户自行配置定时任务，使用K8S的用户将会自动创建CronJob**

配置文件示例如下

```yaml
cronjob:
  - name: daily_morning  #Job名称
    cron_expr: '0 8 * * 1-5'   # 非K8S部署下该参数不生效
    spiders:
      - name: "stock/basic/stock_basic"  # Spider名称
        update_type: full                # 可选：full 表示全量任务
      - name: "stock/basic/stock_company"
        update_type: full
  - name: daily_open
    cron_expr: '40 9 * * 1-5'
    spiders:
      - name: "stock/quotes/adj_factor" # 未配置 update_type 时默认为 incremental
      - name: "stock/special/.*"    # 支持使用正则表达式匹配（全文匹配）
```

`update_type` 用于在业务分组之外增加“增量/全量”维度：

- `incremental`：日常增量任务，未显式配置时默认使用该类型，也可用别名 `daily`
- `full`：全量任务，适合按周或按月运行，也可用别名 `fully`

运行示例：

```shell
python main.py run job stock/quotes --update-type incremental
python main.py run job stock/quotes --update-type full
```

### config.yaml

#### Tushare相关

| 配置项                            | 环境变量        | 类型  | 默认值                  | 说明                                                       |
| --------------------------------- | --------------- | ----- | ----------------------- | ---------------------------------------------------------- |
| `tushare_url`                     | `TUSHARE_URL`   | `str` | https://api.tushare.pro | Tushare服务地址                                            |
| `tushare_point`                   | `TUSHARE_POINT` | `int` | 2000                    | Tushare服务积分                                            |
| `tushare_token`                   | `TUSHARE_TOKEN` | `str` | ""                      | Tushare账号Token                                           |
| `tushare_max_concurrent_requests` | ``              | `int` | 基于积分计算            | 基于积分自动计算最大每分钟并行请求数，如果指定则会跳过计算 |
| `tushare_rate_limit_ratio`        | `TUSHARE_RATE_LIMIT_RATIO` | `float` | 0.9          | 自动计算频次时使用的安全系数，避免贴近官方分钟频次上限     |
| `cyq_chips_request_chunk_trade_days` | `CYQ_CHIPS_REQUEST_CHUNK_TRADE_DAYS` | `int` | 25 | 筹码分布接口每个请求最多覆盖的交易日数量 |
| `index_priority_codes` | `INDEX_PRIORITY_CODES` | `list[str]` | `[]` | 指数 incremental 采集代码范围；空列表采全部指数，full 始终处理全部指数 |
| `cyq_chips_max_requests_per_run`  | `CYQ_CHIPS_MAX_REQUESTS_PER_RUN` | `int` | 50000 | 筹码分布接口单次运行最多请求数，0表示不限制 |

#### 任务相关
| 配置项          | 环境变量 | 类型   | 默认值 | 说明                                           |
| --------------- | -------- | ------ | ------ | ---------------------------------------------- |
| `batch_id`      | ``       | `str`  | ''     | 批次ID，用于写数据库和发送通知，不填则自动生成 |
| `parallel_mode` | ``       | `bool` | False  | 并行模式，并行模式下将会关闭自动依赖处理       |


#### 数据库相关

数据库相关配置在 `databases` 下，目前支持的数据库有 `clickhouse`、`doris`、`mysql`，每个数据库的配置项不同，具体请参考下表。

| 配置项            | 环境变量      | 类型   | 默认值 | 说明         |
| ----------------- | ------------- | ------ | ------ | ------------ |
| `db_type`         | `DB_TYPE`     | `str`  |        | 数据库类型   |
| `host`            | `DB_HOST`     | `str`  |        | 数据库地址   |
| `port`            | `DB_PORT`     | `int`  |        | 数据库端口   |
| `user`            | `DB_USER`     | `str`  |        | 数据库用户名 |
| `password`        | `DB_PASSWORD` | `str`  |        | 数据库密码   |
| `db_name`         | `DB_NAME`     | `str`  |        | 数据库名称   |
| `template_params` | ``            | `dict` | {}     | 模板参数     |

#### Reporters

reporters可选值

- ` tushare_integration.reporters.FeishuWebHookReporter` 飞书WebHook
- ` tushare_integration.reporters.DingTalkWebHookReporter` 钉钉WebHook

| 配置项           | 环境变量         | 类型        | 默认值 | 说明            |
| ---------------- | ---------------- | ----------- | ------ | --------------- |
| `reporters`      |                  | `list[str]` | []     | Reporter清单    |
| `feishu_webhook` | `FEISHU_WEBHOOK` | `str`       | ""     | 飞书WebHook地址 |
| `dingtalk_webhook` | `DINGTALK_WEBHOOK` | `str`    | ""     | 钉钉WebHook地址 |

#### Scrapy配置

| 配置项                | 环境变量 | 类型   | 默认值                | 说明                   |
| --------------------- | -------- | ------ | --------------------- | ---------------------- |
| `bot_name`            |          | `str`  | "tushare_integration" | Scrapy Bot Name        |
| `concurrent_requests` |          | `int`  | 10                    | 最大并发请求           |
| `concurrent_items`    |          | `int`  | 100                   | Pipeline最大并行处理数 |
| `retry_enabled`       |          | `bool` | true                  | 是否开启请求失败重试   |
| `retry_delay`         |          | `int`  | 10                    | 重试延迟时间(秒)       |
| `retry_times`         |          | `int`  | 6                     | 最大重试次数           |


### 指数查询范围与起点

`index/quotes` 的 `index_daily` 和 `index_weight` 同时参加 incremental 和 full 任务。
代码范围只由任务类型决定，不判断星期几；直接运行 spider 保持全部指数范围。
`index_priority_codes` 可在配置文件中设置，也可用 `INDEX_PRIORITY_CODES` 环境变量传入 JSON 数组。
空列表表示采集全部指数；无效代码或基础表中不存在的配置代码会报错。

incremental 和 full 均使用原来的起点：整表最新入库日期减去 `incremental_backfill_days`，
并受接口 `MIN_CAL_DATE` 下限约束。只有空表才从接口历史起点开始；full 不再自动扫描全部历史。
日行情跳过查询范围内已有的 `(ts_code, trade_date)`；权重按起点所在月份开始请求。
full 与 incremental 的区别在指数代码范围，超过回看窗口的历史缺口不会自动补齐。

### 筹码分页与恢复

`cyq_chips` 对每个日期窗口使用 `limit=6000` 和递增 `offset`，直到收到明确的成功空页。
短页也继续分页；错误响应（包括参数错误和“无数据”错误消息）及缺少 `data.items` 的响应不会确认完成。
发出第一页之前，先将窗口登记到 `cyq_chips_started_windows`；登记失败则不发出请求。
只有收到终止空页且所有非空页成功通过入库流水线后，才写入 `cyq_chips_completed_windows`。
两张表按窗口键判定是否完成，不要求业务数据和进度写入跨表事务：进度写入失败会保留重试机会。

正常采集保持原起点：默认仅查询每只股票最新已入库交易日之后的日期。
full 使用相同规则，不会因为缺少完成记录而从历史起点重新拉已有数据。
没有已入库日期时，首次采集仍从接口起点（默认 2018-01-02）与上市日期的较晚者开始，并受退市日期限制。
已登记但尚未完成的窗口单独重试，从该窗口的 `offset=0` 开始，即使部分页已经入库、推进了业务表最大日期。
成功完成的窗口（包括成功返回空数据的窗口）从正常查询中排除，避免空窗口重复消耗预算。

设置 `BACKFILL_GAPS=True` 仍使用原来的缺日查询，并排除已确认完成的窗口；
未完成窗口仍单独重试，不会被“该日期已有部分筹码记录”过滤掉。
该设置不用于主动刷新已经完成的空窗口；如需重新核查已完成窗口，需要另行安排定向采集。

每次处理一个窗口，在股票之间轮转；每轮运行优先处理更久未尝试的股票，避免一个股票的积压或持续失败占住所有机会。
请求上限包含初始页、后续页和终止空页；上限耗尽时停止请求，未完成窗口保留到下一次运行。
上限必须足够完成至少一个窗口，只有一条非空页的窗口也至少需要两次请求。
重试会保留新的原始采集记录，最新表继续按原业务主键处理。

新表仅登记启用后实际发出的窗口，不会对所有历史数据建立待重试任务。
启用前已有部分价格档位、但没有待完成记录的历史日期，无法自动判断是否完整，需要指定股票和日期修复。
指数回看窗口之外的历史缺口也不会自动补齐。
