# 单机 Airflow 日常调度

`market_daily` 把 Tushare 和米筐编排在同一个 DAG。两家采集各有一个槽位，可以同时运行。DWD/DWS/DQC 使用共享的 ClickHouse Pool。两个普通同步可以并行，因子宽表 V2 占用两个槽位。Tushare 公告增量的采集与同步由同一个现有 CLI 完成，占用一个 ClickHouse 槽，并通过本机进程锁与普通 Tushare 采集互斥。该节点等锁时也占用 ClickHouse 槽。米筐的 `bulk_after_core` 默认让当批核心 ODS 和 DWD 全部成功后，再按分钟线 → 分钟资金流 → Tick 的顺序运行。仓库清单通过 `stock_minute_before_core` 让普通分钟线在交易日 15:50 即可排队，不等晚间核心任务；分钟资金流和 Tick 仍须等待当批核心任务和普通分钟线成功。

## 演练

从本目录执行，Docker Compose 会启动 PostgreSQL、Airflow API、调度器、DAG 处理器和 Triggerer。

```sh
docker compose up -d --build
docker compose exec api-server cat /opt/airflow/auth/passwords.json
```

浏览器访问 `http://127.0.0.1:8080`，使用 `market` 和生成的密码登录。端口可用 `AIRFLOW_MARKET_UI_PORT` 覆盖。DAG 每个工作日 05:45（北京时间）创建批次。可在界面触发当前日期，或用过去日期快速观察完整图和执行日志。

```sh
docker compose exec scheduler airflow dags trigger market_daily -c '{"mode":"daily","batch_date":"2026-12-11"}'
```

从仓库根目录也可以用清华 PyPI 源构建：

```sh
sudo env AIRFLOW_MARKET_UI_PORT=4000 \
  PIP_SOURCE=https://pypi.tuna.tsinghua.edu.cn/simple \
  docker compose -f deploy/airflow/compose.yaml up -d --build
```

如果要从内网访问已启动的预览，在仓库根目录执行下列命令。将 `AIRFLOW_MARKET_UI_LAN_IP` 设为 Docker 宿主机的内网 IP。后续更新预览服务时也带上这份配置。

```sh
sudo env AIRFLOW_MARKET_UI_PORT=4000 AIRFLOW_MARKET_UI_LAN_IP=172.18.193.207 \
  docker compose -f deploy/airflow/compose.yaml -f deploy/airflow/compose.lan.yaml \
  up -d --no-build --pull never --no-deps api-server
```

`PIP_SOURCE` 用于 Dockerfile 的 `pip install` 步骤。若错误发生在拉取 Airflow 基础镜像或 PostgreSQL 镜像时，可以通过 `AIRFLOW_BASE_IMAGE` 和 `AIRFLOW_POSTGRES_IMAGE` 指定可访问的仓库 (也可指定已导入的本地镜像标签)。使用对应的 Airflow `3.4.0-python3.12` 和 PostgreSQL `16` 镜像。 [清华 PyPI 镜像说明](https://mirrors.tuna.tsinghua.edu.cn/help/pypi/)

演练默认 `AIRFLOW_EXECUTE_BUSINESS=0`。任务日志使用 `PREVIEW` 标记，记录时间、目标日和命令，任务依赖与 Pool 同真实环境。通过调度器启动的正式任务才能访问 Docker socket。演练和真实项目各持有独立的状态卷与密码。需要在同一宿主机并行查看两套环境时给它们配置不同 UI 端口。

## 时间、任务和日期

- [schedule.yaml](dags/market_pipeline/schedule.yaml) 记录当前任务、更新时间和依赖。Tushare 的 `daily_only_jobs` 按文件名引用仅用于日常运行的采集 job。采集节点的执行由各自的 `slots`（或默认时点）和依赖决定。DWD 输入读取现有 schema。清单中标记的既有输入需由现行管道先建立，例如 Tushare 期货日线和中信行业成分。
- 在 `MARKET_SCHEDULE_FILE` 指定独立 YAML 可调整执行时点。`dependencies` 可为节点增加同一来源的任务或阶段（例如 `tushare.dwd`）。`cross_source_dependencies` 可以给下游节点增加另一来源的完整 Task ID。跨源边只在上游成功且数据目标日期匹配时放行。真实运行时，配置行数阈值的上游还必须提供该目标日期的通过证明。
- `dwd_require_event_rows_over` 可按 DWD 同步任务的完整 Task ID 配置行数阈值。同步时校验目标日期的开放版本行数严格大于该整数。Tushare 和米筐两融分别配置 `3594`、`2832`，以各自 2026-12-16 行数的 80% 向下取整。部署启用这些配置前，先更新对应的 DWD 业务镜像以支持新参数。
- 米筐更新时间取用户提供的接口表。普通交易所指数采用 16:05。扩大指数范围时，需按实际成分调整 `index_daily` 和 `index_components` 时间，并在 `verified_index_ids` 登记已核实的指数范围。中证、中信等晚更新行业指数按 23:15，米筐 VIX 按 17:25。特色指数成分使用该指数的专表时间。已有多个指数的同一 CLI 任务取所覆盖品种的最晚时点。未核实明确时点的接口保留 18:30。
- `MARKET_CALENDAR_FILE` 可覆盖内置休市表。内置表适用 2025-12-31 至 2026-12-31。提前按交易所公告更新覆盖期，日常批次在范围外报错。次交易日任务以当前执行日定位上一开市日，共用的交易日历只用于调度，业务仍由自身日历决定。 [上交所 2026 年休市公告](https://www.sse.com.cn/disclosure/announcement/general/c/c_20251222_10802507.shtml)
- `compose.real.yaml` 默认开启 `RICEQUANT_INCLUDE_TICK`、`RICEQUANT_INCLUDE_CAPITAL_FLOW`、`RICEQUANT_INCLUDE_STOCK_FACTOR_DAILY` 和 `RICEQUANT_INCLUDE_CONSENSUS`，默认生产清单启用全部 40 个米筐 ODS 和 15 个 DWD。演练模式默认只开启 Tick 可选项；要演练完整清单，将四个变量均设为 `1`。池容量用 `MARKET_SYNC_SLOTS` 设置，最小值为 2。Pool 限并发，API 频控仍由现有采集器负责。

### 只启用指定节点

复制 [schedule.yaml](dags/market_pipeline/schedule.yaml)，在副本的顶层加 `enabled_tasks`，再用 `MARKET_SCHEDULE_FILE` 指向副本。以下示例只启用米筐估值 ODS、估值 DWD 和股票日线。

```yaml
enabled_tasks:
  - ricequant.ods.stock_daily
  - ricequant.ods.stock_valuation
  - ricequant.dwd.dwd_ricequant_stock_valuation
```

可填完整 Task ID，也可填来源或阶段组，如 `ricequant.ods`、`tushare`、`tushare_full`。省略 `enabled_tasks` 时使用原清单，`enabled_tasks: []` 时关闭全部业务节点。原有 `RICEQUANT_INCLUDE_*` 开关先于清单生效。启用下游时须同时列入其所有计划内上游（含跨源依赖），缺失上游或写错 ID 会报 DAG 导入错误。清单也约束手动全量和追加。

可先在仓库根目录列出当前节点及直接上游。把 `MARKET_SCHEDULE` 指向副本即可验证选出的范围。等在跑的批次结束后，再按原部署方式应用新的 `MARKET_SCHEDULE_FILE`。建议使用绝对路径。

```sh
PYTHONPATH=deploy/airflow/dags python -m market_pipeline.catalog
```

调度时间代表任务最早可执行时间。现有 CLI 对空数据、停牌、回扫、发布和验证的处理仍然生效。需确认完整覆盖时按业务日检查现有覆盖状态或数据质量。

Tushare 早盘的 `hk_hold`、`margin` 和 `margin_detail` 以调度日的上一交易日为截止日，检查该日的 ODS 入库后才记录日期覆盖。对应北向持仓和融资融券明细 DWD 还会在发布前检查待发布表的 `event_date`。`stk_limit` 和早盘 `adj_factor` 仍按调度日查询。Airflow 通过 DAG 管理爬虫依赖，每个业务容器只执行指定爬虫。

默认部署使用 [schedule.margin.yaml](dags/market_pipeline/schedule.margin.yaml)。Tushare 股票基础资料和交易日历各调度一次。交易日 09:21 采集复权因子，16:00 采集股票日线，各自成功后发布对应 DWD。`require_target_coverage` 为这两路启用当天 ODS 和 DWD 校验，`adj_factor_evening_rescan: false` 关闭晚间的复权因子重复节点。日线 DWD 要求目标日期的开放版本行数超过 `4460` 才能发布，该阈值为 2026-12-16 的 5,576 行乘以 80% 后向下取整。日线的其他校验沿用表的质量模式，默认 `warn_only`。

| 采集与发布 | 交易日最早开始时间 | 目标日期和校验 |
| --- | --- | --- |
| `stk_limit` → `dwd_stock_limit` | 09:10 | 当天；ODS 和待发布 DWD 都须有目标日记录，不设行数门槛 |
| `stock_st` → `dwd_stock_st` | 09:21 | 当天；不启用额外覆盖校验 |
| `report_rc` → `dwd_stock_research_report` | 21:20 | 当天研报，保留过去 15 个自然日的滚动回扫（含目标日） |
| `report_rc` → `dwd_stock_research_report__morning` | 09:30 | 上一交易日研报，滚动回扫截至该日；不依赖晚间成功 |

两轮研报任务发布同一张 `dwd_stock_research_report`，不改历史可用日规则或启动历史回补。晨间节点不单独重建 DWS。若需手动全量，在确认不会与在线发布并发后，运行 `python main.py run job stock/special/research-backfill --update-type full`，再按需同步研报 DWD。

切换时先核对交易日历覆盖期、米筐额度及已有增量游标路径，确认使用支持全部数据集的米筐镜像和支持目标日参数的 Tushare 镜像。停用旧的 `run_pre_open_jobs.sh`、`run_pre_market_jobs.sh`、`run_ricequant_incremental.sh` 及任何重复的米筐 DWD 定时入口，等待在途任务退出。旧 Tushare 晚间任务保留，但需使用新版 `jobs.yaml` 和 `run_daily_market_jobs.sh`，不再采集或发布 ST 列表、涨跌停和研报，其他旧任务保持不变。

如果旧研报有待重试文件 `$LOG_DIR/disclosure-incremental/dwd_stock_research_report.json`，在首个 Airflow 研报任务前将其迁入 `$MARKET_RUNTIME_DIR/business-logs/disclosure-incremental/`。若目标文件已存在，按 `report_date` 合并去重，不要覆盖其中的待处理日期。

暂停新批次，使用原生产 Compose 项目与环境文件，以 `up -d --no-build --pull never --no-deps --force-recreate api-server scheduler dag-processor` 更新环境和单文件挂载；确认 DAG 无导入错误后再放行。首批检查两轮研报截止日、早盘覆盖参数、米筐任务状态和 DWD 发布记录；留意长任务占满米筐采集槽或配额暂停。回退前先停对应 Airflow 节点并等待任务退出，再恢复旧入口，避免同时写入同一张表。

米筐默认的 `daily_data_ready_time: "18:00"` 在 Airflow 中按数据集替换为各自的发布时间。业务配置自定义截止时间时，取配置和发布时间中较晚的时点。支持日期覆盖校验的数据集使用业务持久化的覆盖记录校验目标日期。

米筐分红日常刷新以批次目标日为截止，同时兼容按日续传的既有游标。较早批次迟到时，会保留较新批次的未完成游标。

米筐一致预期日常刷新使用 `--resume-consensus-refresh`：配额暂停后，下一批保留原请求标识、截止日期和已完成区间，补完剩余区间后再推进到新的目标日。手动历史回放不共享该周期请求。部署新版调度前，先更新支持该参数的 `RICEQUANT_IMAGE`。

米筐真实任务（ODS、DWD、追加）在开始及结束时发送钉钉通知，区分失败、配额暂停和有缺口的完成。通知含节点、批次日、数据日期、运行 ID 和尝试次数。Webhook 优先取 `DINGTALK_WEBHOOK`，未设置则使用业务目录 `config.yaml` 的 `dingtalk_webhook`。演练无需配置 webhook。发送失败记录在任务日志中。

米筐 ODS、DWD 完成通知还显示目标交易日在正式表的实际行数，DWD 仅统计当前有效版本，不把历史回扫或关闭版本计入。非交易日口径的表显示「不适用」；计数超时或未收到同日回执时显示「未取得」，不影响发布结果或下游放行条件。计数使用独立客户端（连接 2 秒、读取 12 秒），服务端超过 10 秒抛错，不采用部分结果。启用新版 DAG 前，先更新支持 `--report-target-date` 的 `RICEQUANT_IMAGE` 和 `RICEQUANT_DWD_IMAGE`（若共用镜像只更新一次）。

## 重试与追加

在 Grid 选择原运行和任务清除状态。需要刷新使用旧结果的 DWD/DWS 时同时清除受影响的下游。失败任务自动重试一次，间隔五分钟。配额暂停保留业务续传记录，恢复后清除对应任务即可重试。已成功的上游在正常补跑中直接使用。

在调度清单加入节点并等 DAG 更新后，手动追加到已结束批次。用原批次的实际 Run ID、批次日和新增节点 ID 触发同一 DAG 的追加分支。追加 Run ID 由原批次和任务 ID 生成，同一追加只创建一次。

```sh
batch_run_id='<original run id>'
task_id='tushare.dwd.dwd_stock_eod_price'
docker compose exec -T scheduler env PYTHONPATH=/opt/airflow/dags \
  python -m market_pipeline.history "$batch_run_id" "$task_id"
```

在界面或 `airflow dags trigger --run-id` 使用上方输出，并传入以下配置。

```json
{
  "mode": "append",
  "batch_date": "2026-12-11",
  "batch_run_id": "<original run id>",
  "task_id": "tushare.dwd.dwd_stock_eod_price"
}
```

追加节点的直接上游须已成功。如果上游也是后加的，读取对应追加运行的成功状态。现有日期范围受限的 CLI 会拒绝无法表示的历史补跑。全表 DWD/DWS 重建依然使用已有全表命令。记录较早的数据目标日不会改变实际观察日期。

手动全量使用 `{"mode":"full","batch_date":"YYYY-MM-DD"}`，只运行 Tushare 现有全量流程。

定时批次和当天手动批次跨午夜仍按原模式重试。手动指定过往批次日期默认使用历史回放，也可以通过 `"replay": true` 显式选择。米筐历史回放按目标日期同时设定起止日期，需要对应数据集支持日期覆盖校验。缺乏覆盖证据时任务失败。

## 真实环境

首次真实验证使用独立库和测试业务镜像。先准备一个配置目录，内有 `config.yaml`、`ricequant.yaml` 和 `ricequant.env`，另准备一个供 Airflow 容器 UID 写入的绝对路径。业务文件应对该 UID 可读，保持原有凭据文件权限。实时业务容器沿用宿主机网络和既有镜像入口。根据测试环境显式配置以下变量。

用包含本版本日期参数与覆盖校验的镜像配置 Tushare 采集、Tushare DWD 和米筐采集。业务 CLI 位于各自的业务镜像中。

```sh
export AIRFLOW_EXECUTE_BUSINESS=1
export AIRFLOW_UID="$(id -u)"
export MARKET_HOST_BUSINESS_DIR=/absolute/path/to/test-config
export MARKET_RUNTIME_DIR=/absolute/path/to/test-runtime
export MARKET_DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
export TUSHARE_IMAGE=your-tested-tushare-image:tag
export RICEQUANT_IMAGE=your-tested-ricequant-image:tag
export AIRFLOW_MARKET_UI_PORT=8081
docker compose -f compose.yaml -f compose.real.yaml up -d --build
```

需要分开镜像时可配置 `TUSHARE_BASIC_IMAGE`、`TUSHARE_DWD_IMAGE`、`TUSHARE_DWS_IMAGE`、`TUSHARE_DQC_IMAGE` 和 `RICEQUANT_DWD_IMAGE`。真实环境应配置独有的 `AIRFLOW_MARKET_DB_PASSWORD`、`AIRFLOW_MARKET_JWT_SECRET`、`AIRFLOW_MARKET_API_SECRET`。已有 crontab 和 Airflow 同时写同一个库会绕过 Airflow 的 Pool。生产切换时先停对应的旧调度入口，确认旧任务退出，再启用真实调度。

如果需要从宿主机外访问真实环境，在 `.env.airflow-real` 中将 `AIRFLOW_MARKET_UI_LAN_IP` 设为宿主机网卡的内网 IP，然后重新应用 Compose 配置。Airflow 同时监听该地址和 `127.0.0.1`，端口由 `AIRFLOW_MARKET_UI_PORT` 指定。

### Airflow 健康巡检与钉钉告警

在宿主机用 cron 独立于 Airflow 运行巡检。脚本检查容器内的 `/api/v2/monitor/health`，即使 HTTP 返回 200，也要求元数据库、调度器、触发器和 DAG 解析器均为 `healthy`。连续 3 次异常后发钉钉，同一故障只告警一次；发送失败会在下一次异常时重试，恢复后清空状态并写日志，不发恢复通知。

使用能访问 Docker、读取业务 `config.yaml` 并写入 `logs` 的账号。脚本优先使用环境变量 `DINGTALK_WEBHOOK`，否则读取 `config.yaml` 的 `dingtalk_webhook`（配置在别处时设置 `CONFIG_FILE`）。不要把 webhook 写进 crontab。需要 sudo 时使用 `USE_SUDO=1`，且该账号须已能非交互运行 Docker（`sudo -n`）；若已直接有 Docker 权限，去掉 `USE_SUDO=1`。

用同一账号手动验证（生产路径按实际部署调整）：

```sh
cd /data/flc/code/prod_quant/tushare-integration
USE_SUDO=1 /bin/bash scripts/check_airflow_health.sh
echo "$?"
```

`0` 表示健康（或已有巡检运行），`1` 表示探测异常，其他非零值表示脚本运行错误。确认日志目录存在后，通过 `crontab -e` 添加：

```cron
* * * * * USE_SUDO=1 /bin/bash /data/flc/code/prod_quant/tushare-integration/scripts/check_airflow_health.sh >> /data/flc/code/prod_quant/tushare-integration/logs/airflow-health-cron.log 2>&1
```

默认探测 `market-airflow-real-api-server-1`，状态保存在 `logs/airflow-health`。可通过 `AIRFLOW_API_CONTAINER`、`AIRFLOW_HEALTH_STATE_DIR`、`AIRFLOW_HEALTH_FAILURE_THRESHOLD` 覆盖容器、状态目录和连续失败阈值；不同实例应使用不同状态目录。此巡检不检查具体 DAG 任务或数据是否准时完成，也不能在宿主机或 cron 自身宕机时发送告警。
