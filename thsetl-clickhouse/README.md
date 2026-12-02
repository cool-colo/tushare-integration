# 同花顺 thsetl ClickHouse 同步环境

独立客户端位于 `client/thsetl-2.3.8-linux/`，来自现有官方 Linux 2.3.8 发行包。
运行环境为包内 OpenJDK 8u492-b09。部署依据为新版 1.2 部署手册。
本环境启用数据库同步及自动建表，实际目标数据库已由用户创建。

| 配置 | 值 |
|---|---|
| 主机 | cc-2zetn7md9nu9t73q7-clickhouse.clickhouseserver.rds.aliyuncs.com |
| JDBC 端口 | 8123（HTTP） |
| 数据库 | hf_market_data |
| 用户 | quant_admin |
| 自动建表 | true |
| 本机健康检查 | 127.0.0.1:9889 |

实际配置为 `client/thsetl-2.3.8-linux/application.yml`，权限 600，由 `.gitignore` 排除。
同花顺服务地址、登录信息及代理配置从现有文件下载客户端复制；数据库密码已写入实际配置。
不含凭据的模板为 `application.example.yml`。
逐笔数据采用先下载 GP 文件、解压 CSV、再加载到 ClickHouse 的流程。
GP 本地目录为 `/oss_data/public/transaction`，日期格式为 `yyyy-MM-dd`，
`expireDays: -1` 表示不自动删除。数据库同步及自动建表保持开启。
未配置普通 CSV 文件下载模块；GP 落地文件是高频数据入库流程的一部分。

## 启动

填写实际配置中的 `database.default.password`，保持 YAML 字符串引号正确。
账号需要对目标数据库有建表和数据写入权限，已通过 SHOW GRANTS 确认包含 CREATE、INSERT、ALTER、SELECT 等授权。
启动前需确认服务端分配给该 UserId 的订阅表、历史范围及同步任务，
并确认这些表支持数据库同步。GP 文件下载不能直接等同为数据库入库。
若原下载客户端与本环境要同时运行，应向同花顺确认同一 UserId 的多客户端投递行为，
必要时由同花顺分配独立 UserId，避免任务消费或进度发生干扰。

```bash
bash /data/flc/code/quant/tushare-integration/thsetl-clickhouse/thsetl.sh
```

管理脚本支持 `start/stop/restart/status`，无参数时默认启动；停止和状态查询无需检查登录配置。

使用官方默认 JVM 参数 `-XX:+UseG1GC -Xmx2g -Xms2g`。
启动输出在客户端 `logs/launcher.log`，应用日志在 `logs/thsetl.log`。

```bash
# 状态
bash /data/flc/code/quant/tushare-integration/thsetl-clickhouse/thsetl.sh status
# 健康检查
curl --fail http://127.0.0.1:9889/health
# 应用日志
 tail -f /data/flc/code/quant/tushare-integration/thsetl-clickhouse/client/thsetl-2.3.8-linux/logs/thsetl.log
# 停止
bash /data/flc/code/quant/tushare-integration/thsetl-clickhouse/thsetl.sh stop
# 重启（先检查启动条件，再停止并启动）
bash /data/flc/code/quant/tushare-integration/thsetl-clickhouse/thsetl.sh restart
```

## 已验证及待验证

2026-11-30：主机解析为内网地址 172.18.80.172；8123 和 8443 TCP 可连接；
HTTP 8123 的 `/ping` 返回 HTTP 200、`Ok.`；9889 端口可绑定。
配置字段按官方脚本中的 CLICKHOUSE JDBC 模板及 database.default 层级填写。
Java 运行环境、脚本语法、配置权限检查通过。
已通过 HTTP 8123 使用 quant_admin 认证并访问 hf_market_data；查询返回数据库版本
26.4.1.2848、时区 Asia/Shanghai，验证时目标库表数量为 0。
SHOW GRANTS 返回建表、写入等授权；本次未执行 DDL 或写入数据。
用户已确认逐笔数据支持写入 ClickHouse。尚未启动同步，未验证客户端 JDBC、自动建表和数据落地。
启动后需核对实际表结构、字段类型、时间时区、
金额与数量单位、精度、更新和删除语义以及全量/增量记录，防止仅凭行数判断同步正确。

## 2026-11-30 GP 目录迁移

应用户要求停止 ClickHouse 客户端，将 GP 路径由缺省的 `null` 改为
`/oss_data/public/transaction`。迁移源为客户端目录下的 `null/`，保持日期目录和文件名。
迁移程序逐文件比较源与目标 SHA-256，全部验证通过后才移除源文件。
校验清单保存在 `backups/migration-20261130.json`，配置备份也保存在 `backups/`。
完成后不自动启动客户端。

此前日志存在 ClickHouse 自动建表失败：Nullable 排序键与
`allow_nullable_key` 默认关闭冲突。本次仅迁移 GP 目录，未修改数据库表结构或该设置。
重新启动后需继续核对失败任务的建表及入库情况。
