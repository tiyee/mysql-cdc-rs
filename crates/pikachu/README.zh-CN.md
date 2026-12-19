# pikachu

[English](README.md) | 简体中文

基于 `mysql-canal` 的 MySQL CDC 命令行工具。`pikachu` 包提供 `pikachu-cdc` 可执行文件及默认 JSON Lines 事务处理器。

无需配置主键列。联合主键使用 `"type":"composite"`，`value` 按声明顺序列出 `name`、`type`、`value`。主键变化时附完整的 `previous_pk`。

产品配置必须包含 `mysql-canal` 子配置，直接使用 Canal 的 `AppConfig`；每个具名来源再包含 `mysql-replication` 子配置，直接使用复制库配置。根层仅填写产品增量配置，目前没有额外必填项。CLI 使用 `[[mysql-canal.sources]]`，不能直接读取独立 Canal 文件。缺失层级、摊平的下层字段和未知字段均报错；state 与 TLS 路径相对产品 TOML 文件解析。

## 运行 CLI

从 workspace 根目录构建和运行：

```sh
cargo build --release --locked -p pikachu
cp crates/pikachu/examples/config/multi-source.toml cdc.toml
export MYSQL_EAST_URL='mysql://cdc:password@127.0.0.1:3306'
export MYSQL_WEST_URL='mysql://cdc:password@127.0.0.1:3307'
./target/release/pikachu-cdc check cdc.toml
./target/release/pikachu-cdc run cdc.toml > changes.jsonl
```

运行前将 `[[mysql-canal.sources.tables]]` 改为需要监控的精确库名、表名。单个来源也使用 `[[mysql-canal.sources]]`；来源 ID 和 state 路径必须不同，state 的父目录须已存在。配置中的相对路径以 TOML 文件所在目录为基准。

| 命令 | 行为 |
| --- | --- |
| `pikachu-cdc check CONFIG.toml` | 校验配置、服务器能力及表 schema，不消费事件 |
| `pikachu-cdc init CONFIG.toml` | 保存初始 schema 和当前提交位点；已有 state 文件时报错 |
| `pikachu-cdc run CONFIG.toml` | 初始化缺失的 state，再从保存的位点持续消费 |
| `pikachu-cdc run CONFIG.toml --once` | 消费当前可用事件后退出 |
| `pikachu-cdc replay STATE.json BINLOG_FILE` | 回放一个本地 binlog，不修改 state |
| `pikachu-cdc --help` | 打印命令用法 |

首次 `init` 或 `run` 在短暂全局读锁内获取当前位点，不做全量数据快照；后续使用保存的历史 schema 与来源身份恢复。必须保留各来源检查点所需的 binlog。

每次在线连接 MySQL 都检查选中表的当前主键，包括检查点恢复；无主键或不支持的主键会阻止启动。恢复仍用检查点保存的 schema 解码历史事件。本地回放使用该历史 schema，不连接 MySQL。

[配置示例](examples/config/multi-source.toml) 使用具名来源，各自维护凭据、白名单和检查点。变更包含来源、库名、表名、操作、精确主键、变动字段名以及携带列元数据和日志值的 `fields.before` / `fields.after`。仅在事务提交后输出，回滚丢弃缓冲。输出失败会停止消费；检查点持久化前发生崩溃可能导致重放。

按来源运行 `pikachu-cdc run cdc.toml --track-ddl east` 可跟踪列改名和表尾增加 INT 列。回放时使用 `--from-position N --track-ddl` 从历史记录覆盖的事务边界读取。

使用检查点保存的历史 schema 回放本地 binlog：

```sh
./target/release/pikachu-cdc replay east-state.json /path/to/binlog.000001
```

文件名须与 `state.file` 一致，文件须保留开头的 FORMAT_DESCRIPTION；从保存的事件边界开始回放，截断或未完成事务会报错。每次命令只读取一个来源的一个文件。

消费错误写入 stderr，并返回非零退出码；变更记录使用 stdout。默认处理器在保存检查点前 flush stdout，但这不代表下游持久化确认，消费方须容忍重放。CDC 可以继续处理 InnoDB 事务中的 `SAVEPOINT` 和 `RELEASE SAVEPOINT` 标记。若 binlog 中出现显式 `ROLLBACK TO`、未跟踪的 DDL 或其他不支持的语句，CDC 在确认该事务前以 `Error::Statement` 停止。

按上文从源码构建，命令名为 `pikachu-cdc`。嵌入式 CDC 与原始复制可统一依赖 `mysql-cdc-rs`（`mysql_cdc_rs`）；`mysql-canal` 和 `mysql-replication` 仍可单独使用。配置步骤、输出契约、兼容矩阵和限制见[项目说明](https://github.com/tiyee/mysql-cdc-rs/blob/master/README.zh-CN.md)。

`check` 校验连接、服务器设置、InnoDB 引擎、完整表结构和主键。`run --once` 读到当前流结束后检查事务边界，不能与 `--reconnect-attempts` 同用。

读取超时默认为 90 秒，心跳周期为读取超时的一半，最长 30 秒。检查点链接在启动时解析，改指后需重启。损坏的检查点不会被自动覆盖。

## 行镜像模式

每个 `[mysql-canal.sources.mysql-replication]` 支持 `row_image = "minimal"`（默认）或 `"full"`。check/init/run 可重复传入 `--row-image SOURCE_ID=minimal|full` 覆盖指定来源；`--once` 仅用于 run。例如：

```sh
pikachu-cdc run cdc.toml --once --row-image east=full --row-image west=minimal
pikachu-cdc replay east-state.json /path/to/binlog.000001 --row-image full
```

回放默认 MINIMAL，不修改检查点。FULL 的 INSERT/UPDATE 在 `changed` 中列出 after image 的全部列，包括值未变化的列，`fields` 同时输出每份适用 FULL 镜像的全部值及列元数据。MINIMAL 仅输出已记录字段，未记录列省略，SQL NULL 为 `null`。见 [JSON 示例](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/events.zh-CN.md#canal--cli-json)。模式参数检查上游设置与实际镜像结构，不修改 MySQL；写入会话和历史日志须符合所选策略，切换前须消费完旧模式事务并协调配置。未知来源、不支持的模式及重复覆盖在连接前报错。

## 参考

- [完整配置与服务器准备](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/configuration.zh-CN.md)
- [事件字段与输出语义](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/events.zh-CN.md)
- [开发指南](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/development.zh-CN.md)
- [CLI 与实库测试](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/testing.zh-CN.md)
