# mysql-cdc

[English](README.md) | 简体中文

mysql-cdc 是 Rust MySQL CDC 系统，监听 binlog，按精确的库表白名单输出已提交事务中的行变更。支持多个独立来源、MINIMAL / FULL 行镜像及检查点恢复。

CDC 事件包含来源、库表、操作、精确主键、变动字段名，以及携带历史列元数据和日志值的 before/after 字段。普通 SELECT 不产生 CDC 变更。

## 系统组成

```text
pikachu (pikachu-cdc) ──> mysql-canal ──> mysql-replication
mysql-cdc-rs ──────────> mysql-canal + mysql-replication
```

| 组件 | 使用方式 | 职责 |
| --- | --- | --- |
| [mysql-replication](crates/mysql-replication/README.zh-CN.md) | Rust 库 | 监听、解析 binlog，生成原始事件 |
| [mysql-canal](crates/mysql-canal/README.zh-CN.md) | Rust 库 | 将 binlog 转为通用 CDC 事件，管理事务与检查点 |
| [pikachu](crates/pikachu/README.zh-CN.md) | `pikachu-cdc` | 基于 Canal 的 CLI 产品，默认输出 JSON Lines |
| [mysql-cdc-rs](crates/mysql-cdc/README.zh-CN.md) | Rust 统一入口 | 统一库入口，重导出两个底层库 |

以修改订单号为例，`mysql-replication` 从 binlog 读取行镜像，`mysql-canal` 根据表结构还原[完整的联合主键](#联合主键)，在事务提交后交付变更。`pikachu-cdc` 将变更输出为 JSON Lines。Rust 应用也可以通过 `mysql_cdc_rs::canal` 的事务回调接收同一条变更。

升级到 3.0 时，穷举匹配 `PrimaryKey` 的 Rust 代码需要处理 `Composite` 分支。单列主键的 JSON 保持不变，已有单列主键检查点可继续使用。详见 [API 迁移说明](docs/event-api.zh-CN.md#30-联合主键迁移)。

如果代码显式使用了 `canal::Error::Toml` 包含的 `toml::de::Error` 类型，请在 `Cargo.toml` 中改用 `toml = "1"`。已有配置文件无需修改。

四个包当前清单版本均为 **3.0.1**，需要 Rust **1.89+**。实库矩阵覆盖 Oracle MySQL 5.7、8.0 历史系列，8.4、9.7 LTS 系列，以及 26.10 Innovation 系列。每个 LTS 系列都测试首版和系列镜像当前提供的补丁版。内置适配器还可识别 8.1–8.3 和 9.0。详见[测试指南](docs/testing.zh-CN.md)。

## CLI 使用示例

先准备启用 binlog、使用 InnoDB 表及 `ROW + MINIMAL` 的 MySQL。账户权限与服务器配置见[配置指南](docs/configuration.zh-CN.md)。将以下内容保存为 `cdc.toml`，替换实际库表名；FULL 来源将 `row_image` 改为 `full`，并确保写入会话设置一致。

```toml
[mysql-canal]

[[mysql-canal.sources]]
id = "local"
state_file = "local-state.json"

[mysql-canal.sources.source]
plugin = "mysql"

[mysql-canal.sources.mysql-replication]
url_env = "MYSQL_URL"
server_id = 901001
row_image = "minimal"

[[mysql-canal.sources.tables]]
schema = "app"
table = "users"
```

从仓库根目录构建并运行：

```sh
cargo build --release --locked -p pikachu
export MYSQL_URL='mysql://cdc:password@127.0.0.1:3306'
./target/release/pikachu-cdc check cdc.toml
./target/release/pikachu-cdc run cdc.toml > changes.jsonl
```

Pikachu 必须包含 `mysql-canal`，每个 Canal 来源必须包含 `mysql-replication`，各层仅定义自身增量配置。来源 ID 和 state 路径必须各不相同；相对路径以配置文件为基准，state 父目录须已存在。多来源示例见[产品配置](crates/pikachu/examples/config/multi-source.toml)。

| 命令 | 用途 |
| --- | --- |
| `pikachu-cdc check cdc.toml` | 校验配置、上游能力及表结构 |
| `pikachu-cdc init cdc.toml` | 保存当前起点；拒绝覆盖已有 state |
| `pikachu-cdc run cdc.toml` | 从检查点持续消费；自动初始化缺失的 state |
| `pikachu-cdc run cdc.toml --once` | 消费当前可用事件后退出 |
| `pikachu-cdc replay local-state.json /path/to/binlog.000001` | 按历史 schema 回放单个文件，不修改 state |

按来源启用列改名和表尾新增 INT 列，可执行 `pikachu-cdc run cdc.toml --track-ddl local`，或在 Rust 中调用 `canal.track_ddl("local")?`。检查点按 binlog 文件和位点保存历史表结构。见[支持的 ALTER 语法和回放参数](docs/configuration.zh-CN.md#ddl-tracking)。

连续消费可通过 `--reconnect-attempts local=5` 为来源 local 启用有界断线恢复。Rust 调用 `canal.set_reconnect_attempts("local", 5)?`。默认次数为 0。遇到 DDL 或 QUERY 解码失败时，stderr 给出来源、事件结束位点及最后检查点。FULL 缺列错误列出库表、操作和各不完整镜像缺失的列。

`check` 校验连接、服务器设置、InnoDB 引擎、完整表结构和主键。`run --once` 读到当前流结束后检查事务边界，不能与 `--reconnect-attempts` 同用。

读取超时默认为 90 秒，心跳周期为读取超时的一半，最长 30 秒。检查点链接在启动时解析，改指后需重启。损坏的检查点不会被自动覆盖。

## 一次更新会得到什么

例如来源 `local` 的 `app.users` 表使用无符号整数主键，应用修改主键 42 的记录并提交：

```sql
UPDATE app.users SET name = 'Bob', age = 21 WHERE id = 42;
```

MINIMAL 模式下，这条变更通知表示“哪条记录被修改、日志记录了哪些字段”：

```json
{
  "source": "local",
  "schema": "app",
  "table": "users",
  "operation": "update",
  "pk": {
    "type": "unsigned",
    "value": 42
  },
  "changed": [
    "name",
    "age"
  ],
  "fields": {
    "before": [
      {
        "index": 0,
        "column": {"name": "id", "data_type": "bigint", "column_type": "bigint unsigned", "nullable": false, "primary_key": true, "charset": null, "octet_length": null, "numeric_precision": 20, "numeric_scale": 0, "datetime_precision": null, "extra": ""},
        "value": 42
      }
    ],
    "after": [
      {
        "index": 1,
        "column": {"name": "name", "data_type": "varchar", "column_type": "varchar(32)", "nullable": false, "primary_key": false, "charset": "utf8mb4", "octet_length": 128, "numeric_precision": null, "numeric_scale": null, "datetime_precision": null, "extra": ""},
        "value": "Bob"
      },
      {
        "index": 2,
        "column": {"name": "age", "data_type": "int", "column_type": "int", "nullable": true, "primary_key": false, "charset": null, "octet_length": null, "numeric_precision": 10, "numeric_scale": 0, "datetime_precision": null, "extra": ""},
        "value": 21
      }
    ]
  }
}
```

通知中的 `pk` 是用来定位记录的主键，`changed` 是日志记录的字段名。`fields.before` 包含日志记录的主键，`fields.after` 包含 Bob、21 及对应列元数据。FULL 下，`changed` 还会包含值未改变但被完整记录的字段。完整对比见[事件说明](docs/events.zh-CN.md)。

## 联合主键

假设不同租户可以使用相同的订单号。启动 CDC 前，先创建下表，并将 `app.orders` 加入来源的表白名单。Canal 会自动从 MySQL 读取主键定义，无需在配置文件里指定主键列。

```sql
CREATE TABLE app.orders (
  code VARCHAR(16) NOT NULL,
  note INT,
  tenant BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (tenant, code)
) ENGINE=InnoDB;
```

启动 CDC 后，为租户 100 插入一条订单，修改订单号并提交事务。

```sql
START TRANSACTION;
INSERT INTO app.orders (tenant, code, note) VALUES (100, 'ABC1', 42);
UPDATE app.orders SET code = 'ABC2' WHERE tenant = 100 AND code = 'ABC1';
COMMIT;
```

如果 MINIMAL 的更新后镜像只记录了 `code`，Canal 会从更新前镜像取出 `tenant`，还原完整主键。下面节选自 UPDATE 事件。虽然表中第一列是 `code`，新旧主键都按 **`PRIMARY KEY` 声明顺序**输出，`tenant` 排在前面。

```json
{
  "pk": {
    "type": "composite",
    "value": [
      {"name": "tenant", "type": "unsigned", "value": 100},
      {"name": "code", "type": "text", "value": "ABC2"}
    ]
  },
  "previous_pk": {
    "type": "composite",
    "value": [
      {"name": "tenant", "type": "unsigned", "value": 100},
      {"name": "code", "type": "text", "value": "ABC1"}
    ]
  },
  "changed": ["code"]
}
```

下游可以用 `previous_pk` 定位旧记录，再用 `pk` 保存新记录。如果只修改 `note`，事件会省略 `previous_pk`。FULL 模式下，虽然 `changed` 会列出所有列，但也只有主键值实际变化时才会输出 `previous_pk`。前缀索引的处理规则见[联合主键事件说明](docs/events.zh-CN.md#联合主键)。

## 库使用示例

通过本地源码集成时，使用以下依赖，请将 `/path/to/mysql-cdc-rs` 替换为实际仓库路径。

```toml
[dependencies]
mysql-cdc-rs = { version = "3.0.1", path = "/path/to/mysql-cdc-rs/crates/mysql-cdc" }
```

```rust,no_run
use mysql_cdc_rs::canal::{Canal, CommittedTransaction, Result, config::AppConfig};
use std::path::Path;

fn main() -> Result<()> {
    let config = AppConfig::read(Path::new("canal.toml"))?;
    let mut canal = Canal::new(config)?;
    canal.add_handle(|transaction: CommittedTransaction<'_>| {
        for change in transaction.changes {
            println!(
                "{} {:?} {:?}",
                transaction.source_id, change.operation, change.pk
            );
        }
        Ok(())
    });
    canal.run()
}
```

`canal.toml` 使用[独立 Canal 配置](crates/mysql-canal/examples/config/multi-source.toml)，从 `[[sources]]` 开始；不要直接传入 Pikachu 的产品配置。`mysql-cdc-rs` 仅重导出两个库模块：`canal::Canal` 管理转换、处理器和检查点，`replication` 管理原始读取器与复制流；各模块拥有自己的配置和错误类型。注册处理器后调用 `run` / `run_once`。需要按类别处理来源故障时，使用 `run_detailed` / `run_once_detailed` 获取各失败工作线程的来源 ID 和原始错误。

按模式固定 Rust 类型及读取原始行值的示例见[Rust API 参考](docs/event-api.zh-CN.md)。

原始复制可用 `BinlogFile<_, Full>` / `BinlogFile<_, Minimal>` 或 `ReplicationStream<M>` 静态选择镜像类型。行事件自动关联 TABLE_MAP，`rows.rows()` 产生类型化操作，字段提供列定义与借用值；MINIMAL 区分未记录字段和 SQL NULL。列名等可选元数据缺失时保留未知，具体契约见 [Rust API 参考](docs/event-api.zh-CN.md)。

## MINIMAL / FULL 事件内容

| 模式 | 原始行事件类型 | 镜像内容 | 字段访问 |
| --- | --- | --- | --- |
| MINIMAL | `BinlogEvent<Minimal>` / `RowOperation<SparseImage>` | 实际记录的列及其定义和值 | `Result<Option<Field>>`，合法列未记录为 `None` |
| FULL | `BinlogEvent<Full>` / `RowOperation<CompleteImage>` | 每份存在的镜像包含全部列及其定义和值 | `Result<Field>`，拒绝不完整镜像 |

查看 [MINIMAL JSON 示例](docs/events.zh-CN.md#minimal-json)、[FULL JSON 示例](docs/events.zh-CN.md#full-json)，可对照同一条 UPDATE 的JSON 数据、事件结构、before/after 字段和实际访问结果；[Rust 示例](docs/event-api.zh-CN.md#按模式读取具体行操作)展示两种静态类型的读取方式。Canal 通过 `Change.fields` / `OwnedChange.fields` 同时提供日志字段值、历史 SQL 列元数据及适用的 before/after 镜像。

## 使用边界

- 首次启动从当前提交位点开始，不做全量快照；后续使用检查点保存的历史 schema 恢复。
- COMMIT 后交付完整事务，回滚丢弃。所有处理器成功后才保存检查点，故障可能导致重放，消费方须幂等。
- InnoDB 应用可以设置、释放和回滚到保存点。MySQL 通常会在提交前从 binlog 中移除已撤销的行。若 binlog 中出现显式 `ROLLBACK TO`（例如事务还写入了非事务表），CDC 在该语句处停止，保留上次确认的检查点。
- 单列和联合主键都支持整数、精确 DECIMAL 及受支持字符集的 CHAR/VARCHAR。
- 未启用跟踪或不支持的 DDL、未知布局和不支持的数据会报错停止。
- 每个来源独立维护连接和检查点，跨来源没有全局顺序。

## 文档

- [文档目录](docs/README.zh-CN.md)
- [配置、服务器准备与回放](docs/configuration.zh-CN.md)
- [事件说明与 MINIMAL/FULL 示例](docs/events.zh-CN.md)
- [系统如何工作](docs/architecture.zh-CN.md)
- [开发与扩展](docs/development.zh-CN.md)
- [测试与实库矩阵](docs/testing.zh-CN.md)
- [CI、打包与发布](docs/releasing.md)
