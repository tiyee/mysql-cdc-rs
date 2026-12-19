# 配置与运行

[English](configuration.md) | 简体中文

[文档目录](README.zh-CN.md)

本页按“准备数据库 → 连接一个来源 → 检查并运行 → 恢复与回放”的顺序说明。本页命令均从源码构建后运行。

## 1. 准备 MySQL

以下配置适用于 MySQL 5.7、8.0、8.4 LTS、9.7 LTS 和 26.10 Innovation。

```ini
[mysqld]
server-id=1
log-bin=binlog
binlog-format=ROW
binlog-row-image=MINIMAL
```

MySQL 从 8.0.3 起提供 `binlog_row_value_options`，从 8.0.20 起提供 `binlog_transaction_compression`。在提供对应选项的服务器上，前者应保持为空，后者应设为 `OFF`。[MySQL 8.0 变量版本记录](https://dev.mysql.com/doc/refman/8.0/en/added-deprecated-removed.html)

写入连接必须使用 ROW 和配置选择的 MINIMAL 或 FULL 行镜像模式；只改 GLOBAL 不会改变已有会话的 SESSION 值。程序检查全局配置，并按所选策略校验白名单表的行镜像。CDC 的 `server_id` 必须非零且与源和其他复制消费者不同。

权限示例，请由管理员将地址、密码和库替换为实际值：

```sql
CREATE USER 'cdc'@'127.0.0.1' IDENTIFIED BY 'replace-me';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc'@'127.0.0.1';
GRANT SELECT ON app.* TO 'cdc'@'127.0.0.1';
-- Initialization takes a global read lock with FLUSH TABLES WITH READ LOCK.
GRANT RELOAD ON *.* TO 'cdc'@'127.0.0.1';
```

全局读锁会短暂阻塞写入，并可能等待正在执行的语句；应在合适的初始化窗口执行。之后的正常恢复不再获取全局读锁。白名单表必须是 InnoDB，避免把非事务表的变化误当作可回滚事务。

## 2. 配置一个来源

将以下内容保存为 `cdc.toml`。它表示：连接环境变量 `MYSQL_EAST_URL` 指向的 MySQL，只读取 `app.users`，把消费进度保存到 `east-state.json`。请替换为实际库表名。

```toml
[mysql-canal]

[[mysql-canal.sources]]
id = "east"
state_file = "east-state.json"

[mysql-canal.sources.source]
plugin = "mysql"

[mysql-canal.sources.mysql-replication]
url_env = "MYSQL_EAST_URL"
server_id = 901001
row_image = "minimal"

[[mysql-canal.sources.tables]]
schema = "app"
table = "users"
```

### 怎样读这个配置

| 配置部分 | 决定什么 |
| --- | --- |
| `mysql-canal` | Pikachu 使用的变更消费服务 |
| `mysql-canal.sources` | 一个具名来源；多个实例分别配置 |
| `sources.source` | 使用哪个来源插件，MySQL 填 `mysql` |
| `sources.mysql-replication` | 怎样连接数据库、使用哪个复制 ID 和行镜像模式 |
| `sources.tables` | 订阅哪些精确的库名和表名 |

Pikachu 包含 Canal，Canal 的每个来源再包含复制配置；每层只填写自己负责的设置。未知字段、缺少下层配置或放错层级都会报错。

### 常用设置

下表中的路径相对每个来源；在完整产品配置中，它们位于 `mysql-canal.sources` 下。

| 设置 | 怎样填写 | 默认值 / 限制 |
| --- | --- | --- |
| `id` | 给来源起一个稳定名称，例如 `east` | 必填且唯一；会出现在输出中 |
| `state_file` | 保存消费进度的文件，例如 `east-state.json` | 每个来源使用不同文件，父目录须已存在 |
| `tables` | 数据库与表名列表 | 必填、精确匹配、不重复 |
| `mysql-replication.url_env` | 保存 MySQL URL 的环境变量名 | 必填；密码不直接写入文件 |
| `mysql-replication.server_id` | 此消费者的复制连接编号，例如 `901001` | 必须非零，与上游及同实例其他消费者不同 |
| `mysql-replication.row_image` | `minimal` 或 `full` | 默认 `minimal`，须匹配实际日志 |
| `mysql-replication.tls_ca` | 用于验证服务器的 CA 证书路径 | 可选，启用证书与域名验证 |
| `mysql-replication.connect_timeout_secs` | 连接等待秒数 | 默认 10，不能为零 |
| `mysql-replication.read_timeout_secs` | 读取等待秒数 | 默认 90，不能为零 |
| `max_transaction_bytes` | 当前来源可缓冲的事务内存预算 | 默认 64 MiB，不能为零；不是进程总内存上限 |
| `source.plugin` | 来源类型 | 默认 `mysql`，仍需 `[source]` 段 |
| `source.adapter` | 指定版本适配器 | 通常不填，按服务器和日志版本自动选择 |

相对路径以配置文件所在目录为基准。连接 URL 中的特殊字符需要正确编码。配置不填写日志文件与起点，它们来自检查点。

## 3. 检查并开始消费

```sh
cargo build --release --locked -p pikachu
export MYSQL_EAST_URL='mysql://cdc:password@127.0.0.1:3306'
./target/release/pikachu-cdc check cdc.toml
./target/release/pikachu-cdc run cdc.toml > changes.jsonl
```

读取超时默认为 90 秒，心跳周期为读取超时的一半，最长 30 秒。读取超时为 2 秒时，心跳周期为 1 秒。

`state_file` 可以是指向现有文件的符号链接。启动时按最终目标去重并加锁，重连沿用同一路径。改指后重启才生效。悬空链接和循环链接会报错。新文件的父目录必须存在。`State::save` 会先校验现有检查点，遇到损坏文件会保留原字节。请先备份并恢复与来源和位点一致的有效快照。

回调成功后才保存检查点。如果目录同步失败，文件可能已替换。恢复前重新读盘，按可能重放设计幂等回调。

`check` 校验连接、服务器设置、InnoDB 引擎、完整表结构和主键。`run --once` 读到当前流结束后检查事务边界，不能与 `--reconnect-attempts` 同用。

`check` 不消费数据。`run` 在没有检查点时自动建立起点，之后持续消费；变更写入 stdout，诊断写入 stderr。

| 需要做什么 | 命令 |
| --- | --- |
| 只检查设置 | `pikachu-cdc check cdc.toml` |
| 先保存当前起点，稍后消费 | `pikachu-cdc init cdc.toml` |
| 持续消费 | `pikachu-cdc run cdc.toml` |
| 处理当前可用事件后退出 | `pikachu-cdc run cdc.toml --once` |

首次建立起点从**当前提交位置**开始，不补发已有数据，也不做全量快照。`init` 不覆盖已有检查点。

## 4. 恢复、回放与多个来源

停止后再次执行 `run`，会从各来源上次确认的检查点继续。不要手动改写进度文件，也不要删除它来跳过积压。恢复依赖该位置保存的历史表结构，上游必须保留所需日志。每次连接都会检查选中表的当前主键，但历史日志仍用检查点里的表结构解释。

本地回放不连接数据库、不修改进度，使用匹配的检查点和一个日志文件：

```sh
./target/release/pikachu-cdc replay east-state.json /path/to/binlog.000001 --row-image minimal
```

文件名必须与检查点中的文件名一致，日志要保留开头的格式说明；截断或未完成事务会报错。每次回放一个来源的一个文件。

多个实例各增加一个 `[[mysql-canal.sources]]` 条目，分别设置名称、连接、订阅表和检查点，见[多来源示例](../crates/pikachu/examples/config/multi-source.toml)。各来源独立恢复，不提供跨实例全局顺序或一致初始化快照。一个来源失败会停止本次运行，阻塞读取可能等到超时才结束。

连续运行示例为 `pikachu-cdc run cdc.toml --reconnect-attempts east=5`。每个来源可指定一次。首次连接和检查点准备成功后，复制流启动、读取或重连遇到暂时性网络错误时，从磁盘检查点重新订阅并丢弃未提交缓冲。退避上限从 250 毫秒起逐次翻倍，最高 30 秒，实际延迟随机取本次上限的一半至全部。检查点推进后重新计算次数。重试期间其他来源继续消费，用尽次数则停止本次运行。配置、协议、回调及检查点写入错误直接返回。连续订阅 MySQL 时，复制流结束包和网络包接收中途断线都触发上述重试策略。`--once` 收到结束包后结束读取并检查事务是否完整。

## 怎样选择和切换模式

模式含义先看[事件示例](events.zh-CN.md#minimal-和-full-记录了什么)。配置默认 MINIMAL；FULL 来源填写 `row_image = "full"`。模式只校验，不修改数据库设置，也不自动检测历史日志。

临时覆盖指定来源时，使用来源名称；回放只指定文件的模式：

```sh
./target/release/pikachu-cdc run cdc.toml --once --row-image east=full
./target/release/pikachu-cdc replay east-state.json /path/to/binlog.000001 --row-image full
```

切换前先暂停写入，以当前模式消费到提交边界并停止消费者，再修改服务器和写入连接的设置，最后以新模式恢复。检查点不保存模式，回放要自行选择历史文件对应的模式。CDC 不提供 NOBLOB 模式。

## 在应用中直接使用库

只使用 Canal 时，[独立配置](../crates/mysql-canal/examples/config/multi-source.toml)从 `[[sources]]` 开始，省去最外面的 `mysql-canal` 包装。原始连接与解析接口、在其他产品中嵌入配置的方式见[Rust API 参考](event-api.zh-CN.md#replication-连接与解析-api)。

<a id="ddl-tracking"></a>

## 按位点跟踪 DDL

每次运行通过 `pikachu-cdc run cdc.toml --track-ddl east` 或 `canal.track_ddl("east")?` 按来源启用，连续消费和 `--once` 均可使用。默认遇到 DDL 停止。内置 MySQL 解析器支持白名单表的以下独立语句。

- `ALTER TABLE [db.]table RENAME COLUMN old TO new`
- `ALTER TABLE [db.]table ADD [COLUMN] name INT [UNSIGNED] [NULL | NOT NULL]`，仅支持追加到表尾，也接受 `INTEGER`。

未指定库名时使用 QUERY 事件记录的默认库。标识符支持 ASCII 字母、数字、下划线和美元符号，可加反引号。其余语法、一次 ALTER 的多个操作，以及白名单外的 DDL 均会停止消费。单列和联合主键均自动识别。通过 ALTER 修改主键定义仍会停止消费。

支持的 ALTER 会向处理器交付一个带新表结构的空变更事务。全部处理器确认后，新结构、生效文件和位点与恢复检查点一起原子保存。新版文件包含 `checkpoint` 和 `schema_history`，旧版消费者只能读取原有格式。历史从首次开启跟踪时的检查点开始，受支持的 DDL 和日志轮转都会留下该来源的完整表结构快照，检查点文件会随记录数增长。

例如，`pikachu-cdc replay east-state.json /logs/binlog.000042 --from-position 1800 --track-ddl` 从该文件位点 1800 当时生效的表结构开始，按顺序处理后续受支持的 ALTER。起点应为历史记录覆盖的事务边界，日志文件需完整保留。Rust 对应入口为 `State::read_at` 和 `Replay::with_ddl_tracking`。回放只读取磁盘检查点。
