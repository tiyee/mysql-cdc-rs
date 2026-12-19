# pikachu

English | [简体中文](README.zh-CN.md)

MySQL CDC command line powered by `mysql-canal`. The `pikachu` package provides the `pikachu-cdc` executable and its default JSON Lines transaction handler.

Key columns are discovered automatically. Composite keys use `"type":"composite"` and an ordered `value` array of `name`, `type` and `value` entries. Key changes include a complete `previous_pk`.

The product configuration requires a `mysql-canal` child using canal's `AppConfig` directly. Each named canal source requires a `mysql-replication` child using replication's configuration directly. Only product-specific additions belong at the root; none are currently required. The CLI reads `[[mysql-canal.sources]]`, not a standalone canal file. Missing layers, flattened lower-layer fields and unknown fields are rejected. State and TLS paths resolve relative to the product TOML file.

## Run the CLI

Build and run from the workspace root:

```sh
cargo build --release --locked -p pikachu
cp crates/pikachu/examples/config/multi-source.toml cdc.toml
export MYSQL_EAST_URL='mysql://cdc:password@127.0.0.1:3306'
export MYSQL_WEST_URL='mysql://cdc:password@127.0.0.1:3307'
./target/release/pikachu-cdc check cdc.toml
./target/release/pikachu-cdc run cdc.toml > changes.jsonl
```

Edit `[[mysql-canal.sources.tables]]` to use the exact database/table names you want to monitor before running these commands. A single source still uses `[[mysql-canal.sources]]`. Source IDs and state paths must be distinct, and state parent directories must exist. Paths in the configuration are relative to the TOML file.

| Command | Behavior |
| --- | --- |
| `pikachu-cdc check CONFIG.toml` | Validate configuration, server capabilities and table schemas without consuming events |
| `pikachu-cdc init CONFIG.toml` | Save initial schemas and current committed positions; reject existing state files |
| `pikachu-cdc run CONFIG.toml` | Initialize missing states and consume continuously from saved positions |
| `pikachu-cdc run CONFIG.toml --once` | Consume currently available events and exit |
| `pikachu-cdc replay STATE.json BINLOG_FILE` | Replay one local binlog without modifying state |
| `pikachu-cdc --help` | Print command usage |

The first `init` or `run` captures the current position under a brief global read lock; it does not take a full-data snapshot. Later runs use the saved historical schema and source identity. Keep the binlogs required by every source's checkpoint.

Every online MySQL connection checks the selected tables' current primary keys, including checkpoint recovery; missing or unsupported keys stop startup. Recovery still decodes historical events using the schema saved in the checkpoint. Local replay uses that saved schema without connecting to MySQL.

The [configuration example](examples/config/multi-source.toml) uses named sources with independent credentials, whitelists and checkpoints. Changes contain the source, database, table, operation, exact primary key, changed column names and `fields.before` / `fields.after` containing column metadata and logged values. Output appears only after transaction commit; rollback discards buffered changes. Output failures stop consumption, and a crash before checkpoint persistence may cause replay.

Enable position-based column DDL for one source with `pikachu-cdc run cdc.toml --track-ddl east`. Replay covered historical positions using `--from-position N --track-ddl`.

Replay a local binlog using a saved historical schema:

```sh
./target/release/pikachu-cdc replay east-state.json /path/to/binlog.000001
```

The filename must match `state.file`, and the file must retain its initial FORMAT_DESCRIPTION. Replay begins at the saved event boundary and fails on truncation or an incomplete transaction. Each invocation reads one file for one source.

Consumption errors are written to stderr and produce a nonzero exit status; change records use stdout. The default handler flushes stdout before saving a checkpoint, but this is not downstream durable acknowledgement. Consumers must tolerate replay. CDC continues past `SAVEPOINT` and `RELEASE SAVEPOINT` markers inside InnoDB transactions. An explicit `ROLLBACK TO` in the binlog, untracked DDL or another unsupported statement stops CDC with `Error::Statement` before the transaction is acknowledged.

Build from source using the commands above; the executable is `pikachu-cdc`. For embedded CDC and raw replication through one dependency, use `mysql-cdc-rs` (`mysql_cdc_rs`); `mysql-canal` and `mysql-replication` remain available separately. See the [project guide](https://github.com/tiyee/mysql-cdc-rs#readme) for setup, the output contract, compatibility and limitations.

`check` validates connections, server settings, the InnoDB engine, complete table schemas and primary keys. `run --once` checks the transaction boundary at the end of the available stream and cannot be combined with `--reconnect-attempts`.

The read timeout defaults to 90 seconds. Heartbeats use half the timeout, capped at 30 seconds. Restart to pick up a retargeted checkpoint symlink. Corrupt checkpoints are preserved.

## Row image mode

Each `[mysql-canal.sources.mysql-replication]` accepts `row_image = "minimal"` (default) or `"full"`. Override selected sources for check/init/run with repeatable `--row-image SOURCE_ID=minimal|full`; `--once` remains specific to run. For example:

```sh
pikachu-cdc run cdc.toml --once --row-image east=full --row-image west=minimal
pikachu-cdc replay east-state.json /path/to/binlog.000001 --row-image full
```

Replay defaults to MINIMAL and does not modify the checkpoint. FULL INSERT/UPDATE output lists every after-image column in `changed`, including unchanged values; `fields` also prints all values and column metadata in each applicable FULL image. MINIMAL prints only logged fields; absent columns are omitted and SQL NULL is `null`. See the [JSON examples](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/events.md#canal--cli-json). The mode checks upstream settings and actual image shape without changing MySQL. Writer sessions and historical logs must match the selected policy; drain old-mode transactions before coordinating a mode switch. Unknown sources, unsupported modes and duplicate overrides fail before connecting.

## Reference

- [Full configuration and server setup](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/configuration.md)
- [Event fields and output semantics](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/events.md)
- [Development guide](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/development.md)
- [CLI and real-server tests](https://github.com/tiyee/mysql-cdc-rs/blob/master/docs/testing.md)
