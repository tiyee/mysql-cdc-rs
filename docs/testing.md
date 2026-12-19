# Testing guide

English | [简体中文](testing.zh-CN.md)

[Documentation index](README.md)

Run from the repository root. Ordinary tests use synthetic protocol data; live tests are ignored by default. Report synthetic and real-server results separately.

## Local checks

```sh
cargo fmt --all -- --check
cargo test --workspace --locked
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps --locked
```

## Synthetic tests

Default tests cover event adaptation and zero-copy behavior, source thread isolation, identical table IDs with different column orders, source identity binding, independent checkpoints, sink failures, version selection, historical-file adapter selection, custom parsers/decoders, and registry conflicts. Independently constructed protocol bytes cover sign extension, sparse NULL images, multiple rows, key changes, long CHAR values, mixed field encodings, more than 64 columns, table ID reuse, truncation, CRC32/NONE, transaction visibility, checkpoint ordering, and file locks. The registered `decode_rows` example tests execute default/explicit mode selection, exact operation output, sparse rejection, table remapping and boundary clearing, truncated updates, and output failures on every Rust CI target. Compile-fail doctests check mode separation and borrowed image lifetimes. These are synthetic fixtures, not mysqlbinlog exports.

Cross-series fixtures feed successive 5.7, 8.0, 8.4, 9.7 and 26.10 format descriptions to the raw parser and the CDC converter. After rejecting a new layout, both require a valid format description before decoding more data.

CI configuration and publishing are described in the [release guide](releasing.md) (Chinese).

Field-bearing generic event regressions independently construct TABLE_MAP optional TLVs and ROWS bytes. They cover column names, MSB-first signedness, compact character collation indices, primary-key prefixes, unknown/malformed metadata, absent/NULL fields, historical definitions retained by owned views, remaps and source isolation. The raw-server row scenario also compares automatic generic `next_event()` decoding against the existing manual decoder.

Canal TABLE_MAP regressions also reject integer signedness and primary-key metadata conflicts in both image policies, verify matching/absent optional metadata and compact numeric ordinals, and assert no output or checkpoint acknowledgement on rejection.

Canal field regressions compare complete borrowed/owned JSON, historical column metadata, sparse absence versus SQL NULL, unsigned integers and exact DECIMAL, text/bytes and opaque values, input-buffer reuse, mixed-source modes, image memory budgets and serialization failure without checkpoint advancement. Live expectations compare before/after fields as well as keys and changed names; binary JSON is decoded only in its dedicated semantic assertion.

Offline Replay regressions exercise both MINIMAL and FULL for commits and rollbacks, historical schema boundaries, position validation, incomplete transactions, DDL, truncation, checksums, sink failures and transaction budgets. Dedicated FULL cases compare every field in v1/v2 multirow inserts, updates and deletes, including NULL, key changes and unchanged columns; verify resume without duplicates; and reject sparse INSERT/DELETE or either UPDATE image. Success and failure both leave the disk checkpoint unchanged.

## Dedicated MySQL tests

Run real-MySQL tests explicitly against a dedicated test server. The fixtures create and drop uniquely named databases. These commands run MINIMAL and FULL in sequence, using a fresh test volume for each mode:

```sh
(
set -eu
cargo test -p mysql-replication -p mysql-canal -p pikachu --test mysql_live --locked --no-run
cleanup_mysql_cdc_test() {
    docker compose -f tests/infra/compose.yaml down -v
}
trap cleanup_mysql_cdc_test EXIT
export MYSQL_IMAGE='mysql:8.4'
export CDC_TEST_MYSQL_URL='mysql://root:cdc-test-only@127.0.0.1:13306'
export CDC_TEST_MYSQL_SERIES='8.4'
for CDC_TEST_ROW_IMAGE in minimal full; do
    export CDC_TEST_ROW_IMAGE
    docker compose -f tests/infra/compose.yaml up -d --wait --wait-timeout 180
    cargo test -p mysql-replication --test mysql_live --locked -- --ignored --nocapture --test-threads=1
    cargo test -p mysql-canal --test mysql_live --locked -- --ignored --nocapture --test-threads=1
    cargo test -p pikachu --test mysql_live --locked -- --ignored --nocapture --test-threads=1
    cleanup_mysql_cdc_test
done
)
```

Always run `down -v` after this dedicated test run, including when startup or tests fail. When switching the image or `CDC_TEST_ROW_IMAGE`, update the series/mode accordingly and remove the old test volume first. Both the server and writer sessions use the selected mode.

Each processing layer has its own registered `mysql_live` test target. The MySQL matrix compiles all three before starting its disposable container, then runs them serially:

| Package | Scenarios | Contract |
| --- | --- | --- |
| `mysql-replication` | 4 | Primary-key preflight, upstream mode mismatch/unchecked selection, raw and typed sparse/full images, borrowed `next_view()` decoding, wide multirow operations, exact values, NULL and delivery of unselected tables |
| `mysql-canal` | 17 | CDC conversion, committed transactions, source startup validation and checkpoint recovery |
| `pikachu` | 4 | Online `check`/`init`/`run --once`, complete JSON Lines, filtering, rollback, resume without duplicates, DDL and preflight failure checkpoints, source mode overrides |

These 25 scenarios consume actual server-generated binlogs or query real metadata. Default workspace tests compile them but leave them ignored; synthetic events do not replace real mutations. Canal's 17 scenarios use the production `SourcePlugin`, `VersionAdapter`, `Processor`, and sink path. CDC assertions compare source, schema, table, operation, exact key types/values, `previous_pk`, `changed` and `fields`. Missing, extra, or duplicate changes fail the test.

| Scenario | Checks |
| --- | --- |
| Composite keys | Preflight, CLI restart, declaration order, partial and multi-part changes, suffix-only changes to prefix keys and stopping at key DDL |
| Startup primary keys | CDC check/init and fresh/resumed consumption reject missing, UNIQUE-only and unsupported keys; checkpoints remain unchanged and excluded tables do not affect validation |
| Single-row INSERT / UPDATE / DELETE | Complete output, specified update columns, NULL writes, empty DELETE `changed`, and skipping JSON/time/DECIMAL/BIT/ENUM/SET/BLOB values |
| Multi-row mutations | Every inserted, updated, or deleted row; zero-match UPDATE/DELETE emits nothing |
| Integer keys | Signed/unsigned boundaries for all integer widths, NULL skipping, i64::MIN, and u64::MAX |
| Primary key changes | Old and new UTF-8 keys including emoji, CHAR, ASCII, latin1, DECIMAL with scale, and unsigned integers |
| Wide sparse images | 80 columns, a key in column 70, and NULL/non-NULL updates across the 64-bit boundary |
| Whitelists | Excluded tables, same-named tables in other databases, mixed transactions, and checkpoint advancement for fully filtered transactions |
| Live transaction consumption | Start a blocking consumer before writes; ROWS remains invisible and unacknowledged until XID/COMMIT |
| Rollback | Rolled-back INSERT/UPDATE/DELETE emits nothing; subsequent commits are still consumed |
| Savepoints | Nested InnoDB savepoints, rollback to a quoted name, release and subsequent writes. Only surviving rows are delivered at commit, and resuming the checkpoint produces no duplicates. |
| Checkpoint recovery | Reconnect from the persisted checkpoint without resending acknowledged events; new changes continue |
| Sink failure | Rejected commits preserve disk positions and allow full replay from the original checkpoint |
| DDL boundaries | Default ALTER stops at the prior checkpoint. Opt-in ADD/RENAME checks historical column names, server metadata and resume without duplicates |

Run these scenarios serially: fixture creation and cleanup produce DDL, and the consumer stops on DDL in any database. Each fixture uses independent schemas, a replication ID, and temporary state, and attempts cleanup on completion or assertion failure.

The `MYSQL_IMAGE` matrix entries are `mysql:5.7.44`, `mysql:8.0`, `mysql:8.4.0`, `mysql:8.4`, `mysql:9.7.0`, `mysql:9.7`, or `mysql:26.10`. Set `CDC_TEST_MYSQL_SERIES` to its major.minor number. Remove the previous test volume before switching versions. `.github/workflows/mysql.yml` runs all 25 scenarios in both MINIMAL and FULL modes across the three packages for the 5.7/8.0 baselines, the 8.4 and 9.7 LTS series, and the 26.10 Innovation series. The 8.4.0 and 9.7.0 tags retain coverage of the first LTS patches while the series tags follow patch updates. CI checks the reported server series and verifies the patch number for pinned images. Each run logs the server version and selected CDC adapter. See the [official MySQL LTS description](https://dev.mysql.com/doc/refman/9.7/en/mysql-releases.html). For a new LTS series, update the raw parser’s producer checks and the CDC adapter registry, then test its first release and rolling series image in both modes. For remote Docker runs, forward the disposable server’s loopback port over SSH and point `CDC_TEST_MYSQL_URL` at the local forwarded port.

On 2026-11-06, the full 20-scenario suite passed in both image modes on MySQL **5.7.44, 8.0.46, 8.4.0, 8.4.13, 9.7.0, 9.7.4 and 26.10.0**. The InnoDB savepoint regression also passed in both modes on 5.7.22 and 8.0.11. In a separate mixed-engine probe on 8.4.0, the server removed the reverted InnoDB row from the log. On 9.7.0, GTID consistency rejected the mixed write at the server (error 1785). A synthetic QUERY fixture with an explicit `ROLLBACK TO` in the log verifies the statement error, empty output and the last acknowledged disk checkpoint.

A separate MySQL 26.10.0 check used the documented replication grants and a tagged GTID transaction with a savepoint. In both image modes, the raw reader decoded the tag, live CLI output matched offline replay of the same binlog, and resuming from the saved checkpoint produced no duplicates.

## Heartbeat and performance checks

Run serially on the disposable MySQL 8.4 MINIMAL instance above. CI also runs the first test, which disables retries, idles for over four seconds and verifies one change and its commit position. The optional second test requires the `events_statements_history_long` consumer in Performance Schema and clears statement history on that instance. Each series uses one warmup and five samples. The local file benchmark uses 40 samples each at 1, 100 and 1000 snapshots, reporting median and P95 microseconds. First open does not flush OS caches.

```sh
cargo test -p mysql-canal --test mysql_heartbeat --locked -- --ignored --test-threads=1
cargo test -p mysql-canal --test mysql_startup --locked -- --ignored --nocapture --test-threads=1
cargo bench -p mysql-canal --bench checkpoint --locked
```

## Focused verification

| Change area | Regression entry point |
| --- | --- |
| Raw protocol, CRC, borrowed lifetimes | `crates/mysql-replication/tests/events.rs` |
| Canal row decoding and layout adapters | `crates/mysql-canal/tests/integration/decoder.rs`, `event_adapters.rs` |
| Conversion, commits and checkpoints | `converter.rs`, `processor.rs` in the same directory |
| Multiple sources and replay | `multi_source.rs`, `replay.rs` in the same directory |
| CLI arguments and output | `crates/pikachu/tests/integration/cli.rs` |

```sh
cargo test -p mysql-replication --locked
cargo test -p mysql-canal --locked
cargo test -p pikachu --locked
python3 -m unittest discover -s scripts/release -p 'test_*.py'
```

Benchmarks and their measurement limits are in the [development guide](development.md#performance-design); package verification is in the [release guide](releasing.md) (Chinese).
