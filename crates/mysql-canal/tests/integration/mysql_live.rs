//! Real SQL -> replication stream -> row decoder -> JSON sink/checkpoint tests.
//! Run serially: each fixture creates/drops schemas and CDC deliberately rejects DDL.
#[path = "../support/mysql_live/mod.rs"]
mod live;

use live::{CapturedOutput, Fixture, expected};
use mysql::prelude::Queryable;
use mysql_canal::{
    Canal, CommittedTransaction, Error, OwnedChange, Result,
    config::{AppConfig, Config, SourceConfig, SourceEntry, WhitelistTable},
    engine::checkpoint::State,
    protocol::mysql::event_type as event,
    sink::{JsonLinesSink, TransactionSink},
};
use serde_json::{Value, json};
use std::{sync::mpsc, thread, time::Duration};

const ITEMS: &[(&str, &str)] = &[("items", "id INT PRIMARY KEY, note VARCHAR(80)")];

fn key(id: i32) -> Value {
    json!({"type": "signed", "value": id})
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_primary_key_preflight_stops_fresh_and_resumed_consumption() {
    for (alter, reason) in [
        ("DROP PRIMARY KEY", "requires a primary key"),
        (
            "DROP PRIMARY KEY, ADD UNIQUE KEY (id)",
            "requires a primary key",
        ),
        (
            "DROP PRIMARY KEY, MODIFY note BINARY(4) NOT NULL, ADD PRIMARY KEY (id,note)",
            "items.note: primary-key type binary",
        ),
        ("MODIFY id BINARY(4) NOT NULL", "primary-key type binary"),
        ("MODIFY id DOUBLE NOT NULL", "primary-key type double"),
        ("MODIFY id DATE NOT NULL", "primary-key type date"),
        (
            "MODIFY id VARCHAR(40) CHARACTER SET gbk NOT NULL",
            "primary-key charset Some(\"gbk\")",
        ),
    ] {
        let mut fixture = Fixture::new(ITEMS);
        fixture.sql("CREATE TABLE no_key_outside_whitelist (id INT) ENGINE=InnoDB");
        let schema = fixture.schema.clone();
        fixture.sql(&format!("ALTER TABLE items {alter}"));
        let before = std::fs::read(&fixture.config.state_file).unwrap();
        for resume in [true, false] {
            if !resume {
                std::fs::remove_file(&fixture.config.state_file).unwrap();
            }
            let new_canal = || {
                Canal::new(AppConfig {
                    sources: vec![SourceEntry {
                        id: live::SOURCE_ID.into(),
                        config: Config {
                            source: SourceConfig {
                                plugin: fixture.config.source.plugin.clone(),
                                adapter: fixture.config.source.adapter.clone(),
                            },
                            replication: fixture.config.replication.clone(),
                            state_file: fixture.config.state_file.clone(),
                            max_transaction_bytes: fixture.config.max_transaction_bytes,
                            tables: vec![WhitelistTable {
                                schema: schema.clone(),
                                table: "items".into(),
                            }],
                        },
                    }],
                })
                .unwrap()
            };
            assert!(
                matches!(new_canal().check(), Err(Error::Sources(ref message))
                if message.contains(&schema) && message.contains(reason)),
                "check: {alter}"
            );
            assert!(
                matches!(new_canal().initialize(), Err(Error::Sources(ref message))
                if message.contains(&schema) && message.contains(reason)),
                "initialize: {alter}"
            );
            let mut canal = new_canal();
            canal.add_handle(|_: CommittedTransaction<'_>| {
                panic!("preflight failure must prevent all transaction callbacks");
            });
            assert!(
                matches!(canal.run_once(), Err(Error::Sources(ref message))
                if message.contains(&schema) && message.contains(reason)),
                "{alter}"
            );
            if resume {
                assert_eq!(std::fs::read(&fixture.config.state_file).unwrap(), before);
            } else {
                assert!(!fixture.config.state_file.exists());
            }
            assert!(
                !fixture
                    .config
                    .state_file
                    .with_extension("json.lock")
                    .exists()
            );
        }
    }
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_insert_update_delete_assert_complete_changes() {
    let mut fixture = Fixture::new(&[(
        "users",
        "id BIGINT UNSIGNED PRIMARY KEY, name VARCHAR(100) CHARACTER SET utf8mb4, amount DECIMAL(12,4), flags BIT(9), kind ENUM('a','b'), tags SET('a','b'), body JSON, created_at DATETIME(6), raw_data BLOB",
    )]);
    fixture.sql("INSERT INTO users VALUES (18446744073709551615,'Alice',12345678.9000,b'100000001','b','a,b',JSON_OBJECT('v',1),'2000-01-02 03:04:05.123456',X'010203')");
    fixture
        .sql("UPDATE users SET name=NULL, body=JSON_OBJECT('v',2) WHERE id=18446744073709551615");
    fixture.sql("DELETE FROM users WHERE id=18446744073709551615");
    let integer =
        0x80_0000_0000u64 + ((((2000u64 * 13 + 1) << 5 | 2) << 17) | (3 << 12) | (4 << 6) | 5);
    let mut datetime = integer.to_be_bytes()[3..].to_vec();
    datetime.extend_from_slice(&123456u32.to_be_bytes()[1..]);
    let inserted = json!({"id": u64::MAX, "name": "Alice", "amount": "12345678.9000", "flags": 257, "kind": 2, "tags": 3, "body": {"v":1}, "created_at": datetime, "raw_data": [1,2,3]});
    let mut updated = inserted.clone();
    updated["name"] = Value::Null;
    updated["body"] = json!({"v":2});
    let pk = json!({"type": "unsigned", "value": u64::MAX});
    let (mut changes, _) = fixture.collect(&fixture.initial);
    // Compare binary JSON semantically while preserving every other field exactly.
    for change in &mut changes {
        for key in ["before", "after"] {
            if let Some(fields) = change["fields"].get_mut(key).and_then(Value::as_array_mut) {
                for field in fields {
                    if field["column"]["data_type"] == "json" && !field["value"].is_null() {
                        let bytes: Vec<u8> =
                            serde_json::from_value(field["value"].clone()).unwrap();
                        let mut input = mysql_common::io::ParseBuf(&bytes);
                        let json: mysql_common::binlog::jsonb::Value<'_> = input.parse(()).unwrap();
                        field["value"] = Value::try_from(json).unwrap();
                        assert!(input.is_empty());
                    }
                }
            }
        }
    }
    assert_eq!(
        changes,
        [
            expected(
                &fixture,
                "users",
                "insert",
                pk.clone(),
                &[
                    "id",
                    "name",
                    "amount",
                    "flags",
                    "kind",
                    "tags",
                    "body",
                    "created_at",
                    "raw_data"
                ],
                None,
                Some(inserted.clone())
            ),
            expected(
                &fixture,
                "users",
                "update",
                pk.clone(),
                &["name", "body"],
                Some(inserted),
                Some(updated.clone())
            ),
            expected(&fixture, "users", "delete", pk, &[], Some(updated), None),
        ]
    );
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_multi_row_insert_update_delete_and_zero_matches() {
    let mut fixture = Fixture::new(ITEMS);
    fixture.sql("INSERT INTO items VALUES (1,'a'),(2,'b'),(3,'c')");
    let (changes, checkpoint) = fixture.collect(&fixture.initial);
    live::assert_unordered(
        changes,
        (1..=3)
            .map(|id| {
                expected(
                    &fixture,
                    "items",
                    "insert",
                    key(id),
                    &["id", "note"],
                    None,
                    Some(json!({"id": id, "note": (["a", "b", "c"][(id - 1) as usize])})),
                )
            })
            .collect(),
    );
    fixture.sql("UPDATE items SET note=NULL WHERE id IN (1,3)");
    let (changes, checkpoint) = fixture.collect(&checkpoint);
    live::assert_unordered(
        changes,
        [1, 3]
            .map(|id| {
                expected(
                    &fixture,
                    "items",
                    "update",
                    key(id),
                    &["note"],
                    Some(json!({"id": id, "note": (["a", "b", "c"][(id - 1) as usize])})),
                    Some(json!({"id": id, "note": Value::Null})),
                )
            })
            .to_vec(),
    );
    fixture.sql("DELETE FROM items WHERE id IN (1,2,3)");
    let (changes, checkpoint) = fixture.collect(&checkpoint);
    live::assert_unordered(
        changes,
        (1..=3)
            .map(|id| {
                expected(
                    &fixture,
                    "items",
                    "delete",
                    key(id),
                    &[],
                    Some(json!({"id": id, "note": if id == 2 { json!("b") } else { Value::Null }})),
                    None,
                )
            })
            .collect(),
    );
    fixture.sql("UPDATE items SET note='absent' WHERE id=999");
    fixture.sql("DELETE FROM items WHERE id=999");
    assert!(fixture.collect(&checkpoint).0.is_empty());
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_all_integer_key_widths_and_signed_unsigned_boundaries() {
    let cases = [
        ("tiny_signed", "TINYINT", json!(-128), json!(127)),
        ("small_signed", "SMALLINT", json!(-32768), json!(32767)),
        (
            "medium_signed",
            "MEDIUMINT",
            json!(-8388608),
            json!(8388607),
        ),
        ("int_signed", "INT", json!(i32::MIN), json!(i32::MAX)),
        ("big_signed", "BIGINT", json!(i64::MIN), json!(i64::MAX)),
        (
            "tiny_unsigned",
            "TINYINT UNSIGNED",
            json!(0),
            json!(u8::MAX),
        ),
        (
            "small_unsigned",
            "SMALLINT UNSIGNED",
            json!(0),
            json!(u16::MAX),
        ),
        (
            "medium_unsigned",
            "MEDIUMINT UNSIGNED",
            json!(0),
            json!(16777215),
        ),
        ("int_unsigned", "INT UNSIGNED", json!(0), json!(u32::MAX)),
        ("big_unsigned", "BIGINT UNSIGNED", json!(0), json!(u64::MAX)),
    ];
    let definitions: Vec<_> = cases
        .iter()
        .map(|(name, ty, _, _)| (*name, format!("note VARCHAR(80), id {ty} PRIMARY KEY")))
        .collect();
    let tables: Vec<_> = definitions
        .iter()
        .map(|(name, ddl)| (*name, ddl.as_str()))
        .collect();
    let mut fixture = Fixture::new(&tables);
    let mut wanted = Vec::new();
    for (table, ty, minimum, maximum) in cases {
        fixture.sql(&format!(
            "INSERT INTO {table} VALUES ('minimum',{minimum}),('maximum',{maximum})"
        ));
        fixture.sql(&format!("UPDATE {table} SET note=NULL WHERE id={minimum}"));
        fixture.sql(&format!("DELETE FROM {table} WHERE id={maximum}"));
        let kind = if ty.ends_with("UNSIGNED") {
            "unsigned"
        } else {
            "signed"
        };
        let min_pk = json!({"type": kind, "value": minimum});
        let max_pk = json!({"type": kind, "value": maximum});
        wanted.extend([
            expected(
                &fixture,
                table,
                "insert",
                min_pk.clone(),
                &["note", "id"],
                None,
                Some(json!({"id": minimum.clone(), "note": "minimum"})),
            ),
            expected(
                &fixture,
                table,
                "insert",
                max_pk.clone(),
                &["note", "id"],
                None,
                Some(json!({"id": maximum.clone(), "note": "maximum"})),
            ),
            expected(
                &fixture,
                table,
                "update",
                min_pk,
                &["note"],
                Some(json!({"id": minimum.clone(), "note": "minimum"})),
                Some(json!({"id": minimum.clone(), "note": Value::Null})),
            ),
            expected(
                &fixture,
                table,
                "delete",
                max_pk,
                &[],
                Some(json!({"id": maximum.clone(), "note": "maximum"})),
                None,
            ),
        ]);
    }
    live::assert_unordered(fixture.collect(&fixture.initial).0, wanted);
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_text_decimal_and_numeric_primary_key_changes() {
    let cases = [
        (
            "utf8_keys",
            "VARCHAR(40) CHARACTER SET utf8mb4",
            "text",
            json!("你好🙂"),
            json!("新🙂键"),
        ),
        (
            "char_keys",
            "CHAR(20) CHARACTER SET utf8mb4",
            "text",
            json!("你好"),
            json!("新键"),
        ),
        (
            "ascii_keys",
            "VARCHAR(40) CHARACTER SET ascii",
            "text",
            json!("old"),
            json!("new"),
        ),
        (
            "latin_keys",
            "VARCHAR(40) CHARACTER SET latin1",
            "text",
            json!("café"),
            json!("élève"),
        ),
        (
            "decimal_keys",
            "DECIMAL(10,2)",
            "decimal",
            json!("-12345678.90"),
            json!("12.30"),
        ),
        (
            "numeric_keys",
            "BIGINT UNSIGNED",
            "unsigned",
            json!(u64::MAX),
            json!(7),
        ),
    ];
    let definitions: Vec<_> = cases
        .iter()
        .map(|(name, ty, _, _, _)| (*name, format!("id {ty} PRIMARY KEY, note VARCHAR(80)")))
        .collect();
    let tables: Vec<_> = definitions
        .iter()
        .map(|(name, ddl)| (*name, ddl.as_str()))
        .collect();
    let mut fixture = Fixture::new(&tables);
    let mut wanted = Vec::new();
    for (table, _, kind, old, new) in cases {
        let old_sql = old
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| old.to_string());
        let new_sql = new
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| new.to_string());
        fixture.sql(&format!("INSERT INTO {table} VALUES ('{old_sql}','old')"));
        fixture.sql(&format!(
            "UPDATE {table} SET id='{new_sql}', note=NULL WHERE id='{old_sql}'"
        ));
        fixture.sql(&format!("DELETE FROM {table} WHERE id='{new_sql}'"));
        let old_pk = json!({"type": kind, "value": old});
        let new_pk = json!({"type": kind, "value": new});
        let mut updated = expected(
            &fixture,
            table,
            "update",
            new_pk.clone(),
            &["id", "note"],
            Some(json!({"id": old.clone(), "note": "old"})),
            Some(json!({"id": new.clone(), "note": Value::Null})),
        );
        updated["previous_pk"] = old_pk.clone();
        wanted.extend([
            expected(
                &fixture,
                table,
                "insert",
                old_pk,
                &["id", "note"],
                None,
                Some(json!({"id": old.clone(), "note": "old"})),
            ),
            updated,
            expected(
                &fixture,
                table,
                "delete",
                new_pk,
                &[],
                Some(json!({"id": new.clone(), "note": Value::Null})),
                None,
            ),
        ]);
    }
    let (mut actual, _) = fixture.collect(&fixture.initial);
    for change in &mut actual {
        for key in ["before", "after"] {
            if let Some(fields) = change["fields"].get_mut(key).and_then(Value::as_array_mut) {
                for field in fields {
                    if field["column"]["data_type"] == "char" {
                        let text = field["value"].as_str().unwrap().trim_end_matches(' ');
                        field["value"] = json!(text);
                    }
                }
            }
        }
    }
    assert_eq!(actual, wanted);
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_wide_sparse_null_images_with_key_after_column_64() {
    let names: Vec<_> = (0..80)
        .map(|i| {
            if i == 69 {
                "id".to_owned()
            } else {
                format!("c{i}")
            }
        })
        .collect();
    let ddl = names
        .iter()
        .map(|name| {
            if name == "id" {
                "id BIGINT PRIMARY KEY".to_owned()
            } else {
                format!("{name} INT NULL")
            }
        })
        .collect::<Vec<_>>()
        .join(",");
    let mut inserted = Value::Object(
        names
            .iter()
            .map(|name| (name.clone(), Value::Null))
            .collect(),
    );
    inserted["id"] = json!(-42);
    inserted["c0"] = json!(11);
    inserted["c79"] = json!(79);
    let mut updated = inserted.clone();
    updated["c0"] = Value::Null;
    updated["c65"] = json!(65);
    updated["c79"] = Value::Null;
    let mut fixture = Fixture::new(&[("wide", &ddl)]);
    fixture.sql("INSERT INTO wide (id,c0,c79) VALUES (-42,11,79)");
    fixture.sql("UPDATE wide SET c0=NULL, c65=65, c79=NULL WHERE id=-42");
    fixture.sql("DELETE FROM wide WHERE id=-42");
    assert_eq!(
        fixture.collect(&fixture.initial).0,
        [
            expected(
                &fixture,
                "wide",
                "insert",
                key(-42),
                &["c0", "id", "c79"],
                None,
                Some(inserted.clone())
            ),
            expected(
                &fixture,
                "wide",
                "update",
                key(-42),
                &["c0", "c65", "c79"],
                Some(inserted),
                Some(updated.clone())
            ),
            expected(
                &fixture,
                "wide",
                "delete",
                key(-42),
                &[],
                Some(updated),
                None
            ),
        ]
    );
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_whitelist_filters_tables_and_same_named_tables_in_other_schema() {
    let mut fixture = Fixture::new(ITEMS);
    let outside = fixture.excluded_schema.clone();
    fixture.sql("BEGIN");
    for table in [
        "items".to_owned(),
        "excluded".to_owned(),
        format!("`{outside}`.items"),
    ] {
        fixture.sql(&format!("INSERT INTO {table} VALUES (1,'a')"));
        fixture.sql(&format!("UPDATE {table} SET note=NULL WHERE id=1"));
        fixture.sql(&format!("DELETE FROM {table} WHERE id=1"));
    }
    fixture.sql("COMMIT");
    let (changes, checkpoint) = fixture.collect(&fixture.initial);
    assert_eq!(
        changes,
        [
            expected(
                &fixture,
                "items",
                "insert",
                key(1),
                &["id", "note"],
                None,
                Some(json!({"id": 1, "note": "a"}))
            ),
            expected(
                &fixture,
                "items",
                "update",
                key(1),
                &["note"],
                Some(json!({"id": 1, "note": "a"})),
                Some(json!({"id": 1, "note": Value::Null}))
            ),
            expected(
                &fixture,
                "items",
                "delete",
                key(1),
                &[],
                Some(json!({"id": 1, "note": Value::Null})),
                None
            ),
        ]
    );
    fixture.sql("INSERT INTO excluded VALUES (2,'filtered transaction')");
    let (changes, advanced) = fixture.collect(&checkpoint);
    assert!(changes.is_empty());
    assert!(advanced.position > checkpoint.position);
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_live_monitor_buffers_rows_until_transaction_commit() {
    let mut fixture = Fixture::new(ITEMS);
    let mut stream = fixture.stream(&fixture.initial, false);
    let mut processor = fixture.processor(&fixture.initial);
    let output = CapturedOutput::default();
    let observed = output.clone();
    let sink = JsonLinesSink::new(output);
    let initial = fixture.initial.clone();
    let state_path = fixture.config.state_file.clone();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let in_worker = observed.clone();
    let worker = thread::spawn(move || {
        let mut row_events = 0;
        let mut ready = false;
        while let Some(raw) = stream.next_event().unwrap() {
            let kind = raw.event_type;
            let is_rows = matches!(
                kind,
                event::WRITE_ROWS_EVENT | event::UPDATE_ROWS_EVENT | event::DELETE_ROWS_EVENT
            );
            processor.process(raw, &sink).unwrap();
            if kind == event::FORMAT_DESCRIPTION_EVENT && !ready {
                ready_tx.send(()).unwrap();
                ready = true;
            }
            if is_rows {
                row_events += 1;
                assert!(
                    in_worker.is_empty(),
                    "row output became visible before XID/COMMIT"
                );
                assert_eq!(State::read(&state_path).unwrap().position, initial.position);
            }
            if kind == event::XID_EVENT && row_events > 0 {
                assert!(
                    row_events >= 3,
                    "must receive INSERT, UPDATE and DELETE row events"
                );
                processor.finish().unwrap();
                done_tx.send(()).unwrap();
                return;
            }
        }
        panic!("live stream ended before the transaction commit");
    });
    ready_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("CDC must process the FDE before writes begin");
    fixture.sql("BEGIN");
    fixture.sql("INSERT INTO items VALUES (1,'a'),(2,'b')");
    fixture.sql("UPDATE items SET note=NULL WHERE id=1");
    fixture.sql("DELETE FROM items WHERE id=2");
    assert!(observed.is_empty());
    assert_eq!(fixture.saved().position, fixture.initial.position);
    fixture.sql("COMMIT");
    done_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("CDC must observe the committed transaction");
    worker.join().unwrap();
    assert_eq!(
        observed.changes(),
        [
            expected(
                &fixture,
                "items",
                "insert",
                key(1),
                &["id", "note"],
                None,
                Some(json!({"id": 1, "note": "a"}))
            ),
            expected(
                &fixture,
                "items",
                "insert",
                key(2),
                &["id", "note"],
                None,
                Some(json!({"id": 2, "note": "b"}))
            ),
            expected(
                &fixture,
                "items",
                "update",
                key(1),
                &["note"],
                Some(json!({"id": 1, "note": "a"})),
                Some(json!({"id": 1, "note": Value::Null}))
            ),
            expected(
                &fixture,
                "items",
                "delete",
                key(2),
                &[],
                Some(json!({"id": 2, "note": "b"})),
                None
            ),
        ]
    );
    assert!(fixture.saved().position > fixture.initial.position);
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_rollback_discards_insert_update_delete() {
    let mut fixture = Fixture::new(ITEMS);
    fixture.sql("INSERT INTO items VALUES (1,'original')");
    let (_, checkpoint) = fixture.collect(&fixture.initial);
    fixture.sql("BEGIN");
    fixture.sql("INSERT INTO items VALUES (2,'rolled back')");
    fixture.sql("UPDATE items SET note=NULL WHERE id=1");
    fixture.sql("DELETE FROM items WHERE id=1");
    fixture.sql("ROLLBACK");
    let (changes, checkpoint) = fixture.collect(&checkpoint);
    assert!(
        changes.is_empty(),
        "rolled-back rows must not reach the sink"
    );
    let rows: Vec<(i32, String)> = fixture
        .connection()
        .query("SELECT id,note FROM items ORDER BY id")
        .unwrap();
    assert_eq!(rows, [(1, "original".to_owned())]);
    fixture.sql("UPDATE items SET note='committed' WHERE id=1");
    assert_eq!(
        fixture.collect(&checkpoint).0,
        [expected(
            &fixture,
            "items",
            "update",
            key(1),
            &["note"],
            Some(json!({"id": 1, "note": "original"})),
            Some(json!({"id": 1, "note": "committed"}))
        )]
    );
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_savepoints_preserve_only_committed_rows() {
    let mut fixture = Fixture::new(ITEMS);
    fixture.sql("BEGIN");
    fixture.sql("INSERT INTO items VALUES (1,'before')");
    fixture.sql("SAVEPOINT `part one`");
    fixture.sql("UPDATE items SET note='discarded' WHERE id=1");
    fixture.sql("SAVEPOINT nested");
    fixture.sql("INSERT INTO items VALUES (2,'discarded')");
    fixture.sql("ROLLBACK TO SAVEPOINT `part one`");
    fixture.sql("RELEASE SAVEPOINT `part one`");
    fixture.sql("INSERT INTO items VALUES (3,'after')");
    fixture.sql("COMMIT");

    let (changes, checkpoint) = fixture.collect(&fixture.initial);
    let expected = [(1, "before"), (3, "after")].map(|(id, note)| {
        expected(
            &fixture,
            "items",
            "insert",
            key(id),
            &["id", "note"],
            None,
            Some(json!({ "id": id, "note": note })),
        )
    });
    assert_eq!(changes, expected);
    assert!(checkpoint.position > fixture.initial.position);
    assert!(fixture.collect(&checkpoint).0.is_empty());
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_restart_from_persisted_checkpoint_only_emits_new_changes() {
    let mut fixture = Fixture::new(ITEMS);
    fixture.sql("INSERT INTO items VALUES (1,'first')");
    let (first, checkpoint) = fixture.collect(&fixture.initial);
    assert_eq!(
        first,
        [expected(
            &fixture,
            "items",
            "insert",
            key(1),
            &["id", "note"],
            None,
            Some(json!({"id": 1, "note": "first"}))
        )]
    );
    let saved = fixture.saved();
    assert_eq!(
        (saved.file.as_str(), saved.position),
        (checkpoint.file.as_str(), checkpoint.position)
    );
    assert!(fixture.collect(&saved).0.is_empty());
    fixture.sql("UPDATE items SET note=NULL WHERE id=1");
    fixture.sql("INSERT INTO items VALUES (2,'second')");
    assert_eq!(
        fixture.collect(&saved).0,
        [
            expected(
                &fixture,
                "items",
                "update",
                key(1),
                &["note"],
                Some(json!({"id": 1, "note": "first"})),
                Some(json!({"id": 1, "note": Value::Null}))
            ),
            expected(
                &fixture,
                "items",
                "insert",
                key(2),
                &["id", "note"],
                None,
                Some(json!({"id": 2, "note": "second"}))
            ),
        ]
    );
    assert!(fixture.collect(&fixture.saved()).0.is_empty());
}

struct RejectChanges;
impl TransactionSink for RejectChanges {
    fn commit(&self, _source: &str, _state: &State, changes: &[OwnedChange]) -> Result<()> {
        if changes.is_empty() {
            Ok(())
        } else {
            Err(Error::Sink("integration sink rejection".into()))
        }
    }
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_sink_failure_preserves_checkpoint_and_allows_replay() {
    let mut fixture = Fixture::new(ITEMS);
    fixture.sql("INSERT INTO items VALUES (1,'retry')");
    assert!(
        matches!(fixture.consume(&fixture.initial, &RejectChanges), Err(Error::Sink(message)) if message == "integration sink rejection")
    );
    let saved = fixture.saved();
    assert_eq!(
        (saved.file.as_str(), saved.position),
        (fixture.initial.file.as_str(), fixture.initial.position)
    );
    assert_eq!(
        fixture.collect(&saved).0,
        [expected(
            &fixture,
            "items",
            "insert",
            key(1),
            &["id", "note"],
            None,
            Some(json!({"id": 1, "note": "retry"}))
        )]
    );
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_ddl_stops_without_acknowledging_new_schema() {
    let mut fixture = Fixture::new(ITEMS);
    fixture.sql("INSERT INTO items VALUES (1,'before ddl')");
    let (_, checkpoint) = fixture.collect(&fixture.initial);
    fixture.sql("ALTER TABLE items ADD COLUMN extra INT");
    fixture.sql("UPDATE items SET extra=5 WHERE id=1");
    let output = CapturedOutput::default();
    let sink = JsonLinesSink::new(output.clone());
    let error = fixture
        .consume(&checkpoint, &sink)
        .expect_err("ALTER TABLE must stop consumption");
    assert!(
        matches!(&error, Error::Statement(sql) if sql == "ALTER TABLE items ADD COLUMN extra INT"),
        "expected the DDL statement error, got {error:?}"
    );
    assert!(output.is_empty());
    let saved = fixture.saved();
    assert_eq!(
        (saved.file.as_str(), saved.position),
        (checkpoint.file.as_str(), checkpoint.position)
    );
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_tracked_ddl_uses_positioned_schema_after_restart() {
    let mut fixture = Fixture::new(ITEMS);
    let version = fixture.connection().server_version();
    let can_rename = version.0 >= 8;
    fixture.sql("INSERT INTO items VALUES (1,'before')");
    fixture.sql("ALTER TABLE items ADD COLUMN age INT UNSIGNED NULL");
    fixture.sql("INSERT INTO items VALUES (2,'added',4294967295)");
    fixture.sql("FLUSH BINARY LOGS");
    if can_rename {
        fixture.sql("ALTER TABLE items RENAME COLUMN age TO years");
        fixture.sql("INSERT INTO items VALUES (3,'renamed',7)");
    }
    let output = CapturedOutput::default();
    let consume = |fixture: &Fixture, start: &State| {
        let mut processor = fixture.processor(start).with_ddl_tracking();
        let mut stream = fixture.stream(start, true);
        while let Some(event) = stream.next_event().unwrap() {
            processor
                .process(event, &JsonLinesSink::new(output.clone()))
                .unwrap();
        }
        processor.finish().unwrap();
    };
    consume(&fixture, &fixture.initial);
    let latest = fixture.saved();
    let expected_tables = mysql_canal::source::mysql::load_tables(
        &mut mysql_canal::source::mysql::connect(&fixture.config).unwrap(),
        &fixture.config,
    )
    .unwrap();
    assert_eq!(latest.tables, expected_tables);
    assert_eq!(
        State::read_at(
            &fixture.config.state_file,
            &fixture.initial.file,
            fixture.initial.position
        )
        .unwrap(),
        fixture.initial
    );
    let changes = output.changes();
    assert_eq!(changes.len(), if can_rename { 3 } else { 2 });
    assert_eq!(changes[0]["changed"], json!(["id", "note"]));
    assert_eq!(changes[1]["changed"], json!(["id", "note", "age"]));
    assert_eq!(changes[1]["fields"]["after"][2]["column"]["name"], "age");
    assert_eq!(changes[1]["fields"]["after"][2]["value"], 4294967295_u64);
    if can_rename {
        assert_eq!(changes[2]["changed"], json!(["id", "note", "years"]));
        assert_eq!(changes[2]["fields"]["after"][2]["column"]["name"], "years");
        assert_eq!(changes[2]["fields"]["after"][2]["value"], 7);
    }
    assert_ne!(latest.file, fixture.initial.file);
    let rotated = State::read_at(&fixture.config.state_file, &latest.file, 4).unwrap();
    assert_eq!(rotated.tables[0].columns[2].name, "age");
    consume(&fixture, &latest);
    assert_eq!(fixture.saved(), latest);
    assert_eq!(output.changes(), changes);
    fixture.sql("INSERT INTO items VALUES (4,'after restart',8)");
    consume(&fixture, &latest);
    let resumed = output.changes();
    assert_eq!(resumed.len(), changes.len() + 1);
    let last = resumed.last().unwrap();
    assert_eq!(last["pk"], key(4));
    assert_eq!(
        last["fields"]["after"][2]["column"]["name"],
        if can_rename { "years" } else { "age" }
    );
    assert_eq!(last["fields"]["after"][2]["value"], 8);
    assert!(fixture.saved().position > latest.position);
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_composite_keys_keep_declaration_order_and_full_prefix_values_on_resume() {
    let mut fixture = Fixture::new(&[
        (
            "orders",
            "code VARCHAR(16) NOT NULL, note INT, tenant BIGINT UNSIGNED NOT NULL, PRIMARY KEY(tenant,code(3))",
        ),
        (
            "prefixes",
            "code VARCHAR(16) NOT NULL, PRIMARY KEY(code(3))",
        ),
    ]);
    assert_eq!(fixture.initial.tables[0].primary_key_order, [2, 0]);
    let pk = |tenant: u64, code: &str| {
        json!({"type":"composite","value":[
            {"name":"tenant","type":"unsigned","value":tenant},
            {"name":"code","type":"text","value":code}
        ]})
    };
    let row = |tenant: u64, code: &str, note: Option<i32>| json!({"code":code,"note":note,"tenant":tenant});
    let mut inserted = Vec::new();
    for tenant in [100, 200] {
        fixture.sql(&format!("INSERT INTO orders VALUES ('ABC1',42,{tenant})"));
        inserted.push(expected(
            &fixture,
            "orders",
            "insert",
            pk(tenant, "ABC1"),
            &["code", "note", "tenant"],
            None,
            Some(row(tenant, "ABC1", Some(42))),
        ));
    }
    let (changes, saved) = fixture.collect(&fixture.initial);
    assert_eq!(changes, inserted);
    assert_eq!(saved.tables, fixture.initial.tables);

    fixture.sql("UPDATE orders SET code='ABC2' WHERE tenant=100 AND code='ABC1'");
    fixture.sql("UPDATE orders SET note=NULL WHERE tenant=100 AND code='ABC2'");
    fixture.sql("UPDATE orders SET code='XYZ3', tenant=300 WHERE tenant=100");
    fixture.sql("DELETE FROM orders WHERE tenant=300");
    fixture.sql("INSERT INTO prefixes VALUES ('ABC1')");
    fixture.sql("UPDATE prefixes SET code='ABC2' WHERE code='ABC1'");
    let mut suffix = expected(
        &fixture,
        "orders",
        "update",
        pk(100, "ABC2"),
        &["code"],
        Some(row(100, "ABC1", Some(42))),
        Some(row(100, "ABC2", Some(42))),
    );
    suffix["previous_pk"] = pk(100, "ABC1");
    let mut both = expected(
        &fixture,
        "orders",
        "update",
        pk(300, "XYZ3"),
        &["code", "tenant"],
        Some(row(100, "ABC2", None)),
        Some(row(300, "XYZ3", None)),
    );
    both["previous_pk"] = pk(100, "ABC2");
    let text = |code: &str| json!({"type":"text","value":code});
    let mut single = expected(
        &fixture,
        "prefixes",
        "update",
        text("ABC2"),
        &["code"],
        Some(json!({"code":"ABC1"})),
        Some(json!({"code":"ABC2"})),
    );
    single["previous_pk"] = text("ABC1");
    let (changes, end) = fixture.collect(&saved);
    assert_eq!(
        changes,
        [
            suffix,
            expected(
                &fixture,
                "orders",
                "update",
                pk(100, "ABC2"),
                &["note"],
                Some(row(100, "ABC2", Some(42))),
                Some(row(100, "ABC2", None))
            ),
            both,
            expected(
                &fixture,
                "orders",
                "delete",
                pk(300, "XYZ3"),
                &[],
                Some(row(300, "XYZ3", None)),
                None
            ),
            expected(
                &fixture,
                "prefixes",
                "insert",
                text("ABC1"),
                &["code"],
                None,
                Some(json!({"code":"ABC1"}))
            ),
            single,
        ]
    );
    assert!(end.position > saved.position);
    assert!(fixture.collect(&end).0.is_empty());
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_changing_to_a_composite_key_stops_at_ddl() {
    let mut fixture = Fixture::new(ITEMS);
    let statement = "ALTER TABLE items DROP PRIMARY KEY, MODIFY note VARCHAR(80) NOT NULL, ADD PRIMARY KEY (note,id)";
    fixture.sql(statement);
    fixture.sql("INSERT INTO items VALUES (7,'new')");
    let output = CapturedOutput::default();
    let result = fixture.consume(&fixture.initial, &JsonLinesSink::new(output.clone()));
    assert!(
        matches!(result, Err(Error::Statement(ref sql)) if sql == statement),
        "{result:?}"
    );
    assert!(output.is_empty());
    assert_eq!(fixture.saved(), fixture.initial);
}

#[test]
#[ignore = "requires dedicated MySQL; run with --ignored --test-threads=1"]
fn mysql_all_blob_and_text_prefixes_preserve_null_empty_and_nonempty_values() {
    let mut fixture = Fixture::new(&[(
        "payloads",
        "id INT PRIMARY KEY, b1 TINYBLOB, b2 BLOB, b3 MEDIUMBLOB, b4 LONGBLOB, t1 TINYTEXT, t2 TEXT, t3 MEDIUMTEXT, t4 LONGTEXT",
    )]);
    let names = ["id", "b1", "b2", "b3", "b4", "t1", "t2", "t3", "t4"];
    let mut changes = Vec::new();
    for (id, binary, text, bytes, string) in [
        (1, "X'00FF'", "'abc'", json!([0, 255]), json!("abc")),
        (2, "X''", "''", json!([]), json!("")),
        (3, "NULL", "NULL", Value::Null, Value::Null),
    ] {
        fixture.sql(&format!("INSERT INTO payloads VALUES ({id},{binary},{binary},{binary},{binary},{text},{text},{text},{text})"));
        let mut row = json!({"id":id});
        for name in &names[1..5] {
            row[*name] = bytes.clone();
        }
        for name in &names[5..] {
            row[*name] = string.clone();
        }
        changes.push(expected(
            &fixture,
            "payloads",
            "insert",
            key(id),
            &names,
            None,
            Some(row),
        ));
    }
    let (actual, saved) = fixture.collect(&fixture.initial);
    assert_eq!(actual, changes);
    assert!(saved.position > fixture.initial.position);
}
