#[path = "../support/mod.rs"]
mod common;

use common::*;
use mysql_canal::{
    Error, OwnedChange, Result,
    config::RowImageMode,
    engine::{Replay, checkpoint::State},
    sink::{JsonLinesSink, TransactionSink},
};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

struct Log {
    directory: PathBuf,
    bytes: Vec<u8>,
    snapshot: State,
    row_image: RowImageMode,
}

impl Log {
    fn new(row_image: RowImageMode) -> Self {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "canal-replay-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&directory).unwrap();
        let mut log = Self {
            directory,
            bytes: vec![0xfe, b'b', b'i', b'n'],
            snapshot: state(),
            row_image,
        };
        log.append(FORMAT_DESCRIPTION_EVENT, &format());
        log
    }

    fn append(&mut self, kind: u8, body: &[u8]) {
        let size = framed(kind, 0, body, true).len();
        self.bytes
            .extend(framed(kind, (self.bytes.len() + size) as u32, body, true));
    }

    fn delete(&mut self) {
        self.append(QUERY_EVENT, &query("BEGIN"));
        self.append(
            TABLE_MAP_EVENT,
            &table_map(1, &basic(), &[3, 15, 3], &[100, 0]),
        );
        let (present, data) = match self.row_image {
            RowImageMode::Minimal => (1, vec![0, 42, 0, 0, 0]),
            RowImageMode::Full => (7, full_image(42, None, 20)),
        };
        self.append(
            DELETE_ROWS_EVENT,
            &rows(1, DELETE_ROWS_EVENT, 3, &[present], &[], &data),
        );
    }

    fn replay(&self, budget: usize, sink: &dyn TransactionSink) -> Result<()> {
        let path = self.directory.join(&self.snapshot.file);
        let state_path = self.directory.join("state.json");
        self.snapshot.save(&state_path).unwrap();
        let saved = fs::read(&state_path).unwrap();
        fs::write(&path, &self.bytes).unwrap();
        let result = Replay::new(
            State::read(&state_path).unwrap(),
            budget,
            mysql_canal::protocol::mysql::version::VersionRegistry::default(),
            None,
            self.row_image,
        )
        .unwrap()
        .run(&path, sink);
        assert_eq!(fs::read(state_path).unwrap(), saved);
        result
    }
}

fn full_image(id: i32, name: Option<&str>, age: i32) -> Vec<u8> {
    let mut data = vec![if name.is_none() { 2 } else { 0 }];
    data.extend(id.to_le_bytes());
    if let Some(name) = name {
        data.push(name.len() as u8);
        data.extend(name.as_bytes());
    }
    data.extend(age.to_le_bytes());
    data
}

impl Drop for Log {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.directory).unwrap();
    }
}

#[test]
fn replay_uses_saved_schema_boundary_and_delivers_only_commits() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        log.append(QUERY_EVENT, &query("ALTER TABLE app.users DROP age"));
        log.append(TABLE_MAP_EVENT, &[0]);
        log.snapshot.position = log.bytes.len() as u64;
        log.delete();
        log.append(QUERY_EVENT, &query("ROLLBACK"));
        log.delete();
        log.append(XID_EVENT, &7u64.to_le_bytes());
        let mut output = Vec::new();
        log.replay(1024 * 1024, &JsonLinesSink::new(&mut output))
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&output).unwrap(),
            with_fields(
                serde_json::json!({
                    "source": "test", "schema": "app", "table": "users",
                    "operation": "delete", "pk": {"type": "signed", "value": 42},
                    "changed": []
                }),
                &basic(),
                Some(&match mode {
                    RowImageMode::Minimal => vec![(0, serde_json::json!(42))],
                    RowImageMode::Full => vec![
                        (0, serde_json::json!(42)),
                        (1, serde_json::Value::Null),
                        (2, serde_json::json!(20)),
                    ],
                }),
                None
            )
        );
    }
}

#[test]
fn replay_rejects_checkpoint_inside_event_or_beyond_eof() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        for (position, expected) in [
            (5, "state position is not an event boundary"),
            (log.bytes.len() as u64 + 1, "state position beyond EOF"),
        ] {
            log.snapshot.position = position;
            let mut output = Vec::new();
            assert!(matches!(
                log.replay(1024, &JsonLinesSink::new(&mut output)),
                Err(Error::Invalid(message)) if message == expected
            ));
            assert!(output.is_empty());
        }
        log.snapshot.position = log.bytes.len() as u64;
        log.replay(1024, &JsonLinesSink::new(Vec::new())).unwrap();
    }
}

#[test]
fn replay_validates_commit_position_before_delivering_changes() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        log.delete();
        log.bytes.extend(framed(
            XID_EVENT,
            log.bytes.len() as u32,
            &7u64.to_le_bytes(),
            true,
        ));
        let mut output = Vec::new();
        assert!(matches!(
            log.replay(1024 * 1024, &JsonLinesSink::new(&mut output)),
            Err(Error::Invalid(message)) if message == "non-increasing offline event position"
        ));
        assert!(output.is_empty());
    }
}

#[test]
fn replay_rejects_incomplete_transactions_ddl_truncation_and_checksum_errors() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        log.delete();
        let mut output = Vec::new();
        assert!(matches!(
            log.replay(1024 * 1024, &JsonLinesSink::new(&mut output)),
            Err(Error::Invalid(message)) if message.contains("inside a transaction")
        ));
        assert!(output.is_empty());
        let pending = log.bytes.clone();
        log.append(QUERY_EVENT, &query("ALTER TABLE app.users DROP age"));
        assert!(matches!(
            log.replay(1024 * 1024, &JsonLinesSink::new(&mut output)),
            Err(Error::Statement(statement)) if statement == "ALTER TABLE app.users DROP age"
        ));
        assert!(output.is_empty());
        log.bytes = pending;
        log.append(XID_EVENT, &7u64.to_le_bytes());
        let last = log.bytes.pop().unwrap();
        assert!(matches!(
            log.replay(1024 * 1024, &JsonLinesSink::new(&mut output)),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        assert!(output.is_empty());
        log.bytes.push(last ^ 1);
        assert!(matches!(
            log.replay(1024 * 1024, &JsonLinesSink::new(&mut output)),
            Err(Error::Checksum)
        ));
        assert!(output.is_empty());
    }
}

#[test]
fn replay_propagates_sink_failure_and_transaction_budget() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        struct FailingSink(AtomicUsize);
        impl TransactionSink for FailingSink {
            fn commit(
                &self,
                source: &str,
                checkpoint: &State,
                changes: &[OwnedChange],
            ) -> Result<()> {
                assert_eq!(source, "test");
                assert_eq!(checkpoint.file, "binlog.000001");
                assert_eq!(changes.len(), 1);
                assert_eq!(changes[0].pk, mysql_canal::PrimaryKey::Signed(42));
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(Error::Sink("test failure".into()))
            }
        }
        let mut log = Log::new(mode);
        for _ in 0..2 {
            log.delete();
            log.append(XID_EVENT, &7u64.to_le_bytes());
        }
        let sink = FailingSink(AtomicUsize::new(0));
        assert!(matches!(
            log.replay(1024 * 1024, &sink),
            Err(Error::Sink(message)) if message == "test failure"
        ));
        assert_eq!(sink.0.load(Ordering::Relaxed), 1);
        let mut output = Vec::new();
        assert!(matches!(
            log.replay(1, &JsonLinesSink::new(&mut output)),
            Err(Error::TransactionLimit(1))
        ));
        assert!(output.is_empty());
    }
}

#[test]
fn replay_requires_matching_filename() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let log = Log::new(mode);
        let error = Replay::new(
            log.snapshot.clone(),
            1024,
            mysql_canal::protocol::mysql::version::VersionRegistry::default(),
            None,
            mode,
        )
        .unwrap()
        .run(
            &log.directory.join("binlog.000002"),
            &JsonLinesSink::new(Vec::new()),
        )
        .unwrap_err();
        assert!(matches!(error, Error::Schema(message)
            if message == "replay filename must match the state's binlog file"));
    }
}

#[test]
fn replay_full_multirow_operations_keep_historical_fields_and_resume_without_duplicates() {
    use serde_json::{Value, json};

    fn transaction(log: &mut Log, kinds: [u8; 3], first_id: i32) -> Vec<Value> {
        log.append(QUERY_EVENT, &query("BEGIN"));
        let meta = log.snapshot.tables[0].clone();
        log.append(
            TABLE_MAP_EVENT,
            &table_map(1, &meta, &[3, 15, 3], &[100, 0]),
        );
        let mut expected = Vec::new();
        for (kind, operation) in kinds.into_iter().zip(["insert", "update", "delete"]) {
            let mut data = Vec::new();
            for id in [first_id, first_id + 1] {
                let new_id = if id == first_id { id + 100 } else { id };
                let before = [(0, json!(id)), (1, json!("old")), (2, json!(20))];
                let after = [(0, json!(new_id)), (1, Value::Null), (2, json!(20))];
                match operation {
                    "insert" => data.extend(full_image(id, Some("old"), 20)),
                    "update" => {
                        data.extend(full_image(id, Some("old"), 20));
                        data.extend(full_image(new_id, None, 20));
                    }
                    "delete" => data.extend(full_image(new_id, None, 20)),
                    _ => unreachable!(),
                }
                let mut change = json!({
                    "source": "test", "schema": "app", "table": "users",
                    "operation": operation,
                    "pk": {"type": "signed", "value": if operation == "insert" { id } else { new_id }},
                    "changed": if operation == "delete" { vec![] } else { vec!["id", "historical_name", "age"] }
                });
                if operation == "update" && new_id != id {
                    change["previous_pk"] = json!({"type": "signed", "value": id});
                }
                expected.push(with_fields(
                    change,
                    &meta,
                    match operation {
                        "update" => Some(&before),
                        "delete" => Some(&after),
                        _ => None,
                    },
                    match operation {
                        "insert" => Some(&before),
                        "update" => Some(&after),
                        _ => None,
                    },
                ));
            }
            log.append(kind, &rows(1, kind, 3, &[7], &[7], &data));
        }
        expected
    }

    for kinds in [
        [
            WRITE_ROWS_EVENT_V1,
            UPDATE_ROWS_EVENT_V1,
            DELETE_ROWS_EVENT_V1,
        ],
        [WRITE_ROWS_EVENT, UPDATE_ROWS_EVENT, DELETE_ROWS_EVENT],
    ] {
        let mut log = Log::new(RowImageMode::Full);
        log.snapshot.tables[0].columns[1].name = "historical_name".into();
        transaction(&mut log, kinds, 1);
        log.append(QUERY_EVENT, &query("ROLLBACK"));
        let expected = transaction(&mut log, kinds, 42);
        log.append(XID_EVENT, &7u64.to_le_bytes());
        let mut output = Vec::new();
        log.replay(1024 * 1024, &JsonLinesSink::new(&mut output))
            .unwrap();
        let changes = |output: &[u8]| {
            serde_json::Deserializer::from_slice(output)
                .into_iter::<Value>()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(changes(&output), expected);

        log.snapshot.position = log.bytes.len() as u64;
        let expected = transaction(&mut log, kinds, 50);
        log.append(QUERY_EVENT, &query("COMMIT"));
        output.clear();
        log.replay(1024 * 1024, &JsonLinesSink::new(&mut output))
            .unwrap();
        assert_eq!(changes(&output), expected);
    }
}

#[test]
fn replay_full_rejects_sparse_insert_delete_and_either_update_image_without_output() {
    for (kind, first, second) in [
        (WRITE_ROWS_EVENT_V1, 1, 0),
        (WRITE_ROWS_EVENT, 1, 0),
        (DELETE_ROWS_EVENT_V1, 1, 0),
        (DELETE_ROWS_EVENT, 1, 0),
        (UPDATE_ROWS_EVENT_V1, 1, 7),
        (UPDATE_ROWS_EVENT_V1, 7, 1),
        (UPDATE_ROWS_EVENT, 1, 7),
        (UPDATE_ROWS_EVENT, 7, 1),
    ] {
        let mut log = Log::new(RowImageMode::Full);
        log.append(QUERY_EVENT, &query("BEGIN"));
        log.append(
            TABLE_MAP_EVENT,
            &table_map(1, &basic(), &[3, 15, 3], &[100, 0]),
        );
        let image = |present| {
            if present == 7 {
                full_image(42, None, 20)
            } else {
                vec![0, 42, 0, 0, 0]
            }
        };
        let mut data = image(first);
        if matches!(kind, UPDATE_ROWS_EVENT_V1 | UPDATE_ROWS_EVENT) {
            data.extend(image(second));
        }
        log.append(kind, &rows(1, kind, 3, &[first], &[second], &data));
        log.append(XID_EVENT, &7u64.to_le_bytes());
        let (op, side) = match kind {
            WRITE_ROWS_EVENT_V1 | WRITE_ROWS_EVENT => ("Insert", "after"),
            DELETE_ROWS_EVENT_V1 | DELETE_ROWS_EVENT => ("Delete", "before"),
            _ if first == 1 => ("Update", "before"),
            _ => ("Update", "after"),
        };
        let mut output = Vec::new();
        assert!(matches!(
            log.replay(1024 * 1024, &JsonLinesSink::new(&mut output)),
            Err(Error::Unsupported(message))
                if message == format!("expected FULL row images for app.users {op}: {side} 1/3 columns (missing name, age)")
        ));
        assert!(output.is_empty(), "event {kind}, bitmaps {first}/{second}");
    }
}

#[test]
fn replay_checks_physical_offsets_even_when_header_positions_increase() {
    let mut log = Log::new(RowImageMode::Minimal);
    log.delete();
    let forged = log.bytes.len() as u32 + 4096;
    log.bytes
        .extend(framed(XID_EVENT, forged, &1u64.to_le_bytes(), true));
    let mut output = Vec::new();
    for start in [4, u64::from(forged)] {
        log.snapshot.position = start;
        assert!(
            matches!(log.replay(1 << 20, &JsonLinesSink::new(&mut output)),
           Err(Error::Invalid(s)) if s.contains("physical file offset"))
        );
        assert!(output.is_empty());
    }
}

#[test]
fn eof_after_gtid_is_an_incomplete_group() {
    let mut log = Log::new(RowImageMode::Minimal);
    let mut body = vec![0; 17];
    body.extend(1u64.to_le_bytes());
    log.append(GTID_EVENT, &body);
    let mut output = Vec::new();
    assert!(matches!(log.replay(1024, &JsonLinesSink::new(&mut output)),
        Err(Error::Invalid(s)) if s.contains("inside a transaction")));
    assert!(output.is_empty());
}

#[test]
fn ddl_history_selects_the_column_at_each_position_online_and_in_replay() {
    use mysql_canal::engine::Processor;
    use mysql_canal::protocol::mysql::file::BinlogFile;
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        let mut boundaries = vec![4];
        for (index, name) in ["name", "display_name", "nickname"].iter().enumerate() {
            if index > 0 {
                let old = ["name", "display_name"][index - 1];
                log.append(
                    QUERY_EVENT,
                    &query(&format!(
                        "ALTER TABLE `app`.`users` RENAME COLUMN `{old}` TO `{name}`"
                    )),
                );
                boundaries.push(log.bytes.len() as u64);
            }
            log.append(QUERY_EVENT, &query("BEGIN"));
            log.append(
                TABLE_MAP_EVENT,
                &table_map(7, &basic(), &[3, 15, 3], &[100, 0]),
            );
            log.append(
                WRITE_ROWS_EVENT,
                &rows(
                    7,
                    WRITE_ROWS_EVENT,
                    3,
                    &[7],
                    &[],
                    &full_image(index as i32, Some("value"), 23),
                ),
            );
            log.append(XID_EVENT, &7u64.to_le_bytes());
        }
        let cp = log.directory.join("state.json");
        log.snapshot.save(&cp).unwrap();
        let binlog = log.directory.join(&log.snapshot.file);
        fs::write(&binlog, &log.bytes).unwrap();
        let mut stream = BinlogFile::new(log.bytes.as_slice()).unwrap();
        let mut online = Processor::new(
            log.snapshot.clone(),
            Some(cp.clone()),
            1 << 20,
            Default::default(),
            None,
            mode,
        )
        .unwrap()
        .with_ddl_tracking();
        let mut data = Vec::new();
        while let Some(event) = stream.next_event().unwrap() {
            online
                .process(event, &JsonLinesSink::new(&mut data))
                .unwrap();
        }
        online.finish().unwrap();
        let expected: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&data)
            .into_iter()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert_eq!(expected.len(), 3);
        let names = ["name", "display_name", "nickname"];
        let durable = fs::read(&cp).unwrap();
        for (i, &position) in boundaries.iter().enumerate() {
            assert_eq!(
                expected[i]["fields"]["after"][1]["column"]["name"],
                names[i]
            );
            assert_eq!(
                expected[i]["changed"],
                serde_json::json!(["id", names[i], "age"])
            );
            let state = State::read_at(&cp, &log.snapshot.file, position).unwrap();
            assert_eq!(state.tables[0].columns[1].name, names[i]);
            let mut output = Vec::new();
            Replay::new(state, 1 << 20, Default::default(), None, mode)
                .unwrap()
                .with_ddl_tracking()
                .run(&binlog, &JsonLinesSink::new(&mut output))
                .unwrap();
            let actual: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&output)
                .into_iter()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            assert_eq!(actual, expected[i..]);
        }
        assert_eq!(durable, fs::read(&cp).unwrap());
    }
}

#[test]
fn replay_composite_update_keeps_old_key_and_accounts_for_both_keys() {
    use serde_json::json;
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        let meta = composite();
        log.snapshot.tables[0] = meta.clone();
        log.append(QUERY_EVENT, &query("BEGIN"));
        log.append(
            TABLE_MAP_EVENT,
            &table_map(7, &meta, &[3, 15, 3], &[100, 0]),
        );
        let mut before = vec![(0, json!(-1)), (1, json!("old"))];
        let mut after = vec![(1, json!("new"))];
        let (first, second, values, changed) = match mode {
            RowImageMode::Minimal => (
                3,
                2,
                vec![
                    0, 255, 255, 255, 255, 3, b'o', b'l', b'd', 0, 3, b'n', b'e', b'w',
                ],
                json!(["name"]),
            ),
            RowImageMode::Full => {
                before.push((2, json!(20)));
                after = vec![(0, json!(-1)), (1, json!("new")), (2, json!(20))];
                let mut data = full_image(-1, Some("old"), 20);
                data.extend(full_image(-1, Some("new"), 20));
                (7, 7, data, json!(["id", "name", "age"]))
            }
        };
        log.append(
            UPDATE_ROWS_EVENT,
            &rows(7, UPDATE_ROWS_EVENT, 3, &[first], &[second], &values),
        );
        log.append(XID_EVENT, &1u64.to_le_bytes());
        let expected = with_fields(
            json!({"source":"test","schema":"app","table":"users","operation":"update",
            "pk":composite_pk("new",-1),"previous_pk":composite_pk("old",-1),"changed":changed}),
            &meta,
            Some(&before),
            Some(&after),
        );
        let mut low = 0;
        let mut high = 4096;
        while high - low > 1 {
            let limit = (high + low) / 2;
            match log.replay(limit, &JsonLinesSink::new(std::io::sink())) {
                Err(Error::TransactionLimit(n)) if n == limit => low = limit,
                Ok(()) => high = limit,
                other => panic!("{other:?}"),
            }
        }
        assert!(
            high >= std::mem::size_of::<OwnedChange>()
                + 4 * std::mem::size_of::<mysql_canal::KeyPart<'_>>()
                + 6
        );
        let mut out = vec![];
        assert!(
            matches!(log.replay(low,&JsonLinesSink::new(&mut out)),Err(Error::TransactionLimit(n)) if n==low)
        );
        assert!(out.is_empty());
        log.replay(high, &JsonLinesSink::new(&mut out)).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&out).unwrap(),
            expected
        );
    }
}

#[test]
fn replay_rejects_empty_gtid_and_stale_table_ids_with_valid_crc() {
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        let mut log = Log::new(mode);
        log.append(GTID_EVENT, &[]);
        log.delete();
        log.append(XID_EVENT, &[0; 8]);
        let mut output = Vec::new();
        assert!(matches!(
            log.replay(1 << 20, &JsonLinesSink::new(&mut output)),
            Err(Error::Truncated { .. })
        ));
        assert!(output.is_empty());

        let mut log = Log::new(mode);
        log.delete();
        log.append(XID_EVENT, &[0; 8]);
        log.append(QUERY_EVENT, &query("BEGIN"));
        log.append(
            DELETE_ROWS_EVENT,
            &rows(1, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 2, 0, 0, 0]),
        );
        log.append(XID_EVENT, &[0; 8]);
        assert!(matches!(
            log.replay(1 << 20, &JsonLinesSink::new(&mut output)),
            Err(Error::MissingTable(1))
        ));
        let first: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(first["pk"]["value"], 42);
    }
}
