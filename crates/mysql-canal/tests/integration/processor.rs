#[path = "../support/mod.rs"]
mod common;
const UNKNOWN_TEST_EVENT: u8 = 99;
use common::*;
use mysql_canal::{
    Error,
    engine::checkpoint::{State, StateLock},
    engine::processor::Processor,
    protocol::mysql::file::{BinlogFile, EventView},
};
use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
};

fn feed(
    p: &mut Processor,
    ty: u8,
    pos: u32,
    data: &[u8],
    out: &mut (impl Write + Send),
) -> mysql_canal::Result<()> {
    p.process(
        EventView {
            event_type: ty,
            flags: 0,
            log_pos: pos,
            data,
        },
        &mysql_canal::sink::JsonLinesSink::new(out),
    )
}
fn setup() -> Processor {
    Processor::new(
        state(),
        None,
        1024 * 1024,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap()
}
fn start(p: &mut Processor, out: &mut (impl Write + Send)) {
    feed(p, FORMAT_DESCRIPTION_EVENT, 100, &format(), out).unwrap();
    feed(p, QUERY_EVENT, 150, &query("BEGIN"), out).unwrap();
    feed(
        p,
        TABLE_MAP_EVENT,
        200,
        &table_map(1, &basic(), &[3, 15, 3], &[100, 0]),
        out,
    )
    .unwrap();
    feed(
        p,
        DELETE_ROWS_EVENT,
        250,
        &rows(1, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 1, 0, 0, 0]),
        out,
    )
    .unwrap();
}
fn temporary(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("pikachu-cdc-{}-{name}.json", std::process::id()))
}

#[test]
fn invisible_until_commit_and_rollback_discards() {
    let mut p = setup();
    let mut out = Vec::new();
    start(&mut p, &mut out);
    assert!(out.is_empty());
    feed(&mut p, XID_EVENT, 300, &1u64.to_le_bytes(), &mut out).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(json["schema"], "app");
    assert_eq!(json["source"], "test");
    assert_eq!(json["pk"]["value"], 1);
    assert_eq!(json["changed"], serde_json::json!([]));
    assert_eq!(json["operation"], "delete");
    let mut p = setup();
    let mut out = Vec::new();
    start(&mut p, &mut out);
    feed(&mut p, QUERY_EVENT, 300, &query("ROLLBACK"), &mut out).unwrap();
    assert!(out.is_empty());
    p.finish().unwrap();
}

#[test]
fn logged_partial_rollback_stops_before_emitting_or_saving_the_transaction() {
    let path = temporary("partial-rollback");
    state().save(&path).unwrap();
    let original = fs::read(&path).unwrap();
    let mut processor = Processor::new(
        state(),
        Some(path.clone()),
        100_000,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    start(&mut processor, &mut out);
    feed(
        &mut processor,
        QUERY_EVENT,
        260,
        &query("SAVEPOINT s"),
        &mut out,
    )
    .unwrap();
    let body = rows(1, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 2, 0, 0, 0]);
    feed(&mut processor, DELETE_ROWS_EVENT, 280, &body, &mut out).unwrap();
    assert!(matches!(
        feed(&mut processor, QUERY_EVENT, 300, &query("ROLLBACK TO s"), &mut out),
        Err(Error::Statement(statement)) if statement == "ROLLBACK TO s"
    ));
    assert!(out.is_empty());
    assert_eq!(fs::read(&path).unwrap(), original);
    fs::remove_file(path).unwrap();
}

#[test]
fn incomplete_transaction_and_unsupported_events_stop() {
    let mut p = setup();
    let mut out = Vec::new();
    start(&mut p, &mut out);
    assert!(p.finish().is_err());
    assert!(matches!(
        feed(&mut p, TRANSACTION_PAYLOAD_EVENT, 300, &[], &mut out),
        Err(Error::Unsupported(_))
    ));
    assert!(out.is_empty());
    let mut p = setup();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    assert!(matches!(
        feed(
            &mut p,
            QUERY_EVENT,
            300,
            &query("ALTER TABLE app.users RENAME COLUMN name TO n"),
            &mut out
        ),
        Err(Error::Statement(_))
    ));
    assert!(feed(&mut p, UNKNOWN_TEST_EVENT, 300, &[], &mut out).is_err());
    p.process(
        EventView {
            event_type: UNKNOWN_TEST_EVENT,
            flags: 0x80,
            log_pos: 300,
            data: &[],
        },
        &mysql_canal::sink::JsonLinesSink::new(&mut out),
    )
    .unwrap();
}

#[test]
fn checkpoint_requires_complete_nonempty_source_identity() {
    let path = temporary("source-identity");
    let valid = serde_json::to_value(state()).unwrap();
    for field in ["source_uuid", "source_id", "source_plugin"] {
        for value in [None, Some(serde_json::Value::Null), Some("".into())] {
            let mut invalid = valid.clone();
            if let Some(value) = value {
                invalid[field] = value;
            } else {
                invalid.as_object_mut().unwrap().remove(field);
            }
            fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
            let error = State::read(&path).expect_err("checkpoint needs explicit source identity");
            assert!(matches!(error, Error::Json(_) | Error::Invalid(_)));
            assert!(matches!(
                state().save(&path),
                Err(Error::Json(_) | Error::Invalid(_))
            ));
            assert_eq!(
                fs::read(&path).unwrap(),
                serde_json::to_vec(&invalid).unwrap()
            );
        }
    }
    fs::remove_file(&path).unwrap();
    state().save(&path).unwrap();
    let saved = State::read(&path).unwrap();
    assert_eq!(saved.source_id, "test");
    assert_eq!(saved.source_plugin, "mysql");
    fs::remove_file(path).unwrap();
}

#[test]
fn ddl_reports_statement_without_advancing_saved_checkpoint() {
    let path = temporary("ddl");
    state().save(&path).unwrap();
    let mut p = Processor::new(
        state(),
        Some(path.clone()),
        1024 * 1024,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    start(&mut p, &mut out);
    feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out).unwrap();
    let checkpoint = State::read(&path).unwrap();
    out.clear();

    let sql = "ALTER TABLE app.users ADD COLUMN extra INT";
    let error = feed(&mut p, QUERY_EVENT, 350, &query(sql), &mut out)
        .expect_err("DDL must stop consumption");
    assert!(
        matches!(&error, Error::Statement(statement) if statement == sql),
        "expected the DDL statement error, got {error:?}"
    );
    assert!(out.is_empty());
    let saved = State::read(&path).unwrap();
    assert_eq!(
        (saved.file.as_str(), saved.position),
        (checkpoint.file.as_str(), checkpoint.position)
    );
    fs::remove_file(path).unwrap();
}

struct FailFlush;
impl Write for FailFlush {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Err(io::Error::other("sink failed"))
    }
}
#[test]
fn checkpoint_only_after_successful_output_flush() {
    let path = temporary("flush");
    state().save(&path).unwrap();
    let mut p = Processor::new(
        state(),
        Some(path.clone()),
        1024 * 1024,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    start(&mut p, &mut out);
    assert!(matches!(
        feed(&mut p, XID_EVENT, 300, &[0; 8], &mut FailFlush),
        Err(Error::Io(_) | Error::Sink(_))
    ));
    assert!(matches!(
        feed(&mut p, XID_EVENT, 350, &[0; 8], &mut out),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(p.finish(), Err(Error::Invalid(_))));
    assert!(out.is_empty());
    assert_eq!(State::read(&path).unwrap().position, 4);
    let mut p = Processor::new(
        state(),
        Some(path.clone()),
        1024 * 1024,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    start(&mut p, &mut out);
    feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out).unwrap();
    assert_eq!(State::read(&path).unwrap().position, 300);
    fs::remove_file(path).unwrap();
}

#[test]
fn null_in_not_null_column_stops_without_output_or_checkpoint_advance() {
    let path = temporary("not-null");
    let mut initial = state();
    initial.tables[0].columns[2].nullable = false;
    initial.save(&path).unwrap();
    let mut p = Processor::new(
        initial.clone(),
        Some(path.clone()),
        1024 * 1024,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    feed(&mut p, QUERY_EVENT, 150, &query("BEGIN"), &mut out).unwrap();
    feed(
        &mut p,
        TABLE_MAP_EVENT,
        200,
        &table_map(1, &initial.tables[0], &[3, 15, 3], &[100, 0]),
        &mut out,
    )
    .unwrap();
    // Buffer one valid row, then encounter an invalid NULL in the same event.
    let data = [0, 1, 0, 0, 0, 0, 7, 0, 0, 0, 0, 2, 0, 0, 0, 1];
    let result = feed(
        &mut p,
        UPDATE_ROWS_EVENT,
        250,
        &rows(1, UPDATE_ROWS_EVENT, 3, &[1], &[4], &data),
        &mut out,
    );
    assert!(matches!(result, Err(Error::Schema(message)) if message.contains("NOT NULL")));
    assert!(out.is_empty());
    assert!(matches!(p.finish(), Err(Error::Invalid(_))));
    let saved = State::read(&path).unwrap();
    assert_eq!(saved.file, initial.file);
    assert_eq!(saved.position, initial.position);
    assert_eq!(saved.tables, initial.tables);
    fs::remove_file(path).unwrap();
}

#[test]
fn default_adapter_rejects_unvalidated_rotate_headers_without_saving_state() {
    let path = temporary("rotate-layout");
    let initial = state();
    initial.save(&path).unwrap();
    for length in [0, 7, 9, 12, 255] {
        let mut fde = format();
        fde[57 + usize::from(ROTATE_EVENT) - 1] = length;
        let mut p = Processor::new(
            initial.clone(),
            Some(path.clone()),
            1024 * 1024,
            mysql_canal::protocol::mysql::version::VersionRegistry::default(),
            None,
            mysql_canal::config::RowImageMode::Minimal,
        )
        .unwrap();
        let mut out = Vec::new();
        let result = feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &fde, &mut out);
        assert!(
            matches!(result, Err(Error::Unsupported(message)) if message.contains("post-header")),
            "ROTATE post-header {length} must fail"
        );
        assert!(out.is_empty());
        assert_eq!(p.state().file, initial.file);
        let saved = State::read(&path).unwrap();
        assert_eq!(saved.file, initial.file);
        assert_eq!(saved.position, initial.position);
    }
    fs::remove_file(path).unwrap();
}

#[test]
fn rotation_changes_file_and_invalidates_maps() {
    let mut p = setup();
    let mut out = Vec::new();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    let mut rotate = 4u64.to_le_bytes().to_vec();
    rotate.extend(b"binlog.000002");
    feed(&mut p, ROTATE_EVENT, 200, &rotate, &mut out).unwrap();
    assert_eq!(p.state().file, "binlog.000002");
    assert_eq!(p.state().position, 4);
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    feed(&mut p, QUERY_EVENT, 150, &query("BEGIN"), &mut out).unwrap();
    assert!(matches!(
        feed(
            &mut p,
            DELETE_ROWS_EVENT,
            200,
            &rows(1, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 1, 0, 0, 0]),
            &mut out
        ),
        Err(Error::MissingTable(1))
    ));
}

#[test]
fn transaction_budget_is_enforced_before_output() {
    let mut p = Processor::new(
        state(),
        None,
        1,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    feed(&mut p, QUERY_EVENT, 150, &query("BEGIN"), &mut out).unwrap();
    feed(
        &mut p,
        TABLE_MAP_EVENT,
        200,
        &table_map(1, &basic(), &[3, 15, 3], &[100, 0]),
        &mut out,
    )
    .unwrap();
    assert!(matches!(
        feed(
            &mut p,
            DELETE_ROWS_EVENT,
            250,
            &rows(1, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 1, 0, 0, 0]),
            &mut out
        ),
        Err(Error::TransactionLimit(1))
    ));
    assert!(matches!(
        feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(p.finish(), Err(Error::Invalid(_))));
    assert!(out.is_empty());
}

#[test]
fn state_lock_is_exclusive_and_released_on_drop() {
    let path = temporary("lock");
    let first = StateLock::acquire(&path).unwrap();
    assert!(StateLock::acquire(&path).is_err());
    drop(first);
    drop(StateLock::acquire(&path).unwrap());
    let mut lock = path.into_os_string();
    lock.push(".lock");
    fs::remove_file(lock).unwrap();
}

#[test]
fn crc32_and_checksum_none_and_truncated_files() {
    for crc in [false, true] {
        let fde = framed(FORMAT_DESCRIPTION_EVENT, 100, &format(), crc);
        let xid = framed(XID_EVENT, 127, &[0; 8], crc);
        let mut bytes = vec![0xfe, b'b', b'i', b'n'];
        bytes.extend(&fde);
        bytes.extend(&xid);
        let mut file = BinlogFile::new(bytes.as_slice()).unwrap();
        assert_eq!(
            file.next_event().unwrap().unwrap().event_type,
            FORMAT_DESCRIPTION_EVENT
        );
        assert_eq!(file.next_event().unwrap().unwrap().data, &[0; 8]);
        assert!(file.next_event().unwrap().is_none());
        for n in 5..4 + fde.len() {
            let mut file = BinlogFile::new(&bytes[..n]).unwrap();
            assert!(file.next_event().is_err(), "prefix {n}");
        }
        if crc {
            let mut corrupted = bytes.clone();
            corrupted[25] ^= 1;
            let mut file = BinlogFile::new(corrupted.as_slice()).unwrap();
            assert!(matches!(file.next_event(), Err(Error::Checksum)));
        }
    }
}

#[test]
fn fde_header_layout_is_checked() {
    let mut p = setup();
    let mut out = Vec::new();
    let mut fde = format();
    fde[56] = 20;
    assert!(feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &fde, &mut out).is_err());
    assert!(feed(&mut p, DELETE_ROWS_EVENT, 100, &[], &mut out).is_err());
}

#[test]
fn offline_eof_does_not_hide_partial_event_header() {
    let mut bytes = vec![0xfe, b'b', b'i', b'n'];
    bytes.extend(framed(FORMAT_DESCRIPTION_EVENT, 100, &format(), true));
    bytes.push(0);
    let mut file = BinlogFile::new(bytes.as_slice()).unwrap();
    file.next_event().unwrap();
    assert!(file.next_event().is_err());
    let mut empty = BinlogFile::new([0xfe, b'b', b'i', b'n'].as_slice()).unwrap();
    assert!(empty.next_event().is_err());
}

#[test]
fn full_transactions_commit_and_resume_but_mismatches_do_not_advance_disk_state() {
    use mysql_canal::{config::RowImageMode, protocol::mysql::version::VersionRegistry};
    let path = temporary("full-mode");
    let initial = state();
    initial.save(&path).unwrap();
    let mut output = Vec::new();
    let mut processor = Processor::new(
        initial,
        Some(path.clone()),
        100_000,
        VersionRegistry::default(),
        None,
        RowImageMode::Full,
    )
    .unwrap();
    feed(
        &mut processor,
        FORMAT_DESCRIPTION_EVENT,
        0,
        &format(),
        &mut output,
    )
    .unwrap();
    feed(
        &mut processor,
        QUERY_EVENT,
        100,
        &query("BEGIN"),
        &mut output,
    )
    .unwrap();
    feed(
        &mut processor,
        TABLE_MAP_EVENT,
        150,
        &table_map(7, &basic(), &[3, 15, 3], &[100, 0]),
        &mut output,
    )
    .unwrap();
    let mut data = vec![2];
    data.extend(42i32.to_le_bytes());
    data.extend(20i32.to_le_bytes());
    feed(
        &mut processor,
        WRITE_ROWS_EVENT,
        200,
        &rows(7, WRITE_ROWS_EVENT, 3, &[7], &[], &data),
        &mut output,
    )
    .unwrap();
    assert!(output.is_empty());
    assert_eq!(State::read(&path).unwrap().position, state().position);
    feed(&mut processor, XID_EVENT, 240, &[0; 8], &mut output).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output).unwrap(),
        with_fields(
            serde_json::json!({"source":"test", "schema":"app", "table":"users", "operation":"insert", "pk":{"type":"signed", "value":42}, "changed":["id","name","age"]}),
            &basic(),
            None,
            Some(&[
                (0, serde_json::json!(42)),
                (1, serde_json::Value::Null),
                (2, serde_json::json!(20))
            ])
        )
    );
    let mut resumed = Processor::new(
        State::read(&path).unwrap(),
        Some(path.clone()),
        100_000,
        VersionRegistry::default(),
        None,
        RowImageMode::Full,
    )
    .unwrap();
    output.clear();
    feed(
        &mut resumed,
        FORMAT_DESCRIPTION_EVENT,
        0,
        &format(),
        &mut output,
    )
    .unwrap();
    feed(&mut resumed, QUERY_EVENT, 260, &query("BEGIN"), &mut output).unwrap();
    feed(
        &mut resumed,
        TABLE_MAP_EVENT,
        280,
        &table_map(7, &basic(), &[3, 15, 3], &[100, 0]),
        &mut output,
    )
    .unwrap();
    feed(
        &mut resumed,
        WRITE_ROWS_EVENT,
        300,
        &rows(7, WRITE_ROWS_EVENT, 3, &[7], &[], &data),
        &mut output,
    )
    .unwrap();
    feed(
        &mut resumed,
        QUERY_EVENT,
        320,
        &query("ROLLBACK"),
        &mut output,
    )
    .unwrap();
    assert!(output.is_empty());
    assert_eq!(State::read(&path).unwrap().position, 320);
    let saved = std::fs::read(&path).unwrap();
    feed(&mut resumed, QUERY_EVENT, 340, &query("BEGIN"), &mut output).unwrap();
    feed(
        &mut resumed,
        TABLE_MAP_EVENT,
        360,
        &table_map(7, &basic(), &[3, 15, 3], &[100, 0]),
        &mut output,
    )
    .unwrap();
    assert!(matches!(
        feed(
            &mut resumed,
            DELETE_ROWS_EVENT,
            400,
            &rows(7, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 42, 0, 0, 0]),
            &mut output
        ),
        Err(Error::Unsupported(_))
    ));
    assert!(output.is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), saved);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn retained_field_values_count_toward_budget_without_output_or_checkpoint_advance() {
    let path = temporary("field-budget");
    let mut snapshot = state();
    snapshot.tables[0].columns[1].octet_length = Some(4096);
    snapshot.save(&path).unwrap();
    let saved = fs::read(&path).unwrap();
    let mut processor = Processor::new(
        snapshot.clone(),
        Some(path.clone()),
        1024,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut output = Vec::new();
    feed(
        &mut processor,
        FORMAT_DESCRIPTION_EVENT,
        100,
        &format(),
        &mut output,
    )
    .unwrap();
    feed(
        &mut processor,
        QUERY_EVENT,
        150,
        &query("BEGIN"),
        &mut output,
    )
    .unwrap();
    feed(
        &mut processor,
        TABLE_MAP_EVENT,
        200,
        &table_map(7, &snapshot.tables[0], &[3, 15, 3], &[0, 16]),
        &mut output,
    )
    .unwrap();
    let mut data = vec![0];
    data.extend(42i32.to_le_bytes());
    data.extend(1536u16.to_le_bytes());
    data.extend(vec![b'x'; 1536]);
    let result = feed(
        &mut processor,
        WRITE_ROWS_EVENT,
        250,
        &rows(7, WRITE_ROWS_EVENT, 3, &[3], &[], &data),
        &mut output,
    );
    assert!(matches!(result, Err(Error::TransactionLimit(1024))));
    assert!(output.is_empty());
    assert_eq!(fs::read(&path).unwrap(), saved);
    fs::remove_file(path).unwrap();
}

#[test]
fn invalid_field_json_does_not_acknowledge_the_transaction() {
    let path = temporary("field-json-error");
    let mut snapshot = state();
    snapshot.tables[0].columns[2].data_type = "double".into();
    snapshot.tables[0].columns[2].column_type = "double".into();
    snapshot.save(&path).unwrap();
    let saved = fs::read(&path).unwrap();
    let mut processor = Processor::new(
        snapshot.clone(),
        Some(path.clone()),
        100_000,
        mysql_canal::protocol::mysql::version::VersionRegistry::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut output = Vec::new();
    feed(
        &mut processor,
        FORMAT_DESCRIPTION_EVENT,
        100,
        &format(),
        &mut output,
    )
    .unwrap();
    feed(
        &mut processor,
        QUERY_EVENT,
        150,
        &query("BEGIN"),
        &mut output,
    )
    .unwrap();
    feed(
        &mut processor,
        TABLE_MAP_EVENT,
        200,
        &table_map(7, &snapshot.tables[0], &[3, 15, 5], &[100, 0, 8]),
        &mut output,
    )
    .unwrap();
    let mut data = vec![0];
    data.extend(42i32.to_le_bytes());
    data.extend(f64::NAN.to_le_bytes());
    feed(
        &mut processor,
        WRITE_ROWS_EVENT,
        250,
        &rows(7, WRITE_ROWS_EVENT, 3, &[5], &[], &data),
        &mut output,
    )
    .unwrap();
    assert!(output.is_empty());
    assert!(
        matches!(feed(&mut processor,XID_EVENT,300,&[0;8],&mut output), Err(Error::Json(error)) if error.to_string().contains("non-finite field value"))
    );
    assert_eq!(fs::read(&path).unwrap(), saved);
    fs::remove_file(path).unwrap();
}

#[test]
fn conflicting_optional_metadata_never_emits_or_advances_disk_checkpoint() {
    use mysql_canal::config::RowImageMode;
    use mysql_common::binlog::consts::OptionalMetadataFieldType as Tag;
    for mode in [RowImageMode::Minimal, RowImageMode::Full] {
        for (tag, data, message) in [
            (Tag::SIGNEDNESS, vec![0x80], "id signedness differs"),
            (
                Tag::SIMPLE_PRIMARY_KEY,
                vec![2],
                "id primary-key membership differs",
            ),
        ] {
            let path = temporary("metadata-conflict");
            let snapshot = state();
            snapshot.save(&path).unwrap();
            let saved = fs::read(&path).unwrap();
            let mut processor = Processor::new(
                snapshot,
                Some(path.clone()),
                100_000,
                mysql_canal::protocol::mysql::version::VersionRegistry::default(),
                None,
                mode,
            )
            .unwrap();
            let mut output = Vec::new();
            feed(
                &mut processor,
                FORMAT_DESCRIPTION_EVENT,
                100,
                &format(),
                &mut output,
            )
            .unwrap();
            feed(
                &mut processor,
                QUERY_EVENT,
                150,
                &query("BEGIN"),
                &mut output,
            )
            .unwrap();
            let mut body = table_map(7, &basic(), &[3, 15, 3], &[100, 0]);
            body.push(tag as u8);
            lenenc(&mut body, data.len());
            body.extend(data);
            assert!(
                matches!(feed(&mut processor, TABLE_MAP_EVENT, 200, &body, &mut output), Err(Error::Schema(value)) if value == message)
            );
            assert!(output.is_empty());
            assert_eq!(fs::read(&path).unwrap(), saved);
            fs::remove_file(path).unwrap();
        }
    }
}

#[test]
fn mapped_marker_id_is_delivered_before_advancing_the_checkpoint() {
    let path = temporary("mapped-marker");
    state().save(&path).unwrap();
    let mut p = Processor::new(
        state(),
        Some(path.clone()),
        1 << 20,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    let id = 0xffffff;
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    feed(&mut p, QUERY_EVENT, 150, &query("BEGIN"), &mut out).unwrap();
    feed(
        &mut p,
        TABLE_MAP_EVENT,
        200,
        &table_map(id, &basic(), &[3, 15, 3], &[100, 0]),
        &mut out,
    )
    .unwrap();
    let mut row = rows(id, WRITE_ROWS_EVENT, 3, &[1], &[], &[0, 42, 0, 0, 0]);
    row[6..8].copy_from_slice(&1u16.to_le_bytes());
    feed(&mut p, WRITE_ROWS_EVENT, 250, &row, &mut out).unwrap();
    assert!(out.is_empty());
    assert_eq!(State::read(&path).unwrap().position, 4);
    feed(&mut p, XID_EVENT, 300, &1u64.to_le_bytes(), &mut out).unwrap();
    let change: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        change,
        with_fields(
            serde_json::json!({
                "source": "test", "schema": "app", "table": "users", "operation": "insert",
                "pk":{"type":"signed","value":42}, "changed":["id"]
            }),
            &basic(),
            None,
            Some(&[(0, 42.into())])
        )
    );
    assert_eq!(State::read(&path).unwrap().position, 300);
    fs::remove_file(path).unwrap();
}

#[test]
fn idle_rotation_is_saved_only_after_the_new_format_validates() {
    let path = temporary("idle-rotation");
    state().save(&path).unwrap();
    let mut p = Processor::new(
        state(),
        Some(path.clone()),
        1024,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut out = Vec::new();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    let body = [4u64.to_le_bytes().as_slice(), b"binlog.000002"].concat();
    feed(&mut p, ROTATE_EVENT, 150, &body, &mut out).unwrap();
    assert!(matches!(
        feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &[], &mut out),
        Err(Error::Truncated { .. })
    ));
    assert_eq!(State::read(&path).unwrap().file, "binlog.000001");
    assert!(matches!(p.finish(), Err(Error::Invalid(message))
        if message == "stream ended without FORMAT_DESCRIPTION"));
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 123, &format(), &mut out).unwrap();
    let saved = State::read(&path).unwrap();
    assert_eq!(
        (saved.file.as_str(), saved.position),
        ("binlog.000002", 123)
    );
    assert!(out.is_empty());
    fs::remove_file(path).unwrap();
}

#[test]
fn concurrent_atomic_saves_only_clean_up_their_own_files() {
    let path = temporary("atomic-saves");
    let collision = PathBuf::from(format!("{}.{}.tmp", path.display(), std::process::id()));
    fs::write(&collision, b"existing").unwrap();
    let barrier = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for i in 0..4 {
            let (path, barrier) = (&path, &barrier);
            scope.spawn(move || {
                let mut state = state();
                state.position = 100 + i;
                barrier.wait();
                state.save(path).unwrap();
                assert!((100..104).contains(&State::read(path).unwrap().position));
            });
        }
    });
    assert_eq!(fs::read(&collision).unwrap(), b"existing");
    fs::remove_file(collision).unwrap();
    fs::remove_file(path).unwrap();
}

#[test]
fn unused_capacity_from_small_rows_does_not_reject_a_large_transaction() {
    let mut meta = basic();
    meta.columns[1].octet_length = Some(20000);
    let mut snapshot = state();
    snapshot.tables = vec![meta.clone()];
    let mut p = Processor::new(
        snapshot,
        None,
        20000,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap();
    let mut output = Vec::new();
    feed(
        &mut p,
        FORMAT_DESCRIPTION_EVENT,
        100,
        &format(),
        &mut output,
    )
    .unwrap();
    for (tx, size) in [(0, 0usize), (1, 19000)] {
        feed(
            &mut p,
            QUERY_EVENT,
            150 + tx * 200,
            &query("BEGIN"),
            &mut output,
        )
        .unwrap();
        feed(
            &mut p,
            TABLE_MAP_EVENT,
            200 + tx * 200,
            &table_map(7, &meta, &[3, 15, 3], &20000u16.to_le_bytes()),
            &mut output,
        )
        .unwrap();
        let mut data = Vec::new();
        for key in 0..if size == 0 { 20i32 } else { 1 } {
            data.push(0);
            data.extend(key.to_le_bytes());
            data.extend((size as u16).to_le_bytes());
            data.resize(data.len() + size, b'z');
        }
        feed(
            &mut p,
            WRITE_ROWS_EVENT,
            250 + tx * 200,
            &rows(7, WRITE_ROWS_EVENT, 3, &[3], &[], &data),
            &mut output,
        )
        .unwrap();
        feed(
            &mut p,
            XID_EVENT,
            300 + tx * 200,
            &1u64.to_le_bytes(),
            &mut output,
        )
        .unwrap();
    }
    let lines: Vec<_> = std::str::from_utf8(&output).unwrap().lines().collect();
    assert_eq!(lines.len(), 21);
    let last: serde_json::Value = serde_json::from_str(lines[20]).unwrap();
    assert_eq!(
        last["fields"]["after"][1]["value"].as_str().unwrap().len(),
        19000
    );
}

#[test]
fn tracked_ddl_requires_exact_sql_a_commit_boundary_and_sink_ack() {
    let path = temporary("tracked-ddl-rejected");
    state().save(&path).unwrap();
    let saved = fs::read(&path).unwrap();
    let make = || {
        let mut p = Processor::new(
            state(),
            Some(path.clone()),
            1 << 20,
            Default::default(),
            None,
            mysql_canal::config::RowImageMode::Minimal,
        )
        .unwrap()
        .with_ddl_tracking();
        feed(
            &mut p,
            FORMAT_DESCRIPTION_EVENT,
            100,
            &format(),
            &mut Vec::new(),
        )
        .unwrap();
        p
    };
    for sql in [
        "ALTER TABLE app.users DROP COLUMN age",
        "ALTER TABLE app.users ADD COLUMN x INT FIRST",
        "ALTER TABLE app.users ADD COLUMN x INT, DROP COLUMN age",
        "ALTER TABLE app.users ADD COLUMN x INT; ALTER TABLE app.users DROP COLUMN age",
        "ALTER TABLE other.users RENAME COLUMN age TO years",
        "ALTER TABLE app.users RENAME ADD COLUMN x INT",
    ] {
        assert!(
            matches!(feed(&mut make(), QUERY_EVENT, 200, &query(sql), &mut Vec::new()), Err(Error::Statement(s)) if s == sql)
        );
    }
    let ddl = query("ALTER TABLE app.users ADD COLUMN x INT");
    let mut active = make();
    feed(
        &mut active,
        QUERY_EVENT,
        150,
        &query("BEGIN"),
        &mut Vec::new(),
    )
    .unwrap();
    assert!(
        matches!(feed(&mut active, QUERY_EVENT, 200, &ddl, &mut Vec::new()), Err(Error::Invalid(s)) if s.contains("standalone"))
    );
    let mut failed = make();
    assert!(matches!(
        feed(&mut failed, QUERY_EVENT, 200, &ddl, &mut FailFlush),
        Err(Error::Io(_) | Error::Sink(_))
    ));
    assert!(matches!(failed.finish(), Err(Error::Invalid(_))));
    assert!(matches!(
        feed(&mut failed, QUERY_EVENT, 210, &ddl, &mut vec![]),
        Err(Error::Invalid(_))
    ));
    assert_eq!(fs::read(&path).unwrap(), saved);
    fs::remove_file(path).unwrap();
}

#[test]
fn tracked_schema_rotation_and_corrupt_history() {
    let path = temporary("ddl-rotate");
    let initial = state();
    initial.save(&path).unwrap();
    let mut p = Processor::new(
        initial.clone(),
        Some(path.clone()),
        1 << 20,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap()
    .with_ddl_tracking();
    let mut out = Vec::new();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    feed(
        &mut p,
        QUERY_EVENT,
        200,
        &query("ALTER TABLE app.users RENAME COLUMN name TO display_name"),
        &mut out,
    )
    .unwrap();
    let before_rotate = fs::read(&path).unwrap();
    let new_file = "binlog.000002";
    let mut rotate = 4u64.to_le_bytes().to_vec();
    rotate.extend_from_slice(new_file.as_bytes());
    feed(&mut p, ROTATE_EVENT, 245, &rotate, &mut out).unwrap();
    assert_eq!(fs::read(&path).unwrap(), before_rotate);
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    assert_eq!(
        State::read_at(&path, new_file, 4).unwrap().tables[0].columns[1].name,
        "display_name"
    );
    assert_eq!(
        State::read_at(&path, &initial.file, 199).unwrap().tables[0].columns[1].name,
        "name"
    );
    assert!(matches!(
        State::read_at(&path, "missing-file", 4),
        Err(Error::Invalid(_))
    ));
    let stored: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for (field, value) in [
        ("position", serde_json::json!(201)),
        ("source_uuid", serde_json::json!("other-source")),
    ] {
        let mut invalid = stored.clone();
        invalid["schema_history"][0][field] = value;
        fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert!(
            matches!(State::read(&path), Err(Error::Invalid(s)) if s.contains("schema history"))
        );
        let bytes = fs::read(&path).unwrap();
        assert!(matches!(initial.save(&path), Err(Error::Invalid(_))));
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    fs::remove_file(path).unwrap();
}

#[test]
fn ordered_keys_survive_history_and_invalid_orders_never_replace_the_checkpoint() {
    let path = temporary("composite-history");
    let mut original = state();
    let legacy = serde_json::to_value(&original).unwrap();
    assert!(legacy["tables"][0].get("primary_key_order").is_none());
    fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({"checkpoint":legacy,"schema_history":[legacy]}))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(State::read(&path).unwrap(), original);
    fs::remove_file(&path).unwrap();
    original.tables[0] = composite();
    original.save(&path).unwrap();
    let mut p = Processor::new(
        original.clone(),
        Some(path.clone()),
        100_000,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap()
    .with_ddl_tracking();
    let mut out = vec![];
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
    feed(
        &mut p,
        QUERY_EVENT,
        200,
        &query("ALTER TABLE app.users RENAME COLUMN name TO code"),
        &mut out,
    )
    .unwrap();
    let old = State::read_at(&path, &original.file, 199).unwrap();
    assert_eq!(old.tables, original.tables);
    let saved = State::read(&path).unwrap();
    assert_eq!(saved.tables[0].columns[1].name, "code");
    assert_eq!(saved.tables[0].validate().unwrap(), [1, 0]);
    saved.save(&path).unwrap();
    assert_eq!(from_disk(&path).state(), &saved);
    assert_eq!(State::read_at(&path, &original.file, 199).unwrap(), old);
    let contents = fs::read(&path).unwrap();
    for order in [vec![], vec![1], vec![1, 1], vec![1, 2], vec![0, u16::MAX]] {
        let mut bad = saved.clone();
        bad.tables[0].primary_key_order = order.clone();
        assert!(matches!(bad.save(&path),Err(Error::Schema(s)) if s.contains("primary-key order")));
        assert_eq!(fs::read(&path).unwrap(), contents);
        let mut json: serde_json::Value = serde_json::from_slice(&contents).unwrap();
        json["schema_history"][0]["tables"][0]["primary_key_order"] = serde_json::json!(order);
        fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();
        assert!(
            matches!(State::read(&path),Err(Error::Schema(s)) if s.contains("primary-key order"))
        );
        let broken = fs::read(&path).unwrap();
        assert!(matches!(saved.save(&path), Err(Error::Schema(_))));
        assert_eq!(fs::read(&path).unwrap(), broken);
        fs::write(&path, &contents).unwrap();
    }
    fs::remove_file(path).unwrap();
}

fn from_disk(path: &std::path::Path) -> Processor {
    Processor::new(
        State::read(path).unwrap(),
        Some(path.to_owned()),
        1 << 20,
        Default::default(),
        None,
        mysql_canal::config::RowImageMode::Minimal,
    )
    .unwrap()
}

#[test]
fn transaction_boundaries_must_advance_before_acknowledgement() {
    let dir = temporary("positions");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("checkpoint");
    for mode in ["plain", "tracking", "history"] {
        let initial = state();
        if mode == "history" {
            fs::write(
                &path,
                serde_json::to_vec(
                    &serde_json::json!({"checkpoint":initial,"schema_history":[initial]}),
                )
                .unwrap(),
            )
            .unwrap();
        } else {
            fs::write(&path, serde_json::to_vec(&initial).unwrap()).unwrap();
        }
        let original = fs::read(&path).unwrap();
        for (kind, body) in [
            (XID_EVENT, vec![0; 8]),
            (QUERY_EVENT, query("COMMIT")),
            (QUERY_EVENT, query("ROLLBACK")),
        ] {
            for pos in [0, 99, 250, 300] {
                let mut p = from_disk(&path);
                if mode == "tracking" {
                    p = p.with_ddl_tracking();
                }
                let mut out = vec![];
                start(&mut p, &mut out);
                let result = feed(&mut p, kind, pos, &body, &mut out);
                if pos == 300 {
                    result.unwrap();
                    assert_eq!(out.is_empty(), body == query("ROLLBACK"));
                    assert_eq!(State::read(&path).unwrap().position, 300);
                    fs::write(&path, &original).unwrap();
                } else {
                    assert!(matches!(result, Err(Error::Invalid(_))), "{mode} {pos}");
                    assert!(matches!(
                        feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out),
                        Err(Error::Invalid(_))
                    ));
                    assert!(matches!(p.finish(), Err(Error::Invalid(_))));
                    assert!(out.is_empty());
                    assert_eq!(fs::read(&path).unwrap(), original);
                }
            }
        }
        let mut p = from_disk(&path);
        let mut out = vec![];
        feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
        assert!(matches!(
            feed(&mut p, QUERY_EVENT, 300, &query("ROLLBACK"), &mut out),
            Err(Error::Invalid(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn partial_row_failure_discards_the_whole_group_and_requires_restart() {
    let path = temporary("partial-row");
    state().save(&path).unwrap();
    let original = fs::read(&path).unwrap();
    let mut p = from_disk(&path);
    let mut out = vec![];
    start(&mut p, &mut out);
    let body = rows(1, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 2, 0, 0, 0, 0, 3]);
    assert!(matches!(
        feed(&mut p, DELETE_ROWS_EVENT, 270, &body, &mut out),
        Err(Error::Truncated { .. })
    ));
    let mut parser = mysql_replication::BinlogParser::<mysql_replication::Minimal>::default();
    let mut framing = mysql_replication::FrameDecoder::new();
    let fde = framed(FORMAT_DESCRIPTION_EVENT, 100, &format(), false);
    parser.parse(framing.decode(&fde).unwrap()).unwrap();
    let bytes = framed(XID_EVENT, 300, &[0; 8], false);
    let xid = parser.parse(framing.decode(&bytes).unwrap()).unwrap();
    assert!(matches!(
        p.process_binlog(&xid, &mysql_canal::sink::JsonLinesSink::new(&mut out)),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(p.finish(), Err(Error::Invalid(_))));
    assert!(out.is_empty());
    assert_eq!(fs::read(&path).unwrap(), original);
    fs::remove_file(path).unwrap();
}

#[test]
fn standalone_save_never_replaces_invalid_bytes() {
    let dir = temporary("invalid-state");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("checkpoint");
    for bytes in [
        b"".as_slice(),
        b"{",
        br#"{"unexpected":1}"#,
        br#"{"checkpoint":{},"schema_history":[]}"#,
    ] {
        fs::write(&path, bytes).unwrap();
        assert!(matches!(state().save(&path), Err(Error::Json(_))));
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn checkpoint_aliases_share_a_process_lock_and_preserve_the_link() {
    use std::os::unix::fs::symlink;
    if let Some(path) = std::env::var_os("CDC_CHILD_LOCK_PATH") {
        let lock = StateLock::acquire(std::path::Path::new(&path));
        if std::env::var_os("CDC_CHILD_LOCK_BUSY").is_some() {
            assert!(matches!(lock,Err(Error::Io(e)) if e.kind()==io::ErrorKind::WouldBlock));
        } else {
            lock.unwrap();
        }
        return;
    }
    let dir = temporary("aliases");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("state");
    let alias = dir.join("link");
    symlink("state", dir.join("middle")).unwrap();
    symlink("middle", &alias).unwrap();
    assert!(matches!(state().save(&alias), Err(Error::Io(_))));
    assert!(matches!(StateLock::acquire(&alias), Err(Error::Io(_))));
    state().save(&path).unwrap();
    let mut lock = Some(StateLock::acquire(&path).unwrap());
    for busy in [true, false] {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "checkpoint_aliases_share_a_process_lock_and_preserve_the_link",
        ])
        .env("CDC_CHILD_LOCK_PATH", &alias);
        if busy {
            cmd.env("CDC_CHILD_LOCK_BUSY", "1");
        }
        let output = cmd.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        drop(lock.take());
    }
    let mut next = state();
    next.position = 50;
    next.save(&alias).unwrap();
    assert!(alias.is_symlink() && dir.join("middle").is_symlink());
    assert_eq!(State::read(&path).unwrap(), next);
    symlink("loop", dir.join("loop")).unwrap();
    assert!(matches!(next.save(&dir.join("loop")), Err(Error::Io(_))));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stale_mapping_cannot_deliver_or_ack_the_next_transaction() {
    let path = temporary("stale-id");
    for selected in [true, false] {
        for rollback in [true, false] {
            state().save(&path).unwrap();
            let mut p = from_disk(&path);
            let mut out = vec![];
            let mut meta = basic();
            if !selected {
                meta.table = "excluded".into();
            }
            let row = rows(7, DELETE_ROWS_EVENT, 3, &[1], &[], &[0, 1, 0, 0, 0]);
            feed(&mut p, FORMAT_DESCRIPTION_EVENT, 100, &format(), &mut out).unwrap();
            feed(&mut p, QUERY_EVENT, 150, &query("BEGIN"), &mut out).unwrap();
            feed(
                &mut p,
                TABLE_MAP_EVENT,
                200,
                &table_map(7, &meta, &[3, 15, 3], &[100, 0]),
                &mut out,
            )
            .unwrap();
            feed(&mut p, DELETE_ROWS_EVENT, 250, &row, &mut out).unwrap();
            if rollback {
                feed(&mut p, QUERY_EVENT, 300, &query("ROLLBACK"), &mut out).unwrap();
            } else {
                feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out).unwrap();
            }
            assert_eq!(out.is_empty(), rollback || !selected);
            let saved = fs::read(&path).unwrap();
            assert_eq!(State::read(&path).unwrap().position, 300);
            out.clear();
            feed(&mut p, QUERY_EVENT, 350, &query("BEGIN"), &mut out).unwrap();
            assert!(matches!(
                feed(&mut p, DELETE_ROWS_EVENT, 400, &row, &mut out),
                Err(Error::MissingTable(7))
            ));
            assert!(matches!(
                feed(&mut p, XID_EVENT, 450, &[0; 8], &mut out),
                Err(Error::Invalid(_))
            ));
            assert_eq!(fs::read(&path).unwrap(), saved);
            assert!(out.is_empty());
        }
    }
    fs::remove_file(path).unwrap();
}

#[test]
fn group_metadata_failures_cannot_be_followed_by_a_commit() {
    let path = temporary("group-errors");
    let mut initial = state();
    initial.tables[0].columns[1] = column("payload", "tinyblob", false);
    initial.save(&path).unwrap();
    let bytes = fs::read(&path).unwrap();
    for kind in [
        GTID_EVENT,
        ANONYMOUS_GTID_EVENT,
        GTID_TAGGED_LOG_EVENT,
        TABLE_MAP_EVENT,
    ] {
        let mut p = from_disk(&path);
        let mut out = vec![];
        feed(&mut p, FORMAT_DESCRIPTION_EVENT, 0, &format(), &mut out).unwrap();
        feed(&mut p, ANONYMOUS_GTID_EVENT, 100, &[0; 25], &mut out).unwrap();
        if kind == TABLE_MAP_EVENT {
            feed(&mut p, QUERY_EVENT, 150, &query("BEGIN"), &mut out).unwrap();
            let table = table_map(1, &initial.tables[0], &[3, 252, 3], &[2]);
            assert!(matches!(
                feed(&mut p, kind, 200, &table, &mut out),
                Err(Error::Schema(_))
            ));
        } else {
            assert!(matches!(
                feed(&mut p, kind, 200, &[], &mut out),
                Err(Error::Truncated { .. })
            ));
        }
        assert!(matches!(
            feed(&mut p, XID_EVENT, 300, &[0; 8], &mut out),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(p.finish(), Err(Error::Invalid(_))));
        assert!(out.is_empty());
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    fs::remove_file(path).unwrap();
}

#[test]
fn save_failure_before_rename_requires_restart_even_after_delivery() {
    let dir = temporary("save-error");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("state");
    state().save(&path).unwrap();
    let original = fs::read(&path).unwrap();
    let mut p = from_disk(&path);
    let mut out = vec![];
    start(&mut p, &mut out);
    let moved = dir.with_extension("moved");
    fs::rename(&dir, &moved).unwrap();
    assert!(
        matches!(feed(&mut p,XID_EVENT,300,&[0;8],&mut out),Err(Error::Io(e)) if e.kind()==io::ErrorKind::NotFound)
    );
    fs::rename(&moved, &dir).unwrap();
    assert!(matches!(
        feed(&mut p, XID_EVENT, 350, &[0; 8], &mut out),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(p.finish(), Err(Error::Invalid(_))));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out).unwrap()["pk"]["value"],
        1
    );
    assert_eq!(fs::read(&path).unwrap(), original);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn artificial_controls_preserve_resume_boundary_before_a_standalone_ddl() {
    let path = temporary("artificial");
    let mut initial = state();
    initial.position = 700;
    initial.save(&path).unwrap();
    let original = fs::read(&path).unwrap();
    let mut p = from_disk(&path).with_ddl_tracking();
    let mut out = vec![];
    let rotate = [4u64.to_le_bytes().as_slice(), initial.file.as_bytes()].concat();
    feed(&mut p, ROTATE_EVENT, 0, &rotate, &mut out).unwrap();
    feed(&mut p, FORMAT_DESCRIPTION_EVENT, 0, &format(), &mut out).unwrap();
    feed(&mut p, HEARTBEAT_EVENT, 990, &[], &mut out).unwrap();
    let body = query("ALTER TABLE app.users RENAME COLUMN name TO display_name");
    for pos in [0, 500, 700] {
        assert!(matches!(
            feed(&mut p, QUERY_EVENT, pos, &body, &mut out),
            Err(Error::Invalid(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
    }
    feed(&mut p, ANONYMOUS_GTID_EVENT, 750, &[0; 25], &mut out).unwrap();
    feed(&mut p, QUERY_EVENT, 800, &body, &mut out).unwrap();
    p.finish().unwrap();
    let saved = State::read(&path).unwrap();
    assert_eq!(saved.position, 800);
    assert_eq!(saved.tables[0].columns[1].name, "display_name");
    assert!(out.is_empty());
    fs::remove_file(path).unwrap();
}
