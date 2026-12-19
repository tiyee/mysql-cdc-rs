//! Exercise a single blocking subscription, with no reconnect to hide an idle timeout.
#[allow(dead_code)]
#[path = "../support/mysql_live/mod.rs"]
mod live;

use live::{CapturedOutput, Fixture, expected};
use mysql_canal::{protocol::mysql::event_type as event, sink::JsonLinesSink};
use serde_json::json;
use std::time::{Duration, Instant};

#[test]
#[ignore = "requires a disposable MySQL instance with no other writers"]
fn short_read_timeout_survives_idle_and_delivers_next_commit() {
    let mut fixture = Fixture::new(&[("items", "id INT PRIMARY KEY")]);
    fixture.config.replication.read_timeout_secs = 2;
    let mut stream = fixture.stream(&fixture.initial, false);
    let mut processor = fixture.processor(&fixture.initial);
    let output = CapturedOutput::default();
    let sink = JsonLinesSink::new(output.clone());
    let start = Instant::now();
    let mut inserted = false;
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "missing heartbeat or commit"
        );
        let raw = stream.next_event().unwrap().unwrap();
        processor.process(raw, &sink).unwrap();
        if !inserted {
            assert!(output.is_empty());
            assert_eq!(fixture.saved(), fixture.initial);
            if matches!(
                raw.event_type,
                event::HEARTBEAT_EVENT | event::HEARTBEAT_LOG_EVENT_V2
            ) && start.elapsed() > Duration::from_secs(4)
            {
                fixture.sql("INSERT INTO items VALUES (42)");
                inserted = true;
            }
        } else if raw.event_type == event::XID_EVENT {
            assert_eq!(fixture.saved().position, u64::from(raw.log_pos));
            assert!(fixture.saved().position > fixture.initial.position);
            break;
        }
    }
    processor.finish().unwrap();
    assert_eq!(
        output.changes(),
        [expected(
            &fixture,
            "items",
            "insert",
            json!({"type":"signed","value":42}),
            &["id"],
            None,
            Some(json!({"id":42}))
        )]
    );
}
