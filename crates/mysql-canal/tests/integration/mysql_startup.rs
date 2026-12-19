//! Opt-in measurements on an isolated MySQL 8.4 with statement history enabled.
#[allow(dead_code)]
#[path = "../support/mysql_live/mod.rs"]
mod live;

use live::{Fixture, SOURCE_ID};
use mysql::prelude::Queryable;
use mysql_canal::{
    protocol::mysql::version::VersionRegistry,
    source::{MysqlSource, SourcePlugin},
};
use std::time::Instant;

#[test]
#[ignore = "requires disposable MySQL 8.4 with events_statements_history_long enabled"]
fn measure_metadata_queries_and_read_lock() {
    for count in [1, 10, 100] {
        let names: Vec<_> = (0..count).map(|i| format!("bench_{i}")).collect();
        let tables: Vec<_> = names
            .iter()
            .map(|s| (s.as_str(), "id INT PRIMARY KEY, note INT"))
            .collect();
        let mut fixture = Fixture::new(&tables);
        let registry = VersionRegistry::default();
        for phase in ["check", "init", "resume", "reconnect"] {
            for sample in 0..=5 {
                fixture
                    .connection()
                    .query_drop("TRUNCATE TABLE performance_schema.events_statements_history_long")
                    .unwrap();
                let config = &fixture.config;
                let start = Instant::now();
                let mut session = MysqlSource.connect(config, &registry).unwrap();
                match phase {
                    "check" => assert_eq!(session.load_tables(config).unwrap().len(), count),
                    "init" => assert_eq!(
                        session.initialize(SOURCE_ID, config).unwrap().tables.len(),
                        count
                    ),
                    _ => {
                        let state = fixture.saved();
                        let mut stream = session.start(config, &state, phase == "resume").unwrap();
                        assert!(stream.next_event().unwrap().is_some());
                    }
                }
                let us = start.elapsed().as_micros();
                let queries:u64=fixture.connection().query_first("SELECT COUNT(*) FROM performance_schema.events_statements_history_long WHERE EVENT_NAME='statement/com/Execute'").unwrap().unwrap();
                let lock_us:Option<u64>=fixture.connection().query_first("SELECT (MAX(IF(SQL_TEXT='UNLOCK TABLES', TIMER_START, NULL))-MAX(IF(SQL_TEXT='FLUSH TABLES WITH READ LOCK', TIMER_END, NULL))) DIV 1000000 FROM performance_schema.events_statements_history_long").unwrap().unwrap();
                assert!(queries > 0, "enable events_statements_history_long");
                assert_eq!(lock_us.is_some(), phase == "init");
                if sample > 0 {
                    println!(
                        "startup {count} {phase} {queries} {us} {}",
                        lock_us.unwrap_or(0)
                    );
                }
            }
        }
    }
}
