//! Compact synthetic transactions with a fixed schema and increasing DDL history.
#[path = "../tests/support/mod.rs"]
mod common;
use common::*;
use mysql_canal::{
    config::RowImageMode,
    engine::{Processor, checkpoint::State},
    protocol::mysql::file::EventView,
    sink::JsonLinesSink,
};
use std::{fs, hint::black_box, io, time::Instant};

fn measure(label: &str, count: usize, mut run: impl FnMut()) {
    run();
    let mut samples: Vec<_> = (0..40)
        .map(|_| {
            let start = Instant::now();
            run();
            start.elapsed().as_micros()
        })
        .collect();
    samples.sort_unstable();
    println!(
        "history={count} {label} median_us={} p95_us={}",
        (samples[19] + samples[20]) / 2,
        samples[37]
    );
}

fn main() {
    let dir = std::env::temp_dir().join(format!("mysql-canal-checkpoint-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let path = dir.join("state.json");
    for count in [1, 100, 1000] {
        let mut checkpoint = state();
        let mut history = Vec::new();
        for i in 0..count {
            checkpoint.position = 100 + i as u64;
            checkpoint.tables[0].columns[1].name = format!("name_{i}");
            history.push(checkpoint.clone());
        }
        #[derive(serde::Serialize)]
        struct Snapshot<'a> {
            checkpoint: &'a State,
            schema_history: &'a [State],
        }
        let snapshot = Snapshot {
            checkpoint: &checkpoint,
            schema_history: &history,
        };
        fs::write(&path, serde_json::to_vec_pretty(&snapshot).unwrap()).unwrap();
        let open = || {
            Processor::new(
                State::read(&path).unwrap(),
                Some(path.clone()),
                1 << 20,
                Default::default(),
                None,
                RowImageMode::Minimal,
            )
            .unwrap()
            .with_ddl_tracking()
        };
        let first = Instant::now();
        let mut p = open();
        println!(
            "history={count} initial_open_us={}",
            first.elapsed().as_micros()
        );
        let sink = JsonLinesSink::new(io::sink());
        let mut pos = checkpoint.position as u32;
        let mut feed = |event_type, data: &[u8]| {
            pos += 1;
            p.process(
                EventView {
                    event_type,
                    log_pos: pos,
                    flags: 0,
                    data,
                },
                &sink,
            )
            .unwrap();
        };
        feed(FORMAT_DESCRIPTION_EVENT, &format());
        let begin = query("BEGIN");
        measure("commit", count, || {
            feed(QUERY_EVENT, &begin);
            feed(XID_EVENT, &[0; 8]);
        });
        println!(
            "history={count} bytes={}",
            fs::metadata(&path).unwrap().len()
        );
        measure("reopen", count, || {
            black_box(open());
        });
        measure("read_checkpoint", count, || {
            black_box(State::read(&path).unwrap());
        });
        let mut buffer = Vec::new();
        measure("serialize_compact", count, || {
            buffer.clear();
            serde_json::to_writer(&mut buffer, black_box(&snapshot)).unwrap();
            black_box(&buffer);
        });
        measure("serialize_pretty", count, || {
            buffer.clear();
            serde_json::to_writer_pretty(&mut buffer, black_box(&snapshot)).unwrap();
            black_box(&buffer);
        });
    }
    fs::remove_dir_all(dir).unwrap();
}
