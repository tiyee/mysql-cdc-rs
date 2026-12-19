//! Register application listeners for normalized, committed changes.
use mysql_cdc_rs::canal::{Canal, CommittedTransaction, PrimaryKey, Result, config::AppConfig};
use std::path::Path;

fn main() -> Result<()> {
    let Some(path) = std::env::args().nth(1) else {
        eprintln!("usage: cargo run -p mysql-cdc-rs --example canal_listen -- CONFIG.toml");
        return Ok(());
    };
    let mut canal = Canal::new(AppConfig::read(Path::new(&path))?)?;
    // For continuous consumption, opt in per source with canal.set_reconnect_attempts("east", 3)?.
    // A failure after delivery can replay this transaction. Make side effects idempotent.
    canal.add_handle(|event: CommittedTransaction<'_>| {
        for change in event.changes {
            print!(
                "{} {}.{} {:?} {:?}",
                event.source_id,
                change.table.schema,
                change.table.table,
                change.operation,
                change.changed_names().collect::<Vec<_>>()
            );
            match &change.pk {
                PrimaryKey::Composite(parts) => {
                    for part in parts {
                        print!(" {}={:?}", part.name, part.value);
                    }
                }
                key => print!(" {key:?}"),
            }
            if let Some(previous) = &change.previous_pk {
                print!(" previous_pk={previous:?}");
            }
            println!();
        }
        Ok(())
    });
    canal.run()
}
