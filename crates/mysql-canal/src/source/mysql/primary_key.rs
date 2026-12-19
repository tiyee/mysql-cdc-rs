//! CDC startup eligibility checks, using the same key rules as row conversion.

use crate::{ColumnMeta, Error, Result, error::invalid, model::schema::key_decoder};
use mysql::{Conn, Params, prelude::Queryable};
use std::collections::HashMap;

type KeyColumn = (
    String,
    String,
    String,
    Option<String>,
    Option<u32>,
    Option<u32>,
);

/// Validate each selected table and return its key in index order.
/// Use bounded batches without sharing metadata across consistency boundaries.
pub(super) fn key_names(
    conn: &mut Conn,
    tables: &[crate::config::WhitelistTable],
) -> Result<Vec<Vec<String>>> {
    if tables.is_empty() {
        return Err(invalid("primary-key check requires at least one table"));
    }
    let mut keys = Vec::with_capacity(tables.len());
    for batch in tables
        .chunk_by(|a, b| a.schema == b.schema)
        .flat_map(|group| group.chunks(128))
    {
        // Keep the schema predicates indexable. The join and Rust map lookup
        // still require exact names even on case-insensitive metadata views.
        let mut params = Vec::with_capacity(batch.len() + 2);
        params.push(batch[0].schema.as_str().into());
        params.push(batch[0].schema.as_str().into());
        for table in batch {
            if table.schema.is_empty() || table.table.is_empty() {
                return Err(invalid(
                    "primary-key check requires a database and table name",
                ));
            }
            params.push(table.table.as_str().into());
        }
        let placeholders = vec!["?"; batch.len()].join(",");
        let sql = format!("SELECT k.TABLE_SCHEMA, k.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE,
            c.COLUMN_TYPE, c.CHARACTER_SET_NAME, c.NUMERIC_PRECISION, c.NUMERIC_SCALE
            FROM information_schema.KEY_COLUMN_USAGE k
            JOIN information_schema.COLUMNS c
            ON c.TABLE_NAME=k.TABLE_NAME AND c.COLUMN_NAME=k.COLUMN_NAME
            AND BINARY c.TABLE_SCHEMA=BINARY k.TABLE_SCHEMA
            AND BINARY c.TABLE_NAME=BINARY k.TABLE_NAME AND BINARY c.COLUMN_NAME=BINARY k.COLUMN_NAME
            WHERE k.TABLE_SCHEMA=? AND c.TABLE_SCHEMA=? AND k.TABLE_NAME IN ({placeholders})
            AND k.CONSTRAINT_NAME='PRIMARY' ORDER BY k.ORDINAL_POSITION");
        let mut by_table: HashMap<(String, String), Vec<KeyColumn>> = HashMap::new();
        for row in conn.exec_iter(sql, Params::Positional(params))? {
            let (schema, table, name, kind, definition, charset, precision, scale) =
                mysql::from_row_opt(row?).map_err(|_| invalid("invalid primary-key metadata"))?;
            by_table
                .entry((schema, table))
                .or_default()
                .push((name, kind, definition, charset, precision, scale));
        }
        for t in batch {
            let columns = by_table
                .get(&(t.schema.clone(), t.table.clone()))
                .map(Vec::as_slice)
                .unwrap_or_default();
            validate_columns(&t.schema, &t.table, columns)?;
            keys.push(columns.iter().map(|c| c.0.clone()).collect());
        }
    }
    Ok(keys)
}

fn validate_columns(schema: &str, table: &str, columns: &[KeyColumn]) -> Result<()> {
    if columns.is_empty() {
        return Err(Error::Unsupported(format!(
            "{schema}.{table} requires a primary key"
        )));
    }
    for column in columns {
        validate_column(schema, table, column)?;
    }
    Ok(())
}

fn validate_column(schema: &str, table: &str, column: &KeyColumn) -> Result<()> {
    let (name, data_type, column_type, charset, precision, scale) = column;
    // Startup needs only the key metadata; historical row decoding uses the
    // complete schema saved at the checkpoint, never this current-server view.
    let key = ColumnMeta {
        name: name.clone(),
        data_type: data_type.clone(),
        column_type: column_type.clone(),
        nullable: false,
        primary_key: true,
        charset: charset.clone(),
        octet_length: None,
        numeric_precision: *precision,
        numeric_scale: *scale,
        datetime_precision: None,
        extra: String::new(),
    };
    key_decoder(&key).map(|_| ()).map_err(|error| match error {
        Error::Unsupported(message) => {
            Error::Unsupported(format!("{schema}.{table}.{name}: {message}"))
        }
        Error::Schema(message) => invalid(format!("{schema}.{table}.{name}: {message}")),
        other => other,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(data_type: &str) -> KeyColumn {
        (
            "id".into(),
            data_type.into(),
            data_type.into(),
            None,
            None,
            None,
        )
    }

    #[test]
    fn requires_a_key_and_checks_every_component() {
        assert!(matches!(validate_columns("app", "users", &[]),
            Err(Error::Unsupported(message)) if message == "app.users requires a primary key"));
        let mut part = column("bigint");
        part.0 = "tenant".into();
        validate_columns("app", "users", &[column("int"), part.clone()]).unwrap();
        part.1 = "float".into();
        assert!(
            matches!(validate_columns("app", "users", &[column("int"), part]),
            Err(Error::Unsupported(message)) if message.contains("app.users.tenant: primary-key type float"))
        );
    }

    #[test]
    fn accepts_integer_decimal_and_supported_text_keys() {
        for data_type in ["tinyint", "smallint", "mediumint", "int", "bigint"] {
            validate_columns("app", "users", &[column(data_type)]).unwrap();
        }
        for (precision, scale) in [(1, 0), (10, 2), (65, 30)] {
            let mut key = column("decimal");
            key.4 = Some(precision);
            key.5 = Some(scale);
            validate_columns("app", "users", &[key]).unwrap();
        }
        for data_type in ["char", "varchar"] {
            for charset in ["utf8", "utf8mb3", "utf8mb4", "ascii", "latin1"] {
                let mut key = column(data_type);
                key.3 = Some(charset.into());
                validate_columns("app", "users", &[key]).unwrap();
            }
        }
    }

    #[test]
    fn rejects_unsupported_types_charsets_and_invalid_decimal_metadata() {
        for data_type in [
            "float",
            "double",
            "binary",
            "varbinary",
            "date",
            "json",
            "enum",
            "bit",
        ] {
            let error = validate_columns("app", "users", &[column(data_type)]).unwrap_err();
            assert!(matches!(error, Error::Unsupported(message)
                if message == format!("app.users.id: primary-key type {data_type}; use integer, DECIMAL, CHAR or VARCHAR")));
        }
        for charset in [None, Some("gbk"), Some("binary")] {
            let mut key = column("varchar");
            key.3 = charset.map(str::to_owned);
            assert!(matches!(validate_columns("app", "users", &[key]),
                Err(Error::Unsupported(message)) if message == format!("app.users.id: primary-key charset {charset:?}")));
        }
        for (precision, scale) in [
            (None, None),
            (Some(0), Some(0)),
            (Some(66), Some(0)),
            (Some(10), Some(11)),
            (Some(65), Some(31)),
        ] {
            let mut key = column("decimal");
            key.4 = precision;
            key.5 = scale;
            assert!(matches!(validate_columns("app", "users", &[key]),
                Err(Error::Invalid(message)) if message == "app.users.id: invalid DECIMAL precision/scale"));
        }
    }
}
