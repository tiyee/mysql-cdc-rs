use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Metadata is ordered by INFORMATION_SCHEMA.COLUMNS.ORDINAL_POSITION.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnMeta {
    pub name: String,
    pub data_type: String,
    pub column_type: String,
    pub nullable: bool,
    pub primary_key: bool,
    pub charset: Option<String>,
    pub octet_length: Option<u64>,
    pub numeric_precision: Option<u32>,
    pub numeric_scale: Option<u32>,
    pub datetime_precision: Option<u32>,
    pub extra: String,
}

impl ColumnMeta {
    pub(crate) fn is_unsigned(&self) -> bool {
        self.column_type
            .split_ascii_whitespace()
            .any(|part| part.eq_ignore_ascii_case("unsigned"))
    }
}

/// Historical table definition with an explicit key order for composite keys.
///
/// For columns `(order_id, note, tenant_id)` and `PRIMARY KEY (tenant_id, order_id)`,
/// mark both key columns as non-null primary-key members in the source metadata.
///
/// ```
/// use mysql_canal::{ColumnMeta, Result, TableMeta};
///
/// fn orders(columns: Vec<ColumnMeta>) -> Result<TableMeta> {
///     let table = TableMeta {
///         schema: "app".into(),
///         table: "orders".into(),
///         columns,
///         primary_key_order: vec![2, 0],
///     };
///     table.validate()?;
///     Ok(table)
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMeta {
    pub schema: String,
    pub table: String,
    pub columns: Vec<ColumnMeta>,
    /// Absolute zero-based column indices in PRIMARY KEY declaration order.
    /// Only a single-column key can omit its order (including v1 snapshots).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub primary_key_order: Vec<u16>,
}

impl TableMeta {
    /// Checks all key columns and returns their indices in declaration order.
    pub fn validate(&self) -> Result<Vec<u16>> {
        if self.schema.is_empty()
            || self.table.is_empty()
            || self.columns.is_empty()
            || self.columns.len() > 4096
        {
            return Err(Error::Schema(
                "empty table name/columns or more than 4096 columns".into(),
            ));
        }
        let mut names = HashSet::new();
        for col in &self.columns {
            if col.name.is_empty() || !names.insert(&col.name) {
                return Err(Error::Schema("empty or duplicate column name".into()));
            }
            if col.extra.contains("VIRTUAL GENERATED")
                || col.extra.contains("STORED GENERATED")
                || col.extra.contains("INVISIBLE")
            {
                return Err(Error::Unsupported(format!(
                    "{}.{}.{}: generated/invisible columns",
                    self.schema, self.table, col.name
                )));
            }
        }
        let mut members = HashSet::new();
        for (i, column) in self
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.primary_key)
        {
            if column.nullable {
                return Err(Error::Schema(format!(
                    "{}.{}.{}: nullable primary-key column",
                    self.schema, self.table, column.name
                )));
            }
            key_decoder(column)?;
            members.insert(i as u16);
        }
        if members.is_empty() {
            return Err(Error::Schema(format!(
                "{}.{} requires a primary key",
                self.schema, self.table
            )));
        }
        if members.len() == 1 && self.primary_key_order.is_empty() {
            return Ok(members.into_iter().collect());
        }
        if members.len() != self.primary_key_order.len()
            || self
                .primary_key_order
                .iter()
                .any(|index| !members.remove(index))
        {
            return Err(Error::Schema(format!(
                "{}.{} missing or invalid primary-key order",
                self.schema, self.table
            )));
        }
        Ok(self.primary_key_order.clone())
    }
}

pub(crate) enum KeyDecoder {
    Signed,
    Unsigned,
    Decimal,
    Text(for<'a> fn(&'a [u8], &ColumnMeta) -> Result<crate::KeyValue<'a>>),
}
impl KeyDecoder {
    pub fn decode<'a>(
        &self,
        value: crate::RowValue<'a>,
        col: &ColumnMeta,
    ) -> Result<crate::KeyValue<'a>> {
        use crate::{KeyValue, RowValue};
        Ok(match (self, value) {
            (Self::Signed, RowValue::Integer(n)) => KeyValue::Signed(n.signed()),
            (Self::Unsigned, RowValue::Integer(n)) => KeyValue::Unsigned(n.unsigned()),
            (Self::Decimal, RowValue::Decimal(n)) => KeyValue::Decimal(n.to_string()),
            (Self::Text(decode), RowValue::Bytes(bytes)) => return decode(bytes, col),
            (_, RowValue::Null) => return Err(Error::MissingPrimaryKey),
            _ => return Err(Error::Schema("logged primary-key type differs".into())),
        })
    }
}
pub(crate) fn key_decoder(col: &ColumnMeta) -> Result<KeyDecoder> {
    Ok(match col.data_type.as_str() {
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => {
            if col.is_unsigned() {
                KeyDecoder::Unsigned
            } else {
                KeyDecoder::Signed
            }
        }
        "decimal" => {
            if !matches!((col.numeric_precision, col.numeric_scale), (Some(p), Some(s)) if p > 0 && p <= 65 && s <= p && s <= 30)
            {
                return Err(Error::Schema("invalid DECIMAL precision/scale".into()));
            }
            KeyDecoder::Decimal
        }
        "char" | "varchar" => KeyDecoder::Text(match col.charset.as_deref() {
            Some("utf8" | "utf8mb3" | "utf8mb4") => text,
            Some("ascii") => ascii,
            Some("latin1") => latin1,
            other => return Err(Error::Unsupported(format!("primary-key charset {other:?}"))),
        }),
        data_type => {
            return Err(Error::Unsupported(format!(
                "primary-key type {data_type}; use integer, DECIMAL, CHAR or VARCHAR"
            )));
        }
    })
}

fn text<'a>(data: &'a [u8], col: &ColumnMeta) -> Result<crate::KeyValue<'a>> {
    let value = std::str::from_utf8(data)?;
    // SQL CHAR retrieval removes trailing space padding.
    let value = if col.data_type == "char" {
        value.trim_end_matches(' ')
    } else {
        value
    };
    Ok(crate::KeyValue::Text(value.into()))
}
fn ascii<'a>(data: &'a [u8], col: &ColumnMeta) -> Result<crate::KeyValue<'a>> {
    if !data.is_ascii() {
        return Err(crate::error::invalid("non-ASCII primary key"));
    }
    text(data, col)
}
fn latin1<'a>(data: &'a [u8], col: &ColumnMeta) -> Result<crate::KeyValue<'a>> {
    let value = encoding_rs::WINDOWS_1252
        .decode_without_bom_handling_and_without_replacement(data)
        .ok_or_else(|| crate::error::invalid("invalid latin1 primary key"))?;
    Ok(crate::KeyValue::Text(if col.data_type == "char" {
        value.trim_end_matches(' ').to_owned().into()
    } else {
        value
    }))
}
