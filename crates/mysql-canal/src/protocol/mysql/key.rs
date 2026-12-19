//! Primary-key projection and scalar conversion compiled for one TABLE_MAP.
use crate::{
    Error, KeyPart, KeyValue, PrimaryKey, Result, RowValue, TableMeta,
    model::schema::{KeyDecoder, key_decoder},
    protocol::mysql::wire::bit,
};
use std::sync::Arc;

struct Part {
    index: usize,
    name: Arc<str>,
    decoder: KeyDecoder,
}

pub(super) struct KeyPlan {
    parts: Vec<Part>,
    positions: Vec<Option<usize>>,
}

impl KeyPlan {
    pub fn new(meta: &TableMeta) -> Result<Self> {
        let order = meta.validate()?;
        let mut positions = vec![None; meta.columns.len()];
        let mut parts = Vec::with_capacity(order.len());
        for index in order {
            let index = usize::from(index);
            let col = &meta.columns[index];
            positions[index] = Some(parts.len());
            parts.push(Part {
                index,
                name: Arc::from(col.name.as_str()),
                decoder: key_decoder(col)?,
            });
        }
        Ok(Self { parts, positions })
    }

    pub fn len(&self) -> usize {
        self.parts.len()
    }

    pub fn position(&self, index: u16) -> Option<usize> {
        self.positions[usize::from(index)]
    }

    pub fn matches_bitmap(&self, bitmap: &[u8], count: usize) -> bool {
        count == self.len() && self.parts.iter().all(|part| bit(bitmap, part.index))
    }

    fn decode<'a>(
        &self,
        meta: &TableMeta,
        pos: usize,
        value: RowValue<'a>,
    ) -> Result<KeyValue<'a>> {
        let part = &self.parts[pos];
        part.decoder.decode(value, &meta.columns[part.index])
    }

    pub fn complete<'a>(
        &self,
        meta: &TableMeta,
        values: &[Option<RowValue<'a>>],
    ) -> Result<PrimaryKey<'a>> {
        let scalar =
            |pos: usize| self.decode(meta, pos, values[pos].ok_or(Error::MissingPrimaryKey)?);
        if self.len() == 1 {
            return Ok(scalar(0)?.into());
        }
        let mut parts = Vec::with_capacity(self.len());
        for (pos, part) in self.parts.iter().enumerate() {
            parts.push(KeyPart {
                name: Arc::clone(&part.name),
                value: scalar(pos)?,
            });
        }
        Ok(PrimaryKey::Composite(parts))
    }

    /// Preserve absent components and only allocate a second key on an actual change.
    pub fn updated<'a>(
        &self,
        meta: &TableMeta,
        old: &PrimaryKey<'a>,
        values: &[Option<RowValue<'a>>],
    ) -> Result<Option<PrimaryKey<'a>>> {
        let PrimaryKey::Composite(parts) = old else {
            let Some(value) = values[0] else {
                return Ok(None);
            };
            let new = PrimaryKey::from(self.decode(meta, 0, value)?);
            return Ok((new != *old).then_some(new));
        };
        let mut changed = None;
        for (pos, value) in values.iter().enumerate() {
            let Some(value) = value else { continue };
            let new = self.decode(meta, pos, *value)?;
            if new != parts[pos].value {
                changed.get_or_insert_with(|| parts.clone())[pos].value = new;
            }
        }
        Ok(changed.map(PrimaryKey::Composite))
    }
}
