use std::fmt;

use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};

use super::{Column, Exec};
use crate::error::{Error, Result};
use crate::iproto::sql;

// These maps use integer keys, not serde's string field identifiers.
macro_rules! sql_map {
    ($ty:ty, $map:ident, $body:block) => {
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct Fields;
                impl<'de> Visitor<'de> for Fields {
                    type Value = $ty;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str("an SQL field map")
                    }
                    fn visit_map<M: MapAccess<'de>>(self, mut $map: M) -> Result<Self::Value, M::Error> $body
                }
                deserializer.deserialize_map(Fields)
            }
        }
    };
}

fn read_once<'de, M: MapAccess<'de>, T: Deserialize<'de>>(
    map: &mut M,
    slot: &mut Option<T>,
) -> Result<(), M::Error> {
    if slot.is_some() {
        return Err(de::Error::custom("duplicate SQL field"));
    }
    *slot = Some(map.next_value()?);
    Ok(())
}

sql_map!(Exec, map, {
    let mut count = None;
    let mut ids = None;
    while let Some(key) = map.next_key::<u8>()? {
        match key {
            sql::INFO_ROW_COUNT => read_once(&mut map, &mut count)?,
            sql::INFO_AUTOINCREMENT_IDS => read_once(&mut map, &mut ids)?,
            _ => {
                map.next_value::<IgnoredAny>()?;
            }
        }
    }
    Ok(Exec {
        row_count: count.ok_or_else(|| de::Error::missing_field("row_count"))?,
        autoincrement_ids: ids.unwrap_or_default(),
    })
});

sql_map!(Column, map, {
    let mut name: Option<String> = None;
    let mut type_name = None;
    let mut collation = None;
    let mut nullable = None;
    let mut autoincrement = None;
    let mut span: Option<Option<String>> = None;
    while let Some(key) = map.next_key::<u8>()? {
        match key {
            sql::FIELD_NAME => read_once(&mut map, &mut name)?,
            sql::FIELD_TYPE => read_once(&mut map, &mut type_name)?,
            sql::FIELD_COLL => read_once(&mut map, &mut collation)?,
            sql::FIELD_IS_NULLABLE => read_once(&mut map, &mut nullable)?,
            sql::FIELD_IS_AUTOINCREMENT => read_once(&mut map, &mut autoincrement)?,
            sql::FIELD_SPAN => read_once(&mut map, &mut span)?,
            _ => {
                map.next_value::<IgnoredAny>()?;
            }
        }
    }
    let name = name.ok_or_else(|| de::Error::missing_field("name"))?;
    Ok(Column {
        span: span.map(|text| text.unwrap_or_else(|| name.clone())),
        name,
        type_name: type_name.ok_or_else(|| de::Error::missing_field("type"))?,
        collation,
        nullable,
        autoincrement,
    })
});

pub(super) fn validate_bind(mut bytes: &[u8], parameters: &[Column]) -> Result<()> {
    let len = rmp::decode::read_array_len(&mut bytes).map_err(Error::encode)? as usize;
    if len > parameters.len() {
        return Err(Error::InvalidInput("too many SQL parameters"));
    }
    let mut assigned = Vec::new();
    for position in 0..len {
        let slot = if matches!(bytes.first(), Some(0x80..=0x8f | 0xde | 0xdf)) {
            if rmp::decode::read_map_len(&mut bytes).map_err(Error::encode)? != 1 {
                return Err(Error::InvalidInput("expected a single named SQL parameter"));
            }
            let (name, rest) = rmp::decode::read_str_from_slice(bytes)
                .map_err(|_| Error::InvalidInput("expected an SQL parameter name"))?;
            bytes = rest;
            let index = parameters
                .iter()
                .position(|p| p.name == name)
                .ok_or(Error::InvalidInput("unknown SQL parameter"))?;
            if assigned.is_empty() {
                assigned.resize(parameters.len(), false);
                assigned[..position].fill(true);
            }
            index
        } else {
            position
        };
        if !assigned.is_empty() && std::mem::replace(&mut assigned[slot], true) {
            return Err(Error::InvalidInput("multiple values for one SQL parameter"));
        }
        bytes = &bytes[crate::msgpack::value_len(bytes)?..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::Named;
    use crate::tuple::encode_array;

    #[test]
    fn signed_effects_reject_corrupt_ids() {
        let info: Exec = rmp_serde::from_slice(&[0x82, 0, 2, 1, 0x92, 0xff, 0xfe]).unwrap();
        assert_eq!(info.autoincrement_ids, [-1, -2]);
        assert!(rmp_serde::from_slice::<Exec>(&[0x82, 0, 1, 1, 0x91, 0xc0]).is_err());
        assert!(rmp_serde::from_slice::<Exec>(&[0x82, 0, 1, 0, 2]).is_err());
    }

    #[test]
    fn nil_span_refers_to_name_even_when_sent_first() {
        let column: Column =
            rmp_serde::from_slice(&[0x83, 5, 0xc0, 0, 0xa1, b'x', 1, 0xa1, b'y']).unwrap();
        assert_eq!(column.span.as_deref(), Some("x"));
        assert!(rmp_serde::from_slice::<Column>(&[0x81, 0, 0xa1, b'x']).is_err());
    }

    #[test]
    fn plain_slots_are_absolute() {
        let parameters = ["?", ":x"].map(|name| Column { name: name.into(), ..Column::default() });
        let x = Named("x", 7);
        validate_bind(&encode_array(&(9, x)).unwrap(), &parameters).unwrap();
        for bytes in [encode_array(&(x, 9)).unwrap(), encode_array(&(x, x)).unwrap()] {
            assert!(matches!(validate_bind(&bytes, &parameters), Err(Error::InvalidInput(_))));
        }
    }
}
