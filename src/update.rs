//! Field-level modifications for `update` and `upsert`.
//!
//! An [`Update`] is an ordered list of operations, each applied to one field
//! of the stored tuple. Fields are addressed the way Tarantool documents them:
//! **1-based**, negative numbers counting from the end, or a JSON path
//! such as `"[3].name"` into a map or nested tuple. `-1` is the last field
//! except for [`Update::insert`], where it means the gap after that field.
//! The client sends `IPROTO_INDEX_BASE = 1` so the numbers on the wire mean
//! what they mean in the manual.

use std::sync::Arc;

use serde::Serialize;

use crate::error::{Error, Result};

/// A field to modify: a 1-based position or a JSON path.
///
/// Built implicitly from `i32` and `&str`, so `update.set(2, v)` and
/// `update.set("[2].name", v)` both read naturally.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FieldRef {
    /// A 1-based field number; negative counts from the end.
    Number(i32),
    /// A JSON path relative to the tuple, e.g. `"[2].name"` or `"data.items[1]"`.
    Path(String),
}

impl From<i32> for FieldRef {
    fn from(n: i32) -> Self {
        Self::Number(n)
    }
}

impl From<u32> for FieldRef {
    /// Saturates at [`i32::MAX`]: a tuple never has that many fields, so a
    /// number this large is a mistake the server will reject anyway.
    fn from(n: u32) -> Self {
        Self::Number(i32::try_from(n).unwrap_or(i32::MAX))
    }
}

impl From<&str> for FieldRef {
    fn from(path: &str) -> Self {
        Self::Path(path.to_owned())
    }
}

impl From<String> for FieldRef {
    fn from(path: String) -> Self {
        Self::Path(path)
    }
}

impl Serialize for FieldRef {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Number(n) => serializer.serialize_i32(*n),
            Self::Path(p) => serializer.serialize_str(p),
        }
    }
}

/// An ordered list of field operations.
///
/// ```
/// use tarant::Update;
///
/// let ops = Update::new()
///     .set(2, "ann")        // field 2 = "ann"
///     .add(3, 1)            // field 3 += 1
///     .delete(4, 1);        // remove one field starting at 4
/// assert_eq!(ops.len(), 3);
/// ```
///
/// Operations are encoded as they are added. At the first serialisation
/// failure, encoding stops and the request returns [`Error::Encode`]
/// without sending a partial update.
#[derive(Debug, Clone)]
#[must_use = "an Update does nothing until passed to `update` or `upsert`"]
pub struct Update {
    ops: Result<Vec<u8>, Arc<rmp_serde::encode::Error>>,
    count: usize,
}

impl Default for Update {
    fn default() -> Self {
        Self::new()
    }
}

impl Update {
    /// No operations yet.
    pub const fn new() -> Self {
        Self { ops: Ok(Vec::new()), count: 0 }
    }

    /// `=`: assign `value` to `field`, extending the tuple if it is the next field.
    pub fn set(self, field: impl Into<FieldRef>, value: impl Serialize) -> Self {
        self.push(|| ("=", field.into(), value))
    }

    /// `+`: add `delta` to a numeric field.
    pub fn add(self, field: impl Into<FieldRef>, delta: impl Serialize) -> Self {
        self.push(|| ("+", field.into(), delta))
    }

    /// `-`: subtract `delta` from a numeric field.
    pub fn sub(self, field: impl Into<FieldRef>, delta: impl Serialize) -> Self {
        self.push(|| ("-", field.into(), delta))
    }

    /// `&`: bitwise AND with `mask` on an unsigned field.
    pub fn bit_and(self, field: impl Into<FieldRef>, mask: u64) -> Self {
        self.push(|| ("&", field.into(), mask))
    }

    /// `|`: bitwise OR with `mask` on an unsigned field.
    pub fn bit_or(self, field: impl Into<FieldRef>, mask: u64) -> Self {
        self.push(|| ("|", field.into(), mask))
    }

    /// `^`: bitwise XOR with `mask` on an unsigned field.
    pub fn bit_xor(self, field: impl Into<FieldRef>, mask: u64) -> Self {
        self.push(|| ("^", field.into(), mask))
    }

    /// `!`: insert `value` at a gap, shifting the following fields right.
    ///
    /// Positive positions insert before the numbered field. Negative
    /// positions count gaps from the end: `-1` appends, `-2` inserts
    /// before the last field.
    pub fn insert(self, field: impl Into<FieldRef>, value: impl Serialize) -> Self {
        self.push(|| ("!", field.into(), value))
    }

    /// `#`: delete `count` fields starting at `field`.
    pub fn delete(self, field: impl Into<FieldRef>, count: u32) -> Self {
        self.push(|| ("#", field.into(), count))
    }

    /// `:`: replace `len` bytes at byte `offset` (1-based) of a string field with `replacement`.
    pub fn splice(
        self,
        field: impl Into<FieldRef>,
        offset: i32,
        len: u32,
        replacement: &str,
    ) -> Self {
        self.push(|| (":", field.into(), offset, len, replacement))
    }

    /// Number of operations successfully encoded before any failure.
    pub const fn len(&self) -> usize {
        self.count
    }

    /// Whether no operations were successfully encoded.
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn push<T: Serialize>(mut self, op: impl FnOnce() -> T) -> Self {
        if let Ok(buf) = &mut self.ops {
            match rmp_serde::encode::write(buf, &op()) {
                Ok(()) => self.count += 1,
                Err(err) => self.ops = Err(Arc::new(err)),
            }
        }
        self
    }

    pub(crate) fn into_ops(self) -> Result<(u32, Vec<u8>)> {
        let bytes = self.ops.map_err(|err| Error::Encode(err))?;
        let count = u32::try_from(self.count)
            .map_err(|_| Error::InvalidInput("too many update operations"))?;
        Ok((count, bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmpv::Value;

    fn ops(update: Update) -> Vec<Value> {
        let (count, bytes) = update.into_ops().unwrap();
        let mut rest = bytes.as_slice();
        let values = (0..count).map(|_| rmpv::decode::read_value(&mut rest).unwrap()).collect();
        assert!(rest.is_empty(), "operations left outside the declared array");
        values
    }

    #[test]
    fn encodes_documented_shapes() {
        let decoded = ops(Update::new().set(2, "B").delete(3, 1).splice(4, 1, 2, "xy"));
        assert_eq!(
            decoded,
            vec![
                Value::Array(vec![Value::from("="), Value::from(2), Value::from("B")]),
                Value::Array(vec![Value::from("#"), Value::from(3), Value::from(1)]),
                Value::Array(vec![
                    Value::from(":"),
                    Value::from(4),
                    Value::from(1),
                    Value::from(2),
                    Value::from("xy")
                ]),
            ]
        );
    }

    #[test]
    fn serialization_stops_at_the_first_error_and_clones_keep_its_source() {
        use std::cell::Cell;

        struct Reject<'a>(&'a Cell<u32>);

        impl Serialize for Reject<'_> {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                self.0.set(self.0.get() + 1);
                Err(serde::ser::Error::custom("rejected value"))
            }
        }

        let attempts = Cell::new(0);
        let update = Update::new().set(2, 7).set(3, Reject(&attempts)).add(4, Reject(&attempts));
        assert_eq!(attempts.get(), 1);
        assert_eq!(update.len(), 1);
        for failed in [update.clone(), update] {
            let Error::Encode(source) = failed.into_ops().unwrap_err() else {
                panic!("expected an encoding error");
            };
            assert!(matches!(
                source.downcast_ref::<rmp_serde::encode::Error>(),
                Some(rmp_serde::encode::Error::Syntax(message)) if message == "rejected value"
            ));
        }
    }

    #[test]
    fn negative_insert_gaps_are_sent_without_rebasing() {
        let decoded = ops(Update::new().insert(-1, "append").insert(-2, "before last"));
        assert_eq!(
            decoded,
            vec![
                Value::Array(vec![Value::from("!"), Value::from(-1), Value::from("append")]),
                Value::Array(vec![Value::from("!"), Value::from(-2), Value::from("before last")]),
            ]
        );
    }

    #[test]
    fn paths_and_negative_fields() {
        let decoded = ops(Update::new().add("[2].hits", 1).set(-1, true));
        assert_eq!(decoded[0][1], Value::from("[2].hits"));
        assert_eq!(decoded[1][1], Value::from(-1));
    }
}
