//! The serde side of Tarantool's `MessagePack` extension types.
//!
//! `rmp_serde` and `rmpv` agree on one representation for an extension
//! value: a newtype struct named [`MSGPACK_EXT_STRUCT_NAME`] wrapping the
//! pair `(type tag, payload bytes)`. The value types in this module speak
//! that representation, so a `struct` field typed [`Decimal`](super::Decimal)
//! or [`Datetime`](super::Datetime) goes over the wire as the extension the
//! server expects, with no attributes on the field.

use std::fmt;

use rmp_serde::MSGPACK_EXT_STRUCT_NAME;
use serde::Serialize;
use serde::de::{self, DeserializeSeed, Deserializer, SeqAccess, Visitor};
use serde::ser::{SerializeTuple, Serializer};

/// Serialise `payload` as the extension `tag`.
pub(super) fn serialize<S: Serializer>(tag: i8, payload: &[u8], s: S) -> Result<S::Ok, S::Error> {
    struct Payload<'a>(&'a [u8]);

    impl Serialize for Payload<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_bytes(self.0)
        }
    }

    struct Ext<'a> {
        tag: i8,
        payload: &'a [u8],
    }

    impl Serialize for Ext<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let mut pair = s.serialize_tuple(2)?;
            pair.serialize_element(&self.tag)?;
            pair.serialize_element(&Payload(self.payload))?;
            pair.end()
        }
    }

    s.serialize_newtype_struct(MSGPACK_EXT_STRUCT_NAME, &Ext { tag, payload })
}

/// Parse directly inside the byte visitor so neither borrowed nor transient
/// payloads need to be copied into a temporary allocation.
pub(super) fn deserialize_tagged<'de, D: Deserializer<'de>, T, E: fmt::Display>(
    d: D,
    tag: i8,
    what: &'static str,
    parse: fn(&[u8]) -> Result<T, E>,
) -> Result<T, D::Error> {
    d.deserialize_newtype_struct(MSGPACK_EXT_STRUCT_NAME, ExtVisitor { tag, what, parse })
}

struct ExtVisitor<T, E> {
    tag: i8,
    what: &'static str,
    parse: fn(&[u8]) -> Result<T, E>,
}

impl<'de, T, E: fmt::Display> Visitor<'de> for ExtVisitor<T, E> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (MessagePack extension type {})", self.what, self.tag)
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<T, D::Error> {
        d.deserialize_tuple(2, self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<T, A::Error> {
        let tag: i8 = seq.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
        if tag != self.tag {
            return Err(de::Error::invalid_value(de::Unexpected::Signed(i64::from(tag)), &self));
        }
        seq.next_element_seed(Payload(self.parse))?
            .ok_or_else(|| de::Error::invalid_length(1, &self))
    }
}

struct Payload<T, E>(fn(&[u8]) -> Result<T, E>);

impl<'de, T, E: fmt::Display> DeserializeSeed<'de> for Payload<T, E> {
    type Value = T;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<T, D::Error> {
        d.deserialize_bytes(self)
    }
}

impl<'de, T, E: fmt::Display> Visitor<'de> for Payload<T, E> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("extension payload bytes")
    }

    fn visit_bytes<Err: de::Error>(self, bytes: &[u8]) -> Result<T, Err> {
        (self.0)(bytes).map_err(de::Error::custom)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<T, A::Error> {
        // Some formats expose bytes as a sequence. The largest extension is
        // an interval: one count and nine (one-byte id, up to nine-byte int) pairs.
        let mut bytes = [0; super::interval::MAX_PAYLOAD];
        let mut len = 0;
        while let Some(byte) = seq.next_element::<u8>()? {
            *bytes.get_mut(len).ok_or_else(|| de::Error::invalid_length(len + 1, &self))? = byte;
            len += 1;
        }
        self.visit_bytes(&bytes[..len])
    }
}
