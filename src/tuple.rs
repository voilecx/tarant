//! What may stand where the protocol wants an array.
//!
//! Tarantool encodes three things as `MP_ARRAY`: the tuple in a DML request,
//! the key in a lookup, and the argument list of a call. Rust callers should
//! not have to remember that — a single scalar key is `5`, not `(5,)`, and an
//! argument-less call is `()`. The sealed [`Key`] and [`Args`] traits accept
//! exactly the Rust shapes that have one obvious array encoding and reject
//! everything else at compile time.

use rmpv::Value;
use serde::Serialize;

use crate::error::Result;
use crate::types::{Datetime, Decimal, Interval, Uuid};

mod sealed {
    pub trait ArrayLike {
        /// Append this value as a `MessagePack` array.
        fn encode(&self, buf: &mut Vec<u8>) -> crate::error::Result<()>;
    }
}

pub(crate) use sealed::ArrayLike;

/// A lookup key: field values in index order.
///
/// A scalar is a single-field key. Tuples of up to eight fields, arrays,
/// slices and `Vec`s supply the fields in order. `()` and empty sequences
/// encode an empty key, useful for a full scan with `select(())`. Whether
/// empty or partial keys are valid depends on the operation and index.
///
/// A [`Value::Array`] supplies the whole key; any other [`Value`] is one
/// field. Wrap an array in a singleton tuple `(array,)` to send one array
/// field. `Value` is not byte-preserving: strings containing invalid UTF-8
/// can be re-encoded as binary.
///
/// With the `uuid` feature, a standalone `uuid::Uuid` is sent as `MP_UUID`.
/// Inside a tuple, array or other container its own Serde implementation
/// sends binary instead. Use [`Uuid`] there, e.g. `(tenant, Uuid::from(id))`.
///
/// A `Vec<u8>`/`&[u8]` is a key of N integer fields — `serde` encodes
/// bytes as an array — not one `varbinary` field. For that, use
/// [`Value::Binary`] (or a `serde_bytes` wrapper inside a tuple).
///
/// ```
/// # fn takes_key<K: tarant::Key>(_: K) {}
/// takes_key(42u64);                    // single-field key
/// takes_key(("ann", 30u32));           // composite key
/// takes_key(());                       // empty key
/// takes_key(vec![tarant::Value::from(1)]);
/// ```
pub trait Key: ArrayLike {}

/// Arguments of a stored-procedure call, Lua `eval` or SQL statement.
///
/// Same shapes as [`Key`]: `()` for no arguments, a tuple for several, a
/// scalar for one. [`Value::Array`] supplies the entire argument list;
/// `(array,)` passes one array. With the `uuid` feature, only a standalone
/// `uuid::Uuid` is converted to `MP_UUID`; use [`Uuid`] for nested values.
///
/// A plain struct or map is not an argument list. `(options,)` encodes a
/// struct with named fields as a positional array. For a Lua table with
/// string keys, use [`NamedArg`] directly, `(map,)` with a `BTreeMap`,
/// or [`Value::Map`].
///
/// An explicit `nil` is not an absent argument. `Value::Nil` arrives as
/// `box.NULL`, which Lua treats as a *present, truthy* value, so code like
/// `opts or {}` does not take the default. To leave an optional trailing
/// argument out, send a shorter tuple.
pub trait Args: ArrayLike {}

impl<T: ArrayLike + ?Sized> Key for T {}
impl<T: ArrayLike + ?Sized> Args for T {}

/// Pass one argument, encoding structs with named fields as Lua tables.
///
/// Use this directly as the argument list, not inside a tuple. Nested
/// structs also retain their field names. Tuples remain positional.
///
/// ```no_run
/// # async fn example(client: &tarant::Client) -> tarant::Result<()> {
/// use tarant::NamedArg;
///
/// #[derive(serde::Serialize)]
/// struct Options { limit: u32 }
///
/// let args = NamedArg(Options { limit: 5 });
/// let (limit,): (u32,) = client.eval("local opts = ...; return opts.limit", args).await?;
/// assert_eq!(limit, 5);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamedArg<T>(pub T);

impl<T: Serialize> ArrayLike for NamedArg<T> {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        buf.push(0x91);
        rmp_serde::encode::write_named(buf, &self.0).map_err(crate::error::Error::encode)
    }
}

impl ArrayLike for () {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        buf.push(0x90);
        Ok(())
    }
}

macro_rules! scalar_keys {
    ($($ty:ty),* $(,)?) => {$(
        impl ArrayLike for $ty {
            fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
                buf.push(0x91);
                rmp_serde::encode::write(buf, self).map_err(crate::error::Error::encode)
            }
        }
    )*};
}

scalar_keys!(u8, u16, u32, u64, usize, i8, i16, i32, i64, isize, f32, f64, bool, str, String);
scalar_keys!(Decimal, Datetime, Interval, Uuid);

#[cfg(feature = "uuid")]
impl ArrayLike for ::uuid::Uuid {
    /// Sent as `MP_UUID`, which is what a `uuid`-typed index part expects.
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        Uuid::from(*self).encode(buf)
    }
}

impl<T: ArrayLike + ?Sized> ArrayLike for &T {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        (**self).encode(buf)
    }
}

impl ArrayLike for Value {
    /// An array is sent as-is; any other value becomes a single-field key.
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        if !matches!(self, Self::Array(_)) {
            buf.push(0x91);
        }
        rmpv::encode::write_value(buf, self).map_err(crate::error::Error::encode)
    }
}

impl<T: Serialize> ArrayLike for Vec<T> {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        self.as_slice().encode(buf)
    }
}

impl<T: Serialize> ArrayLike for [T] {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        rmp_serde::encode::write(buf, self).map_err(crate::error::Error::encode)
    }
}

impl<T: Serialize, const N: usize> ArrayLike for [T; N] {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        rmp_serde::encode::write(buf, self.as_slice()).map_err(crate::error::Error::encode)
    }
}

macro_rules! tuple_keys {
    ($($name:ident),+) => {
        impl<$($name: Serialize),+> ArrayLike for ($($name,)+) {
            fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
                rmp_serde::encode::write(buf, self).map_err(crate::error::Error::encode)
            }
        }
    };
}

tuple_keys!(A);
tuple_keys!(A, B);
tuple_keys!(A, B, C);
tuple_keys!(A, B, C, D);
tuple_keys!(A, B, C, D, E);
tuple_keys!(A, B, C, D, E, F);
tuple_keys!(A, B, C, D, E, F, G);
tuple_keys!(A, B, C, D, E, F, G, H);

/// Encode any [`ArrayLike`] to a standalone buffer.
pub(crate) fn encode_array<T: ArrayLike + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    value.encode(&mut buf)?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decoded<T: ArrayLike + ?Sized>(value: &T) -> Value {
        let bytes = encode_array(value).unwrap();
        rmpv::decode::read_value(&mut &bytes[..]).unwrap()
    }

    #[test]
    fn scalars_become_one_field_keys() {
        assert_eq!(decoded(&7u64), Value::Array(vec![Value::from(7)]));
        assert_eq!(decoded("ann"), Value::Array(vec![Value::from("ann")]));
        assert_eq!(decoded(&true), Value::Array(vec![Value::from(true)]));
    }

    #[test]
    fn tuples_and_units_are_arrays() {
        assert_eq!(decoded(&()), Value::Array(vec![]));
        assert_eq!(
            decoded(&("ann", 30u32)),
            Value::Array(vec![Value::from("ann"), Value::from(30)])
        );
        assert_eq!(decoded(&[1u8, 2]), Value::Array(vec![Value::from(1), Value::from(2)]));
    }

    #[test]
    fn value_arrays_pass_through_and_scalars_wrap() {
        let arr = Value::Array(vec![Value::from(1)]);
        assert_eq!(decoded(&arr), arr);
        assert_eq!(decoded(&(&arr,)), Value::Array(vec![arr]));
        assert_eq!(decoded(&Value::from("x")), Value::Array(vec![Value::from("x")]));
        assert_eq!(decoded(&Value::Nil), Value::Array(vec![Value::Nil]));
        assert_eq!(decoded(&Value::Array(vec![])), decoded(&()));
    }

    #[test]
    fn named_argument_preserves_struct_fields_without_changing_tuple_encoding() {
        #[derive(Serialize)]
        struct Options {
            limit: u32,
        }

        let options = Options { limit: 5 };
        let table = Value::Map(vec![(Value::from("limit"), Value::from(5))]);
        assert_eq!(decoded(&NamedArg(&options)), Value::Array(vec![table.clone()]));
        assert_eq!(decoded(&table), Value::Array(vec![table]));
        assert_eq!(decoded(&(options,)), Value::Array(vec![Value::Array(vec![Value::from(5)])]));
    }

    #[cfg(feature = "uuid")]
    #[test]
    fn external_uuid_conversion_only_applies_to_scalars() {
        let bytes = [0x42; 16];
        let id = ::uuid::Uuid::from_bytes(bytes);
        let extension = Value::Ext(crate::iproto::ext::UUID, bytes.to_vec());
        assert_eq!(decoded(&id), Value::Array(vec![extension.clone()]));
        assert_eq!(decoded(&(id,)), Value::Array(vec![Value::Binary(bytes.to_vec())]));
        assert_eq!(decoded(&(7, Uuid::from(id))), Value::Array(vec![Value::from(7), extension]));
    }
}
