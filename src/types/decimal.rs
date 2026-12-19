//! Tarantool's `decimal` field type: up to 76 significant digits, exact.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::ext;
use crate::iproto::ext::DECIMAL;

const PRECISION: u8 = 76;
// At most 76 significant digits, plus sign, `e`, exponent sign and seven digits.
const MAX_TEXT: usize = Decimal::MAX_DIGITS + 10;
// A scale fits in five bytes, then two digits per byte and a sign nibble.
const MAX_BCD: usize = Decimal::MAX_DIGITS / 2 + 1;
const MAX_PAYLOAD: usize = 5 + MAX_BCD;

/// An exact decimal number, as Tarantool stores it.
///
/// Holds up to [`MAX_DIGITS`](Self::MAX_DIGITS) significant digits and a
/// scale, so money and measurements survive the round trip untouched. Parse
/// one from a string, or convert from an integer; with the `rust_decimal`
/// feature, from a `rust_decimal::Decimal` too.
///
/// ```
/// use tarant::Decimal;
///
/// let price: Decimal = "19.99".parse().unwrap();
/// assert_eq!(price.to_string(), "19.99");
/// assert_eq!(price.scale(), 2);
/// assert_eq!(price, "19.990".parse().unwrap()); // compares by value
/// ```
///
/// Comparison and hashing are numeric: `1.0` equals `1.00`. Display preserves
/// fractional zeros and uses exponent notation for unusually large scales or
/// integers wider than 76 digits. Parsing that text gives the same value.
#[derive(Clone)]
pub struct Decimal {
    negative: bool,
    scale: i32,
    /// Significant digits, most significant first, each `0..=9`, no leading
    /// zeros. Zero is the single digit `0`, never negative.
    digits: Vec<u8>,
}

impl Decimal {
    /// The most significant digits Tarantool 3.5 accepts.
    pub const MAX_DIGITS: usize = PRECISION as usize;

    /// The largest adjusted exponent (`exponent + digits − 1`) the server
    /// accepts, from its decNumber limits. `1e999999` parses, `1e1000000`
    /// does not.
    pub const MAX_EXPONENT: i32 = 999_999;

    // Subnormals can use one more place for every unused significant digit.
    const MAX_SCALE: i32 = Self::MAX_EXPONENT + PRECISION as i32 - 1;

    /// The number zero.
    pub fn zero() -> Self {
        Self { negative: false, scale: 0, digits: vec![0] }
    }

    /// `mantissa × 10^(-scale)`, e.g. `from_parts(1999, 2)` is `19.99`.
    ///
    /// A negative scale is allowed and means trailing zeros: `from_parts(5, -3)`
    /// is `5000`.
    ///
    /// # Errors
    ///
    /// Returns [`DecimalError`] if the adjusted exponent exceeds `999999`
    /// or the scale exceeds `1000074` (including subnormal numbers).
    pub fn from_parts(mantissa: i128, scale: i32) -> Result<Self, DecimalError> {
        Self::assemble(mantissa < 0, scale, Self::integer_digits(mantissa.unsigned_abs()))
    }

    fn integer_digits(value: u128) -> Vec<u8> {
        let mut digits = value.to_string().into_bytes();
        for digit in &mut digits {
            *digit -= b'0';
        }
        digits
    }

    /// The number of digits after the decimal point (negative for trailing zeros).
    pub const fn scale(&self) -> i32 {
        self.scale
    }

    /// The number of significant digits.
    pub fn precision(&self) -> usize {
        self.digits.len()
    }

    /// Whether the value is below zero.
    pub const fn is_negative(&self) -> bool {
        self.negative
    }

    /// Whether the value is exactly zero.
    pub fn is_zero(&self) -> bool {
        self.digits == [0]
    }

    /// The significant digits as an integer: the value is `mantissa() × 10^(-scale())`.
    ///
    /// Returns an error when the value does not fit in an `i128`.
    ///
    /// # Errors
    ///
    /// Returns [`DecimalError`] when the significant digits overflow `i128`.
    pub fn mantissa(&self) -> Result<i128, DecimalError> {
        // Accumulating with the final sign also covers i128::MIN, whose
        // magnitude cannot be represented as a positive i128.
        let mut mantissa = 0i128;
        for &digit in &self.digits {
            let digit = i128::from(digit);
            mantissa = mantissa
                .checked_mul(10)
                .and_then(|value| value.checked_add(if self.negative { -digit } else { digit }))
                .ok_or(DecimalError("mantissa does not fit in i128"))?;
        }
        Ok(mantissa)
    }

    /// The nearest `f64`. Lossy for more than 15–17 significant digits.
    /// Extreme values may round to signed zero or infinity.
    ///
    /// # Panics
    ///
    /// Only if the internal decimal formatter produces invalid numeric text.
    pub fn to_f64(&self) -> f64 {
        self.text(&mut [0; MAX_TEXT]).parse().expect("decimal text is valid floating-point input")
    }

    /// Build a number from significant digits with no leading zeros.
    fn assemble(negative: bool, scale: i32, digits: Vec<u8>) -> Result<Self, DecimalError> {
        if digits.len() > Self::MAX_DIGITS {
            return Err(DecimalError("more than 76 significant digits"));
        }
        // decimal_unpack reduces the precision below emin by the distance
        // from emin. Cancelling the digit count gives a fixed scale limit.
        let precision = i32::try_from(digits.len()).expect("at most 76 digits");
        if scale > Self::MAX_SCALE || scale < precision - 1 - Self::MAX_EXPONENT {
            return Err(DecimalError("exponent out of range"));
        }
        if digits == [0] {
            return Ok(Self { negative: false, scale: scale.max(0), digits });
        }
        Ok(Self { negative, scale, digits })
    }

    /// Both fixed and exponent notation fit the same small stack buffer.
    fn text<'a>(&self, out: &'a mut [u8; MAX_TEXT]) -> &'a str {
        use std::io::Write as _;
        let mut pos = usize::from(self.negative);
        if self.negative {
            out[0] = b'-';
        }
        let scale = self.scale.unsigned_abs() as usize;
        let exponential = scale > Self::MAX_DIGITS
            || (self.scale < 0 && self.digits.len() + scale > Self::MAX_DIGITS);
        let mut point = None;
        if self.scale > 0 && !exponential {
            if scale >= self.digits.len() {
                out[pos..pos + 2].copy_from_slice(b"0.");
                pos += 2;
                let zeros = scale - self.digits.len();
                out[pos..pos + zeros].fill(b'0');
                pos += zeros;
            } else {
                point = Some(self.digits.len() - scale);
            }
        }
        for (index, digit) in self.digits.iter().enumerate() {
            if point == Some(index) {
                out[pos] = b'.';
                pos += 1;
            }
            out[pos] = b'0' + digit;
            pos += 1;
        }
        if exponential {
            let mut tail = &mut out[pos..];
            write!(tail, "e{}", -self.scale).expect("space for a signed seven-digit exponent");
            pos = MAX_TEXT - tail.len();
        } else if self.scale < 0 {
            out[pos..pos + scale].fill(b'0');
            pos += scale;
        }
        std::str::from_utf8(&out[..pos]).expect("ASCII decimal text")
    }

    /// The `(negative, scale, digits)` with trailing zeros folded into the scale.
    fn canonical(&self) -> (bool, i64, &[u8]) {
        if self.is_zero() {
            return (false, 0, &self.digits);
        }
        let trailing = self.digits.iter().rev().take_while(|&&d| d == 0).count();
        let kept = &self.digits[..self.digits.len() - trailing];
        let scale = i64::from(self.scale) - i64::try_from(trailing).unwrap_or(i64::MAX);
        (self.negative, scale, kept)
    }

    /// Digits before the decimal point, as a signed count (negative when the
    /// value is below `0.1` and needs leading zeros after the point).
    fn integer_len(&self) -> i64 {
        i64::try_from(self.digits.len()).unwrap_or(i64::MAX) - i64::from(self.scale)
    }

    fn cmp_magnitude(&self, other: &Self) -> Ordering {
        match self.integer_len().cmp(&other.integer_len()) {
            Ordering::Equal => {}
            ordering => return ordering,
        }
        let width = self.digits.len().max(other.digits.len());
        let a = self.digits.iter().copied().chain(std::iter::repeat(0)).take(width);
        let b = other.digits.iter().copied().chain(std::iter::repeat(0)).take(width);
        a.cmp(b)
    }

    /// The `MP_DECIMAL` payload: the scale, then packed BCD digits and a sign nibble.
    fn payload<'a>(&self, out: &'a mut [u8; MAX_PAYLOAD]) -> &'a [u8] {
        let mut cursor = &mut out[..];
        rmp::encode::write_sint(&mut cursor, i64::from(self.scale)).expect("space for i32 scale");
        let mut pos = MAX_PAYLOAD - cursor.len();
        let (&last, mut digits) = self.digits.split_last().expect("at least one digit");
        if digits.len() % 2 == 1 {
            out[pos] = digits[0];
            pos += 1;
            digits = &digits[1..];
        }
        for pair in digits.chunks_exact(2) {
            out[pos] = (pair[0] << 4) | pair[1];
            pos += 1;
        }
        out[pos] = (last << 4) | if self.negative { 0x0d } else { 0x0c };
        &out[..=pos]
    }

    /// Decode an `MP_DECIMAL` payload.
    fn from_payload(payload: &[u8]) -> Result<Self, DecimalError> {
        let mut cursor = payload;
        let scale: i32 = rmp::decode::read_int(&mut cursor)
            .map_err(|_| DecimalError("payload does not start with an i32 scale"))?;
        if cursor.len() > MAX_BCD {
            return Err(DecimalError("packed decimal exceeds 76 digits"));
        }
        let (&last, pairs) = cursor.split_last().ok_or(DecimalError("missing digits"))?;
        let negative = match last & 0x0f {
            0x0a | 0x0c | 0x0e | 0x0f => false,
            0x0b | 0x0d => true,
            _ => return Err(DecimalError("payload has no sign nibble")),
        };
        let mut digits = Vec::with_capacity(cursor.len() * 2 - 1);
        for digit in pairs.iter().flat_map(|&byte| [byte >> 4, byte & 0x0f]).chain([last >> 4]) {
            if digit > 9 {
                return Err(DecimalError("payload has a non-decimal digit"));
            }
            if !digits.is_empty() || digit != 0 {
                digits.push(digit);
            }
        }
        if digits.is_empty() {
            digits.push(0);
        }
        Self::assemble(negative, scale, digits)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.text(&mut [0; MAX_TEXT]))
    }
}

impl fmt::Debug for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Decimal({self})")
    }
}

impl FromStr for Decimal {
    type Err = DecimalError;

    /// Accepts `[+-]digits[.digits][e[+-]digits]`.
    fn from_str(s: &str) -> Result<Self, DecimalError> {
        let (negative, rest) = match s.as_bytes().first() {
            Some(b'-') => (true, &s[1..]),
            Some(b'+') => (false, &s[1..]),
            _ => (false, s),
        };
        let (number, exponent) = match rest.find(['e', 'E']) {
            Some(at) => (&rest[..at], Some(&rest[at + 1..])),
            None => (rest, None),
        };
        let exponent: i32 = match exponent {
            Some(text) => text.parse().map_err(|_| DecimalError("bad exponent"))?,
            None => 0,
        };
        let (int, frac) = number.split_once('.').unwrap_or((number, ""));
        if int.is_empty() && frac.is_empty() {
            return Err(DecimalError("no digits"));
        }
        let mut digits = Vec::with_capacity((int.len() + frac.len()).min(Self::MAX_DIGITS));
        for byte in int.bytes().chain(frac.bytes()).skip_while(|&b| b == b'0') {
            if !byte.is_ascii_digit() {
                return Err(DecimalError("not a decimal number"));
            }
            if digits.len() == Self::MAX_DIGITS {
                return Err(DecimalError("more than 76 significant digits"));
            }
            digits.push(byte - b'0');
        }
        if digits.is_empty() {
            digits.push(0);
        }
        let scale = i32::try_from(frac.len())
            .ok()
            .and_then(|s| s.checked_sub(exponent))
            .ok_or(DecimalError("scale out of range"))?;
        Self::assemble(negative, scale, digits)
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.canonical() == other.canonical()
    }
}

impl Eq for Decimal {}

impl Hash for Decimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical().hash(state);
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.is_zero(), other.is_zero()) {
            (true, true) => return Ordering::Equal,
            (true, false) => {
                return if other.negative { Ordering::Greater } else { Ordering::Less };
            }
            (false, true) => return if self.negative { Ordering::Less } else { Ordering::Greater },
            (false, false) => {}
        }
        match (self.negative, other.negative) {
            (false, true) => Ordering::Greater,
            (true, false) => Ordering::Less,
            (false, false) => self.cmp_magnitude(other),
            (true, true) => other.cmp_magnitude(self),
        }
    }
}

macro_rules! from_ints {
    ($($ty:ty),*) => {$(
        impl From<$ty> for Decimal {
            fn from(value: $ty) -> Self {
                Self::from_parts(i128::from(value), 0).expect("at most 20 digits")
            }
        }
    )*};
}

from_ints!(i8, i16, i32, i64, u8, u16, u32, u64);

impl TryFrom<i128> for Decimal {
    type Error = DecimalError;

    fn try_from(value: i128) -> Result<Self, DecimalError> {
        Self::from_parts(value, 0)
    }
}

impl TryFrom<u128> for Decimal {
    type Error = DecimalError;

    fn try_from(value: u128) -> Result<Self, DecimalError> {
        Self::assemble(false, 0, Self::integer_digits(value))
    }
}

impl Serialize for Decimal {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        ext::serialize(DECIMAL, self.payload(&mut [0; MAX_PAYLOAD]), s)
    }
}

impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        ext::deserialize_tagged(d, DECIMAL, "a decimal", Self::from_payload)
    }
}

impl From<Decimal> for rmpv::Value {
    fn from(value: Decimal) -> Self {
        Self::Ext(DECIMAL, value.payload(&mut [0; MAX_PAYLOAD]).to_vec())
    }
}

impl TryFrom<&rmpv::Value> for Decimal {
    type Error = DecimalError;

    fn try_from(value: &rmpv::Value) -> Result<Self, DecimalError> {
        match value {
            rmpv::Value::Ext(DECIMAL, payload) => Self::from_payload(payload),
            _ => Err(DecimalError("not an MP_DECIMAL value")),
        }
    }
}

#[cfg(feature = "rust_decimal")]
impl From<rust_decimal::Decimal> for Decimal {
    fn from(value: rust_decimal::Decimal) -> Self {
        Self::from_parts(value.mantissa(), i32::try_from(value.scale()).unwrap_or(i32::MAX))
            .expect("rust_decimal holds at most 29 digits")
    }
}

#[cfg(feature = "rust_decimal")]
impl TryFrom<Decimal> for rust_decimal::Decimal {
    type Error = DecimalError;

    /// Exact conversion. Keeps the fractional scale where possible, removing
    /// only redundant zeros to fit the 96-bit mantissa and scale `0..=28`.
    fn try_from(mut value: Decimal) -> Result<Self, DecimalError> {
        const RANGE: DecimalError = DecimalError("does not fit in a rust_decimal::Decimal");
        if value.is_zero() {
            value.scale = value.scale.min(28);
        }
        while value.scale > 0
            && (value.scale > 28 || value.digits.len() > 29)
            && value.digits.last() == Some(&0)
        {
            value.digits.pop();
            value.scale -= 1;
        }
        if !(-28..=28).contains(&value.scale) || value.digits.len() > 29 {
            return Err(RANGE);
        }
        let mut mantissa = value.mantissa()?;
        if value.scale < 0 {
            mantissa =
                mantissa.checked_mul(10_i128.pow(value.scale.unsigned_abs())).ok_or(RANGE)?;
            value.scale = 0;
        } else if value.scale > 0 && mantissa.unsigned_abs() >= 1 << 96 && mantissa % 10 == 0 {
            // A 29-digit mantissa may still just exceed 96 bits.
            mantissa /= 10;
            value.scale -= 1;
        }
        Self::try_from_i128_with_scale(mantissa, value.scale.unsigned_abs()).map_err(|_| RANGE)
    }
}

/// Why a string or payload could not become a [`Decimal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalError(&'static str);

impl fmt::Display for DecimalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid decimal: {}", self.0)
    }
}

impl std::error::Error for DecimalError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_documented_encodings() {
        // -12.34 → d6 01 | 02 01 23 4d (fixext 4, scale 2, digits 1 2 3 4, minus).
        let value: Decimal = "-12.34".parse().unwrap();
        assert_eq!(value.payload(&mut [0; MAX_PAYLOAD]), [0x02, 0x01, 0x23, 0x4d]);
        assert_eq!(rmp_serde::to_vec(&value).unwrap(), [0xd6, 0x01, 0x02, 0x01, 0x23, 0x4d]);
        // 0.000000000000000000000000000000000010 → c7 03 01 | 24 01 0c.
        let tiny: Decimal = "0.000000000000000000000000000000000010".parse().unwrap();
        assert_eq!(tiny.payload(&mut [0; MAX_PAYLOAD]), [0x24, 0x01, 0x0c]);
        assert_eq!(rmp_serde::to_vec(&tiny).unwrap(), [0xc7, 0x03, 0x01, 0x24, 0x01, 0x0c]);
    }

    #[test]
    fn round_trips_through_serde_and_value() {
        for text in
            ["0", "1", "-1", "19.99", "-0.5", "123456789012345678901234567890.12345678", "5000"]
        {
            let value: Decimal = text.parse().unwrap();
            let bytes = rmp_serde::to_vec(&value).unwrap();
            let back: Decimal = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(back, value, "{text}");
            assert_eq!(back.to_string(), text, "{text}");
            let via_value = Decimal::try_from(&rmpv::Value::from(value.clone())).unwrap();
            assert_eq!(via_value, value);
        }
    }

    #[test]
    fn displays_with_the_scale_it_was_given() {
        assert_eq!(Decimal::from_parts(1999, 2).unwrap().to_string(), "19.99");
        assert_eq!(Decimal::from_parts(5, -3).unwrap().to_string(), "5000");
        assert_eq!(Decimal::from_parts(7, 3).unwrap().to_string(), "0.007");
        assert_eq!("1.50".parse::<Decimal>().unwrap().to_string(), "1.50");
        assert_eq!("1e3".parse::<Decimal>().unwrap().to_string(), "1000");
        assert_eq!("-0".parse::<Decimal>().unwrap().to_string(), "0");
        assert_eq!(Decimal::from(-42i64).to_string(), "-42");
    }

    #[test]
    fn zero_keeps_a_positive_scale() {
        let zero: Decimal = "0.00".parse().unwrap();
        assert_eq!(zero.scale(), 2);
        assert_eq!(zero.to_string(), "0.00");
        assert!(zero.is_zero());
        assert!(!zero.is_negative());
        // Still numerically equal, hash-equal and ordered-equal to "0".
        let plain: Decimal = "0".parse().unwrap();
        assert_eq!(zero, plain);
        assert_eq!(zero.cmp(&plain), Ordering::Equal);
        assert_eq!(
            {
                let mut a = std::collections::hash_map::DefaultHasher::new();
                zero.hash(&mut a);
                a.finish()
            },
            {
                let mut b = std::collections::hash_map::DefaultHasher::new();
                plain.hash(&mut b);
                b.finish()
            }
        );
        // A negative or absent scale on zero normalises to 0.
        assert_eq!(Decimal::from_parts(0, -5).unwrap().scale(), 0);
        assert_eq!("-0.00".parse::<Decimal>().unwrap().to_string(), "0.00");
        // And the payload round-trips.
        assert_eq!(zero.payload(&mut [0; MAX_PAYLOAD]), [0x02, 0x0c]);
        assert_eq!(Decimal::from_payload(&[0x02, 0x0c]).unwrap(), zero);
    }

    #[test]
    fn bounds_the_adjusted_exponent_like_the_server() {
        assert_eq!("1e999999".parse::<Decimal>().unwrap().scale(), -999_999);
        assert!("1e1000000".parse::<Decimal>().is_err());
        assert!("1e2147483647".parse::<Decimal>().is_err());
        assert!("1e-1000100".parse::<Decimal>().is_err());
        assert!("0e-1000075".parse::<Decimal>().is_err());
        // From a payload too: scale -2_000_000 on a non-zero mantissa.
        let mut payload = Vec::new();
        rmp::encode::write_sint(&mut payload, -2_000_000).unwrap();
        payload.push(0x1c); // digit 1, sign '+'
        assert!(Decimal::from_payload(&payload).is_err());
        assert!(Decimal::from_parts(1, -1_000_000).is_err());
        assert!(Decimal::from_parts(0, 1_000_075).is_err());
    }

    #[test]
    fn signed_mantissa_includes_both_endpoints() {
        for n in [i128::MIN, -1, 0, 1, i128::MAX] {
            assert_eq!(Decimal::from_parts(n, 2).unwrap().mantissa().unwrap(), n);
        }
        for text in
            ["170141183460469231731687303715884105728", "-170141183460469231731687303715884105729"]
        {
            assert!(text.parse::<Decimal>().unwrap().mantissa().is_err());
        }
    }

    #[test]
    fn accepts_subnormal_scales_on_wire_and_in_text() {
        for scale in [1_000_000_i32, 1_000_074, 1_000_075] {
            for digit in [0_u8, 1] {
                let mut payload = vec![0xce];
                payload.extend_from_slice(&scale.to_be_bytes());
                payload.push((digit << 4) | 0x0c);
                let wire = Decimal::from_payload(&payload);
                let parsed = format!("{digit}e-{scale}").parse::<Decimal>();
                if scale == 1_000_075 {
                    assert!(wire.is_err());
                    assert!(parsed.is_err());
                } else {
                    let number = wire.unwrap();
                    assert_eq!(number.scale(), scale);
                    assert_eq!(number, parsed.unwrap());
                }
            }
        }
    }

    #[test]
    fn all_precisions_round_trip_at_scale_boundaries() {
        let digits = "9876543210".repeat(8);
        for precision in 1..=Decimal::MAX_DIGITS {
            for scale in [-999_924, -76, -1, 0, 1, 76, 77, 1_000_074] {
                let value =
                    format!("-{}e{}", &digits[..precision], -scale).parse::<Decimal>().unwrap();
                let text = value.to_string();
                assert!(text.len() <= MAX_TEXT);
                assert_eq!(text.parse::<Decimal>().unwrap(), value, "{text}");
                let bytes = rmp_serde::to_vec(&value).unwrap();
                let back: Decimal = rmp_serde::from_slice(&bytes).unwrap();
                assert_eq!(back, value);
                assert_eq!(back.scale(), scale);
                assert_eq!(back.precision(), precision);
            }
        }
    }

    #[test]
    fn float_conversion_handles_extreme_exponents() {
        let float = |s: &str| s.parse::<Decimal>().unwrap().to_f64();
        assert!(float("1e999999").is_infinite());
        assert_eq!(float("-1e-1000074").to_bits(), (-0.0_f64).to_bits());
        assert_eq!(float("5e-324").to_bits(), 1);
    }

    #[cfg(feature = "rust_decimal")]
    #[test]
    fn rust_decimal_requires_exact_representability() {
        let convert = |s: &str| rust_decimal::Decimal::try_from(s.parse::<Decimal>().unwrap());
        for text in ["1e999999", "1e-1000074", "1e-29", "79228162514264337593543950336"] {
            assert!(convert(text).is_err(), "{text}");
        }
        for text in [
            "1e28",
            "1e-28",
            "-79228162514264337593543950335",
            "8000000000000000000000000000.0",
            "10e-29",
            "0e-1000074",
        ] {
            let result = convert(text).unwrap();
            assert_eq!(Decimal::from(result), text.parse::<Decimal>().unwrap());
        }
        assert_eq!(convert("12.30").unwrap().scale(), 2);
    }

    #[test]
    fn compares_numerically() {
        let d = |s: &str| s.parse::<Decimal>().unwrap();
        assert_eq!(d("1.0"), d("1.00"));
        assert_eq!(d("100"), d("1e2"));
        assert!(d("0.01") > d("0.001"));
        assert!(d("-5") < d("-4.9"));
        assert!(d("-0.1") < d("0"));
        assert!(d("10") > d("9.99999"));
        assert_eq!(d("0.5").cmp(&d("0.5")), Ordering::Equal);
        assert_eq!(d("1.0").mantissa().unwrap(), 10);
        assert_eq!(d("-12.34").mantissa().unwrap(), -1234);
    }

    #[test]
    fn supports_tarantool_35_precision() {
        let text = "1234567890123456789012345678901234567890123456789012345678901234567890123456";
        let value: Decimal = text.parse().unwrap();
        assert_eq!(value.precision(), 76);
        assert_eq!(value.to_string(), text);
        assert!(value.mantissa().is_err());
    }

    #[test]
    fn rejects_garbage() {
        assert!("".parse::<Decimal>().is_err());
        assert!("1.2.3".parse::<Decimal>().is_err());
        assert!("abc".parse::<Decimal>().is_err());
        assert!("1".repeat(77).parse::<Decimal>().is_err());
        assert!(Decimal::from_payload(&[0x02, 0x01, 0x2f, 0x40]).is_err()); // digit 0xf
        assert!(Decimal::from_payload(&[]).is_err());
        let mut oversized = [0; MAX_BCD + 2];
        oversized[MAX_BCD + 1] = 0x0c;
        assert!(Decimal::from_payload(&oversized).is_err());
    }
}
