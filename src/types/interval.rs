//! Tarantool's `interval` type: a calendar span, field by field.

use std::fmt;
use std::ops::{Add, Neg, Sub};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::ext;
use crate::iproto::ext::INTERVAL;

/// A span of calendar time, as Tarantool's `datetime.interval` holds it.
///
/// Each unit is kept separately — a month is a month, not thirty days —
/// so the value means the same thing on the server as it does here. Build
/// one from the unit constructors and add them together:
///
/// ```
/// use tarant::Interval;
///
/// let span = Interval::years(1) + Interval::months(200) + Interval::days(-77);
/// assert_eq!(span.to_string(), "+1 years, 200 months, -77 days");
/// assert_eq!(span.days, -77);
/// ```
///
/// Arithmetic saturates each `i64` independently. Encoding with serde or
/// `Value::try_from(span)` fails if years, months, weeks or nanoseconds do
/// not fit in an `i32`, or if days, hours, minutes or seconds cannot be
/// represented exactly by the server's `f64` fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Interval {
    /// Years.
    pub years: i64,
    /// Months.
    pub months: i64,
    /// Weeks.
    pub weeks: i64,
    /// Days.
    pub days: i64,
    /// Hours.
    pub hours: i64,
    /// Minutes.
    pub minutes: i64,
    /// Seconds.
    pub seconds: i64,
    /// Nanoseconds.
    pub nanoseconds: i64,
    /// What happens when adding months lands past the end of a month.
    pub adjust: Adjust,
}

/// How month arithmetic treats a day that does not exist in the target month.
///
/// Adding one month to January 31st needs a decision; these are Tarantool's
/// three, under the names it gives them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Adjust {
    /// Tarantool's `'none'`, and the default: clamp to the last day, so
    /// January 31st plus a month is February 28th (or 29th).
    #[default]
    Limit,
    /// Tarantool's `'excess'`: carry the overflow into the next month, so
    /// January 31st plus a month is March 3rd (or 2nd).
    Excess,
    /// Tarantool's `'last'`: if the start was the last day of its month,
    /// snap to the last day of the target month.
    Snap,
}

impl Adjust {
    const fn code(self) -> i64 {
        match self {
            Self::Excess => 0,
            Self::Limit => 1,
            Self::Snap => 2,
        }
    }

    const fn from_code(code: i64) -> Option<Self> {
        match code {
            0 => Some(Self::Excess),
            1 => Some(Self::Limit),
            2 => Some(Self::Snap),
            _ => None,
        }
    }
}

/// Field ids on the wire, in the order Tarantool defines them.
const YEAR: u8 = 0;
const MONTH: u8 = 1;
const WEEK: u8 = 2;
const DAY: u8 = 3;
const HOUR: u8 = 4;
const MINUTE: u8 = 5;
const SECOND: u8 = 6;
const NANOSECOND: u8 = 7;
const ADJUST: u8 = 8;

/// One count and up to nine pairs of a byte id and a `MessagePack` integer.
pub(super) const MAX_PAYLOAD: usize = 1 + 9 * (1 + 9);

fn check_field(id: u8, value: i64) -> Result<(), IntervalError> {
    match id {
        YEAR | MONTH | WEEK | NANOSECOND if i32::try_from(value).is_err() => {
            Err(IntervalError("years, months, weeks and nanoseconds must fit in i32"))
        }
        DAY | HOUR | MINUTE | SECOND => {
            // Ignore powers of two: even above 2^53 some integers are exact.
            // A cast back to i64 would incorrectly accept i64::MAX by saturation.
            let magnitude = value.unsigned_abs();
            let width = u64::BITS - magnitude.leading_zeros();
            if width.saturating_sub(magnitude.trailing_zeros()) > f64::MANTISSA_DIGITS {
                return Err(IntervalError("time unit loses precision in an f64"));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

impl Interval {
    /// No time at all.
    pub const ZERO: Self = Self {
        years: 0,
        months: 0,
        weeks: 0,
        days: 0,
        hours: 0,
        minutes: 0,
        seconds: 0,
        nanoseconds: 0,
        adjust: Adjust::Limit,
    };

    /// `n` years.
    pub const fn years(n: i64) -> Self {
        Self { years: n, ..Self::ZERO }
    }

    /// `n` months.
    pub const fn months(n: i64) -> Self {
        Self { months: n, ..Self::ZERO }
    }

    /// `n` weeks.
    pub const fn weeks(n: i64) -> Self {
        Self { weeks: n, ..Self::ZERO }
    }

    /// `n` days.
    pub const fn days(n: i64) -> Self {
        Self { days: n, ..Self::ZERO }
    }

    /// `n` hours.
    pub const fn hours(n: i64) -> Self {
        Self { hours: n, ..Self::ZERO }
    }

    /// `n` minutes.
    pub const fn minutes(n: i64) -> Self {
        Self { minutes: n, ..Self::ZERO }
    }

    /// `n` seconds.
    pub const fn seconds(n: i64) -> Self {
        Self { seconds: n, ..Self::ZERO }
    }

    /// `n` nanoseconds.
    pub const fn nanoseconds(n: i64) -> Self {
        Self { nanoseconds: n, ..Self::ZERO }
    }

    /// The same span with a different month-end rule.
    #[must_use]
    pub const fn with_adjust(mut self, adjust: Adjust) -> Self {
        self.adjust = adjust;
        self
    }

    /// Whether every unit is zero.
    #[must_use]
    pub const fn is_zero(&self) -> bool {
        self.years == 0
            && self.months == 0
            && self.weeks == 0
            && self.days == 0
            && self.hours == 0
            && self.minutes == 0
            && self.seconds == 0
            && self.nanoseconds == 0
    }

    /// Every unit with its wire id and display name.
    const fn fields(&self) -> [(u8, i64, &'static str); 8] {
        [
            (YEAR, self.years, "years"),
            (MONTH, self.months, "months"),
            (WEEK, self.weeks, "weeks"),
            (DAY, self.days, "days"),
            (HOUR, self.hours, "hours"),
            (MINUTE, self.minutes, "minutes"),
            (SECOND, self.seconds, "seconds"),
            (NANOSECOND, self.nanoseconds, "nanoseconds"),
        ]
    }

    /// The `MP_INTERVAL` payload: a count, then `(field id, value)` pairs for
    /// every non-zero unit. `adjust` is written unless it is `Excess`, which
    /// is what an absent field means to the server.
    fn payload<'a>(&self, out: &'a mut [u8; MAX_PAYLOAD]) -> Result<&'a [u8], IntervalError> {
        let mut count = 0;
        let mut cursor = &mut out[1..];
        for (id, value, _) in self.fields().into_iter().filter(|(_, value, _)| *value != 0) {
            check_field(id, value)?;
            rmp::encode::write_pfix(&mut cursor, id).expect("space for nine fields");
            rmp::encode::write_sint(&mut cursor, value).expect("space for nine fields");
            count += 1;
        }
        if self.adjust != Adjust::Excess {
            rmp::encode::write_pfix(&mut cursor, ADJUST).expect("space for adjust");
            rmp::encode::write_sint(&mut cursor, self.adjust.code()).expect("space for adjust");
            count += 1;
        }
        let len = MAX_PAYLOAD - cursor.len();
        out[0] = count;
        Ok(&out[..len])
    }

    /// Decode an `MP_INTERVAL` payload.
    fn from_payload(payload: &[u8]) -> Result<Self, IntervalError> {
        let (&count, mut cursor) =
            payload.split_first().ok_or(IntervalError("missing field count"))?;
        let mut interval = Self::ZERO.with_adjust(Adjust::Excess);
        let mut seen = 0u16;
        for _ in 0..count {
            let (&id, rest) = cursor.split_first().ok_or(IntervalError("missing field id"))?;
            cursor = rest;
            let value: i64 =
                rmp::decode::read_int(&mut cursor).map_err(|_| IntervalError("bad field value"))?;
            check_field(id, value)?;
            match id {
                YEAR => interval.years = value,
                MONTH => interval.months = value,
                WEEK => interval.weeks = value,
                DAY => interval.days = value,
                HOUR => interval.hours = value,
                MINUTE => interval.minutes = value,
                SECOND => interval.seconds = value,
                NANOSECOND => interval.nanoseconds = value,
                ADJUST => {
                    interval.adjust =
                        Adjust::from_code(value).ok_or(IntervalError("unknown adjust"))?;
                }
                _ => return Err(IntervalError("unknown field id")),
            }
            if seen & (1 << id) != 0 {
                return Err(IntervalError("duplicate field"));
            }
            seen |= 1 << id;
        }
        if !cursor.is_empty() {
            return Err(IntervalError("trailing bytes"));
        }
        Ok(interval)
    }
}

impl Add for Interval {
    type Output = Self;

    /// Unit-wise, saturating. The rule comes from the left side unless it
    /// is the default, in which case the right side's is used.
    fn add(self, rhs: Self) -> Self {
        Self {
            years: self.years.saturating_add(rhs.years),
            months: self.months.saturating_add(rhs.months),
            weeks: self.weeks.saturating_add(rhs.weeks),
            days: self.days.saturating_add(rhs.days),
            hours: self.hours.saturating_add(rhs.hours),
            minutes: self.minutes.saturating_add(rhs.minutes),
            seconds: self.seconds.saturating_add(rhs.seconds),
            nanoseconds: self.nanoseconds.saturating_add(rhs.nanoseconds),
            adjust: if self.adjust == Adjust::Limit { rhs.adjust } else { self.adjust },
        }
    }
}

impl Sub for Interval {
    type Output = Self;

    /// Unit-wise saturating subtraction, with the same `adjust` rule as [`Add`].
    fn sub(self, rhs: Self) -> Self {
        Self {
            years: self.years.saturating_sub(rhs.years),
            months: self.months.saturating_sub(rhs.months),
            weeks: self.weeks.saturating_sub(rhs.weeks),
            days: self.days.saturating_sub(rhs.days),
            hours: self.hours.saturating_sub(rhs.hours),
            minutes: self.minutes.saturating_sub(rhs.minutes),
            seconds: self.seconds.saturating_sub(rhs.seconds),
            nanoseconds: self.nanoseconds.saturating_sub(rhs.nanoseconds),
            adjust: if self.adjust == Adjust::Limit { rhs.adjust } else { self.adjust },
        }
    }
}

impl Neg for Interval {
    type Output = Self;

    fn neg(self) -> Self {
        Self {
            years: self.years.saturating_neg(),
            months: self.months.saturating_neg(),
            weeks: self.weeks.saturating_neg(),
            days: self.days.saturating_neg(),
            hours: self.hours.saturating_neg(),
            minutes: self.minutes.saturating_neg(),
            seconds: self.seconds.saturating_neg(),
            nanoseconds: self.nanoseconds.saturating_neg(),
            adjust: self.adjust,
        }
    }
}

impl fmt::Display for Interval {
    /// Tarantool's own notation: `+1 years, 200 months, -77 days`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use std::fmt::Write as _;
        let mut out = String::new();
        for (_, value, unit) in self.fields().into_iter().filter(|(_, value, _)| *value != 0) {
            if out.is_empty() {
                write!(out, "{value:+} {unit}")?;
            } else {
                write!(out, ", {value} {unit}")?;
            }
        }
        if out.is_empty() {
            out.push_str("0 seconds");
        }
        f.pad(&out)
    }
}

impl Serialize for Interval {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut out = [0; MAX_PAYLOAD];
        let payload = self.payload(&mut out).map_err(serde::ser::Error::custom)?;
        ext::serialize(INTERVAL, payload, s)
    }
}

impl<'de> Deserialize<'de> for Interval {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        ext::deserialize_tagged(d, INTERVAL, "an interval", Self::from_payload)
    }
}

impl TryFrom<Interval> for rmpv::Value {
    type Error = IntervalError;

    fn try_from(value: Interval) -> Result<Self, IntervalError> {
        Ok(Self::Ext(INTERVAL, value.payload(&mut [0; MAX_PAYLOAD])?.to_vec()))
    }
}

impl TryFrom<&rmpv::Value> for Interval {
    type Error = IntervalError;

    fn try_from(value: &rmpv::Value) -> Result<Self, IntervalError> {
        match value {
            rmpv::Value::Ext(INTERVAL, payload) => Self::from_payload(payload),
            _ => Err(IntervalError("not an MP_INTERVAL value")),
        }
    }
}

/// The interval cannot be encoded exactly or its payload is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntervalError(&'static str);

impl fmt::Display for IntervalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid interval: {}", self.0)
    }
}

impl std::error::Error for IntervalError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_documented_encoding() {
        // datetime.interval.new{year = 1, month = 200, day = -77}:
        // C7 0B 06 | 04 | 00 01 | 01 CC C8 | 03 D0 B3 | 08 01
        let span = Interval::years(1) + Interval::months(200) + Interval::days(-77);
        let bytes = rmp_serde::to_vec(&span).unwrap();
        assert_eq!(
            bytes,
            [0xc7, 0x0b, 0x06, 0x04, 0x00, 0x01, 0x01, 0xcc, 0xc8, 0x03, 0xd0, 0xb3, 0x08, 0x01]
        );
        assert_eq!(rmp_serde::from_slice::<Interval>(&bytes).unwrap(), span);
    }

    #[test]
    fn zero_with_excess_is_a_bare_zero_count() {
        let nothing = Interval::ZERO.with_adjust(Adjust::Excess);
        assert_eq!(rmpv::Value::try_from(nothing).unwrap(), rmpv::Value::Ext(INTERVAL, vec![0]));
        assert_eq!(Interval::from_payload(&[0x00]).unwrap(), nothing);
        assert!(nothing.is_zero());
        assert_eq!(nothing.to_string(), "0 seconds");
    }

    #[test]
    fn arithmetic_and_display() {
        let span = Interval::hours(1) + Interval::minutes(-30) + Interval::nanoseconds(5);
        assert_eq!(span.to_string(), "+1 hours, -30 minutes, 5 nanoseconds");
        assert_eq!((-span).minutes, 30);
        assert_eq!(Interval::days(7) - Interval::days(2), Interval::days(5));
        assert_eq!(Interval::days(i64::MIN) - Interval::days(i64::MIN), Interval::ZERO);
        assert_eq!(Interval::days(-1) - Interval::days(i64::MIN), Interval::days(i64::MAX));
        assert_eq!(Interval::days(i64::MIN) - Interval::days(1), Interval::days(i64::MIN));
        assert_eq!((span - span.with_adjust(Adjust::Snap)).adjust, Adjust::Snap);
        assert_eq!(Interval::hours(1) - Interval::minutes(30), span - Interval::nanoseconds(5));
        assert_eq!(
            (Interval::days(1).with_adjust(Adjust::Snap) + Interval::days(1)).adjust,
            Adjust::Snap
        );
        assert_eq!(
            (Interval::days(1) + Interval::days(1).with_adjust(Adjust::Excess)).adjust,
            Adjust::Excess
        );
    }

    #[test]
    fn checks_each_unit_against_its_server_representation() {
        let min = i64::from(i32::MIN);
        let max = i64::from(i32::MAX);
        for unit in [Interval::years, Interval::months, Interval::weeks, Interval::nanoseconds] {
            for n in [min, max] {
                let value = rmpv::Value::try_from(unit(n)).unwrap();
                assert_eq!(Interval::try_from(&value).unwrap(), unit(n));
            }
            for n in [min - 1, max + 1] {
                assert!(rmpv::Value::try_from(unit(n)).is_err());
                assert!(rmp_serde::to_vec(&unit(n)).is_err());
            }
        }
        let exact = 1_i64 << 53;
        for unit in [Interval::days, Interval::hours, Interval::minutes, Interval::seconds] {
            for n in [i64::MIN, -exact, exact, exact + 2, 1 << 62] {
                let encoded = rmp_serde::to_vec(&unit(n)).unwrap();
                assert_eq!(rmp_serde::from_slice::<Interval>(&encoded).unwrap(), unit(n));
            }
            for n in [i64::MIN + 1, -exact - 1, exact + 1, i64::MAX] {
                assert!(rmpv::Value::try_from(unit(n)).is_err());
                assert!(rmp_serde::to_vec(&unit(n)).is_err());
            }
        }
        for (id, n) in [(NANOSECOND, max + 1), (SECOND, exact + 1)] {
            let mut bytes = vec![1, id];
            rmp::encode::write_sint(&mut bytes, n).unwrap();
            assert!(Interval::try_from(&rmpv::Value::Ext(INTERVAL, bytes)).is_err());
        }
    }

    #[test]
    fn rejects_unknown_fields_and_trailing_bytes() {
        assert!(Interval::from_payload(&[0x01, 0x09, 0x01]).is_err());
        assert!(Interval::from_payload(&[2, YEAR, 1, YEAR, 2]).is_err());
        assert!(Interval::from_payload(&[0x01, 0x08, 0x07]).is_err());
        assert!(Interval::from_payload(&[0x00, 0x00]).is_err());
        assert!(Interval::from_payload(&[]).is_err());
    }
}
