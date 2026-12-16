//! Valid time, assertion time and transaction time (spec 01 §5.2, §5.3,
//! §5.5).
//!
//! [`Day`] counts days since 1970-01-01 in the proleptic Gregorian calendar.
//! Conversion to and from civil dates uses an exact integer algorithm valid
//! over the whole `i32` range (chrono's range is narrower), so formatting is
//! total and deterministic.
//!
//! JSON form: an ISO 8601 date string `YYYY-MM-DD`. Years outside
//! `0000..=9999` use the ISO 8601 expanded form with an explicit sign
//! (`+12345-01-01`, `-0001-12-31`). The sentinels [`DAY_MIN`] ("unknown or
//! unbounded start") and [`DAY_MAX`] ("still valid") are `null`; because
//! `null` alone is ambiguous, fields deserialize it through
//! [`serde_valid_from`] (as `DAY_MIN`) or [`serde_valid_to`] (as `DAY_MAX`).
//!
//! [`Assertion`] is an assertion day or unknown; [`edge_covers`] is the edge
//! coverage test under an assertion cutoff (spec 01 §5.8).

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{NormaError, Result};

/// A day: days since 1970-01-01, proleptic Gregorian.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Day(pub i32);

/// "Unknown or unbounded start" (`i32::MIN`).
pub const DAY_MIN: Day = Day(i32::MIN);
/// "Still valid" (`i32::MAX`).
pub const DAY_MAX: Day = Day(i32::MAX);

/// Days from 0000-03-01 to 1970-01-01.
const UNIX_EPOCH_SHIFT: i64 = 719_468;
/// Days in a 400-year Gregorian era.
const DAYS_PER_ERA: i64 = 146_097;
const MAX_ABS_YEAR_WITHOUT_I64_OVERFLOW: u64 = 10_000_000;

/// Days since 1970-01-01 of a proleptic Gregorian date. `m` in 1..=12 and
/// `d` valid for the month are required.
#[inline]
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let (m, d) = (i64::from(m), i64::from(d));
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let year_of_era = y.rem_euclid(400);
    let month_from_march = if m > 2 { m - 3 } else { m + 9 };
    let day_of_march_year = (153 * month_from_march + 2) / 5 + d - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_march_year;
    era * DAYS_PER_ERA + day_of_era - UNIX_EPOCH_SHIFT
}

/// The proleptic Gregorian date of a day count.
#[inline]
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + UNIX_EPOCH_SHIFT;
    let era = z.div_euclid(DAYS_PER_ERA);
    let day_of_era = z.rem_euclid(DAYS_PER_ERA);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146_096) / 365;
    let day_of_march_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_march_year + 2) / 153;
    let d = day_of_march_year - (153 * month_from_march + 2) / 5 + 1;
    let m = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let y = year_of_era + era * 400 + i64::from(m <= 2);
    (
        y,
        u32::try_from(m).unwrap_or(1),
        u32::try_from(d).unwrap_or(1),
    )
}

#[inline]
const fn is_leap(y: i64) -> bool {
    y.rem_euclid(4) == 0 && (y.rem_euclid(100) != 0 || y.rem_euclid(400) == 0)
}

#[inline]
const fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap(y) => 29,
        2 => 28,
        _ => 0,
    }
}

impl Day {
    /// 1970-01-01.
    pub const UNIX_EPOCH: Self = Self(0);

    /// True for [`DAY_MIN`] and [`DAY_MAX`].
    #[must_use]
    #[inline]
    pub const fn is_sentinel(self) -> bool {
        self.0 == i32::MIN || self.0 == i32::MAX
    }

    /// The day of a proleptic Gregorian date. Fails on an invalid date, a date
    /// outside the `i32` range, or a date that coincides with a sentinel.
    ///
    /// # Errors
    ///
    /// `invalid_request` in each of those cases.
    pub fn from_ymd(year: i64, month: u32, day: u32) -> Result<Self> {
        if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
            return Err(NormaError::invalid_request(format!(
                "invalid date {year}-{month:02}-{day:02}"
            )));
        }
        if year.unsigned_abs() > MAX_ABS_YEAR_WITHOUT_I64_OVERFLOW {
            return Err(NormaError::invalid_request(format!(
                "year {year} out of range"
            )));
        }
        let days = days_from_civil(year, month, day);
        let d = i32::try_from(days)
            .map_err(|_| NormaError::invalid_request(format!("year {year} out of range")))?;
        let d = Self(d);
        if d.is_sentinel() {
            return Err(NormaError::invalid_request(
                "date coincides with DAY_MIN/DAY_MAX",
            ));
        }
        Ok(d)
    }

    /// The `(year, month, day)` of this day. Defined for every `i32`,
    /// including the sentinels.
    #[must_use]
    #[inline]
    pub fn to_ymd(self) -> (i64, u32, u32) {
        civil_from_days(i64::from(self.0))
    }

    /// Parses an ISO 8601 calendar date: `YYYY-MM-DD`, or the expanded form
    /// `±YYYYY-MM-DD` (sign followed by at least four year digits). Exactly
    /// two digits for month and day. No other forms are accepted.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `s` is not in one of those forms or names an
    /// invalid or out-of-range date (see [`Day::from_ymd`]).
    pub fn parse_iso(s: &str) -> Result<Self> {
        let bad = || NormaError::invalid_request(format!("invalid ISO 8601 date {s:?}"));
        let b = s.as_bytes();
        let (neg, signed, rest) = match b.first() {
            Some(b'+') => (false, true, &b[1..]),
            Some(b'-') => (true, true, &b[1..]),
            _ => (false, false, b),
        };
        if rest.len() < 10 {
            return Err(bad());
        }
        let ylen = rest.len() - 6;
        if rest[ylen] != b'-' || rest[ylen + 3] != b'-' {
            return Err(bad());
        }
        if (!signed && ylen != 4) || ylen > 9 {
            return Err(bad());
        }
        let at_most_nine_digits = |x: &[u8]| -> Option<i64> {
            x.iter().try_fold(0i64, |acc, &c| {
                if c.is_ascii_digit() {
                    acc.checked_mul(10)?.checked_add(i64::from(c - b'0'))
                } else {
                    None
                }
            })
        };
        let y = at_most_nine_digits(&rest[..ylen]).ok_or_else(bad)?;
        let m = at_most_nine_digits(&rest[ylen + 1..ylen + 3]).ok_or_else(bad)?;
        let d = at_most_nine_digits(&rest[ylen + 4..]).ok_or_else(bad)?;
        let y = if neg { -y } else { y };
        let m = u32::try_from(m).map_err(|_| bad())?;
        let d = u32::try_from(d).map_err(|_| bad())?;
        Self::from_ymd(y, m, d)
    }

    /// The ISO 8601 form, or `None` for a sentinel.
    #[must_use]
    pub fn to_iso_string(self) -> Option<String> {
        if self.is_sentinel() {
            return None;
        }
        let mut out = String::with_capacity(10);
        let _ = self.write_iso(&mut out);
        Some(out)
    }

    /// Writes the ISO 8601 form of a non-sentinel day straight into `w`, with
    /// no intermediate `String`.
    fn write_iso<W: fmt::Write + ?Sized>(self, w: &mut W) -> fmt::Result {
        let (y, m, d) = self.to_ymd();
        if (0..=9999).contains(&y) {
            write!(w, "{y:04}-{m:02}-{d:02}")
        } else if y < 0 {
            write!(w, "-{:04}-{m:02}-{d:02}", y.unsigned_abs())
        } else {
            write!(w, "+{y:04}-{m:02}-{d:02}")
        }
    }

    /// Converts from a chrono date.
    #[must_use]
    pub fn from_naive_date(date: chrono::NaiveDate) -> Self {
        use chrono::Datelike as _;
        Self::from_ymd(i64::from(date.year()), date.month(), date.day()).unwrap_or(DAY_MIN)
    }

    /// Converts to a chrono date; `None` for sentinels and days outside
    /// chrono's range.
    #[must_use]
    pub fn to_naive_date(self) -> Option<chrono::NaiveDate> {
        if self.is_sentinel() {
            return None;
        }
        let (y, m, d) = self.to_ymd();
        chrono::NaiveDate::from_ymd_opt(i32::try_from(y).ok()?, m, d)
    }

    /// Adds a number of days, failing on overflow or on reaching a sentinel.
    #[must_use]
    #[inline]
    pub const fn checked_add_days(self, days: i32) -> Option<Self> {
        match self.0.checked_add(days) {
            Some(raw) if raw != i32::MIN && raw != i32::MAX => Some(Self(raw)),
            _ => None,
        }
    }
}

/// `Display` adapter for the ISO 8601 form of a non-sentinel [`Day`].
struct Iso(Day);

impl fmt::Display for Iso {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.write_iso(f)
    }
}

impl fmt::Debug for Day {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            DAY_MIN => f.write_str("Day(MIN)"),
            DAY_MAX => f.write_str("Day(MAX)"),
            d => write!(f, "Day({} = {})", d.0, Iso(d)),
        }
    }
}

impl fmt::Display for Day {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            DAY_MIN => f.write_str("-inf"),
            DAY_MAX => f.write_str("+inf"),
            d => d.write_iso(f),
        }
    }
}

impl FromStr for Day {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse_iso(s)
    }
}

impl Serialize for Day {
    /// An ISO date string; `null` for a sentinel.
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        if self.is_sentinel() {
            s.serialize_none()
        } else {
            s.collect_str(&Iso(*self))
        }
    }
}

impl<'de> Deserialize<'de> for Day {
    /// An ISO date string. `null` is rejected as ambiguous; use
    /// [`serde_valid_from`] or [`serde_valid_to`] for fields that allow it.
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        Self::parse_iso(&s).map_err(serde::de::Error::custom)
    }
}

fn deserialize_day_or<'de, D: Deserializer<'de>>(
    d: D,
    sentinel: Day,
) -> std::result::Result<Day, D::Error> {
    let s = Option::<std::borrow::Cow<'de, str>>::deserialize(d)?;
    match s {
        None => Ok(sentinel),
        Some(s) => Day::parse_iso(&s).map_err(serde::de::Error::custom),
    }
}

/// Serde adapter for a `valid_from` field: `null` (or a missing field with
/// `#[serde(default = ...)]`) is [`DAY_MIN`].
pub mod serde_valid_from {
    use super::{deserialize_day_or, Day, Deserializer, Serialize, Serializer, DAY_MIN};

    /// Serializes a day; sentinels as `null`.
    ///
    /// # Errors
    ///
    /// Whatever the serializer `s` reports.
    pub fn serialize<S: Serializer>(d: &Day, s: S) -> std::result::Result<S::Ok, S::Error> {
        d.serialize(s)
    }

    /// Deserializes an ISO date or `null` (as [`DAY_MIN`]).
    ///
    /// # Errors
    ///
    /// A deserializer error when the value is neither `null` nor an ISO
    /// `YYYY-MM-DD` date.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Day, D::Error> {
        deserialize_day_or(d, DAY_MIN)
    }
}

/// Serde adapter for a `valid_to` field: `null` is [`DAY_MAX`].
pub mod serde_valid_to {
    use super::{deserialize_day_or, Day, Deserializer, Serialize, Serializer, DAY_MAX};

    /// Serializes a day; sentinels as `null`.
    ///
    /// # Errors
    ///
    /// Whatever the serializer `s` reports.
    pub fn serialize<S: Serializer>(d: &Day, s: S) -> std::result::Result<S::Ok, S::Error> {
        d.serialize(s)
    }

    /// Deserializes an ISO date or `null` (as [`DAY_MAX`]).
    ///
    /// # Errors
    ///
    /// A deserializer error when the value is neither `null` nor an ISO
    /// `YYYY-MM-DD` date.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Day, D::Error> {
        deserialize_day_or(d, DAY_MAX)
    }
}

const fn default_valid_from() -> Day {
    DAY_MIN
}

const fn default_valid_to() -> Day {
    DAY_MAX
}

/// A half-open valid interval `valid_from ≤ d < valid_to` with
/// `valid_from < valid_to` (K5).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawInterval")]
pub struct ValidInterval {
    #[serde(with = "serde_valid_from")]
    valid_from: Day,
    #[serde(with = "serde_valid_to")]
    valid_to: Day,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawInterval {
    #[serde(with = "serde_valid_from", default = "default_valid_from")]
    valid_from: Day,
    #[serde(with = "serde_valid_to", default = "default_valid_to")]
    valid_to: Day,
}

impl TryFrom<RawInterval> for ValidInterval {
    type Error = NormaError;

    fn try_from(r: RawInterval) -> Result<Self> {
        Self::new(r.valid_from, r.valid_to)
    }
}

impl ValidInterval {
    /// Every day: `[DAY_MIN, DAY_MAX)`.
    pub const ALL: Self = Self {
        valid_from: DAY_MIN,
        valid_to: DAY_MAX,
    };

    /// An interval; fails with an invariant violation (K5) unless
    /// `valid_from < valid_to`.
    ///
    /// # Errors
    ///
    /// `invariant_violation` (K5) unless `valid_from < valid_to`.
    pub fn new(valid_from: Day, valid_to: Day) -> Result<Self> {
        if valid_from < valid_to {
            Ok(Self {
                valid_from,
                valid_to,
            })
        } else {
            Err(NormaError::invariant(
                "K5",
                format!("valid_from {valid_from} must be before valid_to {valid_to}"),
            ))
        }
    }

    /// The inclusive start.
    #[must_use]
    #[inline]
    pub const fn valid_from(&self) -> Day {
        self.valid_from
    }

    /// The exclusive end.
    #[must_use]
    #[inline]
    pub const fn valid_to(&self) -> Day {
        self.valid_to
    }

    /// `valid_from ≤ day < valid_to`.
    #[must_use]
    #[inline]
    pub const fn contains(&self, day: Day) -> bool {
        self.valid_from.0 <= day.0 && day.0 < self.valid_to.0
    }

    /// True when the two intervals share at least one day.
    #[must_use]
    #[inline]
    pub const fn overlaps(&self, other: &Self) -> bool {
        self.valid_from.0 < other.valid_to.0 && other.valid_from.0 < self.valid_to.0
    }

    /// The common days of two intervals, if any.
    #[must_use]
    pub fn intersection(&self, other: &Self) -> Option<Self> {
        let from = self.valid_from.max(other.valid_from);
        let to = self.valid_to.min(other.valid_to);
        (from < to).then_some(Self {
            valid_from: from,
            valid_to: to,
        })
    }
}

/// An assertion day (spec 01 §5.5): when the outside authority published,
/// issued or filed an item, or **unknown**.
///
/// Stored as a raw `i32` day count; [`Assertion::UNKNOWN`] is `i32::MIN`
/// (the bit pattern of [`DAY_MIN`]), matching the binary sidecars. A known
/// assertion is never a sentinel: [`Assertion::known`] refuses `DAY_MIN` and
/// `DAY_MAX`, and the JSON form rejects them.
///
/// JSON form: an ISO date string when known, `null` when unknown. A missing
/// field should use `#[serde(default)]`; the default is unknown.
///
/// `Ord` is the raw `i32` order, so unknown sorts **first**. It exists for
/// keyed containers and binary layouts only; result ordering uses
/// [`Assertion::cmp_asc_nulls_last`] or [`Assertion::cmp_desc_nulls_last`],
/// and supersession compares known days only.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Assertion(i32);

impl Default for Assertion {
    fn default() -> Self {
        Self::UNKNOWN
    }
}

impl Assertion {
    /// Unknown assertion (raw `i32::MIN`).
    pub const UNKNOWN: Self = Self(i32::MIN);

    /// A known assertion day.
    ///
    /// # Panics
    ///
    /// Panics when `day` is [`DAY_MIN`] or [`DAY_MAX`]; use
    /// [`Assertion::try_known`] for untrusted input.
    #[must_use]
    #[inline]
    pub const fn known(day: Day) -> Self {
        assert!(
            !day.is_sentinel(),
            "a known assertion day cannot be DAY_MIN or DAY_MAX"
        );
        Self(day.0)
    }

    /// A known assertion day, or `None` when `day` is a sentinel.
    #[must_use]
    #[inline]
    pub const fn try_known(day: Day) -> Option<Self> {
        if day.is_sentinel() {
            None
        } else {
            Some(Self(day.0))
        }
    }

    /// `None` is unknown; `Some(day)` is that day. Total: `Some(DAY_MIN)` is
    /// unknown (same raw value) and `Some(DAY_MAX)` is kept raw, so
    /// validators should check [`Assertion::is_valid`] on untrusted input.
    #[must_use]
    #[inline]
    pub const fn from_option(day: Option<Day>) -> Self {
        match day {
            Some(d) => Self(d.0),
            None => Self::UNKNOWN,
        }
    }

    /// From the raw sidecar value; `i32::MIN` is unknown. Total.
    #[must_use]
    #[inline]
    pub const fn from_raw(raw: i32) -> Self {
        Self(raw)
    }

    /// The raw sidecar value; `i32::MIN` when unknown.
    #[must_use]
    #[inline]
    pub const fn raw(self) -> i32 {
        self.0
    }

    /// The day, or `None` when unknown.
    #[must_use]
    #[inline]
    pub const fn as_day(self) -> Option<Day> {
        if self.is_unknown() {
            None
        } else {
            Some(Day(self.0))
        }
    }

    /// True when the day is known.
    #[must_use]
    #[inline]
    pub const fn is_known(self) -> bool {
        self.0 != i32::MIN
    }

    /// True when the day is unknown.
    #[must_use]
    #[inline]
    pub const fn is_unknown(self) -> bool {
        self.0 == i32::MIN
    }

    /// False only for the raw value `i32::MAX` (`DAY_MAX`), which is neither
    /// unknown nor a valid known day.
    #[must_use]
    #[inline]
    pub const fn is_valid(self) -> bool {
        self.0 != i32::MAX
    }

    /// Whether the assertion passes the cutoff: always under an unbounded
    /// cutoff (`None`); under `Some(a)`, only a known day `≤ a`.
    #[must_use]
    #[inline]
    pub const fn passes_cutoff(self, cutoff: Option<Day>) -> bool {
        match cutoff {
            None => true,
            Some(a) => self.is_known() && self.0 <= a.0,
        }
    }

    /// Ascending by day, unknown last (`NULLS LAST`).
    #[must_use]
    #[inline]
    pub fn cmp_asc_nulls_last(self, other: Self) -> Ordering {
        match (self.as_day(), other.as_day()) {
            (Some(a), Some(b)) => a.cmp(&b),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
    }

    /// Descending by day, unknown last (`NULLS LAST`).
    #[must_use]
    #[inline]
    pub fn cmp_desc_nulls_last(self, other: Self) -> Ordering {
        match (self.as_day(), other.as_day()) {
            (Some(a), Some(b)) => b.cmp(&a),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
    }
}

impl From<Option<Day>> for Assertion {
    fn from(day: Option<Day>) -> Self {
        Self::from_option(day)
    }
}

impl fmt::Debug for Assertion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.as_day() {
            None => f.write_str("Assertion(unknown)"),
            Some(d) => write!(f, "Assertion({d:?})"),
        }
    }
}

impl fmt::Display for Assertion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.as_day() {
            None => f.write_str("unknown"),
            Some(d) => fmt::Display::fmt(&d, f),
        }
    }
}

impl Serialize for Assertion {
    /// An ISO date string; `null` when unknown.
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self.as_day() {
            Some(day) if !day.is_sentinel() => s.collect_str(&Iso(day)),
            _ => s.serialize_none(),
        }
    }
}

impl<'de> Deserialize<'de> for Assertion {
    /// An ISO date string, or `null` for unknown.
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        match Option::<std::borrow::Cow<'de, str>>::deserialize(d)? {
            None => Ok(Self::UNKNOWN),
            Some(s) => {
                let day = Day::parse_iso(&s).map_err(serde::de::Error::custom)?;
                Self::try_known(day)
                    .ok_or_else(|| serde::de::Error::custom("assertion day is a sentinel"))
            }
        }
    }
}

/// Whether an edge covers `(as_of, cutoff)` (spec 01 §5.8): `valid_from ≤
/// as_of`, `asserted_at` passes the cutoff, and either `as_of < valid_to` or
/// the end was asserted after a bounded cutoff (`end_asserted_at > cutoff`).
/// With an unbounded cutoff this is the plain interval test.
#[must_use]
#[inline]
pub fn edge_covers(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
    as_of: Day,
    cutoff: Option<Day>,
) -> bool {
    valid_from <= as_of
        && asserted_at.passes_cutoff(cutoff)
        && (as_of < valid_to
            || matches!((cutoff, end_asserted_at.as_day()), (Some(a), Some(ea)) if ea > a))
}

/// Microseconds since the Unix epoch, UTC (spec 01 §5.3). A JSON integer.
#[derive(
    Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct TimestampUs(pub i64);

impl TimestampUs {
    /// The current wall-clock time. Not deterministic: only the committer
    /// uses it, to stamp `committed_at`.
    #[must_use]
    #[expect(
        clippy::disallowed_methods,
        reason = "explicit wall-clock boundary helper; prefer Timestamp::from_micros in pure core"
    )]
    pub fn now() -> Self {
        Self(chrono::Utc::now().timestamp_micros())
    }

    /// The raw microsecond count.
    #[must_use]
    #[inline]
    pub const fn as_micros(self) -> i64 {
        self.0
    }

    /// Converts to a chrono UTC timestamp, if in range.
    #[must_use]
    pub fn to_datetime(self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp_micros(self.0)
    }

    /// Converts from a chrono UTC timestamp.
    #[must_use]
    pub fn from_datetime(dt: chrono::DateTime<chrono::Utc>) -> Self {
        Self(dt.timestamp_micros())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_days() {
        assert_eq!(Day::parse_iso("1970-01-01").unwrap(), Day(0));
        assert_eq!(Day::parse_iso("1969-12-31").unwrap(), Day(-1));
        assert_eq!(Day::parse_iso("1990-01-01").unwrap(), Day(7305));
        assert_eq!(
            Day::parse_iso("2000-02-29")
                .unwrap()
                .to_iso_string()
                .unwrap(),
            "2000-02-29"
        );
        assert_eq!(Day::parse_iso("0000-01-01").unwrap().to_ymd(), (0, 1, 1));
        assert_eq!(Day(0).to_string(), "1970-01-01");
    }

    #[test]
    fn rejects_bad_dates() {
        for bad in [
            "1900-02-29",
            "2024-13-01",
            "2024-00-10",
            "2024-04-31",
            "2024-1-01",
            "24-01-01",
            "2024/01/01",
            "12024-01-01",
            "+2024-01-0a",
            " 2024-01-01",
            "",
        ] {
            assert!(Day::parse_iso(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn expanded_years_round_trip() {
        for s in ["-0001-12-31", "+10000-01-01", "-12345-06-15"] {
            assert_eq!(Day::parse_iso(s).unwrap().to_iso_string().unwrap(), s);
        }
        for d in [i32::MIN + 1, i32::MIN + 2, -1, 0, 1, i32::MAX - 1] {
            let iso = Day(d).to_iso_string().unwrap();
            assert_eq!(Day::parse_iso(&iso).unwrap(), Day(d), "{iso}");
        }
    }

    #[test]
    fn matches_chrono() {
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let mut d = -800_000i32;
        while d < 3_000_000 {
            let nd = epoch + chrono::Duration::days(i64::from(d));
            assert_eq!(Day::from_naive_date(nd), Day(d));
            assert_eq!(Day(d).to_naive_date().unwrap(), nd);
            assert_eq!(
                Day(d).to_iso_string().unwrap(),
                nd.format("%Y-%m-%d").to_string()
            );
            d += 997;
        }
    }

    #[test]
    fn sentinels() {
        assert_eq!(DAY_MIN.to_iso_string(), None);
        assert_eq!(DAY_MAX.to_iso_string(), None);
        assert_eq!(serde_json::to_string(&DAY_MAX).unwrap(), "null");
        assert!(serde_json::from_str::<Day>("null").is_err());
        assert_eq!(DAY_MAX.to_naive_date(), None);
        assert_eq!(Day(i32::MAX - 1).checked_add_days(1), None);
    }

    #[test]
    fn intervals() {
        let a = ValidInterval::new(Day(10), Day(20)).unwrap();
        assert!(a.contains(Day(10)) && a.contains(Day(19)) && !a.contains(Day(20)));
        assert!(!a.contains(Day(9)));
        let b = ValidInterval::new(Day(20), DAY_MAX).unwrap();
        assert!(!a.overlaps(&b) && !b.overlaps(&a));
        let c = ValidInterval::new(Day(19), Day(21)).unwrap();
        assert!(a.overlaps(&c) && c.overlaps(&b));
        assert_eq!(
            a.intersection(&c),
            Some(ValidInterval::new(Day(19), Day(20)).unwrap())
        );
        assert_eq!(a.intersection(&b), None);
        let e = ValidInterval::new(Day(5), Day(5)).unwrap_err();
        assert_eq!(e.details()[0].rule.as_deref(), Some("K5"));
        assert!(ValidInterval::ALL.contains(DAY_MIN) && !ValidInterval::ALL.contains(DAY_MAX));
    }

    #[test]
    fn interval_serde() {
        let a = ValidInterval::new(Day::parse_iso("2019-01-01").unwrap(), DAY_MAX).unwrap();
        let j = serde_json::to_string(&a).unwrap();
        assert_eq!(j, r#"{"valid_from":"2019-01-01","valid_to":null}"#);
        assert_eq!(serde_json::from_str::<ValidInterval>(&j).unwrap(), a);
        let open: ValidInterval = serde_json::from_str(r#"{"valid_from":null}"#).unwrap();
        assert_eq!(open, ValidInterval::ALL);
        assert!(serde_json::from_str::<ValidInterval>(
            r#"{"valid_from":"2020-01-01","valid_to":"2019-01-01"}"#
        )
        .is_err());
    }

    #[test]
    fn timestamps() {
        let t = TimestampUs(1_765_500_000_000_000);
        assert_eq!(serde_json::to_string(&t).unwrap(), "1765500000000000");
        assert_eq!(TimestampUs::from_datetime(t.to_datetime().unwrap()), t);
        assert!(TimestampUs::now() > t);
    }

    #[test]
    fn assertion_basics() {
        let d = Day(100);
        let a = Assertion::known(d);
        assert!(a.is_known() && !a.is_unknown() && a.is_valid());
        assert_eq!(a.as_day(), Some(d));
        assert_eq!(a.raw(), 100);
        assert_eq!(Assertion::UNKNOWN.raw(), i32::MIN);
        assert_eq!(Assertion::UNKNOWN.raw(), DAY_MIN.0);
        assert_eq!(Assertion::default(), Assertion::UNKNOWN);
        assert_eq!(Assertion::UNKNOWN.as_day(), None);
        assert_eq!(Assertion::from_option(None), Assertion::UNKNOWN);
        assert_eq!(Assertion::from_option(Some(d)), a);
        assert_eq!(Assertion::from_option(Some(DAY_MIN)), Assertion::UNKNOWN);
        assert!(!Assertion::from_option(Some(DAY_MAX)).is_valid());
        assert_eq!(Assertion::from_raw(i32::MIN), Assertion::UNKNOWN);
        assert_eq!(Assertion::from_raw(100), a);
        assert_eq!(Assertion::try_known(DAY_MIN), None);
        assert_eq!(Assertion::try_known(DAY_MAX), None);
        assert_eq!(Assertion::try_known(d), Some(a));
        assert_eq!(Assertion::from(Some(d)), a);
        assert_eq!(format!("{:?}", Assertion::UNKNOWN), "Assertion(unknown)");
        assert_eq!(Assertion::known(Day(0)).to_string(), "1970-01-01");
        assert_eq!(Assertion::UNKNOWN.to_string(), "unknown");
    }

    #[test]
    #[should_panic(expected = "cannot be DAY_MIN or DAY_MAX")]
    fn assertion_known_rejects_sentinel() {
        let _ = Assertion::known(DAY_MAX);
    }

    #[test]
    fn assertion_cutoff() {
        let a = Assertion::known(Day(10));
        assert!(a.passes_cutoff(None));
        assert!(a.passes_cutoff(Some(Day(10))));
        assert!(a.passes_cutoff(Some(Day(11))));
        assert!(!a.passes_cutoff(Some(Day(9))));
        assert!(Assertion::UNKNOWN.passes_cutoff(None));
        assert!(!Assertion::UNKNOWN.passes_cutoff(Some(DAY_MAX)));
        assert!(!Assertion::UNKNOWN.passes_cutoff(Some(Day(10))));
    }

    #[test]
    fn assertion_nulls_last() {
        let u = Assertion::UNKNOWN;
        let a = Assertion::known(Day(-5));
        let b = Assertion::known(Day(7));
        let mut v = vec![u, b, a, u, b];
        v.sort_by(|x, y| x.cmp_asc_nulls_last(*y));
        assert_eq!(v, [a, b, b, u, u]);
        v.sort_by(|x, y| x.cmp_desc_nulls_last(*y));
        assert_eq!(v, [b, b, a, u, u]);
        assert_eq!(u.cmp_asc_nulls_last(u), Ordering::Equal);
        assert_eq!(u.cmp_desc_nulls_last(u), Ordering::Equal);
        assert_eq!(a.cmp_asc_nulls_last(u), Ordering::Less);
        assert_eq!(a.cmp_desc_nulls_last(u), Ordering::Less);
        assert!(u < a);
    }

    #[test]
    fn assertion_serde() {
        let a = Assertion::known(Day::parse_iso("2024-12-01").unwrap());
        assert_eq!(serde_json::to_string(&a).unwrap(), "\"2024-12-01\"");
        assert_eq!(serde_json::to_string(&Assertion::UNKNOWN).unwrap(), "null");
        assert_eq!(
            serde_json::from_str::<Assertion>("\"2024-12-01\"").unwrap(),
            a
        );
        assert_eq!(
            serde_json::from_str::<Assertion>("null").unwrap(),
            Assertion::UNKNOWN
        );
        for bad in [
            "\"\"",
            "\"2024-02-30\"",
            "\"now\"",
            "\"2024-12-01T00:00:00Z\"",
            "5",
            "true",
        ] {
            assert!(serde_json::from_str::<Assertion>(bad).is_err(), "{bad}");
        }
        for s in [DAY_MIN, DAY_MAX] {
            let (y, m, d) = s.to_ymd();
            let iso = if y < 0 {
                format!("\"-{:04}-{m:02}-{d:02}\"", y.unsigned_abs())
            } else {
                format!("\"+{y:04}-{m:02}-{d:02}\"")
            };
            assert!(serde_json::from_str::<Assertion>(&iso).is_err(), "{iso}");
        }
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct Row {
            #[serde(default)]
            asserted_at: Assertion,
        }
        assert_eq!(
            serde_json::from_str::<Row>("{}").unwrap(),
            Row {
                asserted_at: Assertion::UNKNOWN
            }
        );
        let r = Row { asserted_at: a };
        let j = serde_json::to_string(&r).unwrap();
        assert_eq!(j, r#"{"asserted_at":"2024-12-01"}"#);
        assert_eq!(serde_json::from_str::<Row>(&j).unwrap(), r);
    }

    #[test]
    fn iso_writers_agree() {
        for raw in [
            0,
            -1,
            7305,
            -719_528,
            -719_529,
            2_932_896,
            2_932_897,
            i32::MIN + 1,
            i32::MAX - 1,
        ] {
            let d = Day(raw);
            let iso = d.to_iso_string().unwrap();
            assert_eq!(d.to_string(), iso);
            assert_eq!(format!("{d:?}"), format!("Day({raw} = {iso})"));
            assert_eq!(
                serde_json::to_value(d).unwrap(),
                serde_json::Value::String(iso.clone())
            );
            assert_eq!(serde_json::to_string(&d).unwrap(), format!("\"{iso}\""));
            assert_eq!(iso.parse::<Day>().unwrap(), d);
            let a = Assertion::known(d);
            assert_eq!(serde_json::to_string(&a).unwrap(), format!("\"{iso}\""));
        }
        assert_eq!(
            serde_json::to_string(&Assertion::from_raw(i32::MAX)).unwrap(),
            "null"
        );
        assert_eq!(Day(0).checked_add_days(-1), Some(Day(-1)));
        assert_eq!(Day(i32::MAX - 1).checked_add_days(1), None);
        assert_eq!(Day(i32::MIN + 1).checked_add_days(-1), None);
        assert_eq!(Day(i32::MAX).checked_add_days(1), None);
    }

    #[test]
    fn edge_coverage() {
        let k = |d| Assertion::known(Day(d));
        let u = Assertion::UNKNOWN;
        assert!(edge_covers(Day(10), DAY_MAX, u, u, Day(10), None));
        assert!(!edge_covers(Day(10), DAY_MAX, u, u, Day(9), None));
        assert!(!edge_covers(Day(10), DAY_MAX, u, u, Day(20), Some(Day(30))));
        assert!(!edge_covers(
            Day(10),
            DAY_MAX,
            k(25),
            u,
            Day(20),
            Some(Day(24))
        ));
        assert!(edge_covers(
            Day(10),
            DAY_MAX,
            k(25),
            u,
            Day(20),
            Some(Day(25))
        ));
        let c = |as_of, cut| edge_covers(Day(10), Day(20), k(5), k(30), Day(as_of), cut);
        assert!(c(15, None));
        assert!(!c(20, None));
        assert!(!c(25, Some(Day(30))));
        assert!(c(25, Some(Day(29))));
        assert!(c(19, Some(Day(29))));
        assert!(!c(9, Some(Day(29))));
        assert!(!edge_covers(
            Day(10),
            Day(20),
            k(5),
            u,
            Day(25),
            Some(Day(29))
        ));
        assert!(edge_covers(
            Day(10),
            Day(20),
            k(5),
            u,
            Day(19),
            Some(Day(29))
        ));
    }
}
