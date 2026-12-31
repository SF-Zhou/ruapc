//! Parse time and size settings when building a configuration in Rust.
//! The destination field determines the integer type. Values that would
//! overflow or lose precision return an error. Serde and the bundled CLIs
//! use the same conversions automatically.
//!
//! ```
//! use ruapc::{SocketPoolConfig, units};
//!
//! let config = SocketPoolConfig {
//!     buffer_pool_memory: units::bytes("1GiB")?,
//!     ..SocketPoolConfig::stream_only()
//! };
//! assert_eq!(config.buffer_pool_memory, 1 << 30);
//! let timeout_ms: u64 = units::milliseconds("1h 30m")?;
//! assert_eq!(timeout_ms, 5_400_000);
//! # Ok::<(), String>(())
//! ```

use std::time::Duration;

use bytesize::Unit;
use serde::{Deserialize, Deserializer, Serializer};

fn narrow<T: TryFrom<u64>>(value: u64) -> Result<T, String> {
    value
        .try_into()
        .map_err(|_| format!("{value} is out of range for {}", std::any::type_name::<T>()))
}

fn parse_duration(mut input: &str) -> Result<Duration, String> {
    // humantime 2.4 can overflow normalizing a carry of exactly one second
    // at Duration::MAX. Parse each component and check the sum ourselves.
    let mut total = Duration::ZERO;
    loop {
        let mut saw_unit = false;
        let boundary = input.find(|c: char| {
            saw_unit |= c.is_alphabetic();
            saw_unit && c.is_ascii_digit()
        });
        let (part, rest) = input.split_at(boundary.unwrap_or(input.len()));
        if !saw_unit {
            return Err(format!("missing time unit in {part:?}, try 50us, 2s or 1h"));
        }
        let value = humantime::parse_duration(part).map_err(|error| error.to_string())?;
        total = total
            .checked_add(value)
            .ok_or("duration exceeds the supported range")?;
        if rest.is_empty() {
            return Ok(total);
        }
        input = rest;
    }
}

// Client timeouts have always used duration strings and support nanoseconds.
pub(crate) mod client_duration {
    use super::*;

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<Duration, D::Error> {
        parse_duration(&String::deserialize(de)?).map_err(serde::de::Error::custom)
    }

    pub(crate) fn serialize<S: Serializer>(value: &Duration, ser: S) -> Result<S::Ok, S::Error> {
        ser.collect_str(&humantime::format_duration(*value))
    }
}

fn duration<T: TryFrom<u64>>(input: &str, tick: Duration, unit: &str) -> Result<T, String> {
    let value = parse_duration(input)?;
    if !value.as_nanos().is_multiple_of(tick.as_nanos()) {
        return Err(format!("{input:?} must be a whole number of {unit}"));
    }
    let ticks = u64::try_from(value.as_nanos() / tick.as_nanos())
        .map_err(|_| format!("{input:?} exceeds u64 in {unit}"))?;
    narrow(ticks)
}

/// Parse a duration in whole seconds.
pub fn seconds<T: TryFrom<u64>>(input: &str) -> Result<T, String> {
    duration(input, Duration::from_secs(1), "seconds")
}

/// Parse a duration in whole milliseconds.
pub fn milliseconds<T: TryFrom<u64>>(input: &str) -> Result<T, String> {
    duration(input, Duration::from_millis(1), "milliseconds")
}

/// Parse a duration in whole microseconds.
pub fn microseconds<T: TryFrom<u64>>(input: &str) -> Result<T, String> {
    duration(input, Duration::from_micros(1), "microseconds")
}

/// Parse a size such as `64KiB` or `1.5GB` into a whole number of bytes.
pub fn bytes<T: TryFrom<u64>>(input: &str) -> Result<T, String> {
    // ByteSize::from_str saturates on overflow and truncates fractional
    // bytes. Use its unit vocabulary and check the decimal scaling here.
    let input = input.trim();
    let start = input
        .find(char::is_alphabetic)
        .ok_or_else(|| format!("missing size unit in {input:?}, try 16B, 4KiB or 1GiB"))?;
    let (number, suffix) = input.split_at(start);
    let unit = suffix.parse::<Unit>().map_err(|e| e.to_string())?;
    let invalid = || format!("expected a whole number of bytes in range, got {input:?}");
    let number = number.trim_end();
    let (whole, fraction) = match number.split_once('.') {
        Some(("", _) | (_, "")) => return Err(invalid()),
        Some(parts) => parts,
        None => (number, ""),
    };
    let fraction = fraction.trim_end_matches('0');
    let scale = 10u128
        .checked_pow(fraction.len().try_into().map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
    let scaled = format!("{whole}{fraction}")
        .parse::<u128>()
        .ok()
        .and_then(|n| n.checked_mul(unit.bytes().into()))
        .ok_or_else(invalid)?;
    if !scaled.is_multiple_of(scale) {
        return Err(invalid());
    }
    narrow(u64::try_from(scaled / scale).map_err(|_| invalid())?)
}

fn format_bytes(bytes: u64) -> String {
    use Unit::*;
    // Only scale when the result is exact, including for values above 2^53.
    let units = [
        ExbiByte, ExaByte, PebiByte, PetaByte, TebiByte, TeraByte, GibiByte, GigaByte, MebiByte,
        MegaByte, KibiByte, KiloByte,
    ];
    let unit = units
        .into_iter()
        .find(|u| bytes != 0 && bytes.is_multiple_of(u.bytes()))
        .unwrap_or(Byte);
    format!("{}{}", bytes / unit.bytes(), unit.symbol())
}

// Share each parser between Serde, the CLI and Rust configuration builders.
macro_rules! adapter {
    ($module:ident, $parse:ident, $format:expr) => {
        pub(crate) mod $module {
            use super::*;

            pub(crate) fn deserialize<'de, T: TryFrom<u64>, D: Deserializer<'de>>(
                de: D,
            ) -> Result<T, D::Error> {
                $parse(&String::deserialize(de)?).map_err(serde::de::Error::custom)
            }

            pub(crate) fn serialize<T: Copy + TryInto<u64>, S: Serializer>(
                value: &T,
                ser: S,
            ) -> Result<S::Ok, S::Error> {
                let n = (*value)
                    .try_into()
                    .map_err(|_| serde::ser::Error::custom("value exceeds u64"))?;
                ser.collect_str(&$format(n))
            }
        }
    };
}

adapter!(size, bytes, format_bytes);
#[cfg(any(target_os = "linux", feature = "rdma"))]
adapter!(millis, milliseconds, |n| humantime::format_duration(
    Duration::from_millis(n)
));
#[cfg(feature = "rdma")]
adapter!(micros, microseconds, |n| humantime::format_duration(
    Duration::from_micros(n)
));

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_units_are_exact_and_distinguish_si_and_iec() {
        assert_eq!(bytes::<u64>("1 MB").unwrap(), 1_000_000);
        assert_eq!(bytes::<u64>("1 MiB").unwrap(), 1_048_576);
        assert_eq!(bytes::<u64>("1.5GiB").unwrap(), 1536 * bytesize::MIB);
        for value in [0, 1, 1_000_000, 1 << 30, (1 << 53) + 1, u64::MAX] {
            assert_eq!(bytes::<u64>(&format_bytes(value)).unwrap(), value);
        }
        for input in [
            "", "1024", "KiB", "-1B", "1.1KiB", "1e6B", "1..2B", "0.001B", "1.5s", "16EiB",
        ] {
            assert!(bytes::<u64>(input).is_err(), "{input}");
        }
    }

    #[test]
    fn durations_never_round_or_wrap() {
        assert_eq!(seconds::<u32>("1m 30s").unwrap(), 90);
        assert_eq!(milliseconds::<u64>("1.25s").unwrap(), 1250);
        assert_eq!(microseconds::<u64>("1ms 5us").unwrap(), 1005);
        assert!(seconds::<u64>("1ms").is_err());
        assert!(milliseconds::<u64>("1000").is_err());
        assert!(milliseconds::<u32>("4294967296ms").is_err());
        assert!(microseconds::<u64>("18446744073709551615s").is_err());
        assert!(seconds::<u64>("18446744073709551615s 1000ms").is_err());
        for n in [0, 1, 3_600_000, u64::MAX] {
            let input = humantime::format_duration(Duration::from_millis(n)).to_string();
            assert_eq!(milliseconds::<u64>(&input).unwrap(), n);
        }
    }
}
