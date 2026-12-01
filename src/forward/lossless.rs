//! Decides whether a JSON log line can be rebuilt from the value that `serde_json` reads from it.
use serde::de::{Deserialize, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use std::{collections::HashSet, fmt};

/// Whether `line`, which must already have parsed as JSON, says nothing that its parsed value
/// has lost.
///
/// The parsed value drops whitespace, key order and the choice of string escapes, and the check
/// accepts that. It rejects a line that holds a repeated object key, because parsing keeps only
/// the last one, and a line that holds a number the parsed value cannot represent: an integer
/// outside the `i64` and `u64` range, or a fraction or exponent whose stored `f64` prints with
/// different digits than the line has.
///
/// Digits are compared after dropping leading and trailing zeros, so `1.50` and `1e3` pass, since
/// the stored value is the same number. A number like `0.1` passes too, because the nearest `f64`
/// prints back as `0.1`. The tradeoff is that the check compares shortest round trip text and
/// not exact binary values, which no log consumer can tell apart. When in doubt the line is
/// reported as lossy, because keeping a line costs bytes and dropping a needed one loses data.
pub(crate) fn is_lossless(line: &str) -> bool {
    numbers_are_exact(line) && !has_repeated_key(line)
}

/// Whether every number token in `line` survives parsing. Strings are skipped, so digits inside
/// them never count.
fn numbers_are_exact(line: &str) -> bool {
    let bytes = line.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => index = end_of_string(bytes, index),
            b'-' | b'0'..=b'9' => {
                let length = bytes[index..]
                    .iter()
                    .position(|byte| {
                        !matches!(byte, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                    })
                    .unwrap_or(bytes.len() - index);
                let Some(token) = line.get(index..index + length) else {
                    return false;
                };
                if !number_is_exact(token) {
                    return false;
                }

                index += length;
            }
            _ => index += 1,
        }
    }

    true
}

/// The index after the closing quote of the string that opens at `start`.
fn end_of_string(bytes: &[u8], start: usize) -> usize {
    let mut index = start + 1;
    while index < bytes.len() {
        match bytes[index] {
            b'\\' => index += 2,
            b'"' => return index + 1,
            _ => index += 1,
        }
    }

    bytes.len()
}

/// Whether the number written as `token` is stored without change.
fn number_is_exact(token: &str) -> bool {
    if !token.contains(['.', 'e', 'E']) {
        return token.parse::<i64>().is_ok() || token.parse::<u64>().is_ok();
    }

    let Ok(stored) = serde_json::from_str::<f64>(token) else {
        return false;
    };
    let Ok(printed) = serde_json::to_string(&stored) else {
        return false;
    };

    // A token that fails to split is not a number this check understands.
    match (decimal_parts(token), decimal_parts(&printed)) {
        (Some(written), Some(stored)) => written == stored,
        _ => false,
    }
}

/// A decimal number as its sign, its significant digits and the power of ten that scales them,
/// so that equal numbers have equal parts whatever their notation.
fn decimal_parts(text: &str) -> Option<(bool, String, i64)> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, written_exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));

    let all_digits = format!("{whole}{fraction}");
    let significant = all_digits.trim_start_matches('0').trim_end_matches('0');
    if significant.is_empty() {
        return Some((negative, String::new(), 0));
    }

    let trailing_zeros = all_digits.trim_start_matches('0').len() - significant.len();
    let exponent = written_exponent
        .checked_sub(i64::try_from(fraction.len()).ok()?)?
        .checked_add(i64::try_from(trailing_zeros).ok()?)?;

    Some((negative, significant.to_owned(), exponent))
}

/// Whether any object in `line` has the same key twice, after the keys are unescaped.
fn has_repeated_key(line: &str) -> bool {
    serde_json::from_str::<DistinctKeys>(line).is_err()
}

/// A JSON value that deserializes only when no object in it repeats a key.
struct DistinctKeys;

impl<'de> Deserialize<'de> for DistinctKeys {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(DistinctKeysVisitor)
    }
}

struct DistinctKeysVisitor;

impl<'de> Visitor<'de> for DistinctKeysVisitor {
    type Value = DistinctKeys;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any JSON value without repeated keys")
    }

    fn visit_bool<E: Error>(self, _: bool) -> Result<DistinctKeys, E> {
        Ok(DistinctKeys)
    }

    fn visit_i64<E: Error>(self, _: i64) -> Result<DistinctKeys, E> {
        Ok(DistinctKeys)
    }

    fn visit_u64<E: Error>(self, _: u64) -> Result<DistinctKeys, E> {
        Ok(DistinctKeys)
    }

    fn visit_f64<E: Error>(self, _: f64) -> Result<DistinctKeys, E> {
        Ok(DistinctKeys)
    }

    fn visit_str<E: Error>(self, _: &str) -> Result<DistinctKeys, E> {
        Ok(DistinctKeys)
    }

    fn visit_unit<E: Error>(self) -> Result<DistinctKeys, E> {
        Ok(DistinctKeys)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<DistinctKeys, A::Error> {
        while items.next_element::<DistinctKeys>()?.is_some() {}

        Ok(DistinctKeys)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<DistinctKeys, A::Error> {
        let mut seen = HashSet::new();
        while let Some(key) = entries.next_key::<String>()? {
            if !seen.insert(key) {
                return Err(A::Error::custom("repeated key"));
            }

            entries.next_value::<DistinctKeys>()?;
        }

        Ok(DistinctKeys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_lines_are_lossless() {
        for line in [
            r#"{}"#,
            r#"{"msg":"started","level":30,"runId":"r1"}"#,
            r#"{ "a" : [1, 2.5, {"b": null}], "c": true, "d": false }"#,
            r#"{"id":18446744073709551615,"low":-9223372036854775808,"zero":0,"neg":-0}"#,
            r#"{"latency":0.123,"ratio":1.5,"tiny":1e-7,"big":1.5E+300}"#,
            r#"{"padded":1.50,"exponent":1e3,"unit":1.0,"zero":0.0,"minus":-0.0}"#,
            r#"{"digits_in_text":"18446744073709551616 and 0.1000000000000000055511151231257827"}"#,
            r#"{"escaped":"quote \" 99999999999999999999 \\","next":1}"#,
            r#"{"same":{"a":1},"other":{"a":2},"list":[{"a":1},{"a":2}]}"#,
            "{\"unicode\":\"caf\u{e9}\",\"n\":3}",
        ] {
            assert!(is_lossless(line), "{line}");
        }
    }

    #[test]
    fn integers_outside_the_stored_range_are_lossy() {
        for line in [
            r#"{"id":18446744073709551616}"#,
            r#"{"id":-9223372036854775809}"#,
            r#"{"nested":[{"id":123456789012345678901234567890}]}"#,
            r#"{"first":1,"id":340282366920938463463374607431768211456}"#,
        ] {
            assert!(!is_lossless(line), "{line}");
        }
    }

    #[test]
    fn fractions_that_change_digits_are_lossy() {
        for line in [
            r#"{"v":9007199254740993.0}"#,
            r#"{"v":0.1000000000000000055511151231257827}"#,
            r#"{"v":1.00000000000000011102230246251565404}"#,
            r#"{"v":123456789.123456789123456789}"#,
            r#"{"v":1e-400}"#,
            r#"{"v":-1e-400}"#,
            r#"{"v":9007199254740993e0}"#,
        ] {
            assert!(!is_lossless(line), "{line}");
        }
    }

    #[test]
    fn repeated_keys_are_lossy() {
        for line in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"b":{"c":1,"c":1}}"#,
            r#"{"list":[{"a":1,"a":1}]}"#,
            r#"{"a":1,"a":2}"#,
        ] {
            assert!(!is_lossless(line), "{line}");
        }
    }

    #[test]
    fn decimal_parts_ignore_notation() {
        assert_eq!(decimal_parts("1.50"), decimal_parts("15e-1"));
        assert_eq!(decimal_parts("1e3"), decimal_parts("1000.0"));
        assert_eq!(decimal_parts("0.0"), decimal_parts("0e5"));
        assert_ne!(decimal_parts("1.5"), decimal_parts("-1.5"));
        assert_ne!(decimal_parts("1.5"), decimal_parts("1.6"));
        assert_ne!(decimal_parts("-0.0"), decimal_parts("0.0"));
        assert_eq!(decimal_parts("1e"), None);
    }

    #[test]
    fn stored_floats_agree_with_the_check() {
        // The stored value must print back the way the check expects, for numbers it accepts.
        for token in ["0.1", "0.123", "1e3", "2.5e-8", "1.7976931348623157e308"] {
            let stored: serde_json::Value = serde_json::from_str(token).unwrap();
            let again: serde_json::Value = serde_json::from_str(&stored.to_string()).unwrap();
            assert_eq!(stored, again);
            assert!(number_is_exact(token), "{token}");
        }
    }
}
