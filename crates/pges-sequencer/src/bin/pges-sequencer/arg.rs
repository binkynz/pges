//! Parsers of option values.

use std::time::Duration;

use pges_core::interval;
use pges_sequencer::sequencer;

/// `250ms`, `10s`, `1m`, `2h`.
fn duration(text: &str) -> Result<Duration, String> {
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("{text:?} has no unit (ms, s, m or h)"))?;
    let (number, unit) = text.split_at(split);
    let number: u64 = number
        .parse()
        .map_err(|_| format!("{text:?} is not a duration"))?;

    match unit {
        "ms" => Ok(Duration::from_millis(number)),
        "s" => Ok(Duration::from_secs(number)),
        "m" => Ok(Duration::from_secs(number.saturating_mul(60))),
        "h" => Ok(Duration::from_secs(number.saturating_mul(3600))),
        _ => Err(format!("{text:?}: the unit must be ms, s, m or h")),
    }
}

/// A [`duration`] from 1 ms to 30 days.
pub(crate) fn interval_arg(text: &str) -> Result<interval::Interval, String> {
    let duration = duration(text)?;

    interval::Interval::try_from(duration).map_err(|error| format!("{text:?}: {error}"))
}

/// A [`duration`] from 1 ms to 30 days, or zero for every batch.
pub(crate) fn token_interval(text: &str) -> Result<sequencer::TokenInterval, String> {
    let duration = duration(text)?;
    if duration.is_zero() {
        return Ok(sequencer::TokenInterval::EveryBatch);
    }

    let every =
        interval::Interval::try_from(duration).map_err(|error| format!("{text:?}: {error}"))?;

    Ok(sequencer::TokenInterval::Every(every))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn durations_need_a_unit() {
        assert_eq!(duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(duration("10s"), Ok(Duration::from_secs(10)));
        assert_eq!(duration("2m"), Ok(Duration::from_secs(120)));
        assert_eq!(duration("3h"), Ok(Duration::from_secs(10_800)));
        assert_eq!(duration("0s"), Ok(Duration::ZERO));
        for bad in ["", "10", "s", "1d", "1H", "-1s", "1.5s", "1h30m"] {
            assert!(duration(bad).is_err(), "{bad:?}");
        }
    }

    /// [`interval::Interval::MAX`] in milliseconds.
    const MAX_MILLIS: u64 = interval::Interval::MAX.get().as_millis() as u64;

    proptest! {
        /// Every whole number with a unit parses to that many units.
        #[test]
        fn a_number_and_a_unit_parse_to_that_duration(number in 0_u64..=u64::MAX / 3600) {
            prop_assert_eq!(duration(&format!("{number}ms")), Ok(Duration::from_millis(number)));
            prop_assert_eq!(duration(&format!("{number}s")), Ok(Duration::from_secs(number)));
            prop_assert_eq!(duration(&format!("{number}m")), Ok(Duration::from_secs(number * 60)));
            prop_assert_eq!(duration(&format!("{number}h")), Ok(Duration::from_secs(number * 3600)));
        }

        /// Any text either parses or is refused with a message naming it; nothing panics.
        #[test]
        fn any_text_parses_or_is_refused(text in ".{0,12}") {
            if let Err(message) = duration(&text) {
                prop_assert!(message.starts_with(&format!("{text:?}")), "{}", message);
            }
        }

        /// An interval is exactly a duration from 1 ms to 30 days; a token interval also takes zero.
        #[test]
        fn intervals_take_exactly_the_checked_range(millis in 0_u64..=MAX_MILLIS + 1) {
            let text = format!("{millis}ms");
            let in_range = (1..=MAX_MILLIS).contains(&millis);

            prop_assert_eq!(interval_arg(&text).is_ok(), in_range);
            prop_assert_eq!(token_interval(&text).is_ok(), in_range || millis == 0);
            if let Ok(interval) = interval_arg(&text) {
                prop_assert_eq!(interval.get(), Duration::from_millis(millis));
            }
        }
    }
}
