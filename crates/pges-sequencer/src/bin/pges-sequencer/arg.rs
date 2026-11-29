//! Parsers of option values.

use std::time::Duration;

use pges_core::interval;
use pges_sequencer::sequencer;

/// `250ms`, `10s`, `1m`.
pub(crate) fn duration(text: &str) -> Result<Duration, String> {
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("{text:?} has no unit (ms, s or m)"))?;
    let (number, unit) = text.split_at(split);
    let number: u64 = number
        .parse()
        .map_err(|_| format!("{text:?} is not a duration"))?;

    match unit {
        "ms" => Ok(Duration::from_millis(number)),
        "s" => Ok(Duration::from_secs(number)),
        "m" => Ok(Duration::from_secs(number.saturating_mul(60))),
        _ => Err(format!("{text:?}: the unit must be ms, s or m")),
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
    use super::*;

    #[test]
    fn durations_need_a_unit() {
        assert_eq!(duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(duration("10s"), Ok(Duration::from_secs(10)));
        assert_eq!(duration("2m"), Ok(Duration::from_secs(120)));
        assert_eq!(duration("0s"), Ok(Duration::ZERO));
        for bad in ["", "10", "s", "1h", "-1s", "1.5s"] {
            assert!(duration(bad).is_err(), "{bad:?}");
        }
    }
}
