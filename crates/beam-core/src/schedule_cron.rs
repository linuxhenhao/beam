//! Five-field UTC Cron occurrence calculation.
//!
//! Expressions keep BEAM's existing syntax: exactly five fields
//! (`minute hour day-of-month month day-of-week`) with no seconds field and no
//! timezone configuration. Occurrences are always evaluated as UTC.
//!
//! `croner` is used only for occurrence calculation. Its default parser
//! follows classic Vixie semantics: day-of-month and day-of-week are ORed when
//! both are restricted, and day-of-week `7` is Sunday, the same as `0`.

use std::str::FromStr;

use chrono::{DateTime, SecondsFormat, Utc};
use croner::Cron;

pub const CRON_FIELD_COUNT: usize = 5;

fn parse_five_field(expr: &str) -> Result<Cron, String> {
    let fields = expr.split_whitespace().count();
    if fields != CRON_FIELD_COUNT {
        return Err(format!(
            "cron expression must have {CRON_FIELD_COUNT} fields \
             (minute hour day-of-month month day-of-week), got {fields}: {expr:?}"
        ));
    }
    Cron::from_str(expr).map_err(|err| format!("invalid cron expression {expr:?}: {err}"))
}

pub fn validate_five_field_cron(expr: &str) -> Result<(), String> {
    parse_five_field(expr).map(|_| ())
}

/// Human-facing Cron text always names UTC, without duplicating the suffix.
pub fn display_with_utc(display: &str) -> String {
    if display.to_ascii_uppercase().contains("UTC") {
        display.to_string()
    } else {
        format!("{display} (UTC)")
    }
}

/// First occurrence strictly after `after`, evaluated in UTC.
pub fn next_utc_occurrence(expr: &str, after: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    let schedule = parse_five_field(expr)?;
    schedule
        .find_next_occurrence(&after, false)
        .map_err(|err| format!("cron expression {expr:?} has no next occurrence: {err}"))
}

/// First occurrence strictly after `after` as a millisecond RFC3339 UTC string.
pub fn next_utc_occurrence_rfc3339(expr: &str, after: DateTime<Utc>) -> Result<String, String> {
    Ok(next_utc_occurrence(expr, after)?.to_rfc3339_opts(SecondsFormat::Millis, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(value: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(value)
            .expect("valid rfc3339")
            .with_timezone(&Utc)
    }

    #[test]
    fn two_occurrences_advance_strictly_forward() {
        let first = next_utc_occurrence("0 9 * * *", utc("2026-06-01T08:59:59Z")).unwrap();
        assert_eq!(first, utc("2026-06-01T09:00:00Z"));
        let second = next_utc_occurrence("0 9 * * *", first).unwrap();
        assert_eq!(second, utc("2026-06-02T09:00:00Z"));
        assert!(second > first);
    }

    #[test]
    fn utc_calendar_boundaries() {
        assert_eq!(
            next_utc_occurrence("0 0 1 * *", utc("2026-01-31T23:59:59Z")).unwrap(),
            utc("2026-02-01T00:00:00Z")
        );
        assert_eq!(
            next_utc_occurrence("0 0 * * *", utc("2026-12-31T23:59:59Z")).unwrap(),
            utc("2027-01-01T00:00:00Z")
        );
        assert_eq!(
            next_utc_occurrence("0 0 29 2 *", utc("2026-01-01T00:00:00Z")).unwrap(),
            utc("2028-02-29T00:00:00Z")
        );
    }

    #[test]
    fn sunday_zero_and_seven_are_the_same() {
        let after = utc("2026-12-04T12:00:00Z"); // Friday
        let sunday_zero = next_utc_occurrence("0 0 * * 0", after).unwrap();
        let sunday_seven = next_utc_occurrence("0 0 * * 7", after).unwrap();
        assert_eq!(sunday_zero, utc("2026-12-06T00:00:00Z"));
        assert_eq!(sunday_zero, sunday_seven);
        assert_eq!(
            next_utc_occurrence("0 0 * * 0,7", after).unwrap(),
            sunday_zero
        );
    }

    #[test]
    fn day_of_month_and_day_of_week_use_or_semantics() {
        // Classic Vixie cron: when both fields are restricted, either may match.
        // 2026-01-05 is the first Monday after 2026-01-02, before 2026-02-01.
        assert_eq!(
            next_utc_occurrence("0 0 1 * 1", utc("2026-01-02T00:00:01Z")).unwrap(),
            utc("2026-01-05T00:00:00Z")
        );
    }

    #[test]
    fn seconds_and_timezone_fields_are_not_accepted() {
        let after = utc("2026-01-01T00:00:00Z");
        assert!(next_utc_occurrence("0 0 9 * * *", after).is_err());
        assert!(next_utc_occurrence("0 9 * * * UTC", after).is_err());
    }

    #[test]
    fn display_names_utc_once() {
        assert_eq!(display_with_utc("0 9 * * *"), "0 9 * * * (UTC)");
        assert_eq!(display_with_utc("每天 9:00 (UTC)"), "每天 9:00 (UTC)");
    }
}
