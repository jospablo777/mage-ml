//! When a time trigger runs next: a port of `PipelineSchedule.current_execution_date` and
//! `next_execution_date` (`mage_ai/orchestration/db/models/schedules.py`), in UTC. The Python
//! code is the reference: `mage_ai/tests/cli/test_rust_cli_triggers.py` compares both over a
//! matrix of intervals, start times, landing times and clocks.

use chrono::{DateTime, Datelike, Duration, TimeZone, Timelike, Utc};
use croner::Cron;
use croner::parser::{CronParser, Seconds};

#[derive(Debug, Clone)]
pub struct Schedule {
    pub interval: String,
    pub start_time: Option<DateTime<Utc>>,
    /// `settings.landing_time_enabled` of a time trigger.
    pub landing_time: bool,
    pub is_time: bool,
}

/// A schedule this port cannot compute as Python does (a cron with seconds, an unknown
/// form): the caller hands the command to the Python CLI.
#[derive(Debug, PartialEq, Eq)]
pub struct Unsupported(pub String);

fn cron(pattern: &str) -> Result<Cron, Unsupported> {
    // croniter reads 5 fields here; a sixth is its seconds, at the end, which croner reads
    // at the start: not the same schedule.
    if !pattern.starts_with('@') && pattern.split_whitespace().count() != 5 {
        return Err(Unsupported(format!("cron {pattern}")));
    }
    CronParser::builder()
        .seconds(Seconds::Disallowed)
        .build()
        .parse(pattern)
        .map_err(|error| Unsupported(format!("cron {pattern}: {error}")))
}

fn midnight(time: DateTime<Utc>) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(time.year(), time.month(), time.day(), 0, 0, 0)
        .unwrap()
}

fn days_in_month(year: i32, month: u32) -> u32 {
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    (Utc.with_ymd_and_hms(next_year, next_month, 1, 0, 0, 0)
        .unwrap()
        - Duration::days(1))
    .day()
}

fn with_clock(time: DateTime<Utc>, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(time.year(), time.month(), time.day(), hour, minute, second)
        .unwrap()
}

impl Schedule {
    fn landing(&self) -> Option<DateTime<Utc>> {
        let landing_intervals = ["@daily", "@hourly", "@monthly", "@weekly"];
        if self.is_time && self.landing_time && landing_intervals.contains(&self.interval.as_str())
        {
            self.start_time
        } else {
            None
        }
    }

    pub fn current_execution_date(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, Unsupported> {
        let interval = self.interval.as_str();
        if interval.is_empty() {
            return Ok(None);
        }
        let mut current = match interval {
            "@once" | "@always_on" => now,
            "@daily" => midnight(now),
            "@hourly" => with_clock(now, now.hour(), 0, 0),
            "@weekly" => {
                midnight(now) - Duration::days(i64::from(now.weekday().num_days_from_monday()))
            }
            "@monthly" => Utc
                .with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0)
                .unwrap(),
            pattern => {
                // croniter's get_prev: the last time strictly before now, to the second.
                let now = now.with_nanosecond(0).unwrap();
                cron(pattern)?
                    .find_previous_occurrence(&now, false)
                    .map_err(|error| Unsupported(format!("cron {pattern}: {error}")))?
            }
        };
        if let Some(start) = self.landing() {
            current = match interval {
                "@hourly" => with_clock(current, current.hour(), start.minute(), start.second()),
                "@daily" => with_clock(current, start.hour(), start.minute(), start.second()),
                "@weekly" => {
                    with_clock(current, start.hour(), start.minute(), start.second())
                        + Duration::days(i64::from(start.weekday().num_days_from_monday()))
                }
                // The start's day, or the month's last day when it has fewer (L-256).
                "@monthly" => Utc
                    .with_ymd_and_hms(
                        current.year(),
                        current.month(),
                        start
                            .day()
                            .min(days_in_month(current.year(), current.month())),
                        start.hour(),
                        start.minute(),
                        start.second(),
                    )
                    .unwrap(),
                _ => current,
            };
        }
        Ok(Some(current))
    }

    fn after(&self, execution: DateTime<Utc>) -> Result<DateTime<Utc>, Unsupported> {
        Ok(match self.interval.as_str() {
            "@daily" => execution + Duration::days(1),
            "@hourly" => execution + Duration::hours(1),
            "@weekly" => execution + Duration::weeks(1),
            "@monthly" => {
                if self.landing().is_some() {
                    let first = Utc
                        .with_ymd_and_hms(execution.year(), execution.month(), 1, 0, 0, 0)
                        .unwrap()
                        + Duration::days(32);
                    let month = Utc
                        .with_ymd_and_hms(first.year(), first.month(), 1, 0, 0, 0)
                        .unwrap();
                    self.current_execution_date(month)?.unwrap_or(month)
                } else {
                    let later = execution + Duration::days(32);
                    Utc.with_ymd_and_hms(
                        later.year(),
                        later.month(),
                        1,
                        later.hour(),
                        later.minute(),
                        later.second(),
                    )
                    .unwrap()
                }
            }
            pattern => {
                let execution = execution.with_nanosecond(0).unwrap();
                cron(pattern)?
                    .find_next_occurrence(&execution, false)
                    .map_err(|error| Unsupported(format!("cron {pattern}: {error}")))?
            }
        })
    }

    /// The next run, as `next_execution_date` answers it; None for @once and @`always_on`.
    pub fn next_execution_date(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, Unsupported> {
        let Some(current) = self.current_execution_date(now)? else {
            return Ok(None);
        };
        if matches!(self.interval.as_str(), "@once" | "@always_on") {
            return Ok(None);
        }
        if self.landing().is_some()
            && let Some(start) = self.start_time
        {
            if now < start {
                return Ok(Some(start));
            }
            if current > now {
                return Ok(Some(current));
            }
            return self.after(current).map(Some);
        }
        if let Some(start) = self.start_time
            && now < start
        {
            let mut first = self.current_execution_date(start)?.unwrap_or(start);
            if first < start {
                first = self.after(first)?;
            }
            return Ok(Some(first));
        }
        self.after(current).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    fn schedule(interval: &str, start: Option<&str>, landing: bool) -> Schedule {
        Schedule {
            interval: interval.to_string(),
            start_time: start.map(at),
            landing_time: landing,
            is_time: true,
        }
    }

    #[test]
    fn a_monthly_landing_time_late_in_the_month_stays_in_its_month() {
        // L-256: day 31 put February's date on March 3.
        let landing = schedule("@monthly", Some("2026-01-31T12:30:00Z"), true);
        for (now, expected) in [
            ("2027-02-10T00:00:00Z", "2027-02-28T12:30:00Z"),
            ("2028-02-10T00:00:00Z", "2028-02-29T12:30:00Z"),
            ("2027-04-02T00:00:00Z", "2027-04-30T12:30:00Z"),
            ("2027-12-05T00:00:00Z", "2027-12-31T12:30:00Z"),
        ] {
            assert_eq!(
                landing.current_execution_date(at(now)).unwrap(),
                Some(at(expected)),
                "{now}"
            );
        }
    }

    #[test]
    fn simple_intervals() {
        let now = at("2026-03-18T10:42:17Z"); // a Wednesday
        let next = |interval| {
            schedule(interval, None, false)
                .next_execution_date(now)
                .unwrap()
                .unwrap()
        };
        assert_eq!(next("@hourly"), at("2026-03-18T11:00:00Z"));
        assert_eq!(next("@daily"), at("2026-03-19T00:00:00Z"));
        assert_eq!(next("@weekly"), at("2026-03-23T00:00:00Z"));
        assert_eq!(next("@monthly"), at("2026-04-01T00:00:00Z"));
        assert_eq!(next("*/15 * * * *"), at("2026-03-18T10:45:00Z"));
        assert_eq!(next("0 9 * * 1"), at("2026-03-23T09:00:00Z"));
        for interval in ["@once", "@always_on"] {
            assert_eq!(
                schedule(interval, None, false)
                    .next_execution_date(now)
                    .unwrap(),
                None
            );
        }
    }

    #[test]
    fn a_start_time_ahead_is_the_first_run_on_or_after_it() {
        let now = at("2026-03-18T10:42:17Z");
        let daily = schedule("@daily", Some("2026-04-02T06:00:00Z"), false);
        assert_eq!(
            daily.next_execution_date(now).unwrap(),
            Some(at("2026-04-03T00:00:00Z"))
        );
        let landing = schedule("@daily", Some("2026-04-02T06:00:00Z"), true);
        assert_eq!(
            landing.next_execution_date(now).unwrap(),
            Some(at("2026-04-02T06:00:00Z"))
        );
    }

    #[test]
    fn landing_times_take_the_start_times_clock() {
        let now = at("2026-03-18T10:42:17Z");
        let daily = schedule("@daily", Some("2026-01-01T12:25:00Z"), true);
        assert_eq!(
            daily.next_execution_date(now).unwrap(),
            Some(at("2026-03-18T12:25:00Z"))
        );
        let hourly = schedule("@hourly", Some("2026-01-01T12:25:00Z"), true);
        assert_eq!(
            hourly.next_execution_date(now).unwrap(),
            Some(at("2026-03-18T11:25:00Z"))
        );
    }

    #[test]
    fn crons_with_seconds_go_to_python() {
        let six = schedule("0 0 * * * 5", None, false);
        assert!(six.next_execution_date(at("2026-03-18T10:42:17Z")).is_err());
    }
}
