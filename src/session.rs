//! U.S. equity market session tagging.
//!
//! A 0DTE trader reads the same headline very differently at 10:04 ET and at
//! 21:40 ET: one is tradeable now, the other gaps the open. Every event is
//! therefore tagged with the session it landed in — pre-market, regular,
//! after-hours, or closed — computed against the real NYSE calendar: weekends,
//! the nine annual holidays (Good Friday included, via the Easter computus),
//! observed shifts, 13:00 early closes, and DST-correct Eastern time.
//!
//! Pure calendar arithmetic. No feed, no API, nothing to poll: the rules that
//! generate the NYSE schedule are stable and computable, so we compute them.

use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc, Weekday};
use chrono_tz::America::New_York;
use serde::{Deserialize, Serialize};

/// Which part of the U.S. equity trading day an instant falls in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketSession {
    /// 04:00–09:30 ET on a trading day.
    PreMarket,
    /// 09:30–16:00 ET (09:30–13:00 on an early-close day).
    Regular,
    /// 16:00–20:00 ET (13:00–17:00 on an early-close day).
    AfterHours,
    /// Overnight, weekend, or exchange holiday.
    Closed,
}

impl MarketSession {
    pub fn as_str(&self) -> &'static str {
        match self {
            MarketSession::PreMarket => "pre_market",
            MarketSession::Regular => "regular",
            MarketSession::AfterHours => "after_hours",
            MarketSession::Closed => "closed",
        }
    }
}

/// The session an instant falls in, NYSE calendar and Eastern clock applied.
pub fn session_at(ts: DateTime<Utc>) -> MarketSession {
    let local = ts.with_timezone(&New_York);
    let date = local.date_naive();

    if matches!(date.weekday(), Weekday::Sat | Weekday::Sun) || is_holiday(date) {
        return MarketSession::Closed;
    }

    let minutes = (local.hour() * 60 + local.minute()) as i32;
    let close = if is_early_close(date) {
        13 * 60
    } else {
        16 * 60
    };
    // Extended-hours venues track the early close: a shortened day ends the
    // post-market session early too.
    let after_end = close + 4 * 60;

    match minutes {
        m if (4 * 60..9 * 60 + 30).contains(&m) => MarketSession::PreMarket,
        m if (9 * 60 + 30..close).contains(&m) => MarketSession::Regular,
        m if (close..after_end).contains(&m) => MarketSession::AfterHours,
        _ => MarketSession::Closed,
    }
}

/// NYSE full-closure holidays for the given date's year, with observed shifts:
/// a holiday on Saturday closes the preceding Friday, on Sunday the following
/// Monday. Exception per exchange practice: New Year's Day falling on Saturday
/// is not observed at all (Dec 31 remains a full trading day).
fn is_holiday(date: NaiveDate) -> bool {
    holidays(date.year()).contains(&date)
}

fn holidays(year: i32) -> Vec<NaiveDate> {
    let mut days = Vec::with_capacity(10);

    if let Some(observed) = observe(fixed(year, 1, 1), true) {
        days.push(observed);
    }
    days.push(nth_weekday(year, 1, Weekday::Mon, 3)); // Martin Luther King Jr. Day
    days.push(nth_weekday(year, 2, Weekday::Mon, 3)); // Washington's Birthday
    days.push(easter(year) - chrono::Days::new(2)); // Good Friday
    days.push(last_weekday(year, 5, Weekday::Mon)); // Memorial Day
    if let Some(observed) = observe(fixed(year, 6, 19), false) {
        days.push(observed); // Juneteenth
    }
    if let Some(observed) = observe(fixed(year, 7, 4), false) {
        days.push(observed); // Independence Day
    }
    days.push(nth_weekday(year, 9, Weekday::Mon, 1)); // Labor Day
    days.push(nth_weekday(year, 11, Weekday::Thu, 4)); // Thanksgiving
    if let Some(observed) = observe(fixed(year, 12, 25), false) {
        days.push(observed); // Christmas
    }

    days
}

/// The 13:00 ET early closes: the day after Thanksgiving, Christmas Eve when
/// it is a weekday short of the observed holiday, and July 3 when July 4 is
/// itself a weekday holiday.
fn is_early_close(date: NaiveDate) -> bool {
    let year = date.year();

    if date == nth_weekday(year, 11, Weekday::Thu, 4) + chrono::Days::new(1) {
        return true;
    }

    let christmas_eve = fixed(year, 12, 24);
    if date == christmas_eve
        && matches!(
            christmas_eve.weekday(),
            Weekday::Mon | Weekday::Tue | Weekday::Wed | Weekday::Thu
        )
    {
        return true;
    }

    let july_third = fixed(year, 7, 3);
    let july_fourth_is_weekday_holiday = matches!(
        fixed(year, 7, 4).weekday(),
        Weekday::Tue | Weekday::Wed | Weekday::Thu | Weekday::Fri
    );
    if date == july_third
        && july_fourth_is_weekday_holiday
        && !matches!(july_third.weekday(), Weekday::Sat | Weekday::Sun)
    {
        return true;
    }

    false
}

fn fixed(year: i32, month: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, month, day).expect("static calendar date")
}

/// Saturday observes on the preceding Friday, Sunday on the following Monday.
/// `saturday_skips` encodes the New-Year's exception: the Friday would fall in
/// the prior year, and the exchange simply does not observe it.
fn observe(date: NaiveDate, saturday_skips: bool) -> Option<NaiveDate> {
    match date.weekday() {
        Weekday::Sat if saturday_skips => None,
        Weekday::Sat => Some(date - chrono::Days::new(1)),
        Weekday::Sun => Some(date + chrono::Days::new(1)),
        _ => Some(date),
    }
}

fn nth_weekday(year: i32, month: u32, weekday: Weekday, nth: u32) -> NaiveDate {
    let first = fixed(year, month, 1);
    let offset = (7 + weekday.num_days_from_monday() - first.weekday().num_days_from_monday()) % 7;
    first + chrono::Days::new((offset + (nth - 1) * 7) as u64)
}

fn last_weekday(year: i32, month: u32, weekday: Weekday) -> NaiveDate {
    let first_next = if month == 12 {
        fixed(year + 1, 1, 1)
    } else {
        fixed(year, month + 1, 1)
    };
    let last = first_next - chrono::Days::new(1);
    let offset = (7 + last.weekday().num_days_from_monday() - weekday.num_days_from_monday()) % 7;
    last - chrono::Days::new(offset as u64)
}

/// Gregorian Easter Sunday (anonymous computus). Needed only for Good Friday.
fn easter(year: i32) -> NaiveDate {
    let a = year % 19;
    let b = year / 100;
    let c = year % 100;
    let d = b / 4;
    let e = b % 4;
    let f = (b + 8) / 25;
    let g = (b - f + 1) / 3;
    let h = (19 * a + b - d - g + 15) % 30;
    let i = c / 4;
    let k = c % 4;
    let l = (32 + 2 * e + 2 * i - h - k) % 7;
    let m = (a + 11 * h + 22 * l) / 451;
    let month = (h + l - 7 * m + 114) / 31;
    let day = (h + l - 7 * m + 114) % 31 + 1;
    fixed(year, month as u32, day as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap()
    }

    #[test]
    fn regular_hours_on_an_ordinary_summer_friday() {
        // 2026-07-31 is a Friday; 14:30 UTC = 10:30 EDT.
        assert_eq!(session_at(at(2026, 7, 31, 14, 30)), MarketSession::Regular);
        // 12:00 UTC = 08:00 EDT.
        assert_eq!(session_at(at(2026, 7, 31, 12, 0)), MarketSession::PreMarket);
        // 21:00 UTC = 17:00 EDT.
        assert_eq!(
            session_at(at(2026, 7, 31, 21, 0)),
            MarketSession::AfterHours
        );
        // 02:00 UTC = 22:00 EDT the prior evening.
        assert_eq!(session_at(at(2026, 7, 31, 2, 0)), MarketSession::Closed);
    }

    #[test]
    fn the_open_is_dst_aware() {
        // Winter: 14:30 UTC is exactly 09:30 EST — the opening bell.
        assert_eq!(session_at(at(2026, 1, 5, 14, 30)), MarketSession::Regular);
        assert_eq!(session_at(at(2026, 1, 5, 14, 29)), MarketSession::PreMarket);
        // Summer: 13:30 UTC is 09:30 EDT.
        assert_eq!(session_at(at(2026, 6, 15, 13, 30)), MarketSession::Regular);
        assert_eq!(
            session_at(at(2026, 6, 15, 13, 29)),
            MarketSession::PreMarket
        );
    }

    #[test]
    fn weekends_and_holidays_are_closed_all_day() {
        // Saturday midday.
        assert_eq!(session_at(at(2026, 8, 1, 15, 0)), MarketSession::Closed);
        // MLK Day 2026 is Monday Jan 19.
        assert_eq!(session_at(at(2026, 1, 19, 15, 0)), MarketSession::Closed);
        // Good Friday 2026 is April 3 (Easter is April 5).
        assert_eq!(session_at(at(2026, 4, 3, 15, 0)), MarketSession::Closed);
        // Thanksgiving 2026 is Thursday Nov 26.
        assert_eq!(session_at(at(2026, 11, 26, 16, 0)), MarketSession::Closed);
    }

    #[test]
    fn observed_shifts_apply() {
        // July 4 2026 is a Saturday, so Friday July 3 is the observed closure.
        assert_eq!(session_at(at(2026, 7, 3, 15, 0)), MarketSession::Closed);
        // And because July 3 is the holiday itself, it is not an early close.
        assert!(!is_early_close(fixed(2026, 7, 3)));
        // Juneteenth 2027 is a Saturday: observed Friday June 18.
        assert!(is_holiday(fixed(2027, 6, 18)));
        // Christmas 2027 is a Saturday: observed Friday Dec 24.
        assert!(is_holiday(fixed(2027, 12, 24)));
        // New Year's Day 2028 is a Saturday: NOT observed, Dec 31 2027 trades.
        assert!(!is_holiday(fixed(2027, 12, 31)));
    }

    #[test]
    fn early_close_days_end_the_regular_session_at_one_pm() {
        // Friday after Thanksgiving 2026 is Nov 27. 17:30 UTC = 12:30 EST.
        assert_eq!(session_at(at(2026, 11, 27, 17, 30)), MarketSession::Regular);
        // 18:30 UTC = 13:30 EST — after the early close.
        assert_eq!(
            session_at(at(2026, 11, 27, 18, 30)),
            MarketSession::AfterHours
        );
        // 22:30 UTC = 17:30 EST — extended hours are over too.
        assert_eq!(session_at(at(2026, 11, 27, 22, 30)), MarketSession::Closed);
        // Christmas Eve 2026 is a Thursday: early close.
        assert!(is_early_close(fixed(2026, 12, 24)));
    }

    #[test]
    fn computus_produces_known_easters() {
        assert_eq!(easter(2026), fixed(2026, 4, 5));
        assert_eq!(easter(2027), fixed(2027, 3, 28));
        assert_eq!(easter(2030), fixed(2030, 4, 21));
    }

    #[test]
    fn serde_uses_snake_case_strings() {
        assert_eq!(
            serde_json::to_string(&MarketSession::PreMarket).unwrap(),
            "\"pre_market\""
        );
        let parsed: MarketSession = serde_json::from_str("\"after_hours\"").unwrap();
        assert_eq!(parsed, MarketSession::AfterHours);
    }
}
