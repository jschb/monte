//! How long after the venue stamped a message it reached the recorder.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use monte_core::Timestamp;
use monte_feed::MarketDataUpdate;
use std::{collections::BTreeMap, fmt::Write, path::Path};

const NS_PER_SECOND: u64 = 1_000_000_000;
const NS_PER_HOUR: u64 = 3_600 * NS_PER_SECOND;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Book,
    Trade,
}

#[derive(Debug, Default)]
pub(crate) struct Delays {
    /// The latest venue time of the book.
    latest_book: Option<Timestamp>,
    /// The receive and venue time of the last message counted of each kind.
    last: BTreeMap<Kind, (Timestamp, Timestamp)>,
    /// Delays in ns by receive hour, negative where the venue's clock is ahead.
    hours: BTreeMap<(u64, Kind), Vec<i64>>,
    /// The same by receive second, both kinds together, each with when its
    /// message was received.
    seconds: BTreeMap<u64, Vec<(i64, Timestamp)>>,
}

impl Delays {
    pub(crate) fn observe(&mut self, update: &MarketDataUpdate) {
        let Some(venue_ns) = update.header.venue_timestamp_ns else {
            return;
        };
        let kind = if update.as_trade_update().is_some() {
            Kind::Trade
        } else {
            Kind::Book
        };
        let is_image = update.as_book_snapshot().is_some();
        self.record(kind, is_image, update.timestamp(), venue_ns);
    }

    /// Counts a message once, however many levels or trades it carries. A full
    /// book image counts only if it is newer than the book before it: those a
    /// recorder writes itself repeat an older venue time. The first one may be
    /// such an image, so it doesn't count either.
    fn record(&mut self, kind: Kind, is_image: bool, received_ns: Timestamp, venue_ns: Timestamp) {
        if kind == Kind::Book {
            let latest = self.latest_book;
            self.latest_book = latest.max(Some(venue_ns));
            if is_image && latest.is_none_or(|latest| venue_ns <= latest) {
                return;
            }
        }
        if self.last.insert(kind, (received_ns, venue_ns)) == Some((received_ns, venue_ns)) {
            return;
        }
        let delay = received_ns as i64 - venue_ns as i64;
        let hour = received_ns / NS_PER_HOUR;
        self.hours.entry((hour, kind)).or_default().push(delay);
        let second = received_ns / NS_PER_SECOND;
        self.seconds.entry(second).or_default().push((delay, received_ns));
    }

    /// A table by hour, then over the whole window.
    pub(crate) fn report(&self) -> Result<String> {
        ensure!(
            !self.hours.is_empty(),
            "this recording has no venue times, so its delay is unknown"
        );
        let mut out = format!(
            "{:<18}{:<7}{:>10}{:>10}{:>10}{:>10}{:>10}{:>10}\n",
            "hour (UTC)", "type", "messages", "min ms", "median", "p95", "p99", "max"
        );
        let mut all: BTreeMap<Kind, Vec<i64>> = BTreeMap::new();
        for ((hour, kind), delays) in &mut self.hours.clone() {
            let start = DateTime::<Utc>::from_timestamp_nanos((hour * NS_PER_HOUR) as i64);
            let label = start.format("%Y-%m-%d %H:%M").to_string();
            writeln!(out, "{}", row(&label, *kind, delays))?;
            all.entry(*kind).or_default().append(delays);
        }
        for (kind, delays) in &mut all {
            writeln!(out, "{}", row("all", *kind, delays))?;
        }
        let early = all.values().flatten().filter(|&&delay| delay < 0).count();
        if early > 0 {
            writeln!(
                out,
                "warning: {early} messages arrived before the venue stamped them, so the \
                 recorder's clock was behind the venue's and every delay here is too short"
            )?;
        }
        Ok(out)
    }

    /// Write `RecordedVenue` samples, one per second and leg: the message with
    /// the median delay for responses, and the same delay for requests, which a
    /// recording cannot measure.
    pub(crate) fn write_latency_csv(&self, path: &Path) -> Result<()> {
        std::fs::write(path, self.latency_csv()?)
            .with_context(|| format!("failed to write {}", path.display()))
    }

    fn latency_csv(&self) -> Result<String> {
        let mut out = String::from("leg,departure_ns,latency_ns\n");
        for messages in self.seconds.values() {
            let mut messages = messages.clone();
            messages.sort_unstable();
            let (delay, received_ns) = percentile(&messages, 50);
            let delay = u64::try_from(delay).context(
                "messages arrived before the venue stamped them, so the recorder's clock was \
                 behind the venue's and these delays can't be replayed",
            )?;
            for leg in ["alo_submit", "non_alo_submit", "cancel"] {
                writeln!(out, "{leg},{received_ns},{delay}")?;
            }
            writeln!(
                out,
                "response,{},{delay}",
                received_ns.saturating_sub(delay)
            )?;
        }
        Ok(out)
    }
}

fn row(label: &str, kind: Kind, delays: &mut [i64]) -> String {
    delays.sort_unstable();
    let kind = match kind {
        Kind::Book => "book",
        Kind::Trade => "trade",
    };
    let mut row = format!("{label:<18}{kind:<7}{:>10}", delays.len());
    for percent in [0, 50, 95, 99, 100] {
        let ms = percentile(delays, percent) as f64 / 1e6;
        row.push_str(&format!("{ms:>10.2}"));
    }
    row
}

/// The nearest-rank percentile of `sorted`, which must not be empty.
fn percentile<T: Copy>(sorted: &[T], percent: usize) -> T {
    sorted[(sorted.len() * percent).div_ceil(100).max(1) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;
    const HOUR: u64 = 500_000 * NS_PER_HOUR;

    const IMAGE: bool = true;
    const UPDATE: bool = false;

    fn delays(messages: &[(Kind, bool, u64, i64)]) -> Delays {
        let mut delays = Delays::default();
        for &(kind, is_image, received_ms, delay_ms) in messages {
            let received = HOUR + received_ms * MS;
            let venue = received as i64 - delay_ms * MS as i64;
            delays.record(kind, is_image, received, venue as u64);
        }
        delays
    }

    #[test]
    fn each_message_counts_once_in_the_hour_it_arrived() {
        let delays = delays(&[
            // The first image only sets where to start.
            (Kind::Book, IMAGE, 0, 5_000),
            // Two levels of one message.
            (Kind::Book, UPDATE, 1_000, 80),
            (Kind::Book, UPDATE, 1_000, 80),
            // The recorder's own image of that book, then one of an older one.
            (Kind::Book, IMAGE, 60_000, 59_080),
            (Kind::Book, IMAGE, 60_001, 59_500),
            // A venue's image is newer than the book before it.
            (Kind::Book, IMAGE, 61_000, 70),
            // Trades can arrive out of order, or share a venue time.
            (Kind::Trade, UPDATE, 5_000, 50),
            (Kind::Trade, UPDATE, 5_001, 90),
            (Kind::Trade, UPDATE, 5_002, 91),
            (Kind::Book, UPDATE, 3_600_000, 100),
        ]);
        let ms = |hour, kind| -> Vec<i64> {
            let delays = &delays.hours[&(HOUR / NS_PER_HOUR + hour, kind)];
            delays.iter().map(|delay| delay / MS as i64).collect()
        };
        assert_eq!(ms(0, Kind::Book), [80, 70]);
        assert_eq!(ms(0, Kind::Trade), [50, 90, 91]);
        assert_eq!(ms(1, Kind::Book), [100]);
    }

    #[test]
    fn the_report_gives_nearest_rank_percentiles() {
        let messages: Vec<_> = (1..=100)
            .map(|index| (Kind::Book, UPDATE, 1_000 * index, index as i64))
            .collect();
        let report = delays(&messages).report().unwrap();
        let all: Vec<_> = report.lines().last().unwrap().split_whitespace().collect();
        assert_eq!(
            all,
            [
                "all", "book", "100", "1.00", "50.00", "95.00", "99.00", "100.00"
            ]
        );
        assert!(Delays::default().report().is_err());
    }

    #[test]
    fn latency_samples_are_the_message_with_the_median_delay_of_each_second() {
        let delays = delays(&[
            (Kind::Book, UPDATE, 2_200, 80),
            (Kind::Book, UPDATE, 2_300, 90),
            (Kind::Book, UPDATE, 2_600, 200),
        ]);
        // When it was really received, so a run shorter than a second has it.
        let at = HOUR + 2_300 * MS;
        assert_eq!(
            delays.latency_csv().unwrap(),
            format!(
                "leg,departure_ns,latency_ns\nalo_submit,{at},90000000\n\
                 non_alo_submit,{at},90000000\ncancel,{at},90000000\n\
                 response,{},90000000\n",
                at - 90 * MS
            )
        );
    }

    #[test]
    fn a_clock_behind_the_venue_is_reported_and_not_replayed() {
        let messages = [(Kind::Book, UPDATE, 2_000, -5)];
        assert!(delays(&messages).latency_csv().is_err());
        let report = delays(&messages).report().unwrap();
        assert!(report.contains("warning: 1 messages"), "{report}");
    }
}
