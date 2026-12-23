//! One rolling quota for all markets, including initial seeds and retries.
use std::{collections::VecDeque, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

// At weight 20 per 1,000-level snapshot, leave 200 of 2,400/min for
// exchangeInfo and other requests from this IP.
const CAP: usize = 110;
const WINDOW: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct SnapshotBudget(Mutex<Window>);

#[derive(Default)]
struct Window {
    sent: VecDeque<Instant>,
    blocked_until: Option<Instant>,
}

impl Window {
    fn reserve(&mut self, now: Instant) -> Option<Instant> {
        if let Some(until) = self.blocked_until.filter(|until| *until > now) {
            return Some(until);
        }
        while self.sent.front().is_some_and(|t| *t + WINDOW <= now) {
            self.sent.pop_front();
        }
        if self.sent.len() >= CAP {
            return Some(self.sent[0] + WINDOW);
        }
        self.sent.push_back(now);
        None
    }

    fn pause(&mut self, until: Instant) {
        self.blocked_until = self.blocked_until.max(Some(until));
    }
}

impl SnapshotBudget {
    pub(super) async fn acquire(&self) {
        loop {
            let wait = self.0.lock().await.reserve(Instant::now());
            let Some(until) = wait else { return };
            // A concurrent throttle response may extend the wait.
            sleep_until(until).await;
        }
    }

    pub(super) async fn observe(&self, response: &reqwest::Response) {
        if !matches!(response.status().as_u16(), 429 | 418) {
            return;
        }
        let now = Instant::now();
        let until = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(retry_delay)
            .and_then(|delay| now.checked_add(delay))
            .unwrap_or(now + WINDOW);
        self.0.lock().await.pause(until);
    }
}

fn retry_delay(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    date.signed_duration_since(chrono::Utc::now()).to_std().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_share_the_rolling_startup_quota() {
        let mut window = Window::default();
        let start = Instant::now();
        let later = start + Duration::from_secs(3);
        for _ in 0..100 {
            assert_eq!(window.reserve(start), None);
        }
        for _ in 100..CAP {
            assert_eq!(window.reserve(later), None);
        }
        assert_eq!(window.reserve(later), Some(start + WINDOW));
        for _ in 0..100 {
            assert_eq!(window.reserve(start + WINDOW), None);
        }
        assert_eq!(window.reserve(start + WINDOW), Some(later + WINDOW));
    }

    #[test]
    fn concurrent_throttles_cannot_shorten_a_pause() {
        let mut window = Window::default();
        let now = Instant::now();
        let until = now + retry_delay("90").unwrap();
        window.pause(until);
        window.pause(now + WINDOW);
        assert_eq!(window.reserve(now + WINDOW), Some(until));
        assert_eq!(window.reserve(until), None);
        assert_eq!(window.sent.len(), 1);
    }
}
