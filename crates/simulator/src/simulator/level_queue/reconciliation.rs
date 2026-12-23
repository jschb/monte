//! Match trades to book changes in either arrival order. Kraken Futures
//! supplies a shared venue timestamp, so several reductions at one price
//! can be outstanding at once. Other feeds use a receive-time window.
//!
//! The book counts each trade once. Each simulated order also needs to
//! know how much of that trade reached its own place in the queue.

use super::{LevelFeed, LevelKey, QTY_EPSILON, Timestamp};
use std::{
    collections::{BTreeMap, VecDeque},
    ops::Bound,
};

/// Trades received before their book changes, at one price.
#[derive(Clone, Debug, Default)]
pub(super) struct Traded {
    pub at: Timestamp,
    pub quantity: f64,
    by_venue_time: BTreeMap<Timestamp, f64>,
}

impl Traded {
    pub fn add(&mut self, timestamp: Timestamp, batch: Option<Timestamp>, quantity: f64) {
        self.at = timestamp;
        self.quantity += quantity;
        if let Some(at) = batch {
            *self.by_venue_time.entry(at).or_default() += quantity;
        }
    }

    /// Return whether any deduction survives the new absolute level. An older
    /// deletion cannot retire a print from a later lifetime of the price.
    pub fn reconcile(&mut self, at: Timestamp, before: f64, after: f64) -> bool {
        if let Some(size) = self.by_venue_time.get_mut(&at) {
            *size -= (before - after).max(0.0);
        }
        self.by_venue_time.retain(|time, size| {
            (*time > at || (*time == at && after > QTY_EPSILON)) && *size > QTY_EPSILON
        });
        self.quantity = self.by_venue_time.values().sum();
        !self.by_venue_time.is_empty()
    }
}

/// Book reductions received before their trades. The first order sequence
/// after a reduction bounds which orders the delayed trade can fill.
#[derive(Clone, Debug, Default)]
pub(super) struct ShownDrops {
    levels: BTreeMap<(LevelKey, Option<Timestamp>), ShownDrop>,
    earliest: Option<Timestamp>,
}

#[derive(Clone, Debug)]
struct ShownDrop {
    // Keep the common single cutoff inline. Only allocate when an order
    // joined between two drops that the same print might explain.
    latest: DropQuantity,
    earlier: VecDeque<DropQuantity>,
}

#[derive(Clone, Copy, Debug)]
struct DropQuantity {
    at: Timestamp,
    quantity: f64,
    next_order_sequence: u64,
}

impl ShownDrop {
    fn expire_earlier(&mut self, timestamp: Timestamp, lead: Timestamp) {
        while self
            .earlier
            .front()
            .is_some_and(|part| timestamp.saturating_sub(part.at) > lead)
        {
            self.earlier.pop_front();
        }
    }
}

impl ShownDrops {
    pub fn record(
        &mut self,
        feed: LevelFeed,
        timestamp: Timestamp,
        next_order_sequence: u64,
        key: LevelKey,
        batch: Option<Timestamp>,
        decrease: f64,
    ) {
        if decrease <= QTY_EPSILON {
            return;
        }
        let latest = DropQuantity {
            at: timestamp,
            quantity: 0.0,
            next_order_sequence,
        };
        let drop = self
            .levels
            .entry((key, batch))
            .or_insert_with(|| ShownDrop {
                latest,
                earlier: VecDeque::new(),
            });
        let merge = if batch.is_some() {
            feed.book_lead_ns
        } else {
            feed.drop_merge_ns
        };
        if timestamp.saturating_sub(drop.latest.at) > merge {
            drop.earlier.clear();
            drop.latest = latest;
        } else if batch.is_none() && drop.latest.next_order_sequence != next_order_sequence {
            // A shared venue timestamp is one execution batch. For untimed
            // reductions preserve the order cutoff of each part separately.
            drop.expire_earlier(timestamp, feed.book_lead_ns);
            drop.earlier.push_back(drop.latest);
            drop.latest = latest;
        }
        drop.latest.at = timestamp;
        drop.latest.quantity += decrease;
        self.earliest = Some(self.earliest.map_or(timestamp, |at| at.min(timestamp)));
    }

    pub fn take(
        &mut self,
        feed: LevelFeed,
        timestamp: Timestamp,
        key: LevelKey,
        batch: Option<Timestamp>,
        quantity: f64,
    ) -> (f64, Option<u64>) {
        let key = (key, batch);
        let Some(drop) = self.levels.get_mut(&key) else {
            return (0.0, None);
        };
        if timestamp.saturating_sub(drop.latest.at) > feed.book_lead_ns {
            self.levels.remove(&key);
            return (0.0, None);
        }
        drop.expire_earlier(timestamp, feed.book_lead_ns);
        let part = drop.earlier.front_mut().unwrap_or(&mut drop.latest);
        let shown = quantity.min(part.quantity);
        let cutoff = part.next_order_sequence;
        part.quantity -= shown;
        if part.quantity <= QTY_EPSILON && drop.earlier.pop_front().is_none() {
            self.levels.remove(&key);
        }
        (shown, Some(cutoff))
    }

    pub fn expire(&mut self, timestamp: Timestamp, lead: Timestamp) {
        if self
            .earliest
            .is_some_and(|at| timestamp.saturating_sub(at) > lead)
        {
            self.levels
                .retain(|_, drop| timestamp.saturating_sub(drop.latest.at) <= lead);
            self.earliest = self.levels.values().map(|drop| drop.latest.at).min();
        }
    }

    pub fn debug_check_bounds(&self) {
        debug_assert!(
            self.levels
                .values()
                .all(|drop| self.earliest.is_some_and(|at| at <= drop.latest.at))
        );
    }
}

/// The same reductions from one order's perspective. Initially treated as
/// cancellations, they become trades when a matching print arrives.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct QueueDrops {
    // Keep the common single-drop case inline; only allocate when multiple
    // reductions arrive within `drop_merge_ns` before a delayed print explains them.
    recent: Reduction,
    later: VecDeque<Reduction>,
    by_venue_time: BTreeMap<Timestamp, Reduction>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Reduction {
    at: Timestamp,
    cutoff_sequence: u64,
    canceled: f64,
    ahead: f64,
    remaining_ahead: Option<f64>,
}

impl QueueDrops {
    fn can_coalesce(prev: &Reduction, next: &Reduction) -> bool {
        prev.cutoff_sequence == next.cutoff_sequence
            && prev.remaining_ahead.is_none()
            && next.remaining_ahead.is_none()
            && ((prev.ahead == 0.0 && next.ahead == 0.0)
                || (prev.ahead == prev.canceled && next.ahead == next.canceled))
    }

    fn latest_at(&self) -> Timestamp {
        self.later.back().map_or(self.recent.at, |d| d.at)
    }

    fn latest_cutoff_sequence(&self) -> u64 {
        self.later
            .back()
            .map_or(self.recent.cutoff_sequence, |d| d.cutoff_sequence)
    }

    /// Expire completed earlier cutoff groups strictly past `book_lead_ns`,
    /// mirroring `ShownDrop::expire_earlier`. Within each cutoff group, the
    /// group's timestamp is the timestamp of its latest reduction.
    fn expire_earlier(&mut self, timestamp: Timestamp, book_lead_ns: Timestamp) {
        let latest_seq = self.latest_cutoff_sequence();
        while self.recent.canceled > QTY_EPSILON && self.recent.cutoff_sequence != latest_seq {
            let seq = self.recent.cutoff_sequence;
            let mut group_at = self.recent.at;
            for drop in &self.later {
                if drop.cutoff_sequence != seq {
                    break;
                }
                group_at = drop.at;
            }
            if timestamp.saturating_sub(group_at) <= book_lead_ns {
                break;
            }
            while self.recent.canceled > QTY_EPSILON && self.recent.cutoff_sequence == seq {
                self.recent = self.later.pop_front().unwrap_or_default();
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record(
        &mut self,
        feed: LevelFeed,
        timestamp: Timestamp,
        cutoff_sequence: u64,
        batch: Option<Timestamp>,
        canceled: f64,
        ahead: f64,
        next_ahead: f64,
    ) {
        if let Some(at) = batch {
            self.by_venue_time
                .retain(|_, d| timestamp.saturating_sub(d.at) <= feed.book_lead_ns);
            let drop = self.by_venue_time.entry(at).or_default();
            if feed.is_kraken_futures && drop.canceled <= QTY_EPSILON {
                drop.remaining_ahead = Some(ahead);
            }
            drop.at = timestamp;
            drop.canceled += canceled;
            drop.ahead += ahead - next_ahead;
            return;
        }
        if self.recent.canceled > QTY_EPSILON {
            if timestamp.saturating_sub(self.latest_at()) > feed.drop_merge_ns {
                self.recent = Reduction::default();
                self.later.clear();
            } else if self.latest_cutoff_sequence() != cutoff_sequence {
                self.expire_earlier(timestamp, feed.book_lead_ns);
            }
        }
        let entry = Reduction {
            at: timestamp,
            cutoff_sequence,
            canceled,
            ahead: ahead - next_ahead,
            remaining_ahead: feed.is_kraken_futures.then_some(ahead),
        };
        if self.recent.canceled <= QTY_EPSILON {
            self.recent = entry;
        } else if let Some(last) = self.later.back_mut()
            && Self::can_coalesce(last, &entry)
        {
            last.at = entry.at;
            last.canceled += entry.canceled;
            last.ahead += entry.ahead;
        } else if self.later.is_empty() && Self::can_coalesce(&self.recent, &entry) {
            self.recent.at = entry.at;
            self.recent.canceled += entry.canceled;
            self.recent.ahead += entry.ahead;
        } else {
            self.later.push_back(entry);
        }
    }

    /// A through-trade clears the queue at its venue time. Later reductions
    /// still explain prints, but none of the quantity was ahead of us.
    pub(super) fn clear_through(&mut self, at: Timestamp) {
        self.by_venue_time.retain(|time, drop| {
            drop.remaining_ahead = Some(0.0);
            drop.ahead = 0.0;
            *time > at
        });
    }

    pub(super) fn on_trade(
        &mut self,
        ahead: &mut f64,
        quantity: f64,
        timestamp: Timestamp,
        book_lead_ns: Timestamp,
        batch: Option<Timestamp>,
    ) -> f64 {
        if quantity == 0.0 {
            return 0.0;
        }
        let Some(at) = batch else {
            if self.recent.canceled <= QTY_EPSILON
                || timestamp.saturating_sub(self.latest_at()) > book_lead_ns
            {
                self.recent = Reduction::default();
                self.later.clear();
                return 0.0;
            }
            self.expire_earlier(timestamp, book_lead_ns);
            let mut remaining = quantity;
            let mut total_reached = 0.0;
            while remaining > QTY_EPSILON && self.recent.canceled > QTY_EPSILON {
                let traded = remaining.min(self.recent.canceled);
                let restored = self.recent.ahead * traded / self.recent.canceled;
                self.recent.canceled -= traded;
                self.recent.ahead -= restored;
                if let Some(depth) = &mut self.recent.remaining_ahead {
                    let reached = (traded - *depth).max(0.0);
                    let mut correction = (traded.min(*depth) - restored).max(0.0);
                    *depth = (*depth - traded).max(0.0);
                    for later in &mut self.later {
                        let Some(depth) = &mut later.remaining_ahead else {
                            continue;
                        };
                        let before = *depth - later.ahead;
                        *depth = (*depth - correction).max(0.0);
                        later.ahead = later.ahead.min(*depth);
                        correction = (before - (*depth - later.ahead)).max(0.0);
                    }
                    *ahead = (*ahead - correction).max(0.0);
                    total_reached += reached;
                } else {
                    let before = *ahead + restored;
                    *ahead = (before - traded).max(0.0);
                    total_reached += (traded - before).max(0.0);
                }
                remaining -= traded;
                if self.recent.canceled <= QTY_EPSILON {
                    self.recent = self.later.pop_front().unwrap_or_default();
                }
            }
            return total_reached;
        };
        let Some(drop) = self.by_venue_time.get_mut(&at) else {
            return 0.0;
        };
        if drop.canceled <= QTY_EPSILON || timestamp.saturating_sub(drop.at) > book_lead_ns {
            return 0.0;
        }
        let traded = quantity.min(drop.canceled);
        let restored = drop.ahead * traded / drop.canceled;
        drop.canceled -= traded;
        drop.ahead -= restored;
        let Some(depth) = &mut drop.remaining_ahead else {
            let before = *ahead + restored;
            *ahead = (before - traded).max(0.0);
            return (traded - before).max(0.0);
        };
        // Replace the provisional cancellation with consumption from the
        // front. Carry the difference through later reductions in venue order.
        let reached = (traded - *depth).max(0.0);
        let mut correction = (traded.min(*depth) - restored).max(0.0);
        *depth = (*depth - traded).max(0.0);
        for (_, later) in self
            .by_venue_time
            .range_mut((Bound::Excluded(at), Bound::Unbounded))
        {
            let Some(depth) = &mut later.remaining_ahead else {
                continue;
            };
            let before = *depth - later.ahead;
            *depth = (*depth - correction).max(0.0);
            later.ahead = later.ahead.min(*depth);
            correction = (before - (*depth - later.ahead)).max(0.0);
        }
        *ahead = (*ahead - correction).max(0.0);
        reached
    }
}
