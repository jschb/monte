//! Match trades to book changes in either arrival order. A venue can
//! identify a batch by timestamp, bracket a trade between observations,
//! or rely on receipt order when no shared clock is available.
//!
//! The book counts each trade once. Each simulated order also needs to
//! know how much of that trade reached its own place in the queue.

use super::{LevelFeed, LevelKey, Matching, QTY_EPSILON, Timestamp};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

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
    next_group: u64,
    // The lower edge of the next interval. A BBO update to one price
    // does not advance the observation clock of deeper ATLAS levels.
    snapshot: Option<u64>,
    sequences: BTreeMap<LevelKey, u64>,
    deleted: BTreeMap<LevelKey, Timestamp>,
}

#[derive(Clone, Debug)]
struct ShownDrop {
    after: Option<u64>,
    // A labelled drop between two untimed ones breaks their receipt run.
    interrupted: bool,
    // Keep the common single cutoff inline. Only allocate when an order
    // joined between two drops that the same print might explain.
    latest: DropQuantity,
    earlier: VecDeque<DropQuantity>,
}

#[derive(Clone, Copy, Debug)]
struct DropQuantity {
    id: u64,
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
    pub fn observe_snapshot(&mut self, feed: LevelFeed, batch: Option<u64>) {
        if matches!(
            feed.matching,
            Matching::Sequence | Matching::SnapshotInterval
        ) {
            self.sequences.clear();
            self.deleted.clear();
            self.snapshot = batch;
        }
    }

    pub fn observe_delta(&mut self, key: LevelKey, batch: Option<u64>, size: f64, now: Timestamp) {
        if let Some(seq) = batch {
            self.sequences.insert(key, seq);
        }
        // An unsequenced re-add can still be followed by an older print.
        // Keep the deletion's lower bound for one matching window.
        if size <= QTY_EPSILON && self.sequences.contains_key(&key) {
            self.deleted.insert(key, now);
            self.earliest = Some(self.earliest.map_or(now, |at| at.min(now)));
        } else {
            self.deleted.remove(&key);
        }
    }

    // A labelled print can explain only one block or interval. Without
    // metadata, visit eligible reductions in receipt order. Kraken keeps
    // timed and untimed trades separate even when one clock is absent.
    pub fn matching_batches(
        &self,
        feed: LevelFeed,
        key: LevelKey,
        batch: Option<u64>,
        now: Timestamp,
    ) -> impl Iterator<Item = Option<u64>> + use<> {
        let live = |drop: &ShownDrop| now.saturating_sub(drop.latest.at) <= feed.book_lead_ns;
        let mut fallback = Vec::new();
        let first = match (feed.matching, batch) {
            (Matching::ReceiveTime, _) => None,
            _ if feed.is_kraken_futures => batch,
            (_, None) => {
                for ((_, label), drop) in self.levels.range((key, None)..=(key, Some(u64::MAX))) {
                    for part in drop.earlier.iter().chain([&drop.latest]) {
                        if now.saturating_sub(part.at) <= feed.book_lead_ns {
                            fallback.push((part.id, *label));
                        }
                    }
                }
                fallback.sort_unstable_by_key(|&(id, _)| std::cmp::Reverse(id));
                fallback.pop().and_then(|(_, label)| label)
            }
            (Matching::Exact, Some(at)) => self
                .levels
                .get(&(key, Some(at)))
                .filter(|d| live(d))
                .map(|_| at),
            (Matching::Sequence | Matching::SnapshotInterval, Some(at)) => self
                .levels
                .range((key, Some(at))..=(key, Some(u64::MAX)))
                .find(|(_, d)| live(d) && d.after.is_none_or(|prev| prev < at))
                .and_then(|((_, batch), _)| *batch),
        };
        std::iter::once(first).chain(fallback.into_iter().rev().map(|(_, label)| label))
    }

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
        self.next_group += 1;
        let latest = DropQuantity {
            id: self.next_group,
            at: timestamp,
            quantity: 0.0,
            next_order_sequence,
        };
        let after = match feed.matching {
            Matching::Sequence => self.sequences.get(&key).copied().or(self.snapshot),
            Matching::SnapshotInterval => self.snapshot,
            _ => None,
        };
        if batch.is_some()
            && !feed.is_kraken_futures
            && let Some(untimed) = self.levels.get_mut(&(key, None))
        {
            untimed.interrupted = true;
        }
        let drop = self
            .levels
            .entry((key, batch))
            .or_insert_with(|| ShownDrop {
                after,
                interrupted: false,
                latest,
                earlier: VecDeque::new(),
            });
        let merge = if batch.is_some() {
            feed.book_lead_ns
        } else {
            feed.drop_merge_ns
        };
        if timestamp.saturating_sub(drop.latest.at) > merge {
            drop.after = after;
            drop.earlier.clear();
            drop.latest = latest;
        } else if batch.is_none()
            && (drop.interrupted || drop.latest.next_order_sequence != next_order_sequence)
        {
            // A shared venue timestamp is one execution batch. For untimed
            // reductions preserve the order cutoff of each part separately.
            drop.expire_earlier(timestamp, feed.book_lead_ns);
            drop.earlier.push_back(drop.latest);
            drop.latest = latest;
        }
        drop.interrupted = false;
        drop.latest.at = timestamp;
        drop.latest.quantity += decrease;
        self.earliest = Some(self.earliest.map_or(timestamp, |at| at.min(timestamp)));
    }

    pub fn pending(
        &self,
        key: LevelKey,
        batch: Option<Timestamp>,
        timestamp: Timestamp,
    ) -> Option<Pending<'_>> {
        let latest = self.levels.get(&(key, batch))?.latest;
        (latest.at == timestamp).then_some(Pending {
            book: self,
            key,
            batch,
            id: latest.id,
            cutoff: latest.next_order_sequence,
        })
    }

    pub fn take(
        &mut self,
        feed: LevelFeed,
        timestamp: Timestamp,
        key: LevelKey,
        batch: Option<Timestamp>,
        quantity: f64,
    ) -> (f64, Option<Matched>) {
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
        let matched = Matched {
            id: part.id,
            cutoff: part.next_order_sequence,
        };
        part.quantity -= shown;
        if part.quantity <= QTY_EPSILON && drop.earlier.pop_front().is_none() {
            self.levels.remove(&key);
        }
        (shown, Some(matched))
    }

    pub fn expire(&mut self, timestamp: Timestamp, lead: Timestamp) {
        if self
            .earliest
            .is_some_and(|at| timestamp.saturating_sub(at) > lead)
        {
            self.levels
                .retain(|_, drop| timestamp.saturating_sub(drop.latest.at) <= lead);
            self.deleted.retain(|key, at| {
                if timestamp.saturating_sub(*at) > lead {
                    self.sequences.remove(key);
                    return false;
                }
                true
            });
            self.earliest = self
                .levels
                .values()
                .map(|drop| drop.latest.at)
                .chain(self.deleted.values().copied())
                .min();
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

/// One public matching decision, shared by every order at this price.
#[derive(Clone, Copy, Debug)]
pub(in crate::simulator) struct Matched {
    pub(in crate::simulator) cutoff: u64,
    id: u64,
}

#[derive(Clone, Copy)]
pub(in crate::simulator) struct Pending<'a> {
    book: &'a ShownDrops,
    key: LevelKey,
    batch: Option<Timestamp>,
    id: u64,
    cutoff: u64,
}

impl Pending<'_> {
    fn contains(self, entry: &Reduction) -> bool {
        let Some(drop) = self.book.levels.get(&(self.key, entry.batch)) else {
            return false;
        };
        // A group can only disappear from the front of this price's queue.
        let first = drop.earlier.front().unwrap_or(&drop.latest);
        (first.id..=drop.latest.id).contains(&entry.id)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Through {
    #[default]
    None,
    DepthCleared,
    Superseded,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Reduction {
    cutoff: u64,
    through: Through,
    id: u64,
    batch: Option<Timestamp>,
    quantity: f64,
    removed: f64,
    depth: f64,
    // If all earlier reductions in this group trade, at most this much
    // depth remains after this one. Joins can never add depth ahead.
    depth_left: f64,
}

impl Reduction {
    fn merge(&mut self, next: Self, depth: f64) -> bool {
        // Adjacent identical ratios are interchangeable even for partial
        // prints. Preserve any intervening advance of the queue.
        if self.id != next.id
            || self.through != next.through
            || self.quantity <= QTY_EPSILON
            || (depth - self.removed).max(0.) != next.depth
            || !((self.removed == 0. && next.removed == 0.)
                || (self.removed == self.quantity && next.removed == next.quantity))
        {
            return false;
        }
        self.depth_left = next.depth_left;
        self.quantity += next.quantity;
        self.removed += next.removed;
        true
    }

    // A trade through our price clears depth for later batches. Earlier
    // batches covered by that trade must never fill this order again.
    fn clear_through(&mut self, at: Timestamp, first_excluded: u64) {
        if let Some(batch) = self.batch {
            if batch <= at && self.cutoff <= first_excluded {
                self.through = Through::Superseded;
            } else if self.through == Through::None {
                self.through = Through::DepthCleared;
            }
        }
    }

    fn reconcile(&mut self, quantity: f64, depth: f64) -> (f64, f64) {
        if self.through != Through::None {
            self.quantity -= quantity;
            return (
                if self.through == Through::Superseded {
                    0.
                } else {
                    quantity
                },
                0.,
            );
        }
        // An earlier trade may already have consumed some of the depth
        // provisionally attributed to this cancellation.
        let removed = self.removed.min(depth);
        let restored = removed * (quantity / self.quantity);
        let consumed = quantity.min(depth);
        self.quantity -= quantity;
        self.removed = (removed - restored).min(depth - consumed);
        (quantity - consumed, (consumed - restored).max(0.0))
    }
}

/// Keep one reduction inline until another observation needs its own depth.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct QueueDrops {
    single: Reduction,
    history: Option<Box<History>>,
}

/// Wire order determines the depth before each reduction. The book may
/// match them in a different order when prints carry venue timestamps.
#[derive(Clone, Debug, Default, PartialEq)]
struct History {
    entries: Vec<Reduction>,
    pending: BTreeSet<(u64, usize)>,
    // Public depth consumed by already reported trades, in book order.
    // Keep it only while an earlier reduction could still be a trade.
    spent: BTreeMap<usize, f64>,
}

impl History {
    // Fenwick tree over depth differences. A point query gives historical
    // depth. A trade advances all later positions by the same extra amount
    // (clamped at zero), so one suffix update replaces a walk of the tail.
    fn depth(&self, mut end: usize) -> f64 {
        let mut depth = 0.;
        while end != 0 {
            depth += self.entries[end - 1].depth;
            end &= end - 1;
        }
        depth
    }

    fn push(&mut self, mut entry: Reduction) {
        let i = self.entries.len();
        if entry.quantity > QTY_EPSILON {
            self.pending.insert((entry.id, i));
        }
        entry.depth -= self.depth((i + 1) & i);
        self.entries.push(entry);
    }

    fn advance(&mut self, mut index: usize, extra: f64) {
        while index < self.entries.len() {
            self.entries[index].depth -= extra;
            index |= index + 1;
        }
    }

    fn compact(&mut self, keep: impl Fn(&Reduction) -> bool) {
        let mut live = History::default();
        for (i, mut entry) in self.entries.iter().copied().enumerate() {
            if entry.quantity > QTY_EPSILON && !keep(&entry) {
                entry.quantity = 0.;
            }
            if !live.pending.is_empty()
                && let Some(&size) = self.spent.get(&i)
            {
                live.spent.insert(live.entries.len(), size);
            } else if entry.quantity <= QTY_EPSILON {
                continue;
            }
            entry.depth = self.depth(i + 1).max(0.);
            live.push(entry);
        }
        *self = live;
    }

    // A correction can push an already reported trade past our order.
    // Depth never increases, so walk back only over affected trades. A
    // fully displaced trade leaves the index permanently. A partial one
    // is now exactly at the front, with no depth left below it.
    fn displaced(&mut self, index: usize) -> f64 {
        let mut reached = 0.;
        while let Some((&i, &spent)) = self.spent.last_key_value() {
            if i <= index {
                break;
            }
            let remaining = self.depth(i + 1);
            if remaining >= 0. {
                break;
            }
            let shift = spent.min(-remaining);
            reached += shift;
            if shift < spent {
                self.spent.insert(i, spent - shift);
                self.advance(i, -shift);
                self.advance(i + 1, shift);
                break;
            }
            self.spent.pop_last();
        }
        reached
    }

    fn take(&mut self, matched: Matched, mut quantity: f64, ahead: &mut f64) -> f64 {
        let id = matched.id;
        let mut reached = 0.;
        while quantity > QTY_EPSILON {
            let Some(&key @ (_, i)) = self.pending.range((id, 0)..=(id, usize::MAX)).next() else {
                break;
            };
            let depth = self.depth(i + 1).max(0.);
            let entry = &mut self.entries[i];
            let traded = quantity.min(entry.quantity);
            let (fill, extra) = entry.reconcile(traded, depth);
            if entry.quantity <= QTY_EPSILON {
                self.pending.remove(&key);
            }
            if entry.through == Through::None {
                let consumed = traded.min(depth);
                // The remainder of this drop sees the entire trade.
                // Later drops already reflect its estimated cancellation.
                self.advance(i, consumed);
                self.advance(i + 1, extra - consumed);
                if extra > 0. {
                    reached += self.displaced(i);
                }
                if consumed > 0. && i > 0 {
                    *self.spent.entry(i).or_default() += consumed;
                }
            }
            *ahead = (*ahead - extra).max(0.);
            reached += fill;
            quantity -= traded;
        }
        reached
    }
}

impl QueueDrops {
    pub(super) fn record(&mut self, pending: Pending<'_>, quantity: f64, ahead: f64, next: f64) {
        let previous = self.history.as_ref().and_then(|h| {
            h.pending
                .range((pending.id, 0)..=(pending.id, usize::MAX))
                .next_back()
                .map(|&(_, i)| i)
        });
        let last = match (&self.history, previous) {
            (Some(h), Some(i)) => Some(&h.entries[i]),
            (None, _) if self.single.id == pending.id => Some(&self.single),
            _ => None,
        };
        let bound = last.map_or(ahead, |e| e.depth_left.min(ahead));
        let exhausted = bound == 0.;
        let entry = Reduction {
            cutoff: pending.cutoff,
            through: Through::None,
            id: pending.id,
            depth_left: (bound - quantity).max(0.),
            batch: pending.batch,
            quantity,
            removed: if exhausted { 0. } else { ahead - next },
            depth: if exhausted { 0. } else { ahead },
        };
        if self.history.is_none() {
            if self.single.quantity <= QTY_EPSILON || !pending.contains(&self.single) {
                self.single = entry;
                return;
            }
            if self.single.merge(entry, self.single.depth) {
                return;
            }
            self.promote();
        }
        let history = self.history.as_mut().unwrap();
        // Once the group has enough volume to reach us, its tail needs
        // no historical depth, even if other groups are interleaved.
        if let Some(i) = previous
            && (i + 1 == history.entries.len() || exhausted)
        {
            let depth = history.depth(i + 1).max(0.);
            if (i + 1 == history.entries.len() || depth == 0.)
                && history.entries[i].merge(entry, depth)
            {
                return;
            }
        }
        // Compact geometrically. The public book owns all expiry decisions.
        if history.entries.len() == history.entries.capacity() {
            history.compact(|e| pending.contains(e));
            // Leave room for at least as many new entries as survived.
            history.entries.reserve(history.entries.len());
        }
        history.push(entry);
    }

    fn promote(&mut self) {
        let mut history = Box::<History>::default();
        history.push(std::mem::take(&mut self.single));
        self.history = Some(history);
    }

    pub(super) fn consume_front(&mut self, ahead: f64, quantity: f64) {
        if quantity <= 0. {
            return;
        }
        // A fractional cancellation restores only part of the depth
        // traded later. Preserve that trade's original position.
        if self.history.is_none()
            && self.single.removed > 0.
            && self.single.removed < self.single.quantity
        {
            self.promote();
        }
        if let Some(history) = &mut self.history {
            // An unmatched trade follows all pending observations. Its
            // public fill may also be displaced by a delayed report.
            let end = history.entries.len();
            if history.entries.last().is_some_and(|last| last.id == 0) {
                // Adjacent trade-first prints share one depth observation.
                history.advance(end - 1, quantity);
                *history.spent.entry(end - 1).or_default() += quantity;
            } else {
                history.spent.insert(end, quantity);
                history.push(Reduction {
                    depth: ahead - quantity,
                    ..Reduction::default()
                });
            }
        } else {
            self.single.depth = (self.single.depth - quantity).max(0.);
        }
    }

    pub(super) fn clear_through(&mut self, at: Timestamp, cutoff: Option<u64>) {
        let first_excluded = cutoff.unwrap_or(u64::MAX);
        if let Some(history) = &mut self.history {
            for &(_, i) in &history.pending {
                history.entries[i].clear_through(at, first_excluded);
            }
        } else {
            self.single.clear_through(at, first_excluded);
        }
    }

    pub(super) fn on_trade(&mut self, ahead: &mut f64, quantity: f64, matched: Matched) -> f64 {
        if let Some(history) = &mut self.history {
            let reached = history.take(matched, quantity, ahead);
            if history.pending.is_empty() {
                self.history = None;
            }
            return reached;
        }
        let entry = &mut self.single;
        if entry.id != matched.id || entry.quantity <= QTY_EPSILON {
            return 0.;
        }
        let traded = quantity.min(entry.quantity);
        let (reached, extra) = entry.reconcile(traded, entry.depth);
        entry.depth = (entry.depth - traded).max(0.);
        *ahead = (*ahead - extra).max(0.);
        reached
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulator::QueueModel;
    use monte_core::Side;

    #[test]
    fn consecutive_trade_first_reports_share_one_observation() {
        let QueueModel::Levels(feed) =
            QueueModel::for_instrument(&"KRAKEN.BTCUSDP".into()).unwrap()
        else {
            unreachable!()
        };
        let key = LevelKey::new(Side::Buy, 100.);
        let mut book = ShownDrops::default();
        let mut queue = QueueDrops::default();
        for i in 1..=2 {
            book.record(feed, i, 1, key, Some(i), 5.);
            queue.record(book.pending(key, Some(i), i).unwrap(), 5., 10000., 10000.);
        }
        for i in 0..10000 {
            queue.consume_front(10000. - i as f64, 1.);
        }
        assert_eq!(queue.history.as_ref().unwrap().entries.len(), 3);
        let (_, matched) = book.take(feed, 10_001, key, Some(1), 5.);
        assert_eq!(queue.on_trade(&mut 0., 5., matched.unwrap()), 5.);
    }

    #[test]
    fn interleaved_bursts_stop_allocating_after_the_queue_is_exhausted() {
        let QueueModel::Levels(feed) =
            QueueModel::for_instrument(&"KRAKEN.BTCUSDP".into()).unwrap()
        else {
            unreachable!()
        };
        let key = LevelKey::new(Side::Buy, 100.);
        let mut book = ShownDrops::default();
        let mut queue = QueueDrops::default();
        let mut ahead = 10.;
        // Each reduction removes a real order behind us. The two groups
        // overlap in receive time, and only one has a venue timestamp.
        for i in 0..10_000 {
            let batch = (i % 2 == 0).then_some(1);
            book.record(feed, i, 1, key, batch, 1.);
            queue.record(book.pending(key, batch, i).unwrap(), 1., ahead, ahead);
        }
        // Ten alternating drops per group are enough to clear the depth.
        // Beyond that, only one tail per group is needed.
        assert!(queue.history.as_ref().unwrap().entries.len() <= 22);
        let mut reached = 0.;
        // Match the first twenty prints in wire order, then consume
        // each tail in a single print.
        for i in 0..22 {
            let batch = (i % 2 == 0).then_some(1);
            let size = if i < 20 { 1. } else { 4990. };
            let (qty, matched) = book.take(feed, 10_000, key, batch, size);
            reached += queue.on_trade(&mut ahead, qty, matched.unwrap());
        }
        assert_eq!(ahead, 0.);
        assert_eq!(reached, 9990.);
        assert!(queue.history.is_none());
    }
}
