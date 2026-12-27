//! Measure Monte's level-venue queue-position models against order-by-order
//! books recorded in Monte's historical archives.
//!
//! ```sh
//! cargo run -p monte-market-data --example queue_calibration -- \
//!     --market-data-root tests/fixtures/market_data \
//!     --instrument KURU2.MONUSDC \
//!     --start-ns 1796395500000000000 \
//!     --end-ns 1796397300000000000
//! ```
//!
//! Replays an order-by-order book (e.g., `KURU2`, `CRYSTAL`, `AFTERMATHPERPS`),
//! periodically inserts hypothetical passive probe orders at the back of the
//! best levels on both sides, and tracks each probe twice:
//!
//! 1. In the real order-by-order queue using individual order identities.
//! 2. Through Monte's real [`LevelQueueEstimate`] seeing only aggregate level
//!    totals and trades, per packet (`--batch-ms 0`), with periodic L2 batching
//!    (e.g., `--batch-ms 100`), or in a `--per-event` diagnostic mode.

use anyhow::{Context, Result, bail};
use monte_core::{InstrumentId, OrderId, Side, Timestamp};
use monte_engine::{
    BookSnapshot, Kuru2SourceEventType, MarketDataPacket, MarketDataUpdate,
    MarketDataUpdatePayload, SourceEventType, TradeOrderUpdate,
};
use monte_feed::{CrossingEvidence, OrderBookUpdate, TradeUpdate};
use monte_market_data::replay::HistoricalMarketDataReader;
use monte_simulator::{DEFAULT_CANCEL_AHEAD_EXPONENT, LevelQueueEstimate, LevelQueueModel};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;

const EPS: f64 = 1e-9;
const NS_PER_MS: Timestamp = 1_000_000;
const NS_PER_SEC: Timestamp = 1_000_000_000;
const MINUTE_NS: Timestamp = 60 * NS_PER_SEC;

#[derive(Clone, Copy, Debug)]
struct ModelSpec {
    name: &'static str,
    model: LevelQueueModel,
}

const MODELS: [ModelSpec; 4] = [
    ModelSpec {
        name: "power, exponent 1",
        model: LevelQueueModel::Power {
            cancel_ahead_exponent: 1.0,
        },
    },
    ModelSpec {
        name: "power, exponent 2 (default)",
        model: LevelQueueModel::Power {
            cancel_ahead_exponent: DEFAULT_CANCEL_AHEAD_EXPONENT,
        },
    },
    ModelSpec {
        name: "power, exponent 3",
        model: LevelQueueModel::Power {
            cancel_ahead_exponent: 3.0,
        },
    },
    ModelSpec {
        name: "risk_averse",
        model: LevelQueueModel::RiskAverse,
    },
];

const DEFAULT_IDX: usize = 1;
const AVERSE_IDX: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PriceKey(u64);

impl PriceKey {
    fn new(price: f64) -> Self {
        let normalized = if price == 0.0 { 0.0 } else { price };
        Self(normalized.to_bits())
    }

    fn price(self) -> f64 {
        f64::from_bits(self.0)
    }
}

#[derive(Clone, Debug)]
struct RealOrder {
    id: OrderId,
    size: f64,
    place: u64,
}

#[derive(Clone, Debug)]
struct Probe {
    born_ns: Timestamp,
    place: u64,
    start_ahead: f64,
    true_ahead: f64,
    true_filled: bool,
    estimates: [LevelQueueEstimate; MODELS.len()],
    model_filled: [bool; MODELS.len()],
    due_horizons: VecDeque<u64>,
    cancels_seen: u64,
}

impl Probe {
    fn new(born_ns: Timestamp, place: u64, quantity: f64, horizons_sec: &[u64]) -> Self {
        let estimates = MODELS.map(|spec| {
            LevelQueueEstimate::joining(quantity, spec.model)
                .expect("built-in model specs are valid")
        });
        Self {
            born_ns,
            place,
            start_ahead: quantity,
            true_ahead: quantity,
            true_filled: false,
            estimates,
            model_filled: [false; MODELS.len()],
            due_horizons: horizons_sec.iter().copied().collect(),
            cancels_seen: 0,
        }
    }
}

#[derive(Default)]
struct SideBook {
    orders: HashMap<OrderId, (PriceKey, usize)>,
    levels: BTreeMap<PriceKey, Vec<RealOrder>>,
    totals: BTreeMap<PriceKey, f64>,
    probes: BTreeMap<PriceKey, Vec<Probe>>,
    dirty: BTreeSet<PriceKey>,
}

impl SideBook {
    fn clear(&mut self) {
        self.orders.clear();
        self.levels.clear();
        self.totals.clear();
        self.dirty.clear();
    }

    fn best_prices(&self, side: Side, count: usize) -> Vec<PriceKey> {
        match side {
            Side::Buy => self
                .totals
                .iter()
                .rev()
                .filter(|(_, qty)| **qty > EPS)
                .take(count)
                .map(|(k, _)| *k)
                .collect(),
            Side::Sell => self
                .totals
                .iter()
                .filter(|(_, qty)| **qty > EPS)
                .take(count)
                .map(|(k, _)| *k)
                .collect(),
        }
    }

    fn is_better(side: Side, a: PriceKey, b: PriceKey) -> bool {
        match side {
            Side::Buy => a.price() > b.price(),
            Side::Sell => a.price() < b.price(),
        }
    }

    fn reindex_level(&mut self, key: PriceKey) {
        if let Some(queue) = self.levels.get(&key) {
            for (idx, order) in queue.iter().enumerate() {
                self.orders.insert(order.id.clone(), (key, idx));
            }
        }
    }

    fn insert(&mut self, id: OrderId, price: f64, size: f64, place: u64) {
        if size <= EPS {
            return;
        }
        let key = PriceKey::new(price);
        let queue = self.levels.entry(key).or_default();
        let idx = queue.len();
        queue.push(RealOrder {
            id: id.clone(),
            size,
            place,
        });
        self.orders.insert(id, (key, idx));
        *self.totals.entry(key).or_insert(0.0) += size;
        self.dirty.insert(key);
    }

    fn remove(&mut self, id: &OrderId) -> Option<(PriceKey, RealOrder)> {
        let (key, idx) = self.orders.remove(id)?;
        let queue = self.levels.get_mut(&key)?;
        let order = queue.remove(idx);
        let total = self.totals.get_mut(&key)?;
        *total = (*total - order.size).max(0.0);
        if queue.is_empty() {
            self.levels.remove(&key);
            self.totals.remove(&key);
        } else {
            self.reindex_level(key);
        }
        self.dirty.insert(key);
        Some((key, order))
    }

    fn reduce_in_place(&mut self, id: &OrderId, new_size: f64) -> Option<(PriceKey, u64, f64)> {
        let &(key, idx) = self.orders.get(id)?;
        let queue = self.levels.get_mut(&key)?;
        let order = &mut queue[idx];
        let delta = order.size - new_size;
        order.size = new_size;
        let place = order.place;
        if let Some(total) = self.totals.get_mut(&key) {
            *total = (*total - delta).max(0.0);
        }
        self.dirty.insert(key);
        Some((key, place, delta))
    }

    fn total_at(&self, key: PriceKey) -> f64 {
        self.totals.get(&key).copied().unwrap_or(0.0)
    }

    fn remove_crossed_orders(&mut self, side: Side, evidence: CrossingEvidence) -> usize {
        let crossed_keys: Vec<PriceKey> = self
            .levels
            .keys()
            .copied()
            .filter(|key| evidence.crosses(side, key.price()))
            .collect();
        let mut removed = 0;
        for key in crossed_keys {
            if let Some(orders) = self.levels.remove(&key) {
                removed += orders.len();
                for order in orders {
                    self.orders.remove(&order.id);
                }
            }
            self.totals.remove(&key);
            self.dirty.insert(key);
            // Nothing real is left at this price, so nothing is ahead.
            for probe in self.probes.get_mut(&key).into_iter().flatten() {
                probe.true_ahead = 0.0;
            }
        }
        removed
    }
}

#[derive(Clone, Debug, Default)]
struct MinuteBlock {
    usable: u64,
    abs_error: [f64; MODELS.len()],
    signed_error: [f64; MODELS.len()],
}

#[derive(Clone, Debug, Default)]
struct HorizonStats {
    orders: u64,
    really_filled: u64,
    caught: [u64; MODELS.len()],
    false_fills: [u64; MODELS.len()],
    missed_fills: [u64; MODELS.len()],
    blocks: BTreeMap<u64, MinuteBlock>,
}

impl HorizonStats {
    fn usable_count(&self) -> u64 {
        self.blocks.values().map(|b| b.usable).sum()
    }

    fn avg_abs_error(&self, model_idx: usize) -> f64 {
        let usable = self.usable_count();
        if usable == 0 {
            return f64::NAN;
        }
        self.blocks
            .values()
            .map(|b| b.abs_error[model_idx])
            .sum::<f64>()
            / usable as f64
    }

    fn avg_signed_bias(&self, model_idx: usize) -> f64 {
        let usable = self.usable_count();
        if usable == 0 {
            return f64::NAN;
        }
        self.blocks
            .values()
            .map(|b| b.signed_error[model_idx])
            .sum::<f64>()
            / usable as f64
    }

    /// 90% block-bootstrap interval for `default - risk_averse` abs error,
    /// resampling whole minutes.
    fn default_minus_averse_ci90(&self) -> Option<(f64, f64)> {
        if self.blocks.len() < 10 {
            return None;
        }
        let blocks: Vec<&MinuteBlock> = self.blocks.values().collect();
        let mut rng = StdRng::seed_from_u64(1);
        let draws = 2_000usize;
        let mut gaps = Vec::with_capacity(draws);
        for _ in 0..draws {
            let mut usable = 0u64;
            let mut diff_sum = 0.0f64;
            for _ in 0..blocks.len() {
                let b = blocks[rng.random_range(0..blocks.len())];
                usable += b.usable;
                diff_sum += b.abs_error[DEFAULT_IDX] - b.abs_error[AVERSE_IDX];
            }
            if usable > 0 {
                gaps.push(diff_sum / usable as f64);
            }
        }
        gaps.sort_by(f64::total_cmp);
        Some((gaps[draws * 5 / 100], gaps[draws * 95 / 100]))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateCadence {
    /// Update level models once at the end of each packet (already netted
    /// within the packet).
    PerPacket,
    /// Update level models at most once every `ms` milliseconds.
    BatchedMs(u64),
    /// Diagnostic mode: update level models after every individual order
    /// event inside a packet (information a level feed does not give).
    PerEventDiagnostic,
}

impl UpdateCadence {
    fn label(self) -> String {
        match self {
            Self::PerPacket => "per packet".to_owned(),
            Self::BatchedMs(ms) => format!("batched ({ms} ms)"),
            Self::PerEventDiagnostic => {
                "per-event diagnostic (information a level feed does not give)".to_owned()
            }
        }
    }
}

#[derive(Clone, Debug)]
struct CalibrationConfig {
    every_ns: Timestamp,
    levels: usize,
    holds_sec: Vec<u64>,
    cadence: UpdateCadence,
}

#[derive(Clone, Debug)]
struct CalibrationSummary {
    cadence: UpdateCadence,
    packets: u64,
    order_events: u64,
    trades: u64,
    cancels: u64,
    first_ts: Option<Timestamp>,
    last_ts: Option<Timestamp>,
    horizons: BTreeMap<u64, HorizonStats>,
}

struct Calibrator {
    config: CalibrationConfig,
    bids: SideBook,
    asks: SideBook,
    next_place: u64,
    last_joined_ns: Option<Timestamp>,
    next_due_ns: Timestamp,
    batch_deadline_ns: Option<Timestamp>,
    seeded: bool,
    summary: CalibrationSummary,
}

impl Calibrator {
    fn new(config: CalibrationConfig) -> Self {
        let mut horizons = BTreeMap::new();
        for &h in &config.holds_sec {
            horizons.insert(h, HorizonStats::default());
        }
        let cadence = config.cadence;
        Self {
            config,
            bids: SideBook::default(),
            asks: SideBook::default(),
            next_place: 0,
            last_joined_ns: None,
            next_due_ns: Timestamp::MAX,
            batch_deadline_ns: None,
            seeded: false,
            summary: CalibrationSummary {
                cadence,
                packets: 0,
                order_events: 0,
                trades: 0,
                cancels: 0,
                first_ts: None,
                last_ts: None,
                horizons,
            },
        }
    }

    fn alloc_place(&mut self) -> u64 {
        self.next_place += 1;
        self.next_place
    }

    fn side_mut(&mut self, side: Side) -> &mut SideBook {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    fn advance_before(&mut self, now: Timestamp) {
        loop {
            let next_batch = self.batch_deadline_ns.filter(|&d| d < now);
            let next_probe = (self.next_due_ns < now).then_some(self.next_due_ns);
            match (next_batch, next_probe) {
                (Some(b), Some(p)) if b <= p => self.flush_levels(),
                (Some(_), None) => self.flush_levels(),
                (_, Some(p)) => self.finish_due_probes(p),
                (None, None) => break,
            }
        }
    }

    fn apply_crossing_evidence(&mut self, update: &MarketDataUpdate) -> usize {
        let mut removed = 0;
        for evidence in update.crossing_evidence().into_iter().flatten() {
            removed += self.bids.remove_crossed_orders(Side::Buy, evidence);
            removed += self.asks.remove_crossed_orders(Side::Sell, evidence);
        }
        removed
    }

    fn on_packet(&mut self, packet: &MarketDataPacket) {
        let now = packet.timestamp();
        self.advance_before(now);

        self.summary.packets += 1;
        self.summary.first_ts.get_or_insert(now);
        self.summary.last_ts = Some(now);

        if let Some(deadline) = self.batch_deadline_ns
            && now >= deadline
        {
            self.flush_levels();
        }

        // Pre-scan standalone public trades in this packet so KURU2 passive-band
        // reductions that precede a passive fill are not double-subtracted from
        // `true_ahead` and are not flushed as cancels before their trade in
        // `--per-event` mode.
        let mut upcoming_standalone_trades: HashMap<(bool, PriceKey), f64> = HashMap::new();
        for update in packet.updates() {
            if let MarketDataUpdatePayload::PublicTrade(trade) = &update.payload
                && trade.is_book_trade()
            {
                let t = trade.trade_update();
                let resting_is_buy = matches!(t.side, Side::Sell);
                *upcoming_standalone_trades
                    .entry((resting_is_buy, PriceKey::new(t.price)))
                    .or_insert(0.0) += t.size;
            }
        }
        let mut band_reduced_for_trade: HashMap<(bool, PriceKey), f64> = HashMap::new();

        for update in packet.updates() {
            if let Some(snapshot) = update.as_book_snapshot() {
                self.on_snapshot(snapshot);
                continue;
            }
            let mut defer_per_event_flush = false;
            match &update.payload {
                MarketDataUpdatePayload::TradeOrder(trade_order) => {
                    let (order_update, trade_update) = match trade_order {
                        TradeOrderUpdate::AftermathPerps(u) => {
                            (&u.order_book_update, &u.trade_update)
                        }
                        TradeOrderUpdate::Kuru(u) => (&u.order_book_update, &u.trade_update),
                        TradeOrderUpdate::Kuru2(u) => (&u.order_book_update, &u.trade_update),
                        TradeOrderUpdate::Crystal(u) => (&u.order_book_update, &u.trade_update),
                    };
                    self.on_trade_order(order_update, trade_update);
                }
                MarketDataUpdatePayload::PublicTrade(trade) if trade.is_book_trade() => {
                    let t = trade.trade_update();
                    let resting_is_buy = matches!(t.side, Side::Sell);
                    let key = PriceKey::new(t.price);
                    let already_reduced = band_reduced_for_trade
                        .get_mut(&(resting_is_buy, key))
                        .map(|rem| {
                            let used = rem.min(t.size);
                            *rem -= used;
                            used
                        })
                        .unwrap_or(0.0);
                    self.on_standalone_trade(t, already_reduced);
                }
                _ => {
                    if let Some(order) = update.as_order_book_update() {
                        let is_passive_band = matches!(
                            update.header.source_event_type,
                            SourceEventType::Kuru2(Kuru2SourceEventType::PassiveBandUpdated)
                        );
                        let key = PriceKey::new(order.book_update.price);
                        let is_buy = matches!(order.book_update.side, Side::Buy);
                        let pending_trade = if is_passive_band {
                            upcoming_standalone_trades
                                .get(&(is_buy, key))
                                .copied()
                                .unwrap_or(0.0)
                        } else {
                            0.0
                        };
                        let matched_trade = self.on_order_update(order, pending_trade);
                        if matched_trade > EPS {
                            if let Some(rem) = upcoming_standalone_trades.get_mut(&(is_buy, key)) {
                                *rem = (*rem - matched_trade).max(0.0);
                            }
                            *band_reduced_for_trade.entry((is_buy, key)).or_insert(0.0) +=
                                matched_trade;
                            defer_per_event_flush = true;
                        }
                    }
                }
            }
            self.apply_crossing_evidence(update);
            if self.config.cadence == UpdateCadence::PerEventDiagnostic && !defer_per_event_flush {
                self.flush_levels();
            }
        }

        match self.config.cadence {
            UpdateCadence::BatchedMs(ms) if ms > 0 => {
                if self.batch_deadline_ns.is_none()
                    && (!self.bids.dirty.is_empty() || !self.asks.dirty.is_empty())
                {
                    self.batch_deadline_ns = Some(now.saturating_add(ms * NS_PER_MS));
                }
            }
            UpdateCadence::PerPacket | UpdateCadence::BatchedMs(_) => {
                self.flush_levels();
            }
            UpdateCadence::PerEventDiagnostic => {
                // Already flushed after each individual order event.
                self.flush_levels();
            }
        }

        self.finish_due_probes(now);

        if self.seeded
            && self
                .last_joined_ns
                .is_none_or(|prev| now.saturating_sub(prev) >= self.config.every_ns)
        {
            self.last_joined_ns = Some(now);
            self.spawn_probes(now);
        }
    }

    fn on_snapshot(&mut self, snapshot: &BookSnapshot) {
        self.bids.clear();
        self.asks.clear();
        self.bids.probes.clear();
        self.asks.probes.clear();
        self.batch_deadline_ns = None;
        self.next_due_ns = Timestamp::MAX;
        self.last_joined_ns = None;
        for level in &snapshot.bids {
            for order in level.orders() {
                if let Some(id) = &order.order_id {
                    let place = self.alloc_place();
                    self.bids
                        .insert(id.clone(), level.price, order.quantity, place);
                }
            }
        }
        for level in &snapshot.asks {
            for order in level.orders() {
                if let Some(id) = &order.order_id {
                    let place = self.alloc_place();
                    self.asks
                        .insert(id.clone(), level.price, order.quantity, place);
                }
            }
        }
        self.bids.dirty.clear();
        self.asks.dirty.clear();
        self.seeded = !self.bids.totals.is_empty() || !self.asks.totals.is_empty();
    }

    fn on_order_update(&mut self, update: &OrderBookUpdate, pending_passive_trade: f64) -> f64 {
        self.summary.order_events += 1;
        let side = update.book_update.side;
        let price = update.book_update.price;
        let qty_after = update.order_qty_after;
        let existing = self.side_mut(side).orders.get(&update.order_id).copied();
        if qty_after <= EPS {
            if let Some((key, order)) = self.side_mut(side).remove(&update.order_id) {
                return self.record_reduction(
                    side,
                    key,
                    order.place,
                    order.size,
                    pending_passive_trade,
                );
            }
            return 0.0;
        }
        if let Some((old_key, old_idx)) = existing {
            let old_size = self.side_mut(side).levels[&old_key][old_idx].size;
            if old_key == PriceKey::new(price) && qty_after <= old_size + EPS {
                if let Some((key, place, delta)) = self
                    .side_mut(side)
                    .reduce_in_place(&update.order_id, qty_after)
                    && delta > EPS
                {
                    return self.record_reduction(side, key, place, delta, pending_passive_trade);
                }
                return 0.0;
            }
            if let Some((key, order)) = self.side_mut(side).remove(&update.order_id) {
                self.record_cancel(side, key, order.place, order.size);
            }
        }
        let place = self.alloc_place();
        self.side_mut(side)
            .insert(update.order_id.clone(), price, qty_after, place);
        0.0
    }

    fn record_reduction(
        &mut self,
        side: Side,
        key: PriceKey,
        order_place: u64,
        delta: f64,
        pending_passive_trade: f64,
    ) -> f64 {
        let matched_trade = delta.min(pending_passive_trade);
        let cancel_part = (delta - matched_trade).max(0.0);
        if matched_trade > EPS {
            let side_book = self.side_mut(side);
            if let Some(probes) = side_book.probes.get_mut(&key) {
                for probe in probes {
                    if order_place <= probe.place {
                        probe.true_ahead = (probe.true_ahead - matched_trade).max(0.0);
                    } else {
                        probe.true_filled = true;
                    }
                }
            }
        }
        if cancel_part > EPS {
            self.record_cancel(side, key, order_place, cancel_part);
        }
        matched_trade
    }

    fn record_cancel(&mut self, side: Side, key: PriceKey, order_place: u64, size: f64) {
        self.summary.cancels += 1;
        let side_book = self.side_mut(side);
        if let Some(probes) = side_book.probes.get_mut(&key) {
            for probe in probes {
                if order_place <= probe.place {
                    probe.true_ahead = (probe.true_ahead - size).max(0.0);
                }
                probe.cancels_seen += 1;
            }
        }
    }

    fn on_trade_order(&mut self, order_update: &OrderBookUpdate, trade_update: &TradeUpdate) {
        self.summary.order_events += 1;
        self.summary.trades += 1;
        let resting_side = match trade_update.side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let price = trade_update.price;
        let key = PriceKey::new(price);
        let fill_size = trade_update.size;

        let traded_order = {
            let sb = self.side_mut(resting_side);
            sb.orders.get(&order_update.order_id).map(|&(k, idx)| {
                let order = &sb.levels[&k][idx];
                (order.place, order.size)
            })
        };

        // Apply trade to model estimates first (trades-first).
        {
            let sb = self.side_mut(resting_side);
            for (&probe_key, probes) in &mut sb.probes {
                if SideBook::is_better(resting_side, probe_key, key) {
                    for probe in probes {
                        probe.true_filled = true;
                        for (i, est) in probe.estimates.iter_mut().enumerate() {
                            est.clear_through();
                            probe.model_filled[i] = true;
                        }
                    }
                } else if probe_key == key {
                    for probe in probes {
                        if let Some((place, _)) = traded_order {
                            if place <= probe.place {
                                probe.true_ahead = (probe.true_ahead - fill_size).max(0.0);
                            } else {
                                probe.true_filled = true;
                            }
                        } else if probe.true_ahead <= EPS {
                            probe.true_filled = true;
                        } else {
                            probe.true_ahead = (probe.true_ahead - fill_size).max(0.0);
                        }
                        for (i, est) in probe.estimates.iter_mut().enumerate() {
                            if est.on_trade(fill_size) > EPS {
                                probe.model_filled[i] = true;
                            }
                        }
                    }
                }
            }
        }

        // Now apply the real order-book reduction from the trade. When a trade
        // fully removes a maker, also remove any untraded dust remainder from
        // `true_ahead` for probes behind it without counting it as trade volume.
        if order_update.order_qty_after <= EPS {
            self.side_mut(resting_side).remove(&order_update.order_id);
            if let Some((place, old_size)) = traded_order {
                let dust = (old_size - fill_size).max(0.0);
                if dust > EPS
                    && let Some(probes) = self.side_mut(resting_side).probes.get_mut(&key)
                {
                    for probe in probes {
                        if place <= probe.place {
                            probe.true_ahead = (probe.true_ahead - dust).max(0.0);
                        }
                    }
                }
            }
        } else if self
            .side_mut(resting_side)
            .reduce_in_place(&order_update.order_id, order_update.order_qty_after)
            .is_none()
        {
            // Crystal can emit a partial fill before a maker's buffered placement,
            // carrying the positive remainder here and suppressing the later placement.
            // It joins behind existing probes.
            let place = self.alloc_place();
            self.side_mut(resting_side).insert(
                order_update.order_id.clone(),
                order_update.book_update.price,
                order_update.order_qty_after,
                place,
            );
        }
    }

    fn on_standalone_trade(&mut self, trade: &TradeUpdate, already_reduced: f64) {
        self.summary.trades += 1;
        let resting_side = match trade.side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };
        let key = PriceKey::new(trade.price);
        let uncounted = (trade.size - already_reduced).max(0.0);
        let sb = self.side_mut(resting_side);
        for (&probe_key, probes) in &mut sb.probes {
            if SideBook::is_better(resting_side, probe_key, key) {
                for probe in probes {
                    probe.true_filled = true;
                    for (i, est) in probe.estimates.iter_mut().enumerate() {
                        est.clear_through();
                        probe.model_filled[i] = true;
                    }
                }
            } else if probe_key == key {
                for probe in probes {
                    if uncounted > EPS {
                        if uncounted - probe.true_ahead > EPS {
                            probe.true_filled = true;
                        }
                        probe.true_ahead = (probe.true_ahead - uncounted).max(0.0);
                    }
                    for (i, est) in probe.estimates.iter_mut().enumerate() {
                        if est.on_trade(trade.size) > EPS {
                            probe.model_filled[i] = true;
                        }
                    }
                }
            }
        }
    }

    fn flush_levels(&mut self) {
        for side in [Side::Buy, Side::Sell] {
            let sb = self.side_mut(side);
            let dirty: Vec<PriceKey> = sb.dirty.iter().copied().collect();
            sb.dirty.clear();
            for key in dirty {
                let total = sb.total_at(key);
                if let Some(probes) = sb.probes.get_mut(&key) {
                    for probe in probes {
                        for est in &mut probe.estimates {
                            est.on_level(total);
                        }
                    }
                }
            }
        }
        self.batch_deadline_ns = None;
    }

    fn spawn_probes(&mut self, now: Timestamp) {
        let Some(&first_hold) = self.config.holds_sec.first() else {
            return;
        };
        let place = self.next_place;
        for side in [Side::Buy, Side::Sell] {
            let best = match side {
                Side::Buy => self.bids.best_prices(Side::Buy, self.config.levels),
                Side::Sell => self.asks.best_prices(Side::Sell, self.config.levels),
            };
            for key in best {
                let qty = match side {
                    Side::Buy => self.bids.total_at(key),
                    Side::Sell => self.asks.total_at(key),
                };
                if qty > EPS {
                    let probe = Probe::new(now, place, qty, &self.config.holds_sec);
                    self.side_mut(side)
                        .probes
                        .entry(key)
                        .or_default()
                        .push(probe);
                    self.next_due_ns = self
                        .next_due_ns
                        .min(now.saturating_add(first_hold * NS_PER_SEC));
                }
            }
        }
    }

    fn finish_due_probes(&mut self, now: Timestamp) {
        if now < self.next_due_ns {
            return;
        }
        self.next_due_ns = Timestamp::MAX;
        for side in [Side::Buy, Side::Sell] {
            let keys: Vec<PriceKey> = match side {
                Side::Buy => self.bids.probes.keys().copied().collect(),
                Side::Sell => self.asks.probes.keys().copied().collect(),
            };
            for key in keys {
                let total = match side {
                    Side::Buy => self.bids.total_at(key),
                    Side::Sell => self.asks.total_at(key),
                };
                let mut completed = Vec::new();
                let mut next_due = Timestamp::MAX;
                {
                    let sb = self.side_mut(side);
                    if let Some(probes) = sb.probes.get_mut(&key) {
                        for probe in probes.iter_mut() {
                            while let Some(&hold) = probe.due_horizons.front() {
                                if now >= probe.born_ns.saturating_add(hold * NS_PER_SEC) {
                                    probe.due_horizons.pop_front();
                                    completed.push((
                                        hold,
                                        probe.start_ahead,
                                        probe.true_ahead,
                                        probe.true_filled,
                                        probe.cancels_seen,
                                        probe.estimates.each_ref().map(LevelQueueEstimate::ahead),
                                        probe.model_filled,
                                    ));
                                } else {
                                    break;
                                }
                            }
                        }
                        probes.retain(|p| !p.due_horizons.is_empty());
                        for p in probes.iter() {
                            if let Some(&h) = p.due_horizons.front() {
                                next_due = next_due.min(p.born_ns.saturating_add(h * NS_PER_SEC));
                            }
                        }
                        if probes.is_empty() {
                            sb.probes.remove(&key);
                        }
                    }
                }
                self.next_due_ns = self.next_due_ns.min(next_due);
                for (hold, start, true_ahead, true_filled, cancels, est_aheads, model_filled) in
                    completed
                {
                    let stats = self.summary.horizons.entry(hold).or_default();
                    stats.orders += 1;
                    if true_filled {
                        stats.really_filled += 1;
                    }
                    for (i, &filled) in model_filled.iter().enumerate() {
                        match (filled, true_filled) {
                            (true, true) => stats.caught[i] += 1,
                            (true, false) => stats.false_fills[i] += 1,
                            (false, true) => stats.missed_fills[i] += 1,
                            (false, false) => {}
                        }
                    }
                    if !true_filled && cancels > 0 && true_ahead > EPS && true_ahead < total - EPS {
                        // Orders held together share their luck, so a block is
                        // never shorter than the hold.
                        let block_ns = hold.max(60) * NS_PER_SEC;
                        let block_id = now / block_ns;
                        let block = stats.blocks.entry(block_id).or_default();
                        block.usable += 1;
                        for (i, &est_ahead) in est_aheads.iter().enumerate() {
                            let err = (est_ahead - true_ahead) / start;
                            block.abs_error[i] += err.abs();
                            block.signed_error[i] += err;
                        }
                    }
                }
            }
        }
    }

    fn finish(mut self) -> CalibrationSummary {
        if let Some(last) = self.summary.last_ts {
            self.flush_levels();
            self.finish_due_probes(last);
        }
        self.summary
    }
}

fn run_calibration(packets: &[MarketDataPacket], config: CalibrationConfig) -> CalibrationSummary {
    let mut cal = Calibrator::new(config);
    for packet in packets {
        cal.on_packet(packet);
    }
    cal.finish()
}

fn print_summary(instrument: &InstrumentId, summary: &CalibrationSummary) {
    let minutes = match (summary.first_ts, summary.last_ts) {
        (Some(a), Some(b)) => (b.saturating_sub(a)) as f64 / MINUTE_NS as f64,
        _ => 0.0,
    };
    let mode = summary.cadence.label();
    println!("\n=== {instrument} — {mode} ===");
    println!(
        "Span: {:.1} min | packets: {} | order events: {} | trades: {} | cancels: {}",
        minutes, summary.packets, summary.order_events, summary.trades, summary.cancels
    );

    for (&hold, stats) in &summary.horizons {
        let usable = stats.usable_count();
        println!(
            "\nHeld {hold}s: {} probes, {} really filled, {usable} usable for queue error",
            stats.orders, stats.really_filled
        );
        println!("  Queue position error (on {usable} usable orders):");
        println!("  {:<30}{:>12}{:>10}", "model", "avg error", "bias");
        for (i, spec) in MODELS.iter().enumerate() {
            if usable == 0 {
                println!("  {:<30}{:>12}{:>10}", spec.name, "n/a", "n/a");
            } else {
                println!(
                    "  {:<30}{:>11.1}%{:>+9.1}%",
                    spec.name,
                    stats.avg_abs_error(i) * 100.0,
                    stats.avg_signed_bias(i) * 100.0,
                );
            }
        }
        if let Some((low, high)) = stats.default_minus_averse_ci90() {
            let verdict = if low > 0.0 {
                "risk_averse has lower queue error"
            } else if high < 0.0 {
                "default has lower queue error"
            } else {
                "no clear queue-error difference"
            };
            println!(
                "  default minus risk_averse error: {:+.1}% to {:+.1}% (90% block bootstrap, {verdict})",
                low * 100.0,
                high * 100.0
            );
        } else {
            println!("  (too few separate periods with usable orders to compare the models)");
        }
        println!("  Fill outcomes (across all {} probes):", stats.orders);
        println!(
            "  {:<30}{:>10}{:>10}{:>10}",
            "model", "caught", "false", "missed"
        );
        for (i, spec) in MODELS.iter().enumerate() {
            println!(
                "  {:<30}{:>10}{:>10}{:>10}",
                spec.name, stats.caught[i], stats.false_fills[i], stats.missed_fills[i]
            );
        }
    }
}

struct CliArgs {
    market_data_root: PathBuf,
    instrument: InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    every_sec: f64,
    levels: usize,
    holds_sec: Vec<u64>,
    cadences: Vec<UpdateCadence>,
}

const USAGE: &str = "\
Usage: queue_calibration [OPTIONS]

Measure Monte's level-venue queue models against an order-by-order archive.

Options:
  --market-data-root PATH  Archive root (default: tests/fixtures/market_data)
  --instrument ID          Instrument ID (default: KURU2.MONUSDC)
  --start-ns NS            Start timestamp in ns (default: 1796395500000000000)
  --end-ns NS              End timestamp in ns (default: 1796397300000000000)
  --every SEC              Seconds between probes, > 0 (default: 2.0)
  --levels N               Best levels per side to join, > 0 (default: 3)
  --hold SEC               Hold horizon in seconds, > 0 (repeatable; default: 10, 60)
  --batch-ms MS            L2 batch interval in ms; 0 = per packet (repeatable; default: 0, 100)
  --per-event              Also run per-event diagnostic mode (updates models after each
                           order event; information a level feed does not give)
  -h, --help               Show this help message and exit";

fn parse_args_from(args: impl IntoIterator<Item = String>) -> Result<Option<CliArgs>> {
    let mut args = args.into_iter();
    let mut market_data_root = PathBuf::from("tests/fixtures/market_data");
    let mut instrument = InstrumentId::from("KURU2.MONUSDC");
    let mut start_ns: Timestamp = 1_796_395_500_000_000_000;
    let mut end_ns: Timestamp = 1_796_397_300_000_000_000;
    let mut every_sec: f64 = 2.0;
    let mut levels: usize = 3;
    let mut holds_sec: Vec<u64> = Vec::new();
    let mut batch_ms_list: Vec<u64> = Vec::new();
    let mut per_event = false;

    while let Some(flag) = args.next() {
        let mut val = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "-h" | "--help" => return Ok(None),
            "--market-data-root" => market_data_root = PathBuf::from(val()?),
            "--instrument" => instrument = InstrumentId::from(val()?),
            "--start-ns" => start_ns = val()?.parse()?,
            "--end-ns" => end_ns = val()?.parse()?,
            "--every" => every_sec = val()?.parse()?,
            "--levels" => levels = val()?.parse()?,
            "--hold" => holds_sec.push(val()?.parse()?),
            "--batch-ms" => batch_ms_list.push(val()?.parse()?),
            "--per-event" => per_event = true,
            other => bail!("unknown argument {other}"),
        }
    }
    if !(every_sec.is_finite() && every_sec > 0.0) {
        bail!("--every must be positive and finite; got {every_sec}");
    }
    if levels == 0 {
        bail!("--levels must be at least 1");
    }
    if holds_sec.is_empty() {
        holds_sec = vec![10, 60];
    }
    if holds_sec.contains(&0) {
        bail!("--hold must be at least 1 second");
    }
    holds_sec.sort_unstable();
    holds_sec.dedup();
    if batch_ms_list.is_empty() {
        batch_ms_list = vec![0, 100];
    }
    let mut cadences: Vec<UpdateCadence> = batch_ms_list
        .into_iter()
        .map(|ms| {
            if ms == 0 {
                UpdateCadence::PerPacket
            } else {
                UpdateCadence::BatchedMs(ms)
            }
        })
        .collect();
    if per_event {
        cadences.push(UpdateCadence::PerEventDiagnostic);
    }
    Ok(Some(CliArgs {
        market_data_root,
        instrument,
        start_ns,
        end_ns,
        every_sec,
        levels,
        holds_sec,
        cadences,
    }))
}

fn main() -> Result<()> {
    let Some(cli) = parse_args_from(std::env::args().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    let reader = HistoricalMarketDataReader::new(Some(cli.market_data_root))?;
    let packets = reader.load_packets(&cli.instrument, cli.start_ns, cli.end_ns)?;
    if packets.is_empty() {
        bail!(
            "no packets loaded for {} between {} and {}",
            cli.instrument,
            cli.start_ns,
            cli.end_ns
        );
    }
    let every_ns = (cli.every_sec * NS_PER_SEC as f64).round() as Timestamp;
    for &cadence in &cli.cadences {
        let summary = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns,
                levels: cli.levels,
                holds_sec: cli.holds_sec.clone(),
                cadence,
            },
        );
        print_summary(&cli.instrument, &summary);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_engine::{MarketDataUpdate, MarketUpdateHeader, OrderUpdate, SourceEventType};
    use monte_feed::{
        AddOrderUpdate, BookOrder, BookUpdate, FeedBookLevel, GenericSourceEventType,
    };

    fn snapshot_packet(ts: Timestamp, bids: Vec<(f64, Vec<(&str, f64)>)>) -> MarketDataPacket {
        let bid_levels: Vec<FeedBookLevel> = bids
            .into_iter()
            .map(|(price, orders)| {
                FeedBookLevel::new(
                    price,
                    orders
                        .into_iter()
                        .map(|(id, qty)| BookOrder::new(id, qty))
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        MarketDataPacket::book_snapshot(BookSnapshot::new(
            ts,
            "KURU2.MONUSDC",
            bid_levels,
            Vec::<FeedBookLevel>::new(),
        ))
    }

    fn order_packet(ts: Timestamp, id: &str, price: f64, qty_after: f64) -> MarketDataPacket {
        let header = MarketUpdateHeader::new(
            ts,
            "KURU2.MONUSDC",
            SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
        );
        let upd = OrderBookUpdate::new(
            BookUpdate::new(ts, Side::Buy, price, 0.0, qty_after),
            id,
            qty_after,
        );
        MarketDataPacket::new(vec![MarketDataUpdate::new(
            header,
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(upd))),
        )])
    }

    fn trade_packet(ts: Timestamp, price: f64, size: f64) -> MarketDataPacket {
        MarketDataPacket::trade_update(
            "KURU2.MONUSDC",
            TradeUpdate::new(ts, Side::Sell, price, size),
        )
    }

    #[test]
    fn uniform_cancels_favor_power_exponent_one_over_risk_averse() {
        let mut packets = vec![snapshot_packet(
            0,
            vec![(100.0, vec![("front-1", 40.0), ("front-2", 60.0)])],
        )];
        // Probe joins at t=0 behind 100. Add 100 behind (total 200), then cancel
        // 40 from the front and 40 from the back (uniform across the queue) in one
        // batch so net cancel is 80 (40 ahead, 40 behind; true ahead = 60).
        packets.push(order_packet(10 * NS_PER_MS, "back-1", 100.0, 60.0));
        packets.push(order_packet(20 * NS_PER_MS, "back-2", 100.0, 40.0));
        packets.push(order_packet(120 * NS_PER_MS, "front-1", 100.0, 0.0));
        packets.push(order_packet(130 * NS_PER_MS, "back-1", 100.0, 20.0));
        packets.push(order_packet(11 * NS_PER_SEC, "back-3", 100.0, 10.0));

        let batched = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        let h = &batched.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.usable_count(), 1);
        // True ahead = 60; power(k=1) predicts 60 (0% error), while risk_averse
        // keeps 100 ahead (40% error).
        assert!(h.avg_abs_error(0) < 1e-9);
        assert!(h.avg_abs_error(AVERSE_IDX) > 0.35);
    }

    #[test]
    fn back_of_queue_cancels_under_batching_separate_power_from_risk_averse() {
        let mut packets = vec![snapshot_packet(
            0,
            vec![(100.0, vec![("front-1", 50.0), ("front-2", 50.0)])],
        )];
        // Probe joins at t=0 behind 100.
        // Add three distinct orders behind, then cancel two of them in one 100 ms batch
        // so the net drop (-35) does not match any single join (+25, +20, +15).
        packets.push(order_packet(10 * NS_PER_MS, "back-1", 100.0, 25.0));
        packets.push(order_packet(20 * NS_PER_MS, "back-2", 100.0, 20.0));
        packets.push(order_packet(30 * NS_PER_MS, "back-3", 100.0, 15.0));
        packets.push(order_packet(120 * NS_PER_MS, "back-2", 100.0, 0.0));
        packets.push(order_packet(130 * NS_PER_MS, "back-3", 100.0, 0.0));
        // Advance past 10 s hold so probe is scored.
        packets.push(order_packet(11 * NS_PER_SEC, "back-4", 100.0, 10.0));

        let batched = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        let h = &batched.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.usable_count(), 1);
        // True ahead is still 100.0; risk_averse stays exact (0% error), while
        // power models optimistically advance ahead of the probe.
        assert!(h.avg_abs_error(AVERSE_IDX) < 1e-9);
        assert!(h.avg_abs_error(DEFAULT_IDX) > 0.05);
        assert!(h.avg_abs_error(0) > h.avg_abs_error(DEFAULT_IDX));
    }

    #[test]
    fn trade_through_fills_better_levels_and_cancel_alone_never_fills() {
        let packets = vec![
            snapshot_packet(
                0,
                vec![(100.0, vec![("b1", 10.0)]), (99.0, vec![("b2", 10.0)])],
            ),
            // Cancel the only order ahead at 100.0 — must NOT fill the probe.
            order_packet(NS_PER_SEC, "b1", 100.0, 0.0),
            order_packet(11 * NS_PER_SEC, "b3", 99.0, 5.0),
        ];
        let cancel_only = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let h = &cancel_only.horizons[&10];
        assert_eq!(h.really_filled, 0);
        assert_eq!(h.false_fills, [0; MODELS.len()]);

        // Now a trade prints through 100.0 at 99.0 — fills the probe at 100.0.
        let trade_through = vec![
            snapshot_packet(
                0,
                vec![(100.0, vec![("b1", 10.0)]), (99.0, vec![("b2", 10.0)])],
            ),
            trade_packet(NS_PER_SEC, 99.0, 1.0),
            order_packet(11 * NS_PER_SEC, "b3", 99.0, 5.0),
        ];
        let traded = run_calibration(
            &trade_through,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let h = &traded.horizons[&10];
        assert_eq!(h.really_filled, 1);
        assert_eq!(h.caught, [1; MODELS.len()]);
        assert_eq!(h.false_fills, [0; MODELS.len()]);
        assert_eq!(h.missed_fills, [0; MODELS.len()]);
    }

    #[test]
    fn second_snapshot_drops_live_probes_and_resets_timers() {
        let packets = vec![
            snapshot_packet(0, vec![(100.0, vec![("b1", 50.0)])]),
            // Dirty level to arm a batch deadline at t=110 ms.
            order_packet(10 * NS_PER_MS, "b2", 100.0, 20.0),
            // Second snapshot at t=5 s must drop the live probe from t=0 and
            // reset the batch deadline and next_due timer.
            snapshot_packet(5 * NS_PER_SEC, vec![(100.0, vec![("b3", 40.0)])]),
            // At t=11 s the probe from t=0 would have matured if not dropped;
            // the new probe from t=5 s matures at t=15 s.
            order_packet(11 * NS_PER_SEC, "b4", 100.0, 10.0),
        ];
        let summary = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        // Probe from t=0 was dropped on the second snapshot; probe from t=5 s
        // has not reached t=15 s yet.
        assert_eq!(summary.horizons[&10].orders, 0);
    }

    #[test]
    fn cli_supports_help_and_rejects_nonpositive_parameters() {
        assert!(parse_args_from(["--help".to_owned()]).unwrap().is_none());
        assert!(parse_args_from(["-h".to_owned()]).unwrap().is_none());
        assert!(parse_args_from(["--every".to_owned(), "0".to_owned()]).is_err());
        assert!(parse_args_from(["--every".to_owned(), "-1".to_owned()]).is_err());
        assert!(parse_args_from(["--hold".to_owned(), "0".to_owned()]).is_err());
        assert!(parse_args_from(["--levels".to_owned(), "0".to_owned()]).is_err());
        let with_per_event = parse_args_from(["--per-event".to_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(
            with_per_event.cadences,
            vec![
                UpdateCadence::PerPacket,
                UpdateCadence::BatchedMs(100),
                UpdateCadence::PerEventDiagnostic,
            ]
        );
    }

    #[test]
    fn kuru2_fixture_replays_per_packet_batched_and_per_event() {
        let root =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        let reader = HistoricalMarketDataReader::new(Some(root)).unwrap();
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        let packets = reader
            .load_packets(
                &instrument,
                1_796_395_500_000_000_000,
                1_796_397_300_000_000_000,
            )
            .unwrap();
        assert!(!packets.is_empty());

        let per_packet = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 2 * NS_PER_SEC,
                levels: 3,
                holds_sec: vec![10, 60],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let batched = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 2 * NS_PER_SEC,
                levels: 3,
                holds_sec: vec![10, 60],
                cadence: UpdateCadence::BatchedMs(100),
            },
        );
        let per_event = run_calibration(
            &packets,
            CalibrationConfig {
                every_ns: 2 * NS_PER_SEC,
                levels: 3,
                holds_sec: vec![10, 60],
                cadence: UpdateCadence::PerEventDiagnostic,
            },
        );
        assert!(per_packet.trades > 0);
        assert!(per_packet.cancels > 0);
        assert!(per_packet.horizons[&10].orders > 0);
        assert_eq!(
            per_packet.horizons[&10].orders,
            batched.horizons[&10].orders
        );
        assert_eq!(
            per_packet.horizons[&10].orders,
            per_event.horizons[&10].orders
        );
        assert_eq!(
            per_packet.horizons[&10].really_filled,
            batched.horizons[&10].really_filled
        );
    }

    #[test]
    fn expired_probes_ignore_late_events_and_respect_batch_order() {
        // Part 1: probe born at t=0 with 10s hold must be scored before a trade at t=11s.
        let late_trade = vec![
            snapshot_packet(0, vec![(100.0, vec![("b1", 50.0)])]),
            trade_packet(11 * NS_PER_SEC, 100.0, 200.0),
        ];
        let summary = run_calibration(
            &late_trade,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::PerPacket,
            },
        );
        let h = &summary.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.really_filled, 0);
        assert_eq!(h.caught, [0; MODELS.len()]);
        assert_eq!(h.false_fills, [0; MODELS.len()]);

        // Part 2: batch deadline at 9.97s fires before probe deadline at 10s,
        // which fires before the late packet at 11s.
        let batch_before_probe = vec![
            snapshot_packet(0, vec![(100.0, vec![("b1", 50.0), ("b2", 50.0)])]),
            order_packet(9_950 * NS_PER_MS, "b3", 100.0, 50.0),
            order_packet(9_960 * NS_PER_MS, "b1", 100.0, 0.0),
            trade_packet(11 * NS_PER_SEC, 100.0, 200.0),
        ];
        let summary = run_calibration(
            &batch_before_probe,
            CalibrationConfig {
                every_ns: 20 * NS_PER_SEC,
                levels: 1,
                holds_sec: vec![10],
                cadence: UpdateCadence::BatchedMs(20),
            },
        );
        let h = &summary.horizons[&10];
        assert_eq!(h.orders, 1);
        assert_eq!(h.really_filled, 0);
        assert_eq!(h.usable_count(), 1);
        // True ahead = 50 (b1 cancelled), level total = 100 (b2 + b3).
        // Because the 9.97s batch flushed before the 10s probe deadline,
        // risk_averse sees total 100 (ahead = 100 -> 50% error) and was not
        // filled by the 11s trade.
        assert!((h.avg_abs_error(AVERSE_IDX) - 0.5).abs() < 1e-9);
    }

    #[test]
    fn passive_band_fill_is_not_double_counted_or_flushed_as_cancel() {
        let band_drop = MarketDataUpdate::kuru2_order_update(
            "KURU2.MONUSDC",
            Kuru2SourceEventType::PassiveBandUpdated,
            OrderBookUpdate::new(
                BookUpdate::new(NS_PER_SEC, Side::Buy, 100.0, 140.0, 100.0),
                "passive-bid-100",
                60.0,
            ),
        );
        let passive_trade = MarketDataUpdate::trade_update(
            "KURU2.MONUSDC",
            TradeUpdate::new(NS_PER_SEC, Side::Sell, 100.0, 40.0),
        );
        let packets = vec![
            snapshot_packet(0, vec![(100.0, vec![("passive-bid-100", 100.0)])]),
            // Add 40 behind so the level is 140 before the passive fill.
            order_packet(500 * NS_PER_MS, "behind-1", 100.0, 40.0),
            // Passive fill of 40: band drops 100 -> 60, then standalone trade of 40.
            MarketDataPacket::new(vec![band_drop, passive_trade]),
            // Add a small order behind and cancel half so cancels_seen > 0 while
            // true_ahead stays 60 (strictly between 0 and total 110).
            order_packet(2 * NS_PER_SEC, "behind-2", 100.0, 20.0),
            order_packet(3 * NS_PER_SEC, "behind-2", 100.0, 10.0),
            order_packet(11 * NS_PER_SEC, "behind-3", 100.0, 5.0),
        ];

        for cadence in [UpdateCadence::PerPacket, UpdateCadence::PerEventDiagnostic] {
            let summary = run_calibration(
                &packets,
                CalibrationConfig {
                    every_ns: 20 * NS_PER_SEC,
                    levels: 1,
                    holds_sec: vec![10],
                    cadence,
                },
            );
            let h = &summary.horizons[&10];
            assert_eq!(h.orders, 1);
            assert_eq!(h.really_filled, 0);
            assert_eq!(h.usable_count(), 1);
            // True ahead is 60 (not 20). Neither default nor risk_averse saw
            // the band drop as a cancel before its trade, so risk_averse is
            // exact (0% error) and default stays close (only the 10-unit behind
            // cancel moves it slightly).
            assert!(h.avg_abs_error(AVERSE_IDX) < 1e-9);
            assert!(h.avg_abs_error(DEFAULT_IDX) < 0.05);
        }
    }

    #[test]
    fn crossed_orders_are_removed_from_book_before_spawning_probes() {
        let ask_header = MarketUpdateHeader::new(
            NS_PER_SEC,
            "KURU2.MONUSDC",
            SourceEventType::Generic(GenericSourceEventType::LevelUpdate),
        );
        let crossing_ask = MarketDataPacket::new(vec![MarketDataUpdate::new(
            ask_header,
            MarketDataUpdatePayload::Order(OrderUpdate::Add(AddOrderUpdate::BookUpdate(
                OrderBookUpdate::new(
                    BookUpdate::new(NS_PER_SEC, Side::Sell, 99.0, 0.0, 10.0),
                    "a1",
                    10.0,
                ),
            ))),
        )]);

        let mut cal = Calibrator::new(CalibrationConfig {
            every_ns: 2 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence: UpdateCadence::PerPacket,
        });
        cal.on_packet(&snapshot_packet(
            0,
            vec![(100.0, vec![("stale-bid", 10.0)])],
        ));
        assert_eq!(cal.bids.total_at(PriceKey::new(100.0)), 10.0);

        // Resting ask at 99.0 crosses the stale bid at 100.0.
        cal.on_packet(&crossing_ask);
        assert_eq!(cal.bids.total_at(PriceKey::new(100.0)), 0.0);
        assert!(cal.bids.orders.is_empty());

        // At t=2s, probes spawn on asks (99.0) but not on the removed bid (100.0).
        cal.on_packet(&order_packet(2 * NS_PER_SEC, "b2", 98.0, 20.0));
        assert!(cal.bids.probes.get(&PriceKey::new(98.0)).is_some());
        let stale_probes = &cal.bids.probes[&PriceKey::new(100.0)];
        assert_eq!(stale_probes.len(), 1);
        assert_eq!(stale_probes[0].true_ahead, 0.0);
    }

    #[test]
    fn trade_removing_maker_clears_untraded_dust_without_counting_as_trade() {
        let trade_order = MarketDataUpdate::kuru2_trade_order(
            "KURU2.MONUSDC",
            monte_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(NS_PER_SEC, Side::Buy, 100.0, 10.0, 0.0),
                    "m1",
                    0.0,
                ),
                trade_update: TradeUpdate::new(NS_PER_SEC, Side::Sell, 100.0, 9.0),
                trade_id: 1,
                order_id: 1,
                maker_account_id: 1,
                taker_account_id: 2,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 100,
                price: 100.0,
                filled_size_raw: 9,
                filled_size: 9.0,
                remaining_size_raw: 0,
                remaining_size: 0.0,
                notional: 900.0,
                maker_fee_pps: 0,
                maker_fee_quote: 0.0,
            },
        );
        let mut cal = Calibrator::new(CalibrationConfig {
            every_ns: 20 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence: UpdateCadence::PerPacket,
        });
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("m1", 10.0)])]));
        cal.on_packet(&MarketDataPacket::new(vec![trade_order]));
        let probe = &cal.bids.probes[&PriceKey::new(100.0)][0];
        // The 1.0 dust tail is removed from true_ahead (10 - 9 - 1 = 0),
        // without treating it as trade volume that would fill the probe.
        assert!(probe.true_ahead.abs() < 1e-9);
        assert!(!probe.true_filled);
    }

    #[test]
    fn crystal_partial_fill_inserts_missing_maker_remainder() {
        let trade_order = MarketDataUpdate::kuru2_trade_order(
            "CRYSTAL.MONUSDC",
            monte_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(NS_PER_SEC, Side::Buy, 100.0, 10.0, 6.0),
                    "m2",
                    6.0,
                ),
                trade_update: TradeUpdate::new(NS_PER_SEC, Side::Sell, 100.0, 4.0),
                trade_id: 2,
                order_id: 2,
                maker_account_id: 1,
                taker_account_id: 2,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 100,
                price: 100.0,
                filled_size_raw: 4,
                filled_size: 4.0,
                remaining_size_raw: 6,
                remaining_size: 6.0,
                notional: 400.0,
                maker_fee_pps: 0,
                maker_fee_quote: 0.0,
            },
        );
        let mut cal = Calibrator::new(CalibrationConfig {
            every_ns: 20 * NS_PER_SEC,
            levels: 1,
            holds_sec: vec![10],
            cadence: UpdateCadence::PerPacket,
        });
        cal.on_packet(&snapshot_packet(0, vec![(100.0, vec![("m1", 10.0)])]));
        cal.on_packet(&MarketDataPacket::new(vec![trade_order]));
        // The 6.0 remainder of unseen maker "m2" must now be in the book (10 + 6 = 16).
        assert!((cal.bids.total_at(PriceKey::new(100.0)) - 16.0).abs() < 1e-9);

        // The remainder is behind the existing probe, so canceling it must not
        // move the probe forward.
        let key = PriceKey::new(100.0);
        let ahead = cal.bids.probes[&key][0].true_ahead;
        cal.on_packet(&order_packet(2 * NS_PER_SEC, "m2", 100.0, 0.0));
        assert!((cal.bids.total_at(key) - 10.0).abs() < 1e-9);
        assert_eq!(cal.bids.probes[&key][0].true_ahead, ahead);
    }
}
