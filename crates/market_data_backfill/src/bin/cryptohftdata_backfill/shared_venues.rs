//! Shared-format (`tardis_market_event.avsc`) CryptoHFTData backfill for
//! Binance, Bybit, OKX, Bitget USDT perpetual futures and Lighter perpetuals.
//!
//! Writes `<market_data_root>/cryptohftdata/<monte_exchange>/events/<symbol>/YYYY/MM/DD/`
//! with `data_source = "cryptohftdata"` so Monte's existing Tardis replay reader
//! replays them with no new reader or schema change.

use crate::backfill::{
    BackfillConfig, DATA_GAPS_DOC_URL, MarketBackfillSummary, NS_PER_HOUR, NS_PER_MINUTE,
    late_trades_from_hour_before, ms_to_ns, next_utc_minute_after, open_hour_orderbook,
    peek_hour_orderbook, utc_hours_covering,
};
use crate::client::CryptoHftDataClient;
use crate::parquet_reader::{
    OrderbookMessage, OrderbookMessageReader, SnapshotMessage, TradeRow, UpdateMessage,
    trades_in_receive_order,
};
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use monte_core::Side;
use monte_market_data::level_events::{Level, LevelChange};
use monte_market_data::local_book::LocalBook;
use monte_market_data::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use monte_market_data::tardis::events::{TardisEvent, TardisPayload, TardisSide};
use monte_market_data::tardis::parse_event_schema;
use monte_venues::tardis::{
    DEFINITION_SCHEMA_VERSION, MarketDefinition as TardisMarketDefinition, MarketKind,
    TardisExchange,
};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContinuityRule {
    /// Continuous iff `prev_final_update_id == previous final_update_id` (and
    /// `final_update_id > previous final_update_id`). On the first update after
    /// a snapshot, also accepts a bridging update `first <= snap + 1 <= final`.
    PrevFinalEqPrev,
    /// Continuous iff `final_update_id == previous final_update_id + 1`.
    /// (`last_update_id` is a different counter on Bybit and is never used.)
    FinalEqPrevPlusOne,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SymbolFormat {
    /// `<BASE>USDT` -> `<VENUE>.<BASE>USDTP` (Binance, Bybit, Bitget).
    UsdtSuffix,
    /// `<BASE>-USDT-SWAP` -> `<VENUE>.<BASE>USDTP` (OKX).
    UsdtSwapSuffix,
    /// `<BASE>` -> `<VENUE>.<BASE>USDCP` (Lighter perps).
    PlainBase,
}

/// Compact per-exchange specification driving the shared venue importer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SharedVenueSpec {
    pub chd_exchange: &'static str,
    pub tardis_exchange: TardisExchange,
    pub monte_venue: &'static str,
    pub continuity: ContinuityRule,
    pub symbol_format: SymbolFormat,
    pub quote: &'static str,
    pub only_market_trades: bool,
    /// Archive zero-price deleveraging trades rather than rejecting them;
    /// replay drops non-printing trades, matching lighter_recorder.
    pub allow_zero_price_trades: bool,
    /// Before 2026-10-05 16:00 UTC, Bybit and Lighter files can contain
    /// snapshots that are not part of the update chain.
    pub legacy_extra_snapshots: bool,
    /// Snapshots come from REST, apart from the update stream, so updates that
    /// a snapshot already includes can follow it. Elsewhere the snapshot opens
    /// the stream, and a lower ID after it means the sequence was reset.
    pub rest_snapshots: bool,
}

/// CryptoHFTData files before this UTC hour can carry extra snapshots on
/// Bybit and Lighter that are not part of the update chain.
const LEGACY_EXTRA_SNAPSHOT_CUTOFF_NS: i64 = 1_791_216_000_000_000_000;

pub(crate) const BINANCE_FUTURES_SPEC: SharedVenueSpec = SharedVenueSpec {
    chd_exchange: "binance_futures",
    tardis_exchange: TardisExchange::BinanceFutures,
    monte_venue: "BINANCE",
    continuity: ContinuityRule::PrevFinalEqPrev,
    symbol_format: SymbolFormat::UsdtSuffix,
    quote: "USDT",
    only_market_trades: true,
    allow_zero_price_trades: false,
    legacy_extra_snapshots: false,
    rest_snapshots: true,
};

pub(crate) const BYBIT_SPEC: SharedVenueSpec = SharedVenueSpec {
    chd_exchange: "bybit",
    tardis_exchange: TardisExchange::Bybit,
    monte_venue: "BYBIT",
    continuity: ContinuityRule::FinalEqPrevPlusOne,
    symbol_format: SymbolFormat::UsdtSuffix,
    quote: "USDT",
    only_market_trades: false,
    allow_zero_price_trades: false,
    legacy_extra_snapshots: true,
    rest_snapshots: false,
};

pub(crate) const OKX_FUTURES_SPEC: SharedVenueSpec = SharedVenueSpec {
    chd_exchange: "okx_futures",
    tardis_exchange: TardisExchange::OkexSwap,
    monte_venue: "OKX",
    continuity: ContinuityRule::PrevFinalEqPrev,
    symbol_format: SymbolFormat::UsdtSwapSuffix,
    quote: "USDT",
    only_market_trades: false,
    allow_zero_price_trades: false,
    legacy_extra_snapshots: false,
    rest_snapshots: false,
};

pub(crate) const BITGET_FUTURES_SPEC: SharedVenueSpec = SharedVenueSpec {
    chd_exchange: "bitget_futures",
    tardis_exchange: TardisExchange::BitgetFutures,
    monte_venue: "BITGET",
    continuity: ContinuityRule::PrevFinalEqPrev,
    symbol_format: SymbolFormat::UsdtSuffix,
    quote: "USDT",
    only_market_trades: false,
    allow_zero_price_trades: false,
    legacy_extra_snapshots: false,
    rest_snapshots: false,
};

pub(crate) const LIGHTER_SPEC: SharedVenueSpec = SharedVenueSpec {
    chd_exchange: "lighter",
    tardis_exchange: TardisExchange::Lighter,
    monte_venue: "LIGHTER",
    continuity: ContinuityRule::PrevFinalEqPrev,
    symbol_format: SymbolFormat::PlainBase,
    quote: "USDC",
    only_market_trades: false,
    allow_zero_price_trades: true,
    legacy_extra_snapshots: true,
    rest_snapshots: false,
};

fn is_valid_base(base: &str) -> bool {
    !base.is_empty()
        && base
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// Map a CryptoHFTData `(spec, symbol)` directly to a [`TardisMarketDefinition`]
/// without any exchange REST calls. Only perpetual symbols are accepted.
pub(crate) fn resolve_shared_symbol(
    spec: &SharedVenueSpec,
    symbol: &str,
) -> Result<TardisMarketDefinition> {
    let base = match spec.symbol_format {
        SymbolFormat::UsdtSuffix => symbol.strip_suffix("USDT").ok_or_else(|| {
            anyhow::anyhow!(
                "unsupported {} symbol {symbol:?}; expected <BASE>USDT perpetual",
                spec.chd_exchange
            )
        })?,
        SymbolFormat::UsdtSwapSuffix => symbol.strip_suffix("-USDT-SWAP").ok_or_else(|| {
            anyhow::anyhow!(
                "unsupported {} symbol {symbol:?}; expected <BASE>-USDT-SWAP perpetual",
                spec.chd_exchange
            )
        })?,
        SymbolFormat::PlainBase => symbol,
    };
    ensure!(
        is_valid_base(base),
        "unsupported {} symbol {symbol:?}; base {base:?} must be uppercase ASCII alphanumeric",
        spec.chd_exchange
    );
    if matches!(spec.symbol_format, SymbolFormat::PlainBase) {
        ensure!(
            !base.ends_with("USDT") && !base.ends_with("USDC"),
            "unsupported {} symbol {symbol:?}; expected a base symbol without a quote suffix",
            spec.chd_exchange
        );
    }
    Ok(TardisMarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{}.{}{}P", spec.monte_venue, base, spec.quote),
        tardis_exchange: spec.tardis_exchange,
        tardis_symbol: symbol.to_owned(),
        kind: MarketKind::Perp,
        base: Some(base.to_owned()),
        quote: Some(spec.quote.to_owned()),
    })
}

fn parse_positive_f64(raw: &str, label: &str) -> Result<f64> {
    let v: f64 = raw
        .parse()
        .with_context(|| format!("invalid {label} {raw:?}"))?;
    ensure!(v.is_finite() && v > 0.0, "non-positive {label} {raw:?}");
    Ok(v)
}

fn parse_non_negative_f64(raw: &str, label: &str) -> Result<f64> {
    let v: f64 = raw
        .parse()
        .with_context(|| format!("invalid {label} {raw:?}"))?;
    ensure!(v.is_finite() && v >= 0.0, "negative {label} {raw:?}");
    Ok(if v == 0.0 { 0.0 } else { v })
}

pub(crate) fn parse_snapshot_side(raw: &[[String; 2]], bid: bool) -> Result<Vec<Level>> {
    let mut levels = Vec::with_capacity(raw.len());
    for [p, q] in raw {
        levels.push(Level {
            price: parse_positive_f64(p, "snapshot price")?,
            size: parse_positive_f64(q, "snapshot quantity")?,
        });
    }
    if bid {
        levels.sort_by(|a, b| b.price.total_cmp(&a.price));
    } else {
        levels.sort_by(|a, b| a.price.total_cmp(&b.price));
    }
    Ok(levels)
}

/// Whether a book can start from these snapshot sides, each best first.
pub(crate) fn is_valid_book(bids: &[Level], asks: &[Level]) -> bool {
    matches!((bids.first(), asks.first()), (Some(b), Some(a)) if b.price < a.price)
}

fn snap_update_id(snap: &SnapshotMessage) -> i64 {
    snap.final_update_id.unwrap_or(snap.last_update_id)
}

struct SharedVenueState {
    spec: SharedVenueSpec,
    symbol: String,
    monte_exchange: String,
    write_start_ns: i64,
    write_end_ns: i64,
    book: LocalBook,
    seeded: bool,
    last_update_id: Option<i64>,
    just_seeded: bool,
    writer: RotatingAvroWriter,
    sequence_number: i64,
    emitted_opening_seed: bool,
    next_image_ns: i64,
    min_book_received_ns: Option<i64>,
    /// Venue time of the last message in `book`. Images of the book carry it,
    /// so they don't move venue-time replay ahead to the collector's clock.
    last_book_venue_ns: i64,
    active_outage_start_ns: Option<i64>,
    summary: MarketBackfillSummary,
}

impl SharedVenueState {
    fn new(
        spec: SharedVenueSpec,
        definition: &TardisMarketDefinition,
        config: &BackfillConfig,
        hours_requested: usize,
    ) -> Result<Self> {
        let schema = parse_event_schema()?;
        let monte_exchange = spec.tardis_exchange.as_str().to_owned();
        let writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema,
            codec: config.codec,
            dataset_dir: config
                .market_data_root
                .join("cryptohftdata")
                .join(&monte_exchange)
                .join("events"),
            market_dir: definition.tardis_symbol.clone(),
            metadata: vec![
                (
                    "market_definition".to_owned(),
                    serde_json::to_string(definition)?,
                ),
                ("tardis_exchange".to_owned(), monte_exchange.clone()),
                ("tardis_symbol".to_owned(), definition.tardis_symbol.clone()),
                ("data_source".to_owned(), "cryptohftdata".to_owned()),
            ],
            recording_start_ns: config.write_start_ns,
            segment_duration: Some(config.segment_duration),
            label: "CryptoHFTData",
        })
        .with_deterministic_marker();

        Ok(Self {
            spec,
            symbol: definition.tardis_symbol.clone(),
            monte_exchange,
            write_start_ns: config.write_start_ns,
            write_end_ns: config.write_end_ns,
            book: LocalBook::default(),
            seeded: false,
            last_update_id: None,
            just_seeded: false,
            writer,
            sequence_number: 0,
            emitted_opening_seed: false,
            next_image_ns: next_utc_minute_after(config.write_start_ns),
            min_book_received_ns: None,
            last_book_venue_ns: 0,
            active_outage_start_ns: None,
            summary: MarketBackfillSummary {
                exchange: spec.chd_exchange.to_owned(),
                symbol: definition.tardis_symbol.clone(),
                instrument: definition.instrument.clone(),
                hours_requested,
                ..Default::default()
            },
        })
    }

    fn effective_ob_received_ns(&self, msg: &OrderbookMessage) -> i64 {
        match msg {
            OrderbookMessage::Snapshot(s) => s.received_time_ns,
            OrderbookMessage::Update(u) => match self.min_book_received_ns {
                Some(min_ns) if u.received_time_ns < min_ns => min_ns,
                _ => u.received_time_ns,
            },
        }
    }

    fn write_event(
        &mut self,
        timestamp_ns: i64,
        received_ns: i64,
        payload: TardisPayload,
        is_minute_image: bool,
    ) -> Result<()> {
        self.sequence_number += 1;
        if is_minute_image {
            self.summary.minute_images_written += 1;
        } else {
            match &payload {
                TardisPayload::Snapshot { .. } => self.summary.snapshots_written += 1,
                TardisPayload::L2Update { .. } => self.summary.l2_updates_written += 1,
                TardisPayload::Trade { .. } => self.summary.trades_written += 1,
                TardisPayload::Bbo { .. } => {}
            }
        }
        let event = TardisEvent {
            timestamp_ns,
            received_timestamp_ns: received_ns,
            exchange: self.monte_exchange.clone(),
            symbol: self.symbol.clone(),
            payload,
        };
        let value = event.to_avro(self.sequence_number);
        self.writer.append(received_ns, value)
    }

    fn empty_snapshot_payload() -> TardisPayload {
        TardisPayload::Snapshot {
            bids: Vec::new(),
            asks: Vec::new(),
        }
    }

    fn write_book_image(&mut self, received_ns: i64, is_minute_image: bool) -> Result<()> {
        let (bids, asks) = self.book.image();
        self.write_event(
            self.last_book_venue_ns,
            received_ns,
            TardisPayload::Snapshot { bids, asks },
            is_minute_image,
        )
    }

    fn ensure_opening_seed(
        &mut self,
        current_received_ns: i64,
        current_is_snapshot: bool,
    ) -> Result<()> {
        if self.emitted_opening_seed {
            return Ok(());
        }
        self.emitted_opening_seed = true;
        if current_is_snapshot && current_received_ns == self.write_start_ns {
            return Ok(());
        }
        if !self.seeded && self.active_outage_start_ns.is_none() {
            self.active_outage_start_ns = Some(self.write_start_ns);
        }
        if self.seeded {
            return self.write_book_image(self.write_start_ns, false);
        }
        self.write_event(
            self.write_start_ns,
            self.write_start_ns,
            Self::empty_snapshot_payload(),
            false,
        )
    }

    fn emit_due_minute_images(
        &mut self,
        until_ns: i64,
        skip_exact_snapshot_at: Option<i64>,
    ) -> Result<()> {
        let limit = until_ns.min(self.write_end_ns - 1);
        while self.next_image_ns <= limit {
            let image_ns = self.next_image_ns;
            self.next_image_ns += NS_PER_MINUTE;
            if self.seeded && skip_exact_snapshot_at != Some(image_ns) {
                self.write_book_image(image_ns, true)?;
            }
        }
        Ok(())
    }

    fn close_outage_at(&mut self, end_ns: i64) {
        let Some(start_ns) = self.active_outage_start_ns.take() else {
            return;
        };
        let overlap_start = start_ns.max(self.write_start_ns);
        let overlap_end = end_ns.min(self.write_end_ns);
        if overlap_end > overlap_start {
            self.summary.outages += 1;
            self.summary.total_outage_ns += overlap_end - overlap_start;
        }
    }

    fn clear_book(&mut self) {
        self.book.clear();
        self.seeded = false;
        self.last_update_id = None;
        self.just_seeded = false;
        self.min_book_received_ns = None;
    }

    fn begin_outage_at(&mut self, last_good_ns: i64, is_chain_break: bool) -> Result<()> {
        if is_chain_break {
            self.summary.chain_breaks += 1;
        }
        if self.active_outage_start_ns.is_none() {
            self.active_outage_start_ns = Some(last_good_ns);
        }
        let was_seeded = self.seeded;
        self.clear_book();
        if was_seeded && last_good_ns >= self.write_start_ns && last_good_ns < self.write_end_ns {
            self.write_event(
                last_good_ns,
                last_good_ns,
                Self::empty_snapshot_payload(),
                false,
            )?;
        }
        Ok(())
    }

    /// Classify how `upd` relates to the current seeded book state.
    fn classify_update(&self, upd: &UpdateMessage) -> UpdateContinuity {
        let Some(prev) = self.last_update_id else {
            return UpdateContinuity::Unseeded;
        };
        match self.spec.continuity {
            ContinuityRule::PrevFinalEqPrev => {
                if upd.final_update_id == prev {
                    return UpdateContinuity::Duplicate;
                }
                if upd.final_update_id < prev {
                    if self.just_seeded && self.spec.rest_snapshots {
                        return UpdateContinuity::Stale;
                    }
                    // Sequence reset (e.g. OKX ID going backward) -> treat as gap.
                    return UpdateContinuity::Gap;
                }
                if upd.prev_final_update_id == Some(prev) {
                    return UpdateContinuity::Apply;
                }
                if self.just_seeded
                    && let Some(first) = upd.first_update_id
                    && first <= prev + 1
                    && upd.final_update_id > prev
                {
                    return UpdateContinuity::Apply;
                }
                UpdateContinuity::Gap
            }
            ContinuityRule::FinalEqPrevPlusOne => {
                if upd.final_update_id == prev {
                    UpdateContinuity::Duplicate
                } else if upd.final_update_id == prev + 1 {
                    UpdateContinuity::Apply
                } else {
                    UpdateContinuity::Gap
                }
            }
        }
    }

    fn might_be_extra_snapshot(&self, snap: &SnapshotMessage) -> bool {
        self.spec.legacy_extra_snapshots
            && self.seeded
            && self.last_update_id != Some(snap_update_id(snap))
            && snap.received_time_ns < LEGACY_EXTRA_SNAPSHOT_CUTOFF_NS
    }

    /// Whether `msg` continues the current book, so that snapshots between the
    /// two are extra: the next update, or a snapshot of the same book, such as
    /// the one that opens the next hour.
    fn continues_book(&self, msg: &OrderbookMessage) -> bool {
        match msg {
            OrderbookMessage::Update(upd) => {
                matches!(self.classify_update(upd), UpdateContinuity::Apply)
            }
            OrderbookMessage::Snapshot(snap) => {
                self.seeded && self.last_update_id == Some(snap_update_id(snap))
            }
        }
    }

    fn next_ob_breaks_chain(&self, peek: Option<&OrderbookMessage>) -> Option<bool> {
        if !self.seeded {
            return None;
        }
        match peek {
            None => Some(false),
            Some(OrderbookMessage::Snapshot(s)) => {
                if self.last_update_id != Some(snap_update_id(s)) {
                    Some(true)
                } else {
                    None
                }
            }
            Some(OrderbookMessage::Update(u)) => match self.classify_update(u) {
                UpdateContinuity::Gap => Some(true),
                UpdateContinuity::Apply
                | UpdateContinuity::Duplicate
                | UpdateContinuity::Stale
                | UpdateContinuity::Unseeded => None,
            },
        }
    }

    fn handle_missing_orderbook_hour(&mut self, hour_start_ns: i64) -> Result<()> {
        let gap_ts = hour_start_ns.max(self.write_start_ns);
        if gap_ts >= self.write_end_ns {
            return Ok(());
        }
        if hour_start_ns >= self.write_start_ns && self.seeded {
            self.ensure_opening_seed(gap_ts, false)?;
            self.emit_due_minute_images(gap_ts.saturating_sub(1), None)?;
        }
        if self.seeded {
            self.begin_outage_at(gap_ts, false)?;
        } else if self.active_outage_start_ns.is_none() {
            self.active_outage_start_ns = Some(gap_ts);
        }
        Ok(())
    }

    fn handle_orderbook_message(&mut self, msg: OrderbookMessage) -> Result<Option<i64>> {
        let raw_received_ns = msg.received_time_ns();
        let received_ns = self.effective_ob_received_ns(&msg);
        if matches!(msg, OrderbookMessage::Update(_)) && received_ns > raw_received_ns {
            self.summary.clamped_book_updates += 1;
        }
        let in_window = received_ns >= self.write_start_ns && received_ns < self.write_end_ns;
        let snapshot_sides = match &msg {
            OrderbookMessage::Snapshot(snap) => (
                parse_snapshot_side(&snap.bids, true)?,
                parse_snapshot_side(&snap.asks, false)?,
            ),
            OrderbookMessage::Update(_) => Default::default(),
        };
        let seeds_book = is_valid_book(&snapshot_sides.0, &snapshot_sides.1);
        if in_window {
            self.ensure_opening_seed(received_ns, seeds_book)?;
            let skip = msg.is_snapshot().then_some(received_ns);
            self.emit_due_minute_images(received_ns, skip)?;
        }

        match msg {
            OrderbookMessage::Snapshot(snap) => {
                let (bids, asks) = snapshot_sides;
                if !seeds_book {
                    if !(bids.is_empty() && asks.is_empty()) {
                        self.summary.crossed_books += 1;
                    }
                    self.begin_outage_at(received_ns, false)?;
                    return Ok(None);
                }
                let sid = snap_update_id(&snap);
                if self.seeded && self.last_update_id != Some(sid) {
                    self.summary.chain_breaks += 1;
                    self.clear_book();
                    if in_window {
                        self.write_event(
                            received_ns,
                            received_ns,
                            Self::empty_snapshot_payload(),
                            false,
                        )?;
                    }
                }
                self.close_outage_at(received_ns);
                let time_ns = match snap.transaction_time_ms {
                    Some(time_ms) => ms_to_ns(time_ms, "snapshot transaction_time")?,
                    // The snapshot that opens an hour repeats the current book
                    // and has no matching time of its own.
                    None if self.seeded => self.last_book_venue_ns,
                    None => ms_to_ns(snap.event_time_ms, "snapshot event_time")?,
                };
                self.book.reset(&bids, &asks);
                self.seeded = true;
                self.last_update_id = Some(sid);
                self.just_seeded = true;
                self.min_book_received_ns = Some(received_ns);
                self.last_book_venue_ns = time_ns;
                if in_window {
                    self.write_event(
                        time_ns,
                        received_ns,
                        TardisPayload::Snapshot { bids, asks },
                        false,
                    )?;
                }
                Ok(Some(received_ns))
            }
            OrderbookMessage::Update(upd)
                if self.spec.chd_exchange == "lighter" && upd.prev_final_update_id.is_none() =>
            {
                bail!(
                    "lighter {} has book updates without prev_final_update_id, so missing updates \
                     can't be detected; CryptoHFTData's Lighter files from before its September \
                     2026 release are not supported",
                    self.symbol
                )
            }
            OrderbookMessage::Update(upd) => match self.classify_update(&upd) {
                UpdateContinuity::Unseeded
                | UpdateContinuity::Duplicate
                | UpdateContinuity::Stale => Ok(self.seeded.then_some(received_ns)),
                UpdateContinuity::Gap => {
                    self.begin_outage_at(received_ns, true)?;
                    Ok(None)
                }
                UpdateContinuity::Apply => {
                    let time_ns = ms_to_ns(upd.transaction_time_ms, "update transaction_time")?;
                    let mut applied = Vec::with_capacity(upd.bids.len() + upd.asks.len());
                    for (side, rows) in [(Side::Buy, &upd.bids), (Side::Sell, &upd.asks)] {
                        for [p, q] in rows {
                            let price = parse_positive_f64(p, "update price")?;
                            let size = parse_non_negative_f64(q, "update quantity")?;
                            if self.book.size_at(side, price) == size {
                                continue;
                            }
                            let change = LevelChange { side, price, size };
                            self.book.apply(std::slice::from_ref(&change));
                            applied.push(change);
                        }
                    }
                    self.last_update_id = Some(upd.final_update_id);
                    self.last_book_venue_ns = time_ns;
                    self.just_seeded = false;

                    let valid = match (self.book.best_bid(), self.book.best_ask()) {
                        (Some(b), Some(a)) => b < a,
                        _ => false,
                    };
                    if !valid {
                        self.summary.crossed_books += 1;
                        self.begin_outage_at(received_ns, false)?;
                        return Ok(None);
                    }
                    if !applied.is_empty() && in_window {
                        self.write_event(
                            time_ns,
                            received_ns,
                            TardisPayload::L2Update { changes: applied },
                            false,
                        )?;
                    }
                    Ok(Some(received_ns))
                }
            },
        }
    }

    fn handle_trade(&mut self, trade: TradeRow) -> Result<()> {
        let received_ns = trade.received_time_ns;
        let in_window = received_ns >= self.write_start_ns && received_ns < self.write_end_ns;
        if in_window {
            self.ensure_opening_seed(received_ns, false)?;
            self.emit_due_minute_images(received_ns, None)?;
        }

        if self.spec.only_market_trades && !trade.order_type.eq_ignore_ascii_case("MARKET") {
            self.summary.non_market_trades_dropped += 1;
            return Ok(());
        }
        let raw_price: f64 = trade
            .price
            .parse()
            .with_context(|| format!("invalid trade price {:?}", trade.price))?;
        let raw_qty: f64 = trade
            .quantity
            .parse()
            .with_context(|| format!("invalid trade quantity {:?}", trade.quantity))?;
        let valid_price_size = if self.spec.allow_zero_price_trades {
            raw_price >= 0.0 && raw_qty > 0.0
        } else {
            raw_price > 0.0 && raw_qty > 0.0
        };
        ensure!(
            raw_price.is_finite() && raw_qty.is_finite() && valid_price_size,
            "invalid {} trade price/size ({}/{}) for {}",
            self.spec.chd_exchange,
            trade.price,
            trade.quantity,
            self.symbol
        );
        let time_ns = ms_to_ns(trade.trade_time_ms, "trade_time")?;
        let side = if trade.is_buyer_maker {
            TardisSide::Sell
        } else {
            TardisSide::Buy
        };
        if in_window {
            self.write_event(
                time_ns,
                received_ns,
                TardisPayload::Trade {
                    trade_id: Some(trade.trade_id.to_string()),
                    side,
                    price: raw_price,
                    size: raw_qty,
                },
                false,
            )?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<MarketBackfillSummary> {
        if !self.emitted_opening_seed && self.seeded {
            self.emitted_opening_seed = true;
            self.write_book_image(self.write_start_ns, false)?;
        }
        self.emit_due_minute_images(self.write_end_ns - 1, None)?;
        self.close_outage_at(self.write_end_ns);
        self.writer.close_at(self.write_end_ns)?;
        Ok(self.summary)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateContinuity {
    Unseeded,
    Duplicate,
    /// Already included in the snapshot before it.
    Stale,
    Apply,
    Gap,
}

/// `first`, the next book message, or what follows it if it is an extra
/// snapshot, with how many extra snapshots were left out. `pending` holds
/// messages read ahead from `reader`, which come before the rest of it. `hour`
/// is the hour `reader` reads. `None` with a count above zero means the hour
/// ends there and the next one continues the current book.
async fn skip_extra_snapshots(
    client: &mut CryptoHftDataClient,
    state: &SharedVenueState,
    first: Option<OrderbookMessage>,
    pending: &mut VecDeque<OrderbookMessage>,
    mut reader: Option<&mut OrderbookMessageReader>,
    hour: DateTime<Utc>,
) -> Result<(Option<OrderbookMessage>, usize)> {
    let is_candidate = |msg: &OrderbookMessage| matches!(msg, OrderbookMessage::Snapshot(snap) if state.might_be_extra_snapshot(snap));
    let Some(first) = first else {
        return Ok((None, 0));
    };
    if !is_candidate(&first) {
        return Ok((Some(first), 0));
    }
    let mut later_candidates = Vec::new();
    let following = loop {
        match next_message(pending, reader.as_deref_mut())? {
            Some(msg) if is_candidate(&msg) => later_candidates.push(msg),
            following => break following,
        }
    };
    let continues = match &following {
        Some(msg) => state.continues_book(msg),
        None => {
            // The snapshots end their hour. The next one is read again in its
            // turn, which counts any extra snapshots in it.
            let next_hour = hour + chrono::Duration::hours(1);
            let mut peeked =
                peek_hour_orderbook(client, state.spec.chd_exchange, next_hour, &state.symbol)
                    .await?;
            let mut msg = peeked.first_msg.take();
            while msg.as_ref().is_some_and(is_candidate) {
                msg = next_message(&mut VecDeque::new(), peeked.reader.as_mut())?;
            }
            msg.is_some_and(|msg| state.continues_book(&msg))
        }
    };
    if continues {
        return Ok((following, 1 + later_candidates.len()));
    }
    for msg in later_candidates.into_iter().chain(following).rev() {
        pending.push_front(msg);
    }
    Ok((Some(first), 0))
}

/// The next message of `pending`, or of `reader` once it is empty.
fn next_message(
    pending: &mut VecDeque<OrderbookMessage>,
    reader: Option<&mut OrderbookMessageReader>,
) -> Result<Option<OrderbookMessage>> {
    match (pending.pop_front(), reader) {
        (Some(msg), _) => Ok(Some(msg)),
        (None, Some(reader)) => reader.next_message(),
        (None, None) => Ok(None),
    }
}

/// Run CryptoHFTData backfill for one shared-format venue (Binance, Bybit,
/// OKX, Bitget or Lighter), writing `tardis_market_event.avsc` segments under
/// `<market_data_root>/cryptohftdata/<monte_exchange>/events/<symbol>/`.
pub(crate) async fn backfill_shared_market(
    client: &mut CryptoHftDataClient,
    spec: SharedVenueSpec,
    symbol: &str,
    config: &BackfillConfig,
) -> Result<MarketBackfillSummary> {
    let definition = resolve_shared_symbol(&spec, symbol)?;
    let hours = utc_hours_covering(config.write_start_ns, config.write_end_ns)?;
    let mut state = SharedVenueState::new(spec, &definition, config, hours.len())?;
    let mut prefetched_ob = None;
    let mut late_trades =
        late_trades_from_hour_before(client, spec.chd_exchange, hours[0], symbol).await?;

    for hour_idx in 0..hours.len() {
        let hour = hours[hour_idx];
        let hour_start_ns = hour
            .timestamp_nanos_opt()
            .context("hour timestamp out of range")?;

        let (current_ob, mut pending_ob) = match prefetched_ob.take() {
            Some(pre) => pre,
            None => {
                let mut opened = open_hour_orderbook(
                    client,
                    spec.chd_exchange,
                    hour,
                    symbol,
                    &mut state.summary,
                )
                .await?;
                let mut pending = VecDeque::new();
                // The book is current here only if the hour before had nothing
                // but extra snapshots, so this one hasn't been checked yet.
                let (next, skipped) = skip_extra_snapshots(
                    client,
                    &state,
                    opened.first_msg,
                    &mut pending,
                    opened.reader.as_mut(),
                    hour,
                )
                .await?;
                state.summary.extra_snapshots_ignored += skipped;
                opened.first_msg = next;
                (opened, pending)
            }
        };
        let mut ob_reader = current_ob.reader;
        let mut next_ob = current_ob.first_msg;
        if ob_reader.is_none() {
            state.handle_missing_orderbook_hour(hour_start_ns)?;
        }

        let tr_path = client
            .fetch_parquet(spec.chd_exchange, hour, symbol, "trades")
            .await?;
        match &tr_path {
            Some(_) => state.summary.trade_files_loaded += 1,
            None => {
                let key = CryptoHftDataClient::file_key(spec.chd_exchange, hour, symbol, "trades");
                eprintln!("CryptoHFTData missing trade file {key} (check {DATA_GAPS_DOC_URL})");
                state.summary.missing_trade_files.push(key);
            }
        }
        let mut trades = trades_in_receive_order(
            tr_path.as_deref(),
            symbol,
            hour_start_ns + NS_PER_HOUR,
            &mut late_trades,
        )?;
        let mut next_tr = trades.next();

        loop {
            let take_ob = match (&next_ob, &next_tr) {
                (Some(ob), Some(tr)) => state.effective_ob_received_ns(ob) <= tr.received_time_ns,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };

            if take_ob {
                let ob = next_ob.take().expect("checked Some");
                let ob_recv_ns = state.effective_ob_received_ns(&ob);
                if ob_recv_ns >= config.write_end_ns {
                    next_ob = None;
                    if next_tr
                        .as_ref()
                        .is_some_and(|t| t.received_time_ns >= config.write_end_ns)
                    {
                        break;
                    }
                    continue;
                }
                let seeded_at_ns = state.handle_orderbook_message(ob)?;
                next_ob = next_message(&mut pending_ob, ob_reader.as_mut())?;
                if let Some(last_good_ns) = seeded_at_ns {
                    let (next, skipped) = skip_extra_snapshots(
                        client,
                        &state,
                        next_ob,
                        &mut pending_ob,
                        ob_reader.as_mut(),
                        hour,
                    )
                    .await?;
                    state.summary.extra_snapshots_ignored += skipped;
                    next_ob = next;
                    if let Some(peek) = next_ob.as_ref() {
                        if let Some(is_chain_break) = state.next_ob_breaks_chain(Some(peek)) {
                            state.begin_outage_at(last_good_ns, is_chain_break)?;
                        }
                    } else if hour_idx + 1 < hours.len() {
                        let next_hour = hours[hour_idx + 1];
                        let mut pre = open_hour_orderbook(
                            client,
                            spec.chd_exchange,
                            next_hour,
                            symbol,
                            &mut state.summary,
                        )
                        .await?;
                        let mut pending = VecDeque::new();
                        let (next, skipped) = skip_extra_snapshots(
                            client,
                            &state,
                            pre.first_msg,
                            &mut pending,
                            pre.reader.as_mut(),
                            next_hour,
                        )
                        .await?;
                        state.summary.extra_snapshots_ignored += skipped;
                        pre.first_msg = next;
                        // An hour of nothing but extra snapshots is not missing.
                        if (pre.first_msg.is_some() || skipped == 0)
                            && let Some(is_chain_break) =
                                state.next_ob_breaks_chain(pre.first_msg.as_ref())
                        {
                            state.begin_outage_at(last_good_ns, is_chain_break)?;
                        }
                        prefetched_ob = Some((pre, pending));
                    } else {
                        let next_hour = hour + chrono::Duration::hours(1);
                        // Past the requested range, so neither its file nor a
                        // snapshot skipped in it is counted.
                        let mut after =
                            peek_hour_orderbook(client, spec.chd_exchange, next_hour, symbol)
                                .await?;
                        let (next, skipped) = skip_extra_snapshots(
                            client,
                            &state,
                            after.first_msg,
                            &mut VecDeque::new(),
                            after.reader.as_mut(),
                            next_hour,
                        )
                        .await?;
                        if (next.is_some() || skipped == 0)
                            && let Some(is_chain_break) = state.next_ob_breaks_chain(next.as_ref())
                        {
                            state.begin_outage_at(last_good_ns, is_chain_break)?;
                        }
                    }
                }
            } else {
                let tr = next_tr.take().expect("checked Some");
                if tr.received_time_ns >= config.write_end_ns {
                    next_tr = None;
                    if next_ob
                        .as_ref()
                        .is_some_and(|o| state.effective_ob_received_ns(o) >= config.write_end_ns)
                    {
                        break;
                    }
                    continue;
                }
                state.handle_trade(tr)?;
                next_tr = trades.next();
            }
        }
    }

    state.finish()
}
