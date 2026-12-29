//! Shared-format (`tardis_market_event.avsc`) CryptoHFTData backfill for
//! Binance, Bybit, OKX, Bitget USDT perpetual futures and Lighter perpetuals.
//!
//! Writes `<market_data_root>/cryptohftdata/<monte_exchange>/events/<symbol>/YYYY/MM/DD/`
//! with `data_source = "cryptohftdata"` so Monte's existing Tardis replay reader
//! replays them with no new reader or schema change.

use crate::backfill::{
    BackfillConfig, DATA_GAPS_DOC_URL, MarketBackfillSummary, NS_PER_MINUTE, ms_to_ns,
    next_utc_minute_after, open_hour_orderbook, peek_hour_first_orderbook, peek_hour_orderbook,
    utc_hours_covering,
};
use crate::client::CryptoHftDataClient;
use crate::parquet_reader::{
    OrderbookMessage, OrderbookMessageReader, SnapshotMessage, TradeRow, TradeRowReader,
    UpdateMessage,
};
use anyhow::{Context, Result, ensure};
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

fn parse_snapshot_side(raw: &[[String; 2]], bid: bool) -> Result<Vec<Level>> {
    ensure!(!raw.is_empty(), "empty snapshot side");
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

    fn snapshot_is_extra(
        &self,
        snap: &SnapshotMessage,
        following: Option<&OrderbookMessage>,
    ) -> bool {
        if !self.might_be_extra_snapshot(snap) {
            return false;
        }
        matches!(
            following,
            Some(OrderbookMessage::Update(upd))
                if matches!(self.classify_update(upd), UpdateContinuity::Apply)
        )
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
        if in_window {
            self.ensure_opening_seed(received_ns, msg.is_snapshot())?;
            let skip = msg.is_snapshot().then_some(received_ns);
            self.emit_due_minute_images(received_ns, skip)?;
        }

        match msg {
            OrderbookMessage::Snapshot(snap) => {
                if snap.bids.is_empty() && snap.asks.is_empty() {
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
                let bids = parse_snapshot_side(&snap.bids, true)?;
                let asks = parse_snapshot_side(&snap.asks, false)?;
                ensure!(
                    bids[0].price < asks[0].price,
                    "crossed or locked {} snapshot for {}",
                    self.spec.chd_exchange,
                    self.symbol
                );
                let time_ns = ms_to_ns(snap.event_time_ms, "snapshot event_time")?;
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
            OrderbookMessage::Update(upd) => match self.classify_update(&upd) {
                UpdateContinuity::Unseeded | UpdateContinuity::Duplicate => {
                    Ok(self.seeded.then_some(received_ns))
                }
                UpdateContinuity::Gap => {
                    self.begin_outage_at(received_ns, true)?;
                    Ok(None)
                }
                UpdateContinuity::Apply => {
                    let time_ns = ms_to_ns(upd.event_time_ms, "update event_time")?;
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
    Apply,
    Gap,
}

/// `first`, the next book message, or what follows it if it is an extra
/// snapshot. Also returns a message read ahead from `reader`, if any, which
/// comes after it. `hour` is the hour `reader` reads.
async fn skip_extra_snapshot(
    client: &mut CryptoHftDataClient,
    state: &SharedVenueState,
    first: Option<OrderbookMessage>,
    reader: Option<&mut OrderbookMessageReader>,
    hour: DateTime<Utc>,
) -> Result<NextOrderbook> {
    let next = |message, read_ahead, skipped| NextOrderbook {
        message,
        read_ahead,
        skipped,
    };
    let Some(OrderbookMessage::Snapshot(snap)) = &first else {
        return Ok(next(first, None, false));
    };
    if !state.might_be_extra_snapshot(snap) {
        return Ok(next(first, None, false));
    }
    let following = match reader {
        Some(reader) => reader.next_message()?,
        None => None,
    };
    if following.is_some() {
        return Ok(if state.snapshot_is_extra(snap, following.as_ref()) {
            next(following, None, true)
        } else {
            next(first, following, false)
        });
    }
    // The snapshot ends its hour. The next one is read again in its turn.
    let next_hour = hour + chrono::Duration::hours(1);
    let following =
        peek_hour_first_orderbook(client, state.spec.chd_exchange, next_hour, &state.symbol)
            .await?;
    Ok(if state.snapshot_is_extra(snap, following.as_ref()) {
        next(None, None, true)
    } else {
        next(first, None, false)
    })
}

struct NextOrderbook {
    message: Option<OrderbookMessage>,
    read_ahead: Option<OrderbookMessage>,
    /// Whether an extra snapshot was left out.
    skipped: bool,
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

    for hour_idx in 0..hours.len() {
        let hour = hours[hour_idx];
        let hour_start_ns = hour
            .timestamp_nanos_opt()
            .context("hour timestamp out of range")?;

        let (current_ob, mut buffered_ob) = match prefetched_ob.take() {
            Some(pre) => pre,
            None => {
                let opened = open_hour_orderbook(
                    client,
                    spec.chd_exchange,
                    hour,
                    symbol,
                    &mut state.summary,
                )
                .await?;
                (opened, None)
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
        let mut tr_reader = match tr_path {
            Some(path) => {
                state.summary.trade_files_loaded += 1;
                Some(TradeRowReader::open(&path, symbol)?)
            }
            None => {
                let key = CryptoHftDataClient::file_key(spec.chd_exchange, hour, symbol, "trades");
                eprintln!("CryptoHFTData missing trade file {key} (check {DATA_GAPS_DOC_URL})");
                state.summary.missing_trade_files.push(key);
                None
            }
        };
        let mut next_tr = match tr_reader.as_mut() {
            Some(r) => r.next_trade()?,
            None => None,
        };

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
                next_ob = match buffered_ob.take() {
                    Some(ob) => Some(ob),
                    None => match ob_reader.as_mut() {
                        Some(r) => r.next_message()?,
                        None => None,
                    },
                };
                if let Some(last_good_ns) = seeded_at_ns {
                    if buffered_ob.is_none() {
                        let next =
                            skip_extra_snapshot(client, &state, next_ob, ob_reader.as_mut(), hour)
                                .await?;
                        state.summary.extra_snapshots_ignored += usize::from(next.skipped);
                        next_ob = next.message;
                        buffered_ob = next.read_ahead;
                    }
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
                        let next = skip_extra_snapshot(
                            client,
                            &state,
                            pre.first_msg,
                            pre.reader.as_mut(),
                            next_hour,
                        )
                        .await?;
                        state.summary.extra_snapshots_ignored += usize::from(next.skipped);
                        pre.first_msg = next.message;
                        if let Some(is_chain_break) =
                            state.next_ob_breaks_chain(pre.first_msg.as_ref())
                        {
                            state.begin_outage_at(last_good_ns, is_chain_break)?;
                        }
                        prefetched_ob = Some((pre, next.read_ahead));
                    } else {
                        let next_hour = hour + chrono::Duration::hours(1);
                        // Past the requested range, so neither its file nor a
                        // snapshot skipped in it is counted.
                        let mut after =
                            peek_hour_orderbook(client, spec.chd_exchange, next_hour, symbol)
                                .await?;
                        let next = skip_extra_snapshot(
                            client,
                            &state,
                            after.first_msg,
                            after.reader.as_mut(),
                            next_hour,
                        )
                        .await?;
                        if let Some(is_chain_break) =
                            state.next_ob_breaks_chain(next.message.as_ref())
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
                next_tr = match tr_reader.as_mut() {
                    Some(r) => r.next_trade()?,
                    None => None,
                };
            }
        }
    }

    state.finish()
}
