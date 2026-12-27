//! Bullet `v1/l2` + `v1/trades` -> Monte 15-minute Avro backfill.
//!
//! Conflates full-depth `v1/l2` changes onto Bullet's 100 ms `@depth100`
//! schedule (at most 100 levels per side, with periodic >= 8 s full snapshots),
//! records missing hours as explicit gaps (empty `Snapshot` markers) rather than
//! quiet markets, and applies a documented fixed synthetic receive delay.

use crate::client::{ArchiveMarket, BulletArchiveClient};
use crate::parquet_reader::{
    BulletL2Row, BulletTradeRow, DECIMAL_SCALE, read_l2_parquet, read_trades_parquet,
};
use anyhow::{Context, Result, ensure};
use apache_avro::types::{Record, Value as AvroValue};
use apache_avro::{Codec, Schema, Writer};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, NaiveDate};
use monte_venues::bullet::{DEFINITION_SCHEMA_VERSION, MarketDefinition};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::Duration;

const BULLET_AVRO_SCHEMA: &str =
    include_str!("../../../../market_data/schemas/bullet_market_event.avsc");

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;
const US_PER_SEC: i64 = 1_000_000;
const US_PER_HOUR: i64 = 3_600 * US_PER_SEC;
const US_PER_BUCKET: i64 = 100_000; // 100 ms conflation schedule
const SNAPSHOT_INTERVAL_NS: i64 = 8 * NS_PER_SEC;
const QUIET_IMAGE_INTERVAL_NS: i64 = 60 * NS_PER_SEC;
/// Look back up to 1 hour before `write_start_ns` to find the seeding snapshot.
const SEED_LOOKBACK_US: i64 = US_PER_HOUR;
/// Maximum levels per side emitted, matching Bullet's `@depth100` feed.
pub(crate) const MAX_DEPTH_PER_SIDE: usize = 100;
/// Fixed synthetic receive delay (106 ms = 86 ms median `recv - E` + 20 ms
/// median `E - T` from our 2026-12-26 live recordings). This is NOT a measured
/// receive timestamp; `data.bullet.xyz` archives contain only exchange time `T`.
pub(crate) const DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS: u64 = 106;

#[derive(Clone, Debug)]
pub(crate) struct BackfillConfig {
    pub market_data_root: PathBuf,
    pub symbols: Vec<String>,
    pub write_start_ns: i64,
    pub write_end_ns: i64,
    pub segment_duration: Duration,
    pub codec: Codec,
    pub synthetic_delay_ms: u64,
    pub overwrite: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct BackfillSummary {
    pub markets_written: usize,
    pub segments_written: usize,
    pub snapshots_written: usize,
    pub l2_updates_written: usize,
    pub trades_written: usize,
    pub outages: usize,
    pub missing_hours: usize,
}

#[derive(Clone, Debug)]
enum EmittedPayload {
    Snapshot {
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    L2Update {
        /// `(is_bid, price, size)` where `size == 0.0` removes/evicts the level.
        changes: Vec<(bool, f64, f64)>,
    },
    Trade {
        is_sell_aggressor: bool,
        price: f64,
        size: f64,
        trade_id: String,
    },
}

#[derive(Clone, Debug)]
struct EmittedRow {
    source_sequence: Option<i64>,
    event_ts_ns: Option<i64>,
    ts_ns: i64,
    recv_ns: i64,
    payload: EmittedPayload,
}

pub(crate) fn market_definition_from_archive(m: &ArchiveMarket) -> Result<MarketDefinition> {
    ensure!(
        m.quote_asset == "USD",
        "Bullet archive market {} has unsupported quoteAsset {}",
        m.symbol,
        m.quote_asset
    );
    let tick: f64 = m
        .tick_size
        .parse()
        .with_context(|| format!("invalid tickSize {:?} for {}", m.tick_size, m.symbol))?;
    let step: f64 = m
        .step_size
        .parse()
        .with_context(|| format!("invalid stepSize {:?} for {}", m.step_size, m.symbol))?;
    ensure!(
        tick.is_finite() && tick > 0.0 && step.is_finite() && step > 0.0,
        "non-positive tickSize/stepSize for {}",
        m.symbol
    );
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("BULLET.{}USDCP", m.base_asset),
        symbol: m.symbol.clone(),
        market_id: m.market_id,
        contract_type: "Perp".to_owned(),
        base: m.base_asset.clone(),
        quote: "USDC".to_owned(),
        tick_size: m.tick_size.clone(),
        quantity_step: m.step_size.clone(),
        min_quantity: m.step_size.clone(),
    })
}

fn top_100(
    bids: &BTreeMap<i128, i128>,
    asks: &BTreeMap<i128, i128>,
) -> (BTreeMap<i128, i128>, BTreeMap<i128, i128>) {
    let tb: BTreeMap<i128, i128> = bids
        .iter()
        .rev()
        .take(MAX_DEPTH_PER_SIDE)
        .map(|(&p, &s)| (p, s))
        .collect();
    let ta: BTreeMap<i128, i128> = asks
        .iter()
        .take(MAX_DEPTH_PER_SIDE)
        .map(|(&p, &s)| (p, s))
        .collect();
    (tb, ta)
}

fn diff_top_100(
    prev_b: &BTreeMap<i128, i128>,
    prev_a: &BTreeMap<i128, i128>,
    cur_b: &BTreeMap<i128, i128>,
    cur_a: &BTreeMap<i128, i128>,
) -> Vec<(bool, f64, f64)> {
    let mut changes = Vec::new();
    for (&p, &old_s) in prev_b {
        let new_s = cur_b.get(&p).copied().unwrap_or(0);
        if new_s != old_s {
            changes.push((true, p as f64 / DECIMAL_SCALE, new_s as f64 / DECIMAL_SCALE));
        }
    }
    for (&p, &new_s) in cur_b {
        if !prev_b.contains_key(&p) {
            changes.push((true, p as f64 / DECIMAL_SCALE, new_s as f64 / DECIMAL_SCALE));
        }
    }
    for (&p, &old_s) in prev_a {
        let new_s = cur_a.get(&p).copied().unwrap_or(0);
        if new_s != old_s {
            changes.push((
                false,
                p as f64 / DECIMAL_SCALE,
                new_s as f64 / DECIMAL_SCALE,
            ));
        }
    }
    for (&p, &new_s) in cur_a {
        if !prev_a.contains_key(&p) {
            changes.push((
                false,
                p as f64 / DECIMAL_SCALE,
                new_s as f64 / DECIMAL_SCALE,
            ));
        }
    }
    changes
}

fn levels_vec(map: &BTreeMap<i128, i128>, descending: bool) -> Vec<(f64, f64)> {
    if descending {
        map.iter()
            .rev()
            .map(|(&p, &s)| (p as f64 / DECIMAL_SCALE, s as f64 / DECIMAL_SCALE))
            .collect()
    } else {
        map.iter()
            .map(|(&p, &s)| (p as f64 / DECIMAL_SCALE, s as f64 / DECIMAL_SCALE))
            .collect()
    }
}

fn dates_covering(start_us: i64, end_us: i64) -> Result<Vec<NaiveDate>> {
    let start_dt = DateTime::from_timestamp_micros(start_us)
        .context("invalid start_us timestamp")?
        .date_naive();
    let end_dt = DateTime::from_timestamp_micros(end_us.saturating_sub(1))
        .context("invalid end_us timestamp")?
        .date_naive();
    let mut dates = Vec::new();
    let mut d = start_dt;
    while d <= end_dt {
        dates.push(d);
        d += ChronoDuration::days(1);
    }
    Ok(dates)
}

fn hours_covering(start_us: i64, end_us: i64) -> Vec<i64> {
    let first = start_us.div_euclid(US_PER_HOUR) * US_PER_HOUR;
    let mut hours = Vec::new();
    let mut h = first;
    while h < end_us {
        hours.push(h);
        h += US_PER_HOUR;
    }
    hours
}

struct L2Group {
    ts_us: i64,
    epoch: String,
    sequence: u64,
    is_snapshot: bool,
    levels: Vec<(bool, i128, i128)>,
}

fn group_l2_rows(rows: Vec<BulletL2Row>) -> Vec<L2Group> {
    let mut groups: Vec<L2Group> = Vec::new();
    for r in rows {
        let same = groups.last().is_some_and(|g| {
            g.ts_us == r.ts_us
                && g.sequence == r.sequence
                && g.is_snapshot == r.is_snapshot
                && g.epoch == r.epoch
        });
        if same {
            groups.last_mut().expect("non-empty").levels.push((
                r.is_bid,
                r.price_scaled,
                r.size_scaled,
            ));
        } else {
            groups.push(L2Group {
                ts_us: r.ts_us,
                epoch: r.epoch,
                sequence: r.sequence,
                is_snapshot: r.is_snapshot,
                levels: vec![(r.is_bid, r.price_scaled, r.size_scaled)],
            });
        }
    }
    groups
}

/// Core 100 ms conflation, missing-hour gap marking, and trade-merge engine.
fn build_market_rows(
    l2_rows: Vec<BulletL2Row>,
    trades: Vec<BulletTradeRow>,
    write_start_ns: i64,
    write_end_ns: i64,
    delay_ns: i64,
) -> (Vec<EmittedRow>, usize, usize) {
    let start_us = write_start_ns.div_euclid(1_000);
    let end_us = write_end_ns.div_euclid(1_000);
    let groups = group_l2_rows(l2_rows);

    // Track which UTC hours overlapping [start_us, end_us) have any L2 rows.
    let target_hours = hours_covering(start_us, end_us);
    let mut hour_has_l2: HashMap<i64, bool> = target_hours.iter().map(|&h| (h, false)).collect();
    for g in &groups {
        if g.ts_us >= start_us && g.ts_us < end_us {
            let h = g.ts_us.div_euclid(US_PER_HOUR) * US_PER_HOUR;
            if let Some(flag) = hour_has_l2.get_mut(&h) {
                *flag = true;
            }
        }
    }
    let missing_hours = hour_has_l2.values().filter(|&&has| !has).count();

    // Seed from the latest snapshot <= start_us (+ 100 ms grace if snapshot is right at hour edge).
    let mut seed_idx: Option<usize> = None;
    for (idx, g) in groups.iter().enumerate() {
        if g.is_snapshot && g.ts_us <= start_us {
            seed_idx = Some(idx);
        } else if g.ts_us > start_us {
            break;
        }
    }

    let mut bids: BTreeMap<i128, i128> = BTreeMap::new();
    let mut asks: BTreeMap<i128, i128> = BTreeMap::new();
    let mut cur_epoch: Option<String> = None;
    let mut valid = false;
    let mut g_idx = 0usize;

    if let Some(sidx) = seed_idx {
        g_idx = sidx;
        while g_idx < groups.len() && groups[g_idx].ts_us <= start_us {
            let g = &groups[g_idx];
            if g.is_snapshot {
                bids.clear();
                asks.clear();
                for &(is_bid, p, s) in &g.levels {
                    if s > 0 {
                        (if is_bid { &mut bids } else { &mut asks }).insert(p, s);
                    }
                }
                cur_epoch = Some(g.epoch.clone());
                valid = !bids.is_empty() || !asks.is_empty();
            } else if valid && cur_epoch.as_deref() == Some(g.epoch.as_str()) {
                for &(is_bid, p, s) in &g.levels {
                    let bk = if is_bid { &mut bids } else { &mut asks };
                    if s > 0 {
                        bk.insert(p, s);
                    } else {
                        bk.remove(&p);
                    }
                }
            } else if cur_epoch.as_deref() != Some(g.epoch.as_str()) {
                bids.clear();
                asks.clear();
                valid = false;
            }
            g_idx += 1;
        }
    } else {
        while g_idx < groups.len() && groups[g_idx].ts_us <= start_us {
            g_idx += 1;
        }
    }

    let mut book_events: Vec<EmittedRow> = Vec::new();
    let mut prev_top_b: BTreeMap<i128, i128> = BTreeMap::new();
    let mut prev_top_a: BTreeMap<i128, i128> = BTreeMap::new();
    let mut last_snap_ts_ns: Option<i64> = None;
    let mut last_snap_recv_ns: Option<i64> = None;
    let mut outages: usize = 0;

    // First hour missing? Even if we seeded before start_us, a missing first hour
    // invalidates the book at write_start_ns.
    let first_hour = target_hours.first().copied();
    let first_hour_missing = first_hour.is_some_and(|h| !hour_has_l2[&h]);
    if first_hour_missing {
        valid = false;
        bids.clear();
        asks.clear();
    }

    if valid {
        let (tb, ta) = top_100(&bids, &asks);
        let init_recv = write_start_ns + delay_ns;
        book_events.push(EmittedRow {
            source_sequence: None,
            event_ts_ns: Some(write_start_ns),
            ts_ns: write_start_ns,
            recv_ns: init_recv,
            payload: EmittedPayload::Snapshot {
                bids: levels_vec(&tb, true),
                asks: levels_vec(&ta, false),
            },
        });
        prev_top_b = tb;
        prev_top_a = ta;
        last_snap_ts_ns = Some(write_start_ns);
        last_snap_recv_ns = Some(init_recv);
    } else {
        // Opening gap: emit empty Snapshot at write_start_ns (only kept if any data exists).
        outages += 1;
        book_events.push(EmittedRow {
            source_sequence: None,
            event_ts_ns: None,
            ts_ns: write_start_ns,
            recv_ns: write_start_ns,
            payload: EmittedPayload::Snapshot {
                bids: Vec::new(),
                asks: Vec::new(),
            },
        });
    }

    let mut cur_bucket: Option<i64> = None;
    let mut bucket_last_ts_ns: i64 = 0;
    let mut bucket_last_seq: u64 = 0;
    let mut bucket_dirty = false;

    let emit_quiet_images = |up_to_recv_ns: i64,
                             valid_flag: bool,
                             prev_b: &BTreeMap<i128, i128>,
                             prev_a: &BTreeMap<i128, i128>,
                             last_s_recv: &mut Option<i64>,
                             out: &mut Vec<EmittedRow>| {
        if !valid_flag {
            return;
        }
        let Some(mut last_r) = *last_s_recv else {
            return;
        };
        while up_to_recv_ns.saturating_sub(last_r) >= QUIET_IMAGE_INTERVAL_NS {
            let img_ts = last_r + QUIET_IMAGE_INTERVAL_NS;
            if img_ts >= write_end_ns {
                break;
            }
            out.push(EmittedRow {
                source_sequence: None,
                event_ts_ns: None,
                ts_ns: img_ts,
                recv_ns: img_ts,
                payload: EmittedPayload::Snapshot {
                    bids: levels_vec(prev_b, true),
                    asks: levels_vec(prev_a, false),
                },
            });
            last_r = img_ts;
            *last_s_recv = Some(img_ts);
        }
    };

    let flush_bucket = |cur_bkt: &mut Option<i64>,
                        dirty: &mut bool,
                        last_ts_ns: i64,
                        last_seq: u64,
                        valid_flag: bool,
                        bids_map: &BTreeMap<i128, i128>,
                        asks_map: &BTreeMap<i128, i128>,
                        prev_b: &mut BTreeMap<i128, i128>,
                        prev_a: &mut BTreeMap<i128, i128>,
                        last_s_ts: &mut Option<i64>,
                        last_s_recv: &mut Option<i64>,
                        out: &mut Vec<EmittedRow>| {
        let Some(bkt) = cur_bkt.take() else {
            return;
        };
        if !*dirty || !valid_flag {
            *dirty = false;
            return;
        }
        *dirty = false;
        let (tb, ta) = top_100(bids_map, asks_map);
        let changes = diff_top_100(prev_b, prev_a, &tb, &ta);
        let force_snap =
            last_s_ts.is_none_or(|t| last_ts_ns.saturating_sub(t) >= SNAPSHOT_INTERVAL_NS);
        if changes.is_empty() && !force_snap {
            return;
        }
        let bucket_end_ns = (bkt + 1) * (US_PER_BUCKET * 1_000);
        let flush_recv_ns = bucket_end_ns.max(last_ts_ns) + delay_ns;
        emit_quiet_images(flush_recv_ns, true, prev_b, prev_a, last_s_recv, out);
        if force_snap {
            out.push(EmittedRow {
                source_sequence: Some(last_seq as i64),
                event_ts_ns: Some(last_ts_ns),
                ts_ns: last_ts_ns,
                recv_ns: flush_recv_ns,
                payload: EmittedPayload::Snapshot {
                    bids: levels_vec(&tb, true),
                    asks: levels_vec(&ta, false),
                },
            });
            *last_s_ts = Some(last_ts_ns);
            *last_s_recv = Some(flush_recv_ns);
        } else {
            out.push(EmittedRow {
                source_sequence: Some(last_seq as i64),
                event_ts_ns: Some(last_ts_ns),
                ts_ns: last_ts_ns,
                recv_ns: flush_recv_ns,
                payload: EmittedPayload::L2Update { changes },
            });
        }
        *prev_b = tb;
        *prev_a = ta;
    };

    // Walk hour-by-hour so any missing hour immediately emits an explicit gap marker.
    for &hour_us in &target_hours {
        let hour_end_us = (hour_us + US_PER_HOUR).min(end_us);
        let hour_start_ns = (hour_us * 1_000).max(write_start_ns);
        if !hour_has_l2[&hour_us] {
            flush_bucket(
                &mut cur_bucket,
                &mut bucket_dirty,
                bucket_last_ts_ns,
                bucket_last_seq,
                valid,
                &bids,
                &asks,
                &mut prev_top_b,
                &mut prev_top_a,
                &mut last_snap_ts_ns,
                &mut last_snap_recv_ns,
                &mut book_events,
            );
            if valid {
                valid = false;
                bids.clear();
                asks.clear();
                prev_top_b.clear();
                prev_top_a.clear();
                last_snap_ts_ns = None;
                last_snap_recv_ns = None;
                outages += 1;
                book_events.push(EmittedRow {
                    source_sequence: None,
                    event_ts_ns: None,
                    ts_ns: hour_start_ns,
                    recv_ns: hour_start_ns + delay_ns,
                    payload: EmittedPayload::Snapshot {
                        bids: Vec::new(),
                        asks: Vec::new(),
                    },
                });
            }
            continue;
        }

        while g_idx < groups.len() && groups[g_idx].ts_us < hour_end_us {
            let g = &groups[g_idx];
            g_idx += 1;
            if g.ts_us < start_us {
                continue;
            }
            let ts_ns = g.ts_us * 1_000;
            let bkt = g.ts_us.div_euclid(US_PER_BUCKET);
            if cur_bucket.is_some_and(|prev_bkt| prev_bkt != bkt) {
                flush_bucket(
                    &mut cur_bucket,
                    &mut bucket_dirty,
                    bucket_last_ts_ns,
                    bucket_last_seq,
                    valid,
                    &bids,
                    &asks,
                    &mut prev_top_b,
                    &mut prev_top_a,
                    &mut last_snap_ts_ns,
                    &mut last_snap_recv_ns,
                    &mut book_events,
                );
            }

            if g.is_snapshot {
                bids.clear();
                asks.clear();
                for &(is_bid, p, s) in &g.levels {
                    if s > 0 {
                        (if is_bid { &mut bids } else { &mut asks }).insert(p, s);
                    }
                }
                cur_epoch = Some(g.epoch.clone());
                let was_valid = valid;
                valid = !bids.is_empty() || !asks.is_empty();
                cur_bucket = Some(bkt);
                bucket_last_ts_ns = ts_ns;
                bucket_last_seq = g.sequence;
                bucket_dirty = true;
                if !was_valid && valid {
                    // Immediate reseed after an opening gap or missing hour.
                    last_snap_ts_ns = None;
                    flush_bucket(
                        &mut cur_bucket,
                        &mut bucket_dirty,
                        bucket_last_ts_ns,
                        bucket_last_seq,
                        valid,
                        &bids,
                        &asks,
                        &mut prev_top_b,
                        &mut prev_top_a,
                        &mut last_snap_ts_ns,
                        &mut last_snap_recv_ns,
                        &mut book_events,
                    );
                }
            } else if valid && cur_epoch.as_deref() == Some(g.epoch.as_str()) {
                for &(is_bid, p, s) in &g.levels {
                    let bk = if is_bid { &mut bids } else { &mut asks };
                    if s > 0 {
                        bk.insert(p, s);
                    } else {
                        bk.remove(&p);
                    }
                }
                cur_bucket = Some(bkt);
                bucket_last_ts_ns = ts_ns;
                bucket_last_seq = g.sequence;
                bucket_dirty = true;
            } else if valid && cur_epoch.as_deref() != Some(g.epoch.as_str()) {
                // Unexpected epoch switch without snapshot -> explicit gap.
                flush_bucket(
                    &mut cur_bucket,
                    &mut bucket_dirty,
                    bucket_last_ts_ns,
                    bucket_last_seq,
                    valid,
                    &bids,
                    &asks,
                    &mut prev_top_b,
                    &mut prev_top_a,
                    &mut last_snap_ts_ns,
                    &mut last_snap_recv_ns,
                    &mut book_events,
                );
                valid = false;
                bids.clear();
                asks.clear();
                prev_top_b.clear();
                prev_top_a.clear();
                last_snap_ts_ns = None;
                last_snap_recv_ns = None;
                outages += 1;
                book_events.push(EmittedRow {
                    source_sequence: None,
                    event_ts_ns: None,
                    ts_ns,
                    recv_ns: ts_ns + delay_ns,
                    payload: EmittedPayload::Snapshot {
                        bids: Vec::new(),
                        asks: Vec::new(),
                    },
                });
            }
        }
    }

    flush_bucket(
        &mut cur_bucket,
        &mut bucket_dirty,
        bucket_last_ts_ns,
        bucket_last_seq,
        valid,
        &bids,
        &asks,
        &mut prev_top_b,
        &mut prev_top_a,
        &mut last_snap_ts_ns,
        &mut last_snap_recv_ns,
        &mut book_events,
    );
    emit_quiet_images(
        write_end_ns,
        valid,
        &prev_top_b,
        &prev_top_a,
        &mut last_snap_recv_ns,
        &mut book_events,
    );

    // If no real book updates or trades exist at all, return empty so no empty files are written.
    let has_real_book = book_events.iter().any(|e| match &e.payload {
        EmittedPayload::Snapshot { bids, asks } => !bids.is_empty() || !asks.is_empty(),
        EmittedPayload::L2Update { changes } => !changes.is_empty(),
        EmittedPayload::Trade { .. } => true,
    });
    if !has_real_book && trades.is_empty() {
        return (Vec::new(), outages, missing_hours);
    }

    // Merge book events and trades by recv_ns (trades before book updates on tie).
    let mut merged: Vec<EmittedRow> = Vec::with_capacity(book_events.len() + trades.len());
    let mut tr_idx = 0usize;
    for ev in book_events {
        while tr_idx < trades.len() {
            let tr = &trades[tr_idx];
            let tr_ts_ns = tr.ts_us * 1_000;
            let tr_recv_ns = tr_ts_ns + delay_ns;
            if tr_recv_ns <= ev.recv_ns {
                merged.push(EmittedRow {
                    source_sequence: None,
                    event_ts_ns: Some(tr_ts_ns),
                    ts_ns: tr_ts_ns,
                    recv_ns: tr_recv_ns,
                    payload: EmittedPayload::Trade {
                        is_sell_aggressor: tr.is_sell_aggressor,
                        price: tr.price,
                        size: tr.size,
                        trade_id: tr.trade_id.clone(),
                    },
                });
                tr_idx += 1;
            } else {
                break;
            }
        }
        merged.push(ev);
    }
    while tr_idx < trades.len() {
        let tr = &trades[tr_idx];
        let tr_ts_ns = tr.ts_us * 1_000;
        let tr_recv_ns = tr_ts_ns + delay_ns;
        merged.push(EmittedRow {
            source_sequence: None,
            event_ts_ns: Some(tr_ts_ns),
            ts_ns: tr_ts_ns,
            recv_ns: tr_recv_ns,
            payload: EmittedPayload::Trade {
                is_sell_aggressor: tr.is_sell_aggressor,
                price: tr.price,
                size: tr.size,
                trade_id: tr.trade_id.clone(),
            },
        });
        tr_idx += 1;
    }

    (merged, outages, missing_hours)
}

fn avro_level_record(price: f64, size: f64) -> AvroValue {
    AvroValue::Record(vec![
        ("price".to_owned(), AvroValue::Double(price)),
        ("size".to_owned(), AvroValue::Double(size)),
    ])
}

fn avro_row_record<'a>(
    schema: &'a Schema,
    seq: i64,
    pair: &str,
    inst_sym: &str,
    row: &EmittedRow,
) -> Result<Record<'a>> {
    let mut rec = Record::new(schema).context("failed creating MarketEvent Avro record")?;
    let (ev_enum_idx, ev_enum_sym, payload_val) = match &row.payload {
        EmittedPayload::Snapshot { bids, asks } => (
            1,
            "Snapshot",
            AvroValue::Union(
                0,
                Box::new(AvroValue::Record(vec![
                    (
                        "bids".to_owned(),
                        AvroValue::Array(
                            bids.iter().map(|&(p, s)| avro_level_record(p, s)).collect(),
                        ),
                    ),
                    (
                        "asks".to_owned(),
                        AvroValue::Array(
                            asks.iter().map(|&(p, s)| avro_level_record(p, s)).collect(),
                        ),
                    ),
                ])),
            ),
        ),
        EmittedPayload::L2Update { changes } => (
            2,
            "L2Update",
            AvroValue::Union(
                1,
                Box::new(AvroValue::Record(vec![(
                    "changes".to_owned(),
                    AvroValue::Array(
                        changes
                            .iter()
                            .map(|&(is_bid, p, s)| {
                                AvroValue::Record(vec![
                                    (
                                        "side".to_owned(),
                                        if is_bid {
                                            AvroValue::Enum(1, "Buy".to_owned())
                                        } else {
                                            AvroValue::Enum(2, "Sell".to_owned())
                                        },
                                    ),
                                    ("price".to_owned(), AvroValue::Double(p)),
                                    ("size".to_owned(), AvroValue::Double(s)),
                                ])
                            })
                            .collect(),
                    ),
                )])),
            ),
        ),
        EmittedPayload::Trade {
            is_sell_aggressor,
            price,
            size,
            trade_id,
        } => (
            3,
            "Trade",
            AvroValue::Union(
                2,
                Box::new(AvroValue::Record(vec![
                    (
                        "side".to_owned(),
                        if *is_sell_aggressor {
                            AvroValue::Enum(2, "Sell".to_owned())
                        } else {
                            AvroValue::Enum(1, "Buy".to_owned())
                        },
                    ),
                    ("price".to_owned(), AvroValue::Double(*price)),
                    ("size".to_owned(), AvroValue::Double(*size)),
                    ("tradeId".to_owned(), AvroValue::String(trade_id.clone())),
                    ("txHash".to_owned(), AvroValue::String(String::new())),
                ])),
            ),
        ),
    };

    rec.put(
        "eventType",
        AvroValue::Enum(ev_enum_idx, ev_enum_sym.to_owned()),
    );
    rec.put("sequenceNumber", AvroValue::Long(seq));
    rec.put(
        "sourceSequence",
        match row.source_sequence {
            Some(v) => AvroValue::Union(1, Box::new(AvroValue::Long(v))),
            None => AvroValue::Union(0, Box::new(AvroValue::Null)),
        },
    );
    rec.put(
        "eventTimestampNs",
        match row.event_ts_ns {
            Some(v) => AvroValue::Union(1, Box::new(AvroValue::Long(v))),
            None => AvroValue::Union(0, Box::new(AvroValue::Null)),
        },
    );
    rec.put("timestampNs", AvroValue::Long(row.ts_ns));
    rec.put("receivedTimestampNs", AvroValue::Long(row.recv_ns));
    rec.put("category", AvroValue::String("perp".to_owned()));
    rec.put("pair", AvroValue::String(pair.to_owned()));
    rec.put("symbol", AvroValue::String(inst_sym.to_owned()));
    rec.put("payload", payload_val);
    Ok(rec)
}

fn segment_path(root: &Path, pair: &str, seg_start_ns: i64, seg_end_ns: i64) -> Result<PathBuf> {
    let dt = DateTime::from_timestamp_nanos(seg_start_ns);
    Ok(root
        .join("bullet")
        .join("perp")
        .join("events")
        .join(pair)
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
        .join(format!("{seg_start_ns}_{seg_end_ns}.avro")))
}

fn write_segments(
    cfg: &BackfillConfig,
    def: &MarketDefinition,
    rows: &[EmittedRow],
    summary: &mut BackfillSummary,
) -> Result<()> {
    let schema =
        Schema::parse_str(BULLET_AVRO_SCHEMA).context("failed parsing bullet_market_event.avsc")?;
    let def_json = serde_json::to_vec(def)?;
    let inst_sym = def
        .instrument
        .strip_prefix("BULLET.")
        .unwrap_or(&def.instrument);
    let seg_ns =
        i64::try_from(cfg.segment_duration.as_nanos()).context("segment_duration overflows i64")?;
    ensure!(seg_ns > 0, "segment_duration must be positive");

    // Partition rows by UTC-aligned segment bucket of `recv_ns`.
    let mut by_seg: BTreeMap<i64, Vec<&EmittedRow>> = BTreeMap::new();
    for row in rows {
        let seg_start = row.recv_ns.div_euclid(seg_ns) * seg_ns;
        by_seg.entry(seg_start).or_default().push(row);
    }

    let mut seq: i64 = 0;
    for (seg_start, seg_rows) in by_seg {
        let seg_end = seg_start + seg_ns;
        let path = segment_path(&cfg.market_data_root, &def.symbol, seg_start, seg_end)?;
        if path.exists() && !cfg.overwrite {
            anyhow::bail!(
                "refusing to overwrite existing segment {} (set BULLET_BACKFILL_OVERWRITE=true to replace)",
                path.display()
            );
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension(format!("avro.tmp.{}", std::process::id()));
        {
            let file = File::create(&tmp)?;
            let mut writer = Writer::with_codec(&schema, file, cfg.codec);
            writer.add_user_metadata("pair".to_owned(), def.symbol.as_bytes())?;
            writer.add_user_metadata("schema_version".to_owned(), b"v1")?;
            writer.add_user_metadata("instrument".to_owned(), def.instrument.as_bytes())?;
            writer.add_user_metadata("market_definition".to_owned(), def_json.clone())?;
            writer.add_user_metadata(
                "synthetic_receive_delay_ms".to_owned(),
                cfg.synthetic_delay_ms.to_string().into_bytes(),
            )?;
            for row in seg_rows {
                seq += 1;
                match row.payload {
                    EmittedPayload::Snapshot { .. } => summary.snapshots_written += 1,
                    EmittedPayload::L2Update { .. } => summary.l2_updates_written += 1,
                    EmittedPayload::Trade { .. } => summary.trades_written += 1,
                }
                let rec = avro_row_record(&schema, seq, &def.symbol, inst_sym, row)?;
                writer.append(rec)?;
            }
            writer.flush()?;
        }
        fs::rename(&tmp, &path)?;
        summary.segments_written += 1;
    }
    Ok(())
}

pub(crate) async fn run_backfill(
    client: &mut BulletArchiveClient,
    cfg: &BackfillConfig,
) -> Result<BackfillSummary> {
    let all_markets = client.fetch_markets().await?;
    let by_sym: HashMap<String, ArchiveMarket> = all_markets
        .into_iter()
        .map(|m| (m.symbol.clone(), m))
        .collect();

    let start_us = cfg.write_start_ns.div_euclid(1_000);
    let end_us = cfg.write_end_ns.div_euclid(1_000);
    let l2_dates = dates_covering(start_us - SEED_LOOKBACK_US, end_us)?;
    let trade_dates = dates_covering(start_us, end_us)?;
    let delay_ns = i64::try_from(cfg.synthetic_delay_ms)
        .context("synthetic_delay_ms overflows i64")?
        .saturating_mul(NS_PER_MS);

    let mut summary = BackfillSummary::default();
    for sym in &cfg.symbols {
        let archive_market = by_sym
            .get(sym)
            .with_context(|| format!("unknown Bullet archive symbol {sym:?} in v1/markets.json"))?;
        let def = market_definition_from_archive(archive_market)?;

        let mut l2_rows = Vec::new();
        for &date in &l2_dates {
            if let Some(path) = client.fetch_daily_parquet("l2", sym, date).await? {
                let mut part = read_l2_parquet(&path, start_us - SEED_LOOKBACK_US, end_us)?;
                l2_rows.append(&mut part);
            }
        }
        let mut trades = Vec::new();
        for &date in &trade_dates {
            if let Some(path) = client.fetch_daily_parquet("trades", sym, date).await? {
                let mut part = read_trades_parquet(&path, sym, start_us, end_us)?;
                trades.append(&mut part);
            }
        }

        let (emitted, outages, missing_hours) = build_market_rows(
            l2_rows,
            trades,
            cfg.write_start_ns,
            cfg.write_end_ns,
            delay_ns,
        );
        summary.outages += outages;
        summary.missing_hours += missing_hours;
        if emitted.is_empty() {
            continue;
        }
        write_segments(cfg, &def, &emitted, &mut summary)?;
        summary.markets_written += 1;
    }
    Ok(summary)
}
