//! Unit and integration tests for `cryptohftdata_backfill`.
//!
//! Synthetic test-data notice:
//! CryptoHFTData's terms (https://www.cryptohftdata.com/terms) forbid
//! redistributing or republishing its market data, with no exception for small
//! samples. All Parquet files in these tests are generated on the fly in
//! temporary directories with a fixed deterministic seed and invented prices,
//! sizes, timestamps, and IDs. They mirror only the schema and general feed
//! behavior of CryptoHFTData's files across the supported venues.

use crate::backfill::{
    BackfillConfig, MarketBackfillSummary, SupportedExchange, backfill_aster_market,
};
use crate::client::{
    CryptoHftDataClient, CryptoHftDataOrigin, DownloadStreamError, MAX_RETRY_AFTER,
    stream_response_to_temp,
};
use crate::parquet_reader::OrderbookMessageReader;
use crate::shared_venues::{
    BINANCE_FUTURES_SPEC, BITGET_FUTURES_SPEC, BYBIT_SPEC, LIGHTER_SPEC, OKX_FUTURES_SPEC,
    SharedVenueSpec, backfill_shared_market, resolve_shared_symbol,
};
use apache_avro::{Codec, Reader as AvroReader, types::Value as AvroValue};
use chrono::{TimeZone, Utc};
use monte_core::{InstrumentId, Side};
use monte_feed::{MarketDataUpdatePayload, PublicTradeUpdate};
use monte_market_data::replay::HistoricalMarketDataReader;
use monte_venues::aster::MarketDefinition;
use monte_venues::tardis::{MarketKind, TardisExchange};
use parquet::column::writer::ColumnWriter;
use parquet::data_type::ByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;

/// Fixed seed used for all synthetic prices/sizes/IDs in this module.
const SYNTHETIC_SEED: u64 = 0x5EED_C0DE_2026_1226;

static TEMP_DIR_SEQ: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "monte-cryptohftdata-test-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Deterministic PRNG (SplitMix64) so invented prices and sizes are identical
/// across runs without extra dependencies.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn qty_str(&mut self) -> String {
        let millis = 100 + (self.next_u64() % 900);
        format!("{}.{:03}", millis / 1000, millis % 1000)
    }
}

#[derive(Clone)]
struct SyntheticObRow {
    received_time: i64,
    event_time: i64,
    transaction_time: Option<i64>,
    symbol: &'static str,
    event_type: &'static str,
    first_update_id: Option<i64>,
    final_update_id: Option<i64>,
    prev_final_update_id: Option<i64>,
    last_update_id: Option<i64>,
    side: &'static str,
    price: String,
    quantity: String,
}

#[derive(Clone)]
struct SyntheticTradeRow {
    received_time: i64,
    event_time: i64,
    trade_time: i64,
    symbol: &'static str,
    trade_id: i64,
    price: String,
    quantity: String,
    is_buyer_maker: bool,
    order_type: &'static str,
}

const ORDERBOOK_SCHEMA: &str = "
message orderbook {
    REQUIRED INT64 received_time;
    REQUIRED INT64 event_time;
    OPTIONAL INT64 transaction_time;
    REQUIRED BYTE_ARRAY symbol (UTF8);
    REQUIRED BYTE_ARRAY event_type (UTF8);
    OPTIONAL INT64 first_update_id;
    OPTIONAL INT64 final_update_id;
    OPTIONAL INT64 prev_final_update_id;
    OPTIONAL INT64 last_update_id;
    REQUIRED BYTE_ARRAY side (UTF8);
    REQUIRED BYTE_ARRAY price (UTF8);
    REQUIRED BYTE_ARRAY quantity (UTF8);
    OPTIONAL INT64 order_count;
}
";

const TRADES_SCHEMA: &str = "
message trades {
    REQUIRED INT64 received_time;
    REQUIRED INT64 event_time;
    REQUIRED INT64 trade_time;
    REQUIRED BYTE_ARRAY symbol (UTF8);
    REQUIRED INT64 trade_id;
    REQUIRED BYTE_ARRAY price (UTF8);
    REQUIRED BYTE_ARRAY quantity (UTF8);
    REQUIRED BOOLEAN is_buyer_maker;
    REQUIRED BYTE_ARRAY order_type (UTF8);
}
";

fn write_opt_i64_col(
    col: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    vals: &[Option<i64>],
) {
    let mut def_levels = Vec::with_capacity(vals.len());
    let mut present = Vec::new();
    for v in vals {
        match v {
            Some(x) => {
                def_levels.push(1i16);
                present.push(*x);
            }
            None => def_levels.push(0i16),
        }
    }
    match col.untyped() {
        ColumnWriter::Int64ColumnWriter(w) => {
            w.write_batch(&present, Some(&def_levels), None).unwrap();
        }
        _ => panic!("expected Int64ColumnWriter"),
    }
}

fn write_req_i64_col(col: &mut parquet::file::writer::SerializedColumnWriter<'_>, vals: &[i64]) {
    match col.untyped() {
        ColumnWriter::Int64ColumnWriter(w) => {
            w.write_batch(vals, None, None).unwrap();
        }
        _ => panic!("expected Int64ColumnWriter"),
    }
}

fn write_req_str_col(col: &mut parquet::file::writer::SerializedColumnWriter<'_>, vals: &[&str]) {
    let bytes: Vec<ByteArray> = vals.iter().map(|s| ByteArray::from(*s)).collect();
    match col.untyped() {
        ColumnWriter::ByteArrayColumnWriter(w) => {
            w.write_batch(&bytes, None, None).unwrap();
        }
        _ => panic!("expected ByteArrayColumnWriter"),
    }
}

fn write_req_bool_col(col: &mut parquet::file::writer::SerializedColumnWriter<'_>, vals: &[bool]) {
    match col.untyped() {
        ColumnWriter::BoolColumnWriter(w) => {
            w.write_batch(vals, None, None).unwrap();
        }
        _ => panic!("expected BoolColumnWriter"),
    }
}

fn write_orderbook_parquet(path: &Path, rows: &[SyntheticObRow]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(parse_message_type(ORDERBOOK_SCHEMA).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();

    let recv: Vec<i64> = rows.iter().map(|r| r.received_time).collect();
    let ev: Vec<i64> = rows.iter().map(|r| r.event_time).collect();
    let tx: Vec<Option<i64>> = rows.iter().map(|r| r.transaction_time).collect();
    let sym: Vec<&str> = rows.iter().map(|r| r.symbol).collect();
    let etype: Vec<&str> = rows.iter().map(|r| r.event_type).collect();
    let first: Vec<Option<i64>> = rows.iter().map(|r| r.first_update_id).collect();
    let final_u: Vec<Option<i64>> = rows.iter().map(|r| r.final_update_id).collect();
    let prev: Vec<Option<i64>> = rows.iter().map(|r| r.prev_final_update_id).collect();
    let last: Vec<Option<i64>> = rows.iter().map(|r| r.last_update_id).collect();
    let side: Vec<&str> = rows.iter().map(|r| r.side).collect();
    let price: Vec<&str> = rows.iter().map(|r| r.price.as_str()).collect();
    let qty: Vec<&str> = rows.iter().map(|r| r.quantity.as_str()).collect();
    let order_count: Vec<Option<i64>> = vec![None; rows.len()];

    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &recv);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &ev);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &tx);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &sym);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &etype);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &first);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &final_u);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &prev);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &last);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &side);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &price);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &qty);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_opt_i64_col(&mut c, &order_count);
    c.close().unwrap();

    rg.close().unwrap();
    writer.close().unwrap();
}

fn write_trades_parquet(path: &Path, rows: &[SyntheticTradeRow]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(parse_message_type(TRADES_SCHEMA).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();

    let recv: Vec<i64> = rows.iter().map(|r| r.received_time).collect();
    let ev: Vec<i64> = rows.iter().map(|r| r.event_time).collect();
    let tr_t: Vec<i64> = rows.iter().map(|r| r.trade_time).collect();
    let sym: Vec<&str> = rows.iter().map(|r| r.symbol).collect();
    let id: Vec<i64> = rows.iter().map(|r| r.trade_id).collect();
    let price: Vec<&str> = rows.iter().map(|r| r.price.as_str()).collect();
    let qty: Vec<&str> = rows.iter().map(|r| r.quantity.as_str()).collect();
    let maker: Vec<bool> = rows.iter().map(|r| r.is_buyer_maker).collect();
    let otype: Vec<&str> = rows.iter().map(|r| r.order_type).collect();

    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &recv);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &ev);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &tr_t);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &sym);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_i64_col(&mut c, &id);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &price);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &qty);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_bool_col(&mut c, &maker);
    c.close().unwrap();
    let mut c = rg.next_column().unwrap().unwrap();
    write_req_str_col(&mut c, &otype);
    c.close().unwrap();

    rg.close().unwrap();
    writer.close().unwrap();
}

fn synthetic_market_def() -> MarketDefinition {
    MarketDefinition {
        schema_version: 1,
        instrument: "ASTER.TESTUSDTP".into(),
        symbol: "TESTUSDT".into(),
        base: "TEST".into(),
        quote: "USDT".into(),
        tick_size: "0.10".into(),
        qty_step: "0.001".into(),
    }
}

fn hour_ns(year: i32, month: u32, day: u32, hour: u32) -> i64 {
    Utc.with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap()
}

fn snap_rows(
    recv_ns: i64,
    last_u: i64,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<SyntheticObRow> {
    let ev_ms = recv_ns / NS_PER_MS;
    let mut out = Vec::new();
    // Mirror CryptoHFTData's ascending bid order to ensure sorting works.
    for &(p, q) in bids {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(last_u),
            side: "bid",
            price: p.into(),
            quantity: q.into(),
        });
    }
    for &(p, q) in asks {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(last_u),
            side: "ask",
            price: p.into(),
            quantity: q.into(),
        });
    }
    out
}

fn upd_rows(
    recv_ns: i64,
    first_u: i64,
    final_u: i64,
    prev_u: i64,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<SyntheticObRow> {
    let ev_ms = recv_ns / NS_PER_MS;
    let tx_ms = ev_ms - 5;
    let mut out = Vec::new();
    for &(p, q) in bids {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: Some(tx_ms),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(first_u),
            final_update_id: Some(final_u),
            prev_final_update_id: Some(prev_u),
            last_update_id: None,
            side: "bid",
            price: p.into(),
            quantity: q.into(),
        });
    }
    for &(p, q) in asks {
        out.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: Some(tx_ms),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(first_u),
            final_update_id: Some(final_u),
            prev_final_update_id: Some(prev_u),
            last_update_id: None,
            side: "ask",
            price: p.into(),
            quantity: q.into(),
        });
    }
    out
}

fn collect_avro_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        if !dir.exists() {
            return;
        }
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("avro") {
                out.push(path);
            }
        }
    }
    walk(root, &mut out);
    out.sort();
    out
}

async fn run_local(
    source_root: &Path,
    market_data_root: &Path,
    start_ns: i64,
    end_ns: i64,
) -> anyhow::Result<MarketBackfillSummary> {
    let origin = CryptoHftDataOrigin::LocalDir(source_root.to_path_buf());
    let mut client = CryptoHftDataClient::new(origin)?;
    let config = BackfillConfig {
        market_data_root: market_data_root.to_path_buf(),
        write_start_ns: start_ns,
        write_end_ns: end_ns,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
    };
    backfill_aster_market(&mut client, &synthetic_market_def(), &config).await
}

#[tokio::test]
async fn normal_hour_imports_and_replays_through_aster_reader() {
    let tmp = TempDir::new("normal");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 10);

    let mut ob = Vec::new();
    // Bids in ascending order, asks in ascending order.
    ob.extend(snap_rows(
        h0,
        1000,
        &[("99.5", "2.0"), ("100.0", "1.5")],
        &[("100.5", "3.0"), ("101.0", "4.0")],
    ));
    ob.extend(upd_rows(
        h0 + 10 * NS_PER_SEC,
        1001,
        1002,
        1000,
        &[("100.0", "2.5")],
        &[("100.5", "0.0"), ("100.8", "1.2")],
    ));
    ob.extend(upd_rows(
        h0 + 125 * NS_PER_SEC,
        1003,
        1004,
        1002,
        &[("99.8", "5.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/10/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            1004,
            &[("100.0", "2.5")],
            &[("100.8", "1.2")],
        ),
    );

    let trades = vec![
        SyntheticTradeRow {
            received_time: h0 + 15 * NS_PER_SEC,
            event_time: (h0 + 15 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 15 * NS_PER_SEC) / NS_PER_MS - 3,
            symbol: "TESTUSDT",
            trade_id: 500,
            price: "100.8".into(),
            quantity: "0.25".into(),
            is_buyer_maker: false,
            order_type: "MARKET",
        },
        SyntheticTradeRow {
            received_time: h0 + 20 * NS_PER_SEC,
            event_time: (h0 + 20 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 20 * NS_PER_SEC) / NS_PER_MS - 2,
            symbol: "TESTUSDT",
            trade_id: 501,
            price: "100.0".into(),
            quantity: "0.75".into(),
            is_buyer_maker: true,
            order_type: "MARKET",
        },
    ];
    write_trades_parquet(
        &src.join("aster_futures/2026-12-20/10/TESTUSDT_trades.parquet"),
        &trades,
    );

    let summary = run_local(&src, &out, h0, h0 + 180 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.orderbook_files_loaded, 1);
    assert_eq!(summary.trade_files_loaded, 1);
    assert_eq!(summary.snapshots_written, 1);
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!(summary.trades_written, 2);
    assert_eq!(summary.minute_images_written, 2); // 10:01 and 10:02
    assert_eq!(summary.chain_breaks, 0);
    assert_eq!(summary.crossed_books, 0);

    // Verify Avro header records `data_source = cryptohftdata`.
    let files = collect_avro_files(&out);
    assert_eq!(files.len(), 1);
    let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
    assert_eq!(
        reader
            .user_metadata()
            .get("data_source")
            .map(|b| std::str::from_utf8(b).unwrap()),
        Some("cryptohftdata")
    );

    // Replay through Monte's existing Aster reader!
    let replay = HistoricalMarketDataReader::new(Some(out.clone())).unwrap();
    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let packets = replay
        .load_packets(&inst, h0 as u64, (h0 + 180 * NS_PER_SEC) as u64)
        .unwrap();
    let trade_updates: Vec<_> = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| match &u.payload {
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                Some((t.side, t.price, t.size))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        trade_updates,
        vec![(Side::Buy, 100.8, 0.25), (Side::Sell, 100.0, 0.75)]
    );
}

#[tokio::test]
async fn drops_non_market_trades() {
    let tmp = TempDir::new("non_market");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 11);

    let ob = snap_rows(h0, 10, &[("50.0", "1.0")], &[("51.0", "1.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    let trades = vec![
        SyntheticTradeRow {
            received_time: h0 + NS_PER_SEC,
            event_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            symbol: "TESTUSDT",
            trade_id: 1,
            price: "50.5".into(),
            quantity: "1.0".into(),
            is_buyer_maker: false,
            order_type: "LIQUIDATION",
        },
        SyntheticTradeRow {
            received_time: h0 + 2 * NS_PER_SEC,
            event_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            symbol: "TESTUSDT",
            trade_id: 2,
            price: "50.6".into(),
            quantity: "2.0".into(),
            is_buyer_maker: true,
            order_type: "ADL",
        },
        SyntheticTradeRow {
            received_time: h0 + 3 * NS_PER_SEC,
            event_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            symbol: "TESTUSDT",
            trade_id: 3,
            price: "51.0".into(),
            quantity: "0.5".into(),
            is_buyer_maker: false,
            order_type: "MARKET",
        },
    ];
    write_trades_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_trades.parquet"),
        &trades,
    );

    let summary = run_local(&src, &out, h0, h0 + 10 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.non_market_trades_dropped, 2);
}

#[tokio::test]
async fn chain_break_invalidates_book_until_next_snapshot() {
    let tmp = TempDir::new("chain_break");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 12);

    let mut ob = Vec::new();
    ob.extend(snap_rows(h0, 100, &[("10.0", "1.0")], &[("11.0", "1.0")]));
    // Valid update: pu == 100
    ob.extend(upd_rows(
        h0 + NS_PER_SEC,
        101,
        102,
        100,
        &[("10.0", "2.0")],
        &[],
    ));
    // Chain break: pu == 105 != 102
    ob.extend(upd_rows(
        h0 + 2 * NS_PER_SEC,
        106,
        107,
        105,
        &[("10.0", "3.0")],
        &[],
    ));
    // Another update while unseeded: must be ignored, not applied
    ob.extend(upd_rows(
        h0 + 3 * NS_PER_SEC,
        108,
        109,
        107,
        &[("10.0", "4.0")],
        &[],
    ));
    // Recovery snapshot reseeds the book
    ob.extend(snap_rows(
        h0 + 4 * NS_PER_SEC,
        110,
        &[("10.1", "5.0")],
        &[("10.9", "6.0")],
    ));
    // Valid update after recovery
    ob.extend(upd_rows(
        h0 + 5 * NS_PER_SEC,
        111,
        112,
        110,
        &[("10.1", "5.5")],
        &[],
    ));

    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/12/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            112,
            &[("10.1", "5.5")],
            &[("10.9", "6.0")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 10 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.chain_breaks, 1);
    // 1 initial snapshot + 1 empty invalidation snapshot + 1 recovery snapshot = 3
    assert_eq!(summary.snapshots_written, 3);
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!(summary.missing_trade_files.len(), 1);
}

#[tokio::test]
async fn missing_orderbook_hour_leaves_visible_gap_and_missing_trades_reported() {
    let tmp = TempDir::new("missing_hour");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 13);
    let h1 = h0 + NS_PER_HOUR;

    // Hour 13 has a snapshot at 13:00 and a final good update at 13:58:30 (no trades file).
    let mut ob0 = snap_rows(h0, 200, &[("20.0", "1.0")], &[("21.0", "1.0")]);
    ob0.extend(upd_rows(
        h0 + 58 * 60 * NS_PER_SEC + 30 * NS_PER_SEC,
        201,
        202,
        200,
        &[("20.0", "2.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
        &ob0,
    );
    // Hour 14 has NO orderbook and NO trades.
    // Run across 13:58..14:03.
    let summary = run_local(
        &src,
        &out,
        h0 + 58 * 60 * NS_PER_SEC,
        h1 + 3 * 60 * NS_PER_SEC,
    )
    .await
    .unwrap();
    assert_eq!(summary.orderbook_files_loaded, 1);
    assert_eq!(summary.missing_orderbook_files.len(), 1);
    assert_eq!(summary.missing_trade_files.len(), 2);
    // Opening seed at 13:58 + empty invalidation snapshot immediately after the
    // last good update at 13:58:30 = 2 snapshots; 0 stale minute images during
    // the silence (13:59, 14:00, 14:01, 14:02).
    assert_eq!(summary.snapshots_written, 2);
    assert_eq!(summary.minute_images_written, 0);
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 270 * NS_PER_SEC);

    // Verify the snapshot at 14:00 is empty (visible gap, no carried-forward book).
    let files = collect_avro_files(&out);
    let mut empty_snaps = 0usize;
    for f in files {
        let reader = AvroReader::new(File::open(&f).unwrap()).unwrap();
        for rec in reader {
            let AvroValue::Record(fields) = rec.unwrap() else {
                continue;
            };
            let is_snap = fields.iter().any(|(k, v)| {
                k == "eventType" && matches!(v, AvroValue::Enum(_, s) if s == "Snapshot")
            });
            if is_snap {
                for (k, v) in &fields {
                    if k == "payload"
                        && let AvroValue::Union(_, inner) = v
                        && let AvroValue::Record(pf) = inner.as_ref()
                    {
                        let empty_bids = pf.iter().any(|(pk, pv)| {
                            pk == "bids" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        let empty_asks = pf.iter().any(|(pk, pv)| {
                            pk == "asks" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        if empty_bids && empty_asks {
                            empty_snaps += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(empty_snaps, 1);
}

#[tokio::test]
async fn cutoff_parquet_file_is_rejected() {
    let tmp = TempDir::new("cutoff");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 15);
    let ob_path = src.join("aster_futures/2026-12-20/15/TESTUSDT_orderbook.parquet");
    let ob = snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]);
    write_orderbook_parquet(&ob_path, &ob);

    // Truncate the Parquet file in half to simulate a cut-off download.
    let bytes = fs::read(&ob_path).unwrap();
    fs::write(&ob_path, &bytes[..bytes.len() / 2]).unwrap();

    let err = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("corrupt or truncated"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn hour_boundary_continuous_and_broken_chain() {
    let tmp = TempDir::new("hour_boundary");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 16);
    let h1 = h0 + NS_PER_HOUR;
    let h2 = h1 + NS_PER_HOUR;

    // Hour 16 ends at u=502.
    let mut ob0 = snap_rows(h0, 500, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    ob0.extend(upd_rows(
        h1 - NS_PER_SEC,
        501,
        502,
        500,
        &[("100.0", "2.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/16/TESTUSDT_orderbook.parquet"),
        &ob0,
    );

    // Hour 17 starts with snapshot at last_update_id == 502 (continuous -> 0 breaks).
    let mut ob1 = snap_rows(h1, 502, &[("100.0", "2.0")], &[("101.0", "1.0")]);
    ob1.extend(upd_rows(
        h1 + NS_PER_SEC,
        503,
        504,
        502,
        &[("100.0", "3.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/17/TESTUSDT_orderbook.parquet"),
        &ob1,
    );

    // Hour 18 starts with snapshot at last_update_id == 999 != 504 (chain break!).
    let ob2 = snap_rows(h2, 999, &[("100.5", "4.0")], &[("101.5", "4.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/18/TESTUSDT_orderbook.parquet"),
        &ob2,
    );

    let summary = run_local(&src, &out, h0, h2 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.orderbook_files_loaded, 3);
    assert_eq!(summary.chain_breaks, 1);
}

#[tokio::test]
async fn book_message_split_over_many_rows_groups_correctly() {
    let tmp = TempDir::new("many_rows");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 19);

    let mut rng = Rng::new(SYNTHETIC_SEED);
    let mut ob = Vec::new();
    let ev_ms = h0 / NS_PER_MS;
    // 50 bid levels (ascending) + 50 ask levels (ascending) in one snapshot.
    for i in 0..50 {
        ob.push(SyntheticObRow {
            received_time: h0,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(1000),
            side: "bid",
            price: format!("{:.1}", 100.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    for i in 0..50 {
        ob.push(SyntheticObRow {
            received_time: h0,
            event_time: ev_ms,
            transaction_time: None,
            symbol: "TESTUSDT",
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: None,
            prev_final_update_id: None,
            last_update_id: Some(1000),
            side: "ask",
            price: format!("{:.1}", 200.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    // Single update split across 20 rows (10 bids + 10 asks) with same (received_time, final_update_id).
    let u_recv = h0 + 5 * NS_PER_SEC;
    let u_ev = u_recv / NS_PER_MS;
    for i in 0..10 {
        ob.push(SyntheticObRow {
            received_time: u_recv,
            event_time: u_ev,
            transaction_time: Some(u_ev - 2),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(1001),
            final_update_id: Some(1005),
            prev_final_update_id: Some(1000),
            last_update_id: None,
            side: "bid",
            price: format!("{:.1}", 100.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    for i in 0..10 {
        ob.push(SyntheticObRow {
            received_time: u_recv,
            event_time: u_ev,
            transaction_time: Some(u_ev - 2),
            symbol: "TESTUSDT",
            event_type: "update",
            first_update_id: Some(1001),
            final_update_id: Some(1005),
            prev_final_update_id: Some(1000),
            last_update_id: None,
            side: "ask",
            price: format!("{:.1}", 200.0 + i as f64 * 0.5),
            quantity: rng.qty_str(),
        });
    }
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/19/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/20/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            1005,
            &[("100.0", "1.0")],
            &[("200.0", "1.0")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    // 100 snapshot rows grouped into 1 Snapshot; 20 update rows grouped into 1 L2Update.
    assert_eq!(summary.snapshots_written, 1);
    assert_eq!(summary.l2_updates_written, 1);
}

#[tokio::test]
async fn deterministic_and_split_range_match() {
    let tmp = TempDir::new("det_split");
    let src = tmp.path().join("src");
    let h0 = hour_ns(2026, 12, 20, 20);

    let mut ob = snap_rows(h0, 10, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    ob.extend(upd_rows(
        h0 + 5 * 60 * NS_PER_SEC,
        11,
        12,
        10,
        &[("100.0", "2.0")],
        &[],
    ));
    ob.extend(upd_rows(
        h0 + 20 * 60 * NS_PER_SEC,
        13,
        14,
        12,
        &[("100.0", "3.0")],
        &[("101.0", "4.0")],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/20/TESTUSDT_orderbook.parquet"),
        &ob,
    );

    let end = h0 + 30 * 60 * NS_PER_SEC;
    let mid = h0 + 15 * 60 * NS_PER_SEC;

    // Run twice -> identical filenames, identical metadata, and identical records.
    let out_a = tmp.path().join("run_a");
    let out_b = tmp.path().join("run_b");
    run_local(&src, &out_a, h0, end).await.unwrap();
    run_local(&src, &out_b, h0, end).await.unwrap();
    let files_a = collect_avro_files(&out_a);
    let files_b = collect_avro_files(&out_b);
    assert_eq!(files_a.len(), 2);
    assert_eq!(files_a.len(), files_b.len());
    for (fa, fb) in files_a.iter().zip(files_b.iter()) {
        assert_eq!(fa.file_name(), fb.file_name());
        let ra = AvroReader::new(File::open(fa).unwrap()).unwrap();
        let rb = AvroReader::new(File::open(fb).unwrap()).unwrap();
        assert_eq!(ra.user_metadata(), rb.user_metadata());
        let recs_a: Vec<AvroValue> = ra.map(|r| r.unwrap()).collect();
        let recs_b: Vec<AvroValue> = rb.map(|r| r.unwrap()).collect();
        assert_eq!(recs_a, recs_b);
    }

    // Split into two runs [h0, mid) and [mid, end) into one archive -> no overlap, same replay.
    let out_split = tmp.path().join("split");
    run_local(&src, &out_split, h0, mid).await.unwrap();
    run_local(&src, &out_split, mid, end).await.unwrap();
    let files_split = collect_avro_files(&out_split);
    assert_eq!(files_split.len(), 2);
    assert_eq!(files_split[0].file_name(), files_a[0].file_name());
    assert_eq!(files_split[1].file_name(), files_a[1].file_name());

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts_single = HistoricalMarketDataReader::new(Some(out_a.clone()))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();
    let pkts_split = HistoricalMarketDataReader::new(Some(out_split.clone()))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();
    assert_eq!(pkts_single.len(), pkts_split.len());
    for (a, b) in pkts_single.iter().zip(pkts_split.iter()) {
        assert_eq!(a.timestamp(), b.timestamp());
        assert_eq!(a.updates(), b.updates());
    }
}

#[tokio::test]
async fn split_inside_outage_matches_decoded_updates_and_timestamps() {
    let tmp = TempDir::new("split_outage");
    let src = tmp.path().join("src");
    let h0 = hour_ns(2026, 12, 20, 20);
    let mid = h0 + 15 * 60 * NS_PER_SEC;
    let end = h0 + 30 * 60 * NS_PER_SEC;

    // Seed at 20:00, update at 20:10, then an outage from 20:10 to 20:20 crossing
    // the 20:15 split boundary, followed by a reconnect snapshot at 20:20 and update at 20:21.
    let mut ob = snap_rows(h0, 10, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    ob.extend(upd_rows(
        h0 + 10 * 60 * NS_PER_SEC,
        11,
        12,
        10,
        &[("100.0", "2.0")],
        &[],
    ));
    ob.extend(snap_rows(
        h0 + 20 * 60 * NS_PER_SEC,
        500,
        &[("100.5", "3.0")],
        &[("101.5", "3.0")],
    ));
    ob.extend(upd_rows(
        h0 + 21 * 60 * NS_PER_SEC,
        501,
        502,
        500,
        &[("100.5", "4.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/20/TESTUSDT_orderbook.parquet"),
        &ob,
    );

    let out_single = tmp.path().join("single");
    let out_split = tmp.path().join("split");
    run_local(&src, &out_single, h0, end).await.unwrap();
    run_local(&src, &out_split, h0, mid).await.unwrap();
    run_local(&src, &out_split, mid, end).await.unwrap();

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts_single = HistoricalMarketDataReader::new(Some(out_single))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();
    let pkts_split = HistoricalMarketDataReader::new(Some(out_split))
        .unwrap()
        .load_packets(&inst, h0 as u64, end as u64)
        .unwrap();

    // The second split run writes an opening empty Snapshot at `mid` because no
    // valid book exists at `mid`. Excluding that redundant empty boundary marker,
    // every decoded update and timestamp must match identically across the outage.
    let is_empty_snap_at_mid = |p: &monte_feed::MarketDataPacket| {
        p.timestamp() == mid as u64
            && p.updates().len() == 1
            && p.updates()[0]
                .as_book_snapshot()
                .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
    };
    assert!(
        pkts_split.iter().any(is_empty_snap_at_mid),
        "expected opening empty snapshot at split boundary inside outage"
    );
    let split_filtered: Vec<_> = pkts_split
        .iter()
        .filter(|p| !is_empty_snap_at_mid(p))
        .collect();
    assert_eq!(pkts_single.len(), split_filtered.len());
    for (a, b) in pkts_single.iter().zip(split_filtered.iter()) {
        assert_eq!(a.timestamp(), b.timestamp());
        assert_eq!(a.updates(), b.updates());
    }
}

#[tokio::test]
async fn http_429_retry_after_redirect_and_cache() {
    let tmp = TempDir::new("http_429");
    let cache = tmp.path().join("cache");
    let sample_path = tmp.path().join("sample.parquet");
    let h0 = hour_ns(2026, 12, 20, 21);
    write_orderbook_parquet(
        &sample_path,
        &snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]),
    );
    let parquet_bytes = Arc::new(fs::read(&sample_path).unwrap());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = hits.clone();
    let body_srv = parquet_bytes.clone();

    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let attempt = hits_srv.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                // First request: 429 with Retry-After: 0
                let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if req.starts_with("GET /download?") {
                // Second request: 302 redirect to a temporary signed URL
                let loc = format!("http://{addr}/signed-secret?token=DO_NOT_LEAK_TOKEN");
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {loc}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else {
                // Third request: signed URL serves the Parquet file
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body_srv.len()
                );
                sock.write_all(header.as_bytes()).await.unwrap();
                sock.write_all(&body_srv).await.unwrap();
            }
        }
    });

    let origin =
        CryptoHftDataOrigin::from_url(&format!("http://{addr}/download"), cache.clone(), 50)
            .unwrap();
    let mut client = CryptoHftDataClient::new(origin).unwrap();
    let dt = Utc.timestamp_nanos(h0);
    let path1 = client
        .fetch_parquet("aster_futures", dt, "TESTUSDT", "orderbook")
        .await
        .unwrap()
        .expect("downloaded parquet");
    assert!(path1.exists());
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    // Second call must hit local cache without touching the server.
    let path2 = client
        .fetch_parquet("aster_futures", dt, "TESTUSDT", "orderbook")
        .await
        .unwrap()
        .expect("cached parquet");
    assert_eq!(path1, path2);
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    server.await.unwrap();
}

#[tokio::test]
async fn outage_emits_invalidation_after_last_good_update_with_no_stale_minute_images() {
    let tmp = TempDir::new("outage_lookahead");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 22);
    let mut rng = Rng::new(SYNTHETIC_SEED ^ 0x1111);

    let mut ob = Vec::new();
    // Seed at 22:00:00, valid update at 22:00:40.
    ob.extend(snap_rows(
        h0,
        1000,
        &[("100.0", &rng.qty_str())],
        &[("101.0", &rng.qty_str())],
    ));
    let last_good_ns = h0 + 40 * NS_PER_SEC;
    ob.extend(upd_rows(
        last_good_ns,
        1001,
        1002,
        1000,
        &[("100.0", "2.000")],
        &[],
    ));
    // 40-second outage crossing the 22:01:00 minute boundary; reconnect snapshot at 22:01:20.
    let reconnect_ns = h0 + 80 * NS_PER_SEC;
    ob.extend(snap_rows(
        reconnect_ns,
        2000,
        &[("100.5", "3.000")],
        &[("101.5", "3.000")],
    ));
    ob.extend(upd_rows(
        reconnect_ns + 5 * NS_PER_SEC,
        2001,
        2002,
        2000,
        &[("100.5", "3.500")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/22/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/23/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            2002,
            &[("100.5", "3.500")],
            &[("101.5", "3.000")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 130 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.chain_breaks, 1);
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 40 * NS_PER_SEC);
    // Minute 22:01:00 fell inside the outage -> must NOT emit a stale minute image!
    // Minute 22:02:00 is after reconnect -> 1 minute image emitted.
    assert_eq!(summary.minute_images_written, 1);

    // Verify the empty invalidation snapshot was written at `last_good_ns` (22:00:40),
    // NOT at `reconnect_ns` (22:01:20).
    let files = collect_avro_files(&out);
    assert_eq!(files.len(), 1);
    let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
    let mut empty_snap_times = Vec::new();
    let mut minute_image_times = Vec::new();
    for rec in reader {
        let AvroValue::Record(fields) = rec.unwrap() else {
            continue;
        };
        let mut et = "";
        let mut recv = 0i64;
        let mut ev_ts_is_null = false;
        let mut empty_book = false;
        for (k, v) in &fields {
            match k.as_str() {
                "eventType" => {
                    if let AvroValue::Enum(_, s) = v {
                        et = s.as_str();
                    }
                }
                "receivedTimestampNs" => {
                    if let AvroValue::Long(x) = v {
                        recv = *x;
                    }
                }
                "eventTimestampNs" => {
                    ev_ts_is_null = matches!(v, AvroValue::Union(0, _));
                }
                "payload" => {
                    if let AvroValue::Union(_, inner) = v
                        && let AvroValue::Record(pf) = inner.as_ref()
                    {
                        let eb = pf.iter().any(|(pk, pv)| {
                            pk == "bids" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        let ea = pf.iter().any(|(pk, pv)| {
                            pk == "asks" && matches!(pv, AvroValue::Array(a) if a.is_empty())
                        });
                        empty_book = eb && ea;
                    }
                }
                _ => {}
            }
        }
        if et == "Snapshot" && empty_book {
            empty_snap_times.push(recv);
        } else if et == "Snapshot" && ev_ts_is_null {
            minute_image_times.push(recv);
        }
    }
    assert_eq!(empty_snap_times, vec![last_good_ns]);
    assert_eq!(minute_image_times, vec![h0 + 120 * NS_PER_SEC]);
}

#[tokio::test]
async fn post_snapshot_update_with_earlier_received_time_is_clamped_to_snapshot() {
    let tmp = TempDir::new("clamp_backward");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 23);

    let mut ob = Vec::new();
    let snap_ns = h0 + 10 * NS_PER_SEC;
    ob.extend(snap_rows(
        snap_ns,
        500,
        &[("250.0", "1.0")],
        &[("251.0", "1.0")],
    ));
    // Source timestamps the update 197 ms BEFORE the reconnect snapshot it follows.
    let backward_ns = snap_ns - 197 * NS_PER_MS;
    ob.extend(upd_rows(
        backward_ns,
        501,
        502,
        500,
        &[("250.0", "2.5")],
        &[],
    ));
    // Subsequent normal update after the snapshot.
    ob.extend(upd_rows(
        snap_ns + 50 * NS_PER_MS,
        503,
        504,
        502,
        &[("250.0", "3.0")],
        &[],
    ));
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/23/TESTUSDT_orderbook.parquet"),
        &ob,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-21/00/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            504,
            &[("250.0", "3.0")],
            &[("251.0", "1.0")],
        ),
    );

    let summary = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.clamped_book_updates, 1);
    // Opening empty Snapshot at h0 (no book valid yet) + real Snapshot at snap_ns.
    assert_eq!(summary.snapshots_written, 2);
    assert_eq!(summary.l2_updates_written, 2);

    // Every written Avro record must have monotonic receivedTimestampNs (opening
    // empty snapshot at h0, then snap_ns, clamped update at snap_ns, next update).
    let files = collect_avro_files(&out);
    assert_eq!(files.len(), 1);
    let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
    let mut times = Vec::new();
    for rec in reader {
        let AvroValue::Record(fields) = rec.unwrap() else {
            continue;
        };
        for (k, v) in fields {
            if k == "receivedTimestampNs"
                && let AvroValue::Long(x) = v
            {
                times.push(x);
            }
        }
    }
    assert_eq!(times, vec![h0, snap_ns, snap_ns, snap_ns + 50 * NS_PER_MS]);
}

#[test]
fn rejects_unsupported_exchange() {
    assert_eq!(
        SupportedExchange::parse("aster_futures").unwrap(),
        SupportedExchange::AsterFutures
    );
    assert_eq!(
        SupportedExchange::parse("binance_futures").unwrap(),
        SupportedExchange::BinanceFutures
    );
    assert_eq!(
        SupportedExchange::parse("bybit").unwrap(),
        SupportedExchange::Bybit
    );
    assert_eq!(
        SupportedExchange::parse("okx_futures").unwrap(),
        SupportedExchange::OkxFutures
    );
    assert_eq!(
        SupportedExchange::parse("bitget_futures").unwrap(),
        SupportedExchange::BitgetFutures
    );
    assert!(SupportedExchange::parse("kraken_futures").is_err());
}

#[tokio::test]
async fn updates_beyond_the_snapshot_extend_the_book_until_a_side_is_empty() {
    let tmp = TempDir::new("beyond_snapshot");
    let src = tmp.path().join("src");
    let h0 = hour_ns(2026, 12, 20, 10);

    let mut ob = snap_rows(
        h0,
        100,
        &[("99.0", "1.0"), ("100.0", "1.0")],
        &[("101.0", "1.0"), ("102.0", "1.0")],
    );
    // Beyond the snapshot's outer prices on both sides: recorded.
    ob.extend(upd_rows(
        h0 + NS_PER_SEC,
        101,
        102,
        100,
        &[("98.0", "5.0")],
        &[("103.0", "5.0")],
    ));
    // Every bid from the snapshot goes. The book continues at 98.0.
    ob.extend(upd_rows(
        h0 + 2 * NS_PER_SEC,
        103,
        104,
        102,
        &[("100.0", "0"), ("99.0", "0")],
        &[],
    ));
    let orderbook = src.join("aster_futures/2026-12-20/10/TESTUSDT_orderbook.parquet");
    write_orderbook_parquet(&orderbook, &ob);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h0 + NS_PER_HOUR,
            104,
            &[("98.0", "5.0")],
            &[("101.0", "1.0")],
        ),
    );
    let end = h0 + 10 * NS_PER_SEC;
    let summary = run_local(&src, &tmp.path().join("kept"), h0, end)
        .await
        .unwrap();
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!((summary.crossed_books, summary.outages), (0, 0));

    // With no bids left at all, the book is still cleared.
    ob.extend(upd_rows(
        h0 + 3 * NS_PER_SEC,
        105,
        106,
        104,
        &[("98.0", "0")],
        &[],
    ));
    write_orderbook_parquet(&orderbook, &ob);
    let summary = run_local(&src, &tmp.path().join("cleared"), h0, end)
        .await
        .unwrap();
    assert_eq!(summary.l2_updates_written, 2);
    assert_eq!((summary.crossed_books, summary.outages), (1, 1));
}

#[tokio::test]
async fn two_separate_imports_with_missing_hour_emit_opening_empty_snapshot() {
    let tmp = TempDir::new("opening_gap");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 10);
    let h1 = h0 + NS_PER_HOUR;
    let h2 = h1 + NS_PER_HOUR;

    // Hour 10 has a normal book; hour 11 is missing; hour 12 has a delayed
    // snapshot arriving 30s into the hour (so no valid book exists at h2).
    let ob0 = snap_rows(h0, 10, &[("100.0", "1.0")], &[("101.0", "1.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/10/TESTUSDT_orderbook.parquet"),
        &ob0,
    );
    let ob2 = snap_rows(
        h2 + 30 * NS_PER_SEC,
        50,
        &[("105.0", "2.0")],
        &[("106.0", "2.0")],
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/12/TESTUSDT_orderbook.parquet"),
        &ob2,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h2 + NS_PER_HOUR,
            50,
            &[("105.0", "2.0")],
            &[("106.0", "2.0")],
        ),
    );

    // Import 1: [h0, h1)
    run_local(&src, &out, h0, h1).await.unwrap();
    // Import 2: [h2, h2 + 60s) into the same archive (hour 11 was skipped/missing)
    let summary2 = run_local(&src, &out, h2, h2 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    // Opening empty Snapshot at h2 + real Snapshot at h2 + 30s = 2 snapshots.
    assert_eq!(summary2.snapshots_written, 2);

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h2 + 60 * NS_PER_SEC) as u64)
        .unwrap();
    assert!(
        pkts.iter().any(|p| {
            p.timestamp() == h2 as u64
                && p.updates().iter().any(|u| {
                    u.as_book_snapshot()
                        .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
                })
        }),
        "expected empty Snapshot at h2 to clear the carried-over hour-10 book"
    );
}

#[tokio::test]
async fn rejects_wrong_symbol_in_orderbook_and_trades() {
    let tmp = TempDir::new("wrong_symbol");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 11);

    // Orderbook file contains a row for ETHUSDT instead of TESTUSDT.
    let mut bad_ob = snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]);
    bad_ob[0].symbol = "ETHUSDT";
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &bad_ob,
    );
    let err_ob = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(
        format!("{err_ob:#}").contains("unexpected symbol"),
        "expected wrong-symbol error for orderbook, got: {err_ob:#}"
    );

    // Fix orderbook, put wrong symbol in trades Parquet.
    let good_ob = snap_rows(h0, 1, &[("10.0", "1.0")], &[("11.0", "1.0")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_orderbook.parquet"),
        &good_ob,
    );
    let bad_tr = vec![SyntheticTradeRow {
        received_time: h0 + NS_PER_SEC,
        event_time: (h0 + NS_PER_SEC) / NS_PER_MS,
        trade_time: (h0 + NS_PER_SEC) / NS_PER_MS,
        symbol: "ETHUSDT",
        trade_id: 1,
        price: "10.5".into(),
        quantity: "0.5".into(),
        is_buyer_maker: false,
        order_type: "MARKET",
    }];
    write_trades_parquet(
        &src.join("aster_futures/2026-12-20/11/TESTUSDT_trades.parquet"),
        &bad_tr,
    );
    let err_tr = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(
        format!("{err_tr:#}").contains("unexpected symbol"),
        "expected wrong-symbol error for trades, got: {err_tr:#}"
    );
}

#[tokio::test]
async fn enforces_retry_after_download_size_and_level_count_caps() {
    // 1. Retry-After > MAX_RETRY_AFTER (300s) stops immediately on attempt 1.
    let tmp = TempDir::new("caps");
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = hits.clone();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let resp = format!(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                MAX_RETRY_AFTER.as_secs() + 60
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });
        let origin = CryptoHftDataOrigin::from_url(
            &format!("http://{addr}/download"),
            tmp.path().join("cache_retry"),
            50,
        )
        .unwrap();
        let mut client = CryptoHftDataClient::new(origin).unwrap();
        let dt = Utc.timestamp_nanos(hour_ns(2026, 12, 20, 12));
        let err = client
            .fetch_parquet("aster_futures", dt, "TESTUSDT", "orderbook")
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("exceeds maximum wait"),
            "expected Retry-After limit error, got: {err:#}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        server.await.unwrap();
    }

    // 2. Per-message level count cap.
    let ob_path = tmp.path().join("ob.parquet");
    let h0 = hour_ns(2026, 12, 20, 12);
    let ob = snap_rows(
        h0,
        1,
        &[("100.0", "1.0"), ("99.0", "1.0"), ("98.0", "1.0")],
        &[("101.0", "1.0")],
    );
    write_orderbook_parquet(&ob_path, &ob);
    let mut reader = OrderbookMessageReader::open_with_limit(&ob_path, "TESTUSDT", 3).unwrap();
    let err_lvl = reader.next_message().unwrap_err();
    assert!(
        format!("{err_lvl:#}").contains("exceeded maximum level limit"),
        "expected level-limit error, got: {err_lvl:#}"
    );

    // 3. Oversized download returns DownloadStreamError::Oversized (no retries).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        let _ = sock.read(&mut buf).await;
        let body = vec![b'x'; 2048];
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        sock.write_all(header.as_bytes()).await.unwrap();
        sock.write_all(&body).await.unwrap();
    });
    let resp = reqwest::get(format!("http://{addr}/big")).await.unwrap();
    let err_sz = stream_response_to_temp(resp, &tmp.path().join("dl.tmp"), "test.parquet", 1024)
        .await
        .unwrap_err();
    let DownloadStreamError::Oversized(err_inner) = err_sz else {
        panic!("expected non-retryable Oversized error");
    };
    let err_msg = format!("{err_inner:#}");
    assert!(
        err_msg.contains("exceeds limit") || err_msg.contains("exceeded size limit"),
        "expected size-limit error, got: {err_msg}"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn no_source_files_writes_no_archive_file() {
    let tmp = TempDir::new("no_source_files");
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 14);

    let summary = run_local(&src, &out, h0, h0 + NS_PER_HOUR).await.unwrap();
    assert_eq!(summary.orderbook_files_loaded, 0);
    assert_eq!(summary.missing_orderbook_files.len(), 1);
    assert_eq!(summary.snapshots_written, 0);
    assert!(
        collect_avro_files(&out).is_empty(),
        "expected no archive files when no source data exists"
    );
}

#[tokio::test]
async fn first_hour_missing_second_hour_present_emits_opening_empty_snapshot_then_real() {
    let tmp = TempDir::new("first_missing_second_present");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 14);
    let h1 = h0 + NS_PER_HOUR;

    // Hour 14 is missing; hour 15 has a normal snapshot at h1.
    let ob1 = snap_rows(h1, 200, &[("100.0", "1.5")], &[("101.0", "1.5")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/15/TESTUSDT_orderbook.parquet"),
        &ob1,
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/16/TESTUSDT_orderbook.parquet"),
        &snap_rows(
            h1 + NS_PER_HOUR,
            200,
            &[("100.0", "1.5")],
            &[("101.0", "1.5")],
        ),
    );

    let summary = run_local(&src, &out, h0, h1 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.missing_orderbook_files.len(), 1);
    assert_eq!(summary.orderbook_files_loaded, 1);
    // Opening empty Snapshot at h0 + real Snapshot at h1 = 2 snapshots.
    assert_eq!(summary.snapshots_written, 2);

    let inst = InstrumentId::new("ASTER.TESTUSDTP");
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h1 + 60 * NS_PER_SEC) as u64)
        .unwrap();
    assert!(
        pkts.iter().any(|p| {
            p.timestamp() == h0 as u64
                && p.updates().iter().any(|u| {
                    u.as_book_snapshot()
                        .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
                })
        }),
        "expected opening empty Snapshot at h0"
    );
    assert!(
        pkts.iter().any(|p| {
            p.timestamp() == h1 as u64
                && p.updates().iter().any(|u| {
                    u.as_book_snapshot()
                        .is_some_and(|s| !s.bids.is_empty() && !s.asks.is_empty())
                })
        }),
        "expected real Snapshot at h1"
    );
}

#[tokio::test]
async fn final_hour_boundary_peeks_next_hour_for_missing_broken_and_clean() {
    let h0 = hour_ns(2026, 12, 20, 13);
    let h1 = h0 + NS_PER_HOUR;
    let last_good = h1 - 90 * NS_PER_SEC; // 13:58:30

    let make_h0 = || {
        let mut ob = snap_rows(h0, 100, &[("100.0", "1.0")], &[("101.0", "1.0")]);
        ob.extend(upd_rows(last_good, 101, 105, 100, &[("100.0", "2.0")], &[]));
        ob
    };

    // 1. Missing next hour (14:00 absent) -> empties book at 13:58:30, counts 90s outage,
    //    does NOT count hour 14 in orderbook_files_loaded or missing_orderbook_files.
    {
        let tmp = TempDir::new("final_hour_missing");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
            &make_h0(),
        );
        let summary = run_local(&src, &out, h0, h1).await.unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 90 * NS_PER_SEC);
        assert_eq!(summary.minute_images_written, 58); // 13:01..13:58, NOT 13:59
    }

    // 2. Broken chain in next hour (14:00 opens with reconnect snapshot id=999 != 105) ->
    //    empties book at 13:58:30, counts 90s outage, writes nothing from hour 14, files=1.
    {
        let tmp = TempDir::new("final_hour_broken");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
            &make_h0(),
        );
        let ob1 = snap_rows(h1, 999, &[("100.0", "5.0")], &[("101.0", "5.0")]);
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/14/TESTUSDT_orderbook.parquet"),
            &ob1,
        );
        let summary = run_local(&src, &out, h0, h1).await.unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.chain_breaks, 1);
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 90 * NS_PER_SEC);
        assert_eq!(summary.minute_images_written, 58);
    }

    // 3. Clean continuation in next hour (14:00 opens with snapshot id=105 == last_update_id) ->
    //    no outage, keeps book valid through 13:59, writes nothing from hour 14, files=1.
    {
        let tmp = TempDir::new("final_hour_clean");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/13/TESTUSDT_orderbook.parquet"),
            &make_h0(),
        );
        let ob1 = snap_rows(h1, 105, &[("100.0", "2.0")], &[("101.0", "1.0")]);
        write_orderbook_parquet(
            &src.join("aster_futures/2026-12-20/14/TESTUSDT_orderbook.parquet"),
            &ob1,
        );
        let summary = run_local(&src, &out, h0, h1).await.unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.chain_breaks, 0);
        assert_eq!(summary.outages, 0);
        assert_eq!(summary.total_outage_ns, 0);
        assert_eq!(summary.minute_images_written, 59); // 13:01..13:59
    }
}

#[tokio::test]
async fn opening_late_snapshot_counts_outage_and_empty_import_writes_no_file() {
    let tmp = TempDir::new("opening_late_snap");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 15);
    let h1 = h0 + NS_PER_HOUR;

    // First snapshot arrives 10 seconds after write_start_ns; next hour continues cleanly.
    let ob0 = snap_rows(
        h0 + 10 * NS_PER_SEC,
        200,
        &[("100.0", "1.5")],
        &[("101.0", "1.5")],
    );
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/15/TESTUSDT_orderbook.parquet"),
        &ob0,
    );
    let ob1 = snap_rows(h1, 200, &[("100.0", "1.5")], &[("101.0", "1.5")]);
    write_orderbook_parquet(
        &src.join("aster_futures/2026-12-20/16/TESTUSDT_orderbook.parquet"),
        &ob1,
    );

    let summary = run_local(&src, &out, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 10 * NS_PER_SEC);
    assert_eq!(summary.snapshots_written, 2); // opening empty at h0 + real at h0+10s
}

#[tokio::test]
async fn exchange_info_enforces_content_length_and_streamed_byte_cap() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn serve_once(raw_response: &'static [u8]) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                let _ = sock.write_all(raw_response).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}/fapi/v3/exchangeInfo"), handle)
    }

    // 1. Small response within cap succeeds.
    let (url, h) = serve_once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"symbols\":[]}",
    )
    .await;
    let body = crate::fetch_exchange_info_from_url(&url, 64).await.unwrap();
    assert_eq!(body, br#"{"symbols":[]}"#);
    h.await.unwrap();

    // 2. Oversized Content-Length is rejected.
    let (url, h) =
        serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n").await;
    let err = crate::fetch_exchange_info_from_url(&url, 32)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("Content-Length"),
        "got: {err:#}"
    );
    h.await.unwrap();

    // 3. Chunked response (no Content-Length) exceeding cap is rejected while streaming.
    let (url, h) = serve_once(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n28\r\n0123456789012345678901234567890123456789\r\n0\r\n\r\n",
    ).await;
    let err = crate::fetch_exchange_info_from_url(&url, 32)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("exceeds 32-byte cap"),
        "got: {err:#}"
    );
    h.await.unwrap();
}

// =========================================================================
// Shared-format venues (Binance, Bybit, OKX, Bitget, Lighter) — invented data only
// =========================================================================

struct SharedVenueCase {
    spec: SharedVenueSpec,
    symbol: &'static str,
    instrument: &'static str,
    /// Bybit uses `final_update_id == prev + 1` (and `prev_final_update_id = None`).
    bybit_mode: bool,
}

const SHARED_CASES: &[SharedVenueCase] = &[
    SharedVenueCase {
        spec: BINANCE_FUTURES_SPEC,
        symbol: "SOLUSDT",
        instrument: "BINANCE.SOLUSDTP",
        bybit_mode: false,
    },
    SharedVenueCase {
        spec: BYBIT_SPEC,
        symbol: "SOLUSDT",
        instrument: "BYBIT.SOLUSDTP",
        bybit_mode: true,
    },
    SharedVenueCase {
        spec: OKX_FUTURES_SPEC,
        symbol: "SOL-USDT-SWAP",
        instrument: "OKX.SOLUSDTP",
        bybit_mode: false,
    },
    SharedVenueCase {
        spec: BITGET_FUTURES_SPEC,
        symbol: "SOLUSDT",
        instrument: "BITGET.SOLUSDTP",
        bybit_mode: false,
    },
    SharedVenueCase {
        spec: LIGHTER_SPEC,
        symbol: "SOL",
        instrument: "LIGHTER.SOLUSDCP",
        bybit_mode: false,
    },
];

fn shared_snap_rows(
    symbol: &'static str,
    recv_ns: i64,
    snap_id: i64,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<SyntheticObRow> {
    let ev_ms = recv_ns / NS_PER_MS - 50;
    let mut rows = Vec::new();
    for (p, q) in bids {
        rows.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol,
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: Some(snap_id),
            prev_final_update_id: None,
            last_update_id: Some(snap_id + 999), // distinct counter (ignored on Bybit)
            side: "bid",
            price: (*p).to_owned(),
            quantity: (*q).to_owned(),
        });
    }
    for (p, q) in asks {
        rows.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol,
            event_type: "snapshot",
            first_update_id: None,
            final_update_id: Some(snap_id),
            prev_final_update_id: None,
            last_update_id: Some(snap_id + 999),
            side: "ask",
            price: (*p).to_owned(),
            quantity: (*q).to_owned(),
        });
    }
    rows
}

fn shared_upd_rows(
    case: &SharedVenueCase,
    recv_ns: i64,
    final_id: i64,
    prev_id: i64,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<SyntheticObRow> {
    let ev_ms = recv_ns / NS_PER_MS - 50;
    let prev_opt = if case.bybit_mode { None } else { Some(prev_id) };
    let first_opt = if case.spec.chd_exchange == "binance_futures" {
        Some(prev_id + 1)
    } else {
        None
    };
    let mut rows = Vec::new();
    for (p, q) in bids {
        rows.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol: case.symbol,
            event_type: "update",
            first_update_id: first_opt,
            final_update_id: Some(final_id),
            prev_final_update_id: prev_opt,
            last_update_id: None,
            side: "bid",
            price: (*p).to_owned(),
            quantity: (*q).to_owned(),
        });
    }
    for (p, q) in asks {
        rows.push(SyntheticObRow {
            received_time: recv_ns,
            event_time: ev_ms,
            transaction_time: None,
            symbol: case.symbol,
            event_type: "update",
            first_update_id: first_opt,
            final_update_id: Some(final_id),
            prev_final_update_id: prev_opt,
            last_update_id: None,
            side: "ask",
            price: (*p).to_owned(),
            quantity: (*q).to_owned(),
        });
    }
    rows
}

async fn run_local_shared(
    src: &Path,
    out: &Path,
    spec: SharedVenueSpec,
    symbol: &str,
    start_ns: i64,
    end_ns: i64,
) -> anyhow::Result<MarketBackfillSummary> {
    let mut client = CryptoHftDataClient::new(CryptoHftDataOrigin::LocalDir(src.to_path_buf()))?;
    let cfg = BackfillConfig {
        market_data_root: out.to_path_buf(),
        write_start_ns: start_ns,
        write_end_ns: end_ns,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
    };
    backfill_shared_market(&mut client, spec, symbol, &cfg).await
}

fn shared_parquet_path_on(
    src: &Path,
    case: &SharedVenueCase,
    date: &str,
    hour: u32,
    kind: &str,
) -> PathBuf {
    src.join(format!(
        "{}/{date}/{hour:02}/{}_{kind}.parquet",
        case.spec.chd_exchange, case.symbol
    ))
}

fn shared_parquet_path(src: &Path, case: &SharedVenueCase, hour: u32, kind: &str) -> PathBuf {
    shared_parquet_path_on(src, case, "2026-12-20", hour, kind)
}

#[tokio::test]
async fn shared_venues_normal_hour_and_replay() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("shared_normal_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 12, 20, 10);

        let mut ob = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0"), ("99.5", "3.0")],
            &[("100.5", "4.0"), ("101.0", "6.0")],
        );
        let next_id = if case.bybit_mode { 101 } else { 105 };
        ob.extend(shared_upd_rows(
            case,
            h0 + 2 * NS_PER_SEC,
            next_id,
            100,
            &[("100.0", "7.5")],
            &[("100.5", "0.0")],
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 10, "orderbook"), &ob);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 11, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h0 + NS_PER_HOUR,
                next_id,
                &[("100.0", "7.5")],
                &[("101.0", "6.0")],
            ),
        );

        let tr = vec![
            SyntheticTradeRow {
                received_time: h0 + 3 * NS_PER_SEC,
                event_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS - 40,
                trade_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS - 45,
                symbol: case.symbol,
                trade_id: 1,
                price: "100.0".to_owned(),
                quantity: "2.5".to_owned(),
                is_buyer_maker: true, // aggressor Sell
                order_type: "MARKET",
            },
            SyntheticTradeRow {
                received_time: h0 + 4 * NS_PER_SEC,
                event_time: (h0 + 4 * NS_PER_SEC) / NS_PER_MS - 40,
                trade_time: (h0 + 4 * NS_PER_SEC) / NS_PER_MS - 45,
                symbol: case.symbol,
                trade_id: 2,
                price: "101.0".to_owned(),
                quantity: "1.25".to_owned(),
                is_buyer_maker: false, // aggressor Buy
                order_type: "MARKET",
            },
        ];
        write_trades_parquet(&shared_parquet_path(&src, case, 10, "trades"), &tr);

        let summary = run_local_shared(
            &src,
            &out,
            case.spec,
            case.symbol,
            h0,
            h0 + 120 * NS_PER_SEC,
        )
        .await
        .unwrap();
        assert_eq!(summary.instrument, case.instrument);
        assert_eq!(summary.outages, 0);
        assert_eq!(summary.chain_breaks, 0);
        assert_eq!(summary.snapshots_written, 1);
        assert_eq!(summary.l2_updates_written, 1);
        assert_eq!(summary.trades_written, 2);

        // Segments live under cryptohftdata/<monte_exchange>/events/<symbol>/... with data_source=cryptohftdata.
        let files = collect_avro_files(&out);
        assert_eq!(files.len(), 1);
        assert!(
            files[0].to_string_lossy().contains(&format!(
                "cryptohftdata{}{}",
                std::path::MAIN_SEPARATOR,
                case.spec.tardis_exchange.as_str()
            )),
            "unexpected path {}",
            files[0].display()
        );
        let reader = AvroReader::new(File::open(&files[0]).unwrap()).unwrap();
        assert_eq!(
            reader.user_metadata().get("data_source").map(Vec::as_slice),
            Some(b"cryptohftdata".as_slice())
        );

        // Replays cleanly via Monte's existing reader.
        let inst = InstrumentId::new(case.instrument);
        let pkts = HistoricalMarketDataReader::new(Some(out))
            .unwrap()
            .load_packets(&inst, h0 as u64, (h0 + 120 * NS_PER_SEC) as u64)
            .unwrap();
        let trades: Vec<(Side, f64, f64)> = pkts
            .iter()
            .flat_map(|p| p.updates())
            .filter_map(|u| match &u.payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                    Some((t.side, t.price, t.size))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            trades,
            vec![(Side::Sell, 100.0, 2.5), (Side::Buy, 101.0, 1.25)]
        );
    }
}

#[tokio::test]
async fn shared_venues_broken_chain_and_recovery() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("shared_break_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 12, 20, 11);

        let mut ob = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        let id1 = if case.bybit_mode { 101 } else { 105 };
        ob.extend(shared_upd_rows(
            case,
            h0 + 5 * NS_PER_SEC,
            id1,
            100,
            &[("100.0", "6.0")],
            &[],
        ));
        // Gap: prev_id != id1 (and for Bybit final_id != id1 + 1).
        ob.extend(shared_upd_rows(
            case,
            h0 + 10 * NS_PER_SEC,
            200,
            190,
            &[("100.0", "9.0")],
            &[],
        ));
        // Recovery snapshot at h0 + 20s.
        ob.extend(shared_snap_rows(
            case.symbol,
            h0 + 20 * NS_PER_SEC,
            250,
            &[("100.5", "4.0")],
            &[("101.5", "4.0")],
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 11, "orderbook"), &ob);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 12, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h0 + NS_PER_HOUR,
                250,
                &[("100.5", "4.0")],
                &[("101.5", "4.0")],
            ),
        );

        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 60 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(summary.chain_breaks, 1, "{}", case.spec.chd_exchange);
        assert_eq!(summary.outages, 1, "{}", case.spec.chd_exchange);
        assert_eq!(
            summary.total_outage_ns,
            15 * NS_PER_SEC,
            "{}",
            case.spec.chd_exchange
        );

        let inst = InstrumentId::new(case.instrument);
        let pkts = HistoricalMarketDataReader::new(Some(out))
            .unwrap()
            .load_packets(&inst, h0 as u64, (h0 + 60 * NS_PER_SEC) as u64)
            .unwrap();
        assert!(
            pkts.iter().any(|p| {
                p.timestamp() == (h0 + 5 * NS_PER_SEC) as u64
                    && p.updates().iter().any(|u| {
                        u.as_book_snapshot()
                            .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
                    })
            }),
            "{}: expected empty Snapshot invalidation immediately after last good update",
            case.spec.chd_exchange
        );
    }
}

#[tokio::test]
async fn shared_venues_missing_hour_emits_opening_empty_snapshot() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("shared_missing_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 12, 20, 12);
        let h1 = h0 + NS_PER_HOUR;

        // Hour 12 missing; hour 13 present.
        let ob1 = shared_snap_rows(
            case.symbol,
            h1,
            500,
            &[("100.0", "3.0")],
            &[("101.0", "3.0")],
        );
        write_orderbook_parquet(&shared_parquet_path(&src, case, 13, "orderbook"), &ob1);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 14, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h1 + NS_PER_HOUR,
                500,
                &[("100.0", "3.0")],
                &[("101.0", "3.0")],
            ),
        );

        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h1 + 60 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(summary.missing_orderbook_files.len(), 1);
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert_eq!(summary.snapshots_written, 2); // opening empty + h1 real
    }
}

#[tokio::test]
async fn shared_venues_wrong_symbol_rejected() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("shared_wrong_sym_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 12, 20, 13);

        // Parquet file named for case.symbol but rows carry a different symbol.
        let ob = shared_snap_rows("OTHERUSDT", h0, 100, &[("10.0", "1.0")], &[("11.0", "1.0")]);
        write_orderbook_parquet(&shared_parquet_path(&src, case, 13, "orderbook"), &ob);

        let err = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 60 * NS_PER_SEC)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("symbol") || err.to_string().contains("OTHERUSDT"),
            "{}: unexpected error: {err}",
            case.spec.chd_exchange
        );
    }

    // Unsupported symbol shapes are rejected offline without any exchange call.
    assert!(resolve_shared_symbol(&BINANCE_FUTURES_SPEC, "SOLUSDC").is_err());
    assert!(resolve_shared_symbol(&BYBIT_SPEC, "SOL-USDT-SWAP").is_err());
    assert!(resolve_shared_symbol(&OKX_FUTURES_SPEC, "SOLUSDT").is_err());
    assert!(resolve_shared_symbol(&BITGET_FUTURES_SPEC, "solusdt").is_err());
    assert!(resolve_shared_symbol(&LIGHTER_SPEC, "ETH_USDC").is_err());
    assert!(resolve_shared_symbol(&LIGHTER_SPEC, "SOLUSDT").is_err());
}

#[test]
fn lighter_symbol_maps_to_usdc_perp() {
    let definition = resolve_shared_symbol(&LIGHTER_SPEC, "SOL").unwrap();
    assert_eq!(definition.instrument, "LIGHTER.SOLUSDCP");
    assert_eq!(definition.tardis_exchange, TardisExchange::Lighter);
    assert_eq!(definition.tardis_symbol, "SOL");
    assert_eq!(definition.kind, MarketKind::Perp);
    assert_eq!(definition.base.as_deref(), Some("SOL"));
    assert_eq!(definition.quote.as_deref(), Some("USDC"));
    assert!(resolve_shared_symbol(&LIGHTER_SPEC, "ETH_USDC").is_err());
}

#[tokio::test]
async fn shared_venues_hour_boundary_joins_cleanly() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("shared_boundary_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 12, 20, 14);
        let h1 = h0 + NS_PER_HOUR;

        let mut ob0 = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        let boundary_id = if case.bybit_mode { 101 } else { 110 };
        ob0.extend(shared_upd_rows(
            case,
            h1 - NS_PER_SEC,
            boundary_id,
            100,
            &[("100.0", "8.0")],
            &[],
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 14, "orderbook"), &ob0);

        // Hour 15 opens with a snapshot at the exact same update ID as hour 14's last update.
        let mut ob1 = shared_snap_rows(
            case.symbol,
            h1,
            boundary_id,
            &[("100.0", "8.0")],
            &[("101.0", "5.0")],
        );
        let next_id = if case.bybit_mode {
            boundary_id + 1
        } else {
            boundary_id + 5
        };
        ob1.extend(shared_upd_rows(
            case,
            h1 + 5 * NS_PER_SEC,
            next_id,
            boundary_id,
            &[("100.0", "9.0")],
            &[],
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 15, "orderbook"), &ob1);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 16, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h1 + NS_PER_HOUR,
                next_id,
                &[("100.0", "9.0")],
                &[("101.0", "5.0")],
            ),
        );

        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h1 + 30 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(summary.outages, 0, "{}", case.spec.chd_exchange);
        assert_eq!(summary.chain_breaks, 0, "{}", case.spec.chd_exchange);
        assert_eq!(summary.l2_updates_written, 2, "{}", case.spec.chd_exchange);
    }
}

#[tokio::test]
async fn binance_non_market_trades_are_skipped_and_counted() {
    let tmp = TempDir::new("binance_non_market");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 15);
    let case = &SHARED_CASES[0]; // binance_futures

    let ob = shared_snap_rows(
        case.symbol,
        h0,
        100,
        &[("100.0", "5.0")],
        &[("101.0", "5.0")],
    );
    write_orderbook_parquet(&shared_parquet_path(&src, case, 15, "orderbook"), &ob);

    let tr = vec![
        SyntheticTradeRow {
            received_time: h0 + NS_PER_SEC,
            event_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 1,
            price: "0".to_owned(),
            quantity: "0".to_owned(),
            is_buyer_maker: false,
            order_type: "NA",
        },
        SyntheticTradeRow {
            received_time: h0 + 2 * NS_PER_SEC,
            event_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 2,
            price: "100.5".to_owned(),
            quantity: "3.0".to_owned(),
            is_buyer_maker: false,
            order_type: "RPI",
        },
        SyntheticTradeRow {
            received_time: h0 + 3 * NS_PER_SEC,
            event_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 3,
            price: "100.5".to_owned(),
            quantity: "1.0".to_owned(),
            is_buyer_maker: true,
            order_type: "ADL",
        },
        SyntheticTradeRow {
            received_time: h0 + 4 * NS_PER_SEC,
            event_time: (h0 + 4 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 4 * NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 4,
            price: "100.5".to_owned(),
            quantity: "2.5".to_owned(),
            is_buyer_maker: false,
            order_type: "MARKET",
        },
    ];
    write_trades_parquet(&shared_parquet_path(&src, case, 15, "trades"), &tr);

    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.non_market_trades_dropped, 3);
    assert_eq!(summary.trades_written, 1);
}

#[tokio::test]
async fn okx_backward_sequence_id_triggers_outage() {
    let tmp = TempDir::new("okx_backward_seq");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 16);
    let case = &SHARED_CASES[2]; // okx_futures

    let mut ob = shared_snap_rows(
        case.symbol,
        h0,
        500,
        &[("100.0", "5.0")],
        &[("101.0", "5.0")],
    );
    ob.extend(shared_upd_rows(
        case,
        h0 + 2 * NS_PER_SEC,
        510,
        500,
        &[("100.0", "6.0")],
        &[],
    ));
    // Sequence ID goes backward (510 -> 120) without a snapshot -> must be treated as outage.
    ob.extend(shared_upd_rows(
        case,
        h0 + 5 * NS_PER_SEC,
        120,
        110,
        &[("100.0", "9.0")],
        &[],
    ));
    // Recovery snapshot at h0 + 12s.
    ob.extend(shared_snap_rows(
        case.symbol,
        h0 + 12 * NS_PER_SEC,
        150,
        &[("100.2", "4.0")],
        &[("101.2", "4.0")],
    ));
    write_orderbook_parquet(&shared_parquet_path(&src, case, 16, "orderbook"), &ob);
    write_orderbook_parquet(
        &shared_parquet_path(&src, case, 17, "orderbook"),
        &shared_snap_rows(
            case.symbol,
            h0 + NS_PER_HOUR,
            150,
            &[("100.2", "4.0")],
            &[("101.2", "4.0")],
        ),
    );

    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.chain_breaks, 1);
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 10 * NS_PER_SEC);
}

#[tokio::test]
async fn shared_venues_keep_valid_prices_outside_initial_snapshot_range() {
    let tmp = TempDir::new("shared_outer_price");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 17);
    let case = &SHARED_CASES[1]; // bybit

    // Initial snapshot spans [100.0, 101.0].
    let mut ob = shared_snap_rows(
        case.symbol,
        h0,
        100,
        &[("100.0", "5.0")],
        &[("101.0", "5.0")],
    );
    // Price moves outside initial snapshot range: bid at 95.0, ask at 108.0.
    ob.extend(shared_upd_rows(
        case,
        h0 + 2 * NS_PER_SEC,
        101,
        100,
        &[("95.0", "12.0")],
        &[("108.0", "15.0")],
    ));
    write_orderbook_parquet(&shared_parquet_path(&src, case, 17, "orderbook"), &ob);
    write_orderbook_parquet(
        &shared_parquet_path(&src, case, 18, "orderbook"),
        &shared_snap_rows(
            case.symbol,
            h0 + NS_PER_HOUR,
            101,
            &[("100.0", "5.0"), ("95.0", "12.0")],
            &[("101.0", "5.0"), ("108.0", "15.0")],
        ),
    );

    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 90 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.l2_updates_written, 1);

    // 1-minute image at h0 + 60s must retain both 95.0 bid and 108.0 ask.
    let inst = InstrumentId::new(case.instrument);
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(
            &inst,
            (h0 + 60 * NS_PER_SEC) as u64,
            (h0 + 90 * NS_PER_SEC) as u64,
        )
        .unwrap();
    let snap = pkts
        .iter()
        .flat_map(|p| p.updates())
        .find_map(|u| u.as_book_snapshot())
        .expect("expected 1-minute seed snapshot");
    assert!(
        snap.bids
            .iter()
            .any(|l| (l.price - 95.0).abs() < 1e-9 && (l.quantity() - 12.0).abs() < 1e-9),
        "bid outside initial snapshot range was dropped: {:?}",
        snap.bids
    );
    assert!(
        snap.asks
            .iter()
            .any(|l| (l.price - 108.0).abs() < 1e-9 && (l.quantity() - 15.0).abs() < 1e-9),
        "ask outside initial snapshot range was dropped: {:?}",
        snap.asks
    );
}

#[tokio::test]
async fn replay_errors_when_both_tardis_and_cryptohftdata_exist_in_one_root() {
    let tmp = TempDir::new("both_sources");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 18);
    let case = &SHARED_CASES[0]; // binance_futures

    let ob = shared_snap_rows(
        case.symbol,
        h0,
        100,
        &[("100.0", "5.0")],
        &[("101.0", "5.0")],
    );
    write_orderbook_parquet(&shared_parquet_path(&src, case, 18, "orderbook"), &ob);
    run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();

    // Mirror the exact same segment under tardis/ in the same root -> ambiguous!
    let chd_file = collect_avro_files(&out).remove(0);
    let rel = chd_file
        .strip_prefix(out.join("cryptohftdata"))
        .unwrap()
        .to_path_buf();
    let tardis_copy = out.join("tardis").join(rel);
    fs::create_dir_all(tardis_copy.parent().unwrap()).unwrap();
    fs::copy(&chd_file, &tardis_copy).unwrap();

    let inst = InstrumentId::new(case.instrument);
    let err = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h0 + 30 * NS_PER_SEC) as u64)
        .unwrap_err();
    assert!(
        err.to_string().contains("ambiguous archive root"),
        "expected ambiguous archive root error, got: {err}"
    );
}

#[tokio::test]
async fn shared_venues_final_hour_boundary_peeks_next_hour() {
    let case = &SHARED_CASES[0]; // binance_futures
    let h0 = hour_ns(2026, 12, 20, 13);
    let h1 = h0 + NS_PER_HOUR;
    let last_good = h1 - 90 * NS_PER_SEC;

    let make_h0 = || {
        let mut ob = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        ob.extend(shared_upd_rows(
            case,
            last_good,
            105,
            100,
            &[("100.0", "6.0")],
            &[],
        ));
        ob
    };

    // 1. Missing next hour -> invalidates at last_good, counts 90s outage, files=1.
    {
        let tmp = TempDir::new("shared_final_missing");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 13, "orderbook"),
            &make_h0(),
        );
        let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h1)
            .await
            .unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 90 * NS_PER_SEC);
        assert_eq!(summary.minute_images_written, 58);
    }

    // 2. Broken chain in next hour -> invalidates at last_good, counts 90s outage, files=1.
    {
        let tmp = TempDir::new("shared_final_broken");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 13, "orderbook"),
            &make_h0(),
        );
        let ob1 = shared_snap_rows(
            case.symbol,
            h1,
            999,
            &[("100.0", "8.0")],
            &[("101.0", "8.0")],
        );
        write_orderbook_parquet(&shared_parquet_path(&src, case, 14, "orderbook"), &ob1);
        let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h1)
            .await
            .unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.chain_breaks, 1);
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 90 * NS_PER_SEC);
        assert_eq!(summary.minute_images_written, 58);
    }

    // 3. Clean continuation in next hour -> 0 outages, 59 minute images, files=1.
    {
        let tmp = TempDir::new("shared_final_clean");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 13, "orderbook"),
            &make_h0(),
        );
        let ob1 = shared_snap_rows(
            case.symbol,
            h1,
            105,
            &[("100.0", "6.0")],
            &[("101.0", "5.0")],
        );
        write_orderbook_parquet(&shared_parquet_path(&src, case, 14, "orderbook"), &ob1);
        let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h1)
            .await
            .unwrap();
        assert_eq!(summary.orderbook_files_loaded, 1);
        assert!(summary.missing_orderbook_files.is_empty());
        assert_eq!(summary.chain_breaks, 0);
        assert_eq!(summary.outages, 0);
        assert_eq!(summary.total_outage_ns, 0);
        assert_eq!(summary.minute_images_written, 59);
    }
}

#[tokio::test]
async fn shared_venues_opening_late_snapshot_counts_outage_and_empty_writes_no_file() {
    let case = &SHARED_CASES[1]; // bybit
    let h0 = hour_ns(2026, 12, 20, 15);
    let h1 = h0 + NS_PER_HOUR;

    // 1. Late opening snapshot (10s late) counts 10s outage.
    {
        let tmp = TempDir::new("shared_opening_late");
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let ob0 = shared_snap_rows(
            case.symbol,
            h0 + 10 * NS_PER_SEC,
            200,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        write_orderbook_parquet(&shared_parquet_path(&src, case, 15, "orderbook"), &ob0);
        let ob1 = shared_snap_rows(
            case.symbol,
            h1,
            200,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        write_orderbook_parquet(&shared_parquet_path(&src, case, 16, "orderbook"), &ob1);
        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 60 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(summary.outages, 1);
        assert_eq!(summary.total_outage_ns, 10 * NS_PER_SEC);
        assert_eq!(summary.snapshots_written, 2);
    }

    // 2. Empty import (no files) still writes no Avro file.
    {
        let tmp = TempDir::new("shared_opening_empty");
        let src = tmp.path().join("src");
        fs::create_dir_all(&src).unwrap();
        let out = tmp.path().join("archive");
        let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h1)
            .await
            .unwrap();
        assert_eq!(summary.orderbook_files_loaded, 0);
        assert_eq!(summary.snapshots_written, 0);
        assert!(collect_avro_files(&out).is_empty());
    }
}

#[tokio::test]
async fn legacy_extra_snapshot_in_unbroken_chain_is_ignored_for_bybit_and_lighter() {
    for case in SHARED_CASES
        .iter()
        .filter(|case| matches!(case.spec.chd_exchange, "bybit" | "lighter"))
    {
        let tmp = TempDir::new(&format!("extra_snap_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 10, 4, 12);
        let h1 = h0 + NS_PER_HOUR;
        let id1 = if case.bybit_mode { 101 } else { 105 };

        let mut ob = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        ob.extend(shared_upd_rows(
            case,
            h0 + NS_PER_SEC,
            id1,
            100,
            &[("100.0", "6.0")],
            &[],
        ));
        // Extra snapshot not part of the update chain: the next update continues
        // from id1, not from this snapshot's id 999.
        ob.extend(shared_snap_rows(
            case.symbol,
            h0 + 2 * NS_PER_SEC,
            999,
            &[("90.0", "1.0")],
            &[("110.0", "1.0")],
        ));
        let id2 = if case.bybit_mode { id1 + 1 } else { id1 + 5 };
        ob.extend(shared_upd_rows(
            case,
            h0 + 3 * NS_PER_SEC,
            id2,
            id1,
            &[("100.0", "7.0")],
            &[],
        ));
        write_orderbook_parquet(
            &shared_parquet_path_on(&src, case, "2026-10-04", 12, "orderbook"),
            &ob,
        );
        write_orderbook_parquet(
            &shared_parquet_path_on(&src, case, "2026-10-04", 13, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h1,
                id2,
                &[("100.0", "7.0")],
                &[("101.0", "5.0")],
            ),
        );

        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 60 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(
            summary.extra_snapshots_ignored, 1,
            "{}",
            case.spec.chd_exchange
        );
        assert_eq!(summary.chain_breaks, 0, "{}", case.spec.chd_exchange);
        assert_eq!(summary.outages, 0, "{}", case.spec.chd_exchange);
        assert_eq!(summary.snapshots_written, 1, "{}", case.spec.chd_exchange);
        assert_eq!(summary.l2_updates_written, 2, "{}", case.spec.chd_exchange);
    }
}

/// An hour that opens with an extra snapshot continues the book, whether the
/// import runs into that hour or ends at it. One that the updates follow, or
/// that already has the book's ID, is not extra.
#[tokio::test]
async fn legacy_snapshot_opening_an_hour_is_ignored_only_when_extra() {
    for case in SHARED_CASES
        .iter()
        .filter(|case| matches!(case.spec.chd_exchange, "bybit" | "lighter"))
    {
        let h0 = hour_ns(2026, 10, 4, 12);
        let h1 = h0 + NS_PER_HOUR;
        let step = if case.bybit_mode { 1 } else { 5 };
        let last_good = h1 - 90 * NS_PER_SEC;
        // The opening snapshot's ID, the ID the next update follows, and
        // whether the snapshot is extra.
        for (snapshot_id, follows, extra) in [
            (999, 100 + step, true),
            (999, 999, false),
            (100 + step, 100 + step, false),
        ] {
            let label = format!("{} {snapshot_id} {follows}", case.spec.chd_exchange);
            let tmp = TempDir::new(&format!("hour_snap_{snapshot_id}_{follows}"));
            let src = tmp.path().join("src");
            let path = |hour| shared_parquet_path_on(&src, case, "2026-10-04", hour, "orderbook");
            let snapshot = |at, id| {
                shared_snap_rows(
                    case.symbol,
                    at,
                    id,
                    &[("100.0", "5.0")],
                    &[("101.0", "5.0")],
                )
            };
            let update = |at, follows, size| {
                shared_upd_rows(case, at, follows + step, follows, &[("100.0", size)], &[])
            };
            let mut ob = snapshot(h0, 100);
            ob.extend(update(last_good, 100, "6.0"));
            write_orderbook_parquet(&path(12), &ob);
            let mut ob = snapshot(h1, snapshot_id);
            ob.extend(update(h1 + NS_PER_SEC, follows, "7.0"));
            ob.extend(update(h1 + 2 * NS_PER_SEC, follows + step, "8.0"));
            write_orderbook_parquet(&path(13), &ob);
            write_orderbook_parquet(&path(14), &snapshot(h1 + NS_PER_HOUR, follows + 2 * step));

            let breaks = usize::from(!extra && snapshot_id == 999);
            for (end_ns, updates, skipped) in
                [(h1 + 30 * NS_PER_SEC, 3, usize::from(extra)), (h1, 1, 0)]
            {
                let out = tmp.path().join(format!("archive_{updates}"));
                let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, end_ns)
                    .await
                    .unwrap();
                assert_eq!(summary.extra_snapshots_ignored, skipped, "{label}");
                assert_eq!(summary.l2_updates_written, updates, "{label}");
                assert_eq!(summary.chain_breaks, breaks, "{label}");
                assert_eq!(summary.outages, breaks, "{label}");
                assert_eq!(
                    summary.total_outage_ns,
                    breaks as i64 * (h1 - last_good),
                    "{label}"
                );
            }
        }
    }
}

/// An image of the book has the venue time of the last message in it, so a
/// replay on venue time doesn't hold the next events until the collector's
/// clock.
#[tokio::test]
async fn shared_venue_book_images_keep_the_last_message_s_venue_time() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("image_time_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 12, 20, 10);
        let id = if case.bybit_mode { 101 } else { 105 };
        let mut ob = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        let minute = 60 * NS_PER_SEC;
        ob.extend(shared_upd_rows(
            case,
            h0 + 90 * NS_PER_SEC,
            id,
            100,
            &[("100.0", "6.0")],
            &[],
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 10, "orderbook"), &ob);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 11, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h0 + NS_PER_HOUR,
                id,
                &[("100.0", "6.0")],
                &[("101.0", "5.0")],
            ),
        );
        // Starting inside the hour opens with a seed: the book as of the snapshot.
        let start = h0 + 30 * NS_PER_SEC;
        run_local_shared(&src, &out, case.spec, case.symbol, start, h0 + 3 * minute)
            .await
            .unwrap();
        let packets = HistoricalMarketDataReader::new(Some(out))
            .unwrap()
            .load_packets(
                &InstrumentId::new(case.instrument),
                start as u64,
                (h0 + 3 * minute) as u64,
            )
            .unwrap();
        let times: Vec<(i64, i64)> = packets
            .iter()
            .flat_map(|packet| packet.updates())
            .map(|update| {
                let venue_ns = update.header.venue_timestamp_ns.unwrap() as i64;
                (update.header.timestamp_ns as i64 - h0, venue_ns - h0)
            })
            .collect();
        let sent = 50 * NS_PER_MS;
        let update = 90 * NS_PER_SEC;
        assert_eq!(
            times,
            [
                (30 * NS_PER_SEC, -sent),
                (minute, -sent),
                (update, update - sent),
                (2 * minute, update - sent),
            ],
            "{}",
            case.spec.chd_exchange
        );
    }
}

#[tokio::test]
async fn legacy_reconnect_snapshot_is_not_ignored_for_bybit_and_lighter() {
    for case in SHARED_CASES
        .iter()
        .filter(|case| matches!(case.spec.chd_exchange, "bybit" | "lighter"))
    {
        let tmp = TempDir::new(&format!("reconnect_snap_{}", case.spec.chd_exchange));
        let src = tmp.path().join("src");
        let out = tmp.path().join("archive");
        let h0 = hour_ns(2026, 10, 4, 14);
        let h1 = h0 + NS_PER_HOUR;
        let id1 = if case.bybit_mode { 101 } else { 105 };
        let snap_id = 500;
        let id2 = if case.bybit_mode { 501 } else { 505 };

        let mut ob = shared_snap_rows(
            case.symbol,
            h0,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        );
        ob.extend(shared_upd_rows(
            case,
            h0 + NS_PER_SEC,
            id1,
            100,
            &[("100.0", "6.0")],
            &[],
        ));
        ob.extend(shared_snap_rows(
            case.symbol,
            h0 + 5 * NS_PER_SEC,
            snap_id,
            &[("100.5", "4.0")],
            &[("101.5", "4.0")],
        ));
        ob.extend(shared_upd_rows(
            case,
            h0 + 10 * NS_PER_SEC,
            id2,
            snap_id,
            &[("100.5", "7.0")],
            &[],
        ));
        write_orderbook_parquet(
            &shared_parquet_path_on(&src, case, "2026-10-04", 14, "orderbook"),
            &ob,
        );
        write_orderbook_parquet(
            &shared_parquet_path_on(&src, case, "2026-10-04", 15, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h1,
                id2,
                &[("100.5", "7.0")],
                &[("101.5", "4.0")],
            ),
        );

        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(
            summary.extra_snapshots_ignored, 0,
            "{}",
            case.spec.chd_exchange
        );
        assert_eq!(summary.chain_breaks, 1, "{}", case.spec.chd_exchange);
        assert_eq!(summary.outages, 1, "{}", case.spec.chd_exchange);
        assert_eq!(
            summary.total_outage_ns,
            4 * NS_PER_SEC,
            "{}",
            case.spec.chd_exchange
        );
        assert_eq!(summary.snapshots_written, 3, "{}", case.spec.chd_exchange);
    }
}

#[tokio::test]
async fn shared_noop_snapshot_clears_book_and_recovery_reseeds_it() {
    let tmp = TempDir::new("noop_snapshot");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 19);
    let h1 = h0 + NS_PER_HOUR;
    let case = &SHARED_CASES[0]; // binance_futures

    let mut ob = shared_snap_rows(
        case.symbol,
        h0,
        100,
        &[("100.0", "5.0")],
        &[("101.0", "5.0")],
    );
    ob.extend(shared_upd_rows(
        case,
        h0 + NS_PER_SEC,
        105,
        100,
        &[("100.0", "6.0")],
        &[],
    ));
    // One-row empty snapshot: side is `noop`.
    let ev_ms = (h0 + 2 * NS_PER_SEC) / NS_PER_MS - 50;
    ob.push(SyntheticObRow {
        received_time: h0 + 2 * NS_PER_SEC,
        event_time: ev_ms,
        transaction_time: None,
        symbol: case.symbol,
        event_type: "snapshot",
        first_update_id: None,
        final_update_id: Some(105),
        prev_final_update_id: None,
        last_update_id: Some(105),
        side: "noop",
        price: "0.0".to_owned(),
        quantity: "0.0".to_owned(),
    });
    ob.extend(shared_snap_rows(
        case.symbol,
        h0 + 5 * NS_PER_SEC,
        500,
        &[("100.5", "4.0")],
        &[("101.5", "4.0")],
    ));
    write_orderbook_parquet(&shared_parquet_path(&src, case, 19, "orderbook"), &ob);
    write_orderbook_parquet(
        &shared_parquet_path(&src, case, 20, "orderbook"),
        &shared_snap_rows(
            case.symbol,
            h1,
            500,
            &[("100.5", "4.0")],
            &[("101.5", "4.0")],
        ),
    );

    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.chain_breaks, 0);
    assert_eq!(summary.outages, 1);
    assert_eq!(summary.total_outage_ns, 3 * NS_PER_SEC);
    assert_eq!(summary.snapshots_written, 3);

    let inst = InstrumentId::new(case.instrument);
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h0 + 60 * NS_PER_SEC) as u64)
        .unwrap();
    assert!(pkts.iter().any(|p| {
        p.timestamp() == (h0 + 2 * NS_PER_SEC) as u64
            && p.updates().iter().any(|u| {
                u.as_book_snapshot()
                    .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
            })
    }));
    let last = pkts
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| u.as_book_snapshot())
        .next_back()
        .expect("recovery snapshot");
    assert_eq!(last.bids[0].price, 100.5);
    assert_eq!(last.asks[0].price, 101.5);
}

#[tokio::test]
async fn lighter_keeps_liquidations_and_archives_but_hides_zero_price_deleveraging() {
    let tmp = TempDir::new("lighter_liq");
    let src = tmp.path().join("src");
    let out = tmp.path().join("archive");
    let h0 = hour_ns(2026, 12, 20, 20);
    let h1 = h0 + NS_PER_HOUR;
    let case = SHARED_CASES
        .iter()
        .find(|case| case.spec.chd_exchange == "lighter")
        .unwrap();

    let ob = shared_snap_rows(
        case.symbol,
        h0,
        100,
        &[("100.0", "5.0")],
        &[("101.0", "5.0")],
    );
    write_orderbook_parquet(&shared_parquet_path(&src, case, 20, "orderbook"), &ob);
    write_orderbook_parquet(
        &shared_parquet_path(&src, case, 21, "orderbook"),
        &shared_snap_rows(
            case.symbol,
            h1,
            100,
            &[("100.0", "5.0")],
            &[("101.0", "5.0")],
        ),
    );

    let tr = vec![
        SyntheticTradeRow {
            received_time: h0 + NS_PER_SEC,
            event_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 1,
            price: "100.0".to_owned(),
            quantity: "1.0".to_owned(),
            is_buyer_maker: true,
            order_type: "trade",
        },
        SyntheticTradeRow {
            received_time: h0 + 2 * NS_PER_SEC,
            event_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 2 * NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 2,
            price: "100.5".to_owned(),
            quantity: "2.0".to_owned(),
            is_buyer_maker: false,
            order_type: "liquidation",
        },
        SyntheticTradeRow {
            received_time: h0 + 3 * NS_PER_SEC,
            event_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            trade_time: (h0 + 3 * NS_PER_SEC) / NS_PER_MS,
            symbol: case.symbol,
            trade_id: 3,
            price: "0.0".to_owned(),
            quantity: "3.0".to_owned(),
            is_buyer_maker: true,
            order_type: "deleveraging",
        },
    ];
    write_trades_parquet(&shared_parquet_path(&src, case, 20, "trades"), &tr);

    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 60 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!(summary.trades_written, 3);
    assert_eq!(summary.non_market_trades_dropped, 0);

    let inst = InstrumentId::new(case.instrument);
    let pkts = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&inst, h0 as u64, (h0 + 60 * NS_PER_SEC) as u64)
        .unwrap();
    let trades: Vec<(Side, f64, f64)> = pkts
        .iter()
        .flat_map(|p| p.updates())
        .filter_map(|u| match &u.payload {
            MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                Some((t.side, t.price, t.size))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        trades,
        vec![(Side::Sell, 100.0, 1.0), (Side::Buy, 100.5, 2.0)]
    );
}

fn shared_case(chd_exchange: &str) -> &'static SharedVenueCase {
    SHARED_CASES
        .iter()
        .find(|case| case.spec.chd_exchange == chd_exchange)
        .unwrap()
}

/// Turn a message's rows into its one `noop` row, as CryptoHFTData writes a
/// message with no levels.
fn without_levels(mut rows: Vec<SyntheticObRow>) -> Vec<SyntheticObRow> {
    rows.truncate(1);
    rows[0].side = "noop";
    rows[0].price = "0".to_owned();
    rows[0].quantity = "0".to_owned();
    rows
}

/// Venue time and best bid price of every book row, in order. The price is
/// `None` for an empty book and for updates.
fn shared_book_rows(
    out: &Path,
    case: &SharedVenueCase,
    from: i64,
    to: i64,
) -> Vec<(i64, Option<f64>)> {
    HistoricalMarketDataReader::new(Some(out.to_path_buf()))
        .unwrap()
        .load_packets(&InstrumentId::new(case.instrument), from as u64, to as u64)
        .unwrap()
        .iter()
        .flat_map(|packet| packet.updates())
        .map(|update| {
            let price = match &update.payload {
                MarketDataUpdatePayload::PublicTrade(_) => None,
                _ => update
                    .as_book_snapshot()
                    .and_then(|snapshot| snapshot.bids.first().map(|level| level.price)),
            };
            (update.header.venue_timestamp_ns.unwrap() as i64, price)
        })
        .collect()
}

const BIDS: &[(&str, &str)] = &[("100.0", "5.0")];
const ASKS: &[(&str, &str)] = &[("101.0", "5.0")];

/// Binance's snapshot comes from REST, so updates it already includes can
/// follow it. They are skipped, and the book stays.
#[tokio::test]
async fn binance_updates_older_than_the_snapshot_are_skipped() {
    let tmp = TempDir::new("stale_updates");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    let h0 = hour_ns(2026, 12, 20, 12);
    let case = shared_case("binance_futures");
    let update = |at, id, prev, size| {
        shared_upd_rows(
            case,
            h0 + at * NS_PER_SEC,
            id,
            prev,
            &[("100.0", size)],
            &[],
        )
    };
    let mut ob = shared_snap_rows(case.symbol, h0, 1000, BIDS, ASKS);
    ob.extend(update(1, 980, 970, "1.0"));
    ob.extend(update(2, 990, 980, "2.0"));
    ob.extend(update(3, 1005, 990, "7.0"));
    ob.extend(update(4, 1010, 1005, "8.0"));
    write_orderbook_parquet(&shared_parquet_path(&src, case, 12, "orderbook"), &ob);
    write_orderbook_parquet(
        &shared_parquet_path(&src, case, 13, "orderbook"),
        &shared_snap_rows(
            case.symbol,
            h0 + NS_PER_HOUR,
            1010,
            &[("100.0", "8.0")],
            ASKS,
        ),
    );
    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!((summary.chain_breaks, summary.outages), (0, 0));
    assert_eq!(summary.l2_updates_written, 2);
}

/// Once an update has linked to the snapshot, a lower ID is a reset.
#[tokio::test]
async fn binance_lower_id_after_a_linked_update_is_a_break() {
    let tmp = TempDir::new("linked_reset");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    let h0 = hour_ns(2026, 12, 20, 12);
    let case = shared_case("binance_futures");
    let mut ob = shared_snap_rows(case.symbol, h0, 1000, BIDS, ASKS);
    ob.extend(shared_upd_rows(
        case,
        h0 + NS_PER_SEC,
        1005,
        1000,
        &[("100.0", "6.0")],
        &[],
    ));
    ob.extend(shared_upd_rows(
        case,
        h0 + 2 * NS_PER_SEC,
        990,
        980,
        &[("100.0", "7.0")],
        &[],
    ));
    write_orderbook_parquet(&shared_parquet_path(&src, case, 12, "orderbook"), &ob);
    let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!((summary.chain_breaks, summary.outages), (1, 1));
}

/// Book rows carry the matching time where the file has one. The snapshot that
/// opens an hour has none, so it keeps the time of the update before it.
#[tokio::test]
async fn shared_venue_book_rows_use_the_matching_time() {
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("matching_time_{}", case.spec.chd_exchange));
        let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
        let h0 = hour_ns(2026, 12, 20, 12);
        let h1 = h0 + NS_PER_HOUR;
        let id = if case.bybit_mode { 101 } else { 105 };
        let snapshot_ns = h1 - 20 * NS_PER_SEC;
        let update_ns = h1 - 10 * NS_PER_SEC;
        let matched = |mut rows: Vec<SyntheticObRow>, at: i64| {
            for row in &mut rows {
                row.transaction_time = Some(at / NS_PER_MS - 58);
            }
            rows
        };
        let mut ob = matched(
            shared_snap_rows(case.symbol, snapshot_ns, 100, BIDS, ASKS),
            snapshot_ns,
        );
        ob.extend(matched(
            shared_upd_rows(case, update_ns, id, 100, &[("100.0", "6.0")], &[]),
            update_ns,
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 12, "orderbook"), &ob);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 13, "orderbook"),
            &shared_snap_rows(case.symbol, h1, id, &[("100.0", "6.0")], ASKS),
        );
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 14, "orderbook"),
            &shared_snap_rows(case.symbol, h1 + NS_PER_HOUR, id, &[("100.0", "6.0")], ASKS),
        );
        let end = h1 + 30 * NS_PER_SEC;
        run_local_shared(&src, &out, case.spec, case.symbol, snapshot_ns, end)
            .await
            .unwrap();
        let times: Vec<i64> = shared_book_rows(&out, case, snapshot_ns, end)
            .into_iter()
            .map(|(venue_ns, _)| venue_ns)
            .collect();
        let sent = 58 * NS_PER_MS;
        assert_eq!(
            times,
            [snapshot_ns - sent, update_ns - sent, update_ns - sent],
            "{}",
            case.spec.chd_exchange
        );
    }
}

/// A snapshot with an empty side or crossed prices can't seed a book. It starts
/// an outage until the next good snapshot, and the import continues.
#[tokio::test]
async fn shared_unusable_snapshot_is_an_outage() {
    let h0 = hour_ns(2026, 12, 20, 12);
    let crossed: &[(&str, &str)] = &[("99.0", "5.0")];
    for case in SHARED_CASES {
        for (label, bids, asks) in [
            ("no_asks", BIDS, &[][..]),
            ("no_bids", &[][..], ASKS),
            ("crossed", BIDS, crossed),
        ] {
            // As the first message of the range, and over a good book.
            for first in [true, false] {
                let tmp = TempDir::new(&format!("{label}_{first}_{}", case.spec.chd_exchange));
                let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
                let mut ob = Vec::new();
                let mut bad_ns = h0;
                if !first {
                    ob.extend(shared_snap_rows(case.symbol, h0, 100, BIDS, ASKS));
                    bad_ns += 2 * NS_PER_SEC;
                }
                ob.extend(shared_snap_rows(case.symbol, bad_ns, 100, bids, asks));
                ob.extend(shared_snap_rows(
                    case.symbol,
                    h0 + 5 * NS_PER_SEC,
                    500,
                    BIDS,
                    ASKS,
                ));
                write_orderbook_parquet(&shared_parquet_path(&src, case, 12, "orderbook"), &ob);
                write_orderbook_parquet(
                    &shared_parquet_path(&src, case, 13, "orderbook"),
                    &shared_snap_rows(case.symbol, h0 + NS_PER_HOUR, 500, BIDS, ASKS),
                );
                let end = h0 + 30 * NS_PER_SEC;
                let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, end)
                    .await
                    .unwrap();
                assert_eq!(summary.crossed_books, 1, "{label}");
                assert_eq!(summary.outages, 1, "{label}");
                assert_eq!(
                    summary.total_outage_ns,
                    h0 + 5 * NS_PER_SEC - bad_ns,
                    "{label}"
                );
                let prices: Vec<_> = shared_book_rows(&out, case, h0, end)
                    .into_iter()
                    .map(|(_, price)| price)
                    .collect();
                let expected: &[_] = if first {
                    &[None, Some(100.0)]
                } else {
                    &[Some(100.0), None, Some(100.0)]
                };
                assert_eq!(prices, expected, "{label}");
            }
        }
    }
}

/// An update with no levels keeps the update chain and the book.
#[tokio::test]
async fn update_without_levels_keeps_the_chain() {
    let h0 = hour_ns(2026, 12, 20, 12);
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("noop_update_{}", case.spec.chd_exchange));
        let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
        let step = if case.bybit_mode { 1 } else { 5 };
        let mut ob = shared_snap_rows(case.symbol, h0, 100, BIDS, ASKS);
        ob.extend(without_levels(shared_upd_rows(
            case,
            h0 + NS_PER_SEC,
            100 + step,
            100,
            BIDS,
            &[],
        )));
        ob.extend(shared_upd_rows(
            case,
            h0 + 2 * NS_PER_SEC,
            100 + 2 * step,
            100 + step,
            &[("100.0", "6.0")],
            &[],
        ));
        write_orderbook_parquet(&shared_parquet_path(&src, case, 12, "orderbook"), &ob);
        write_orderbook_parquet(
            &shared_parquet_path(&src, case, 13, "orderbook"),
            &shared_snap_rows(
                case.symbol,
                h0 + NS_PER_HOUR,
                100 + 2 * step,
                &[("100.0", "6.0")],
                ASKS,
            ),
        );
        let summary =
            run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
                .await
                .unwrap();
        assert_eq!(
            (summary.chain_breaks, summary.outages),
            (0, 0),
            "{}",
            case.spec.chd_exchange
        );
        assert_eq!(summary.l2_updates_written, 1, "{}", case.spec.chd_exchange);
    }

    let tmp = TempDir::new("noop_update_aster");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    let path = |hour| {
        src.join(format!(
            "aster_futures/2026-12-20/{hour}/TESTUSDT_orderbook.parquet"
        ))
    };
    let mut ob = snap_rows(h0, 100, BIDS, ASKS);
    ob.extend(without_levels(upd_rows(
        h0 + NS_PER_SEC,
        101,
        105,
        100,
        BIDS,
        &[],
    )));
    ob.extend(upd_rows(
        h0 + 2 * NS_PER_SEC,
        106,
        110,
        105,
        &[("100.0", "6.0")],
        &[],
    ));
    write_orderbook_parquet(&path(12), &ob);
    write_orderbook_parquet(
        &path(13),
        &snap_rows(h0 + NS_PER_HOUR, 110, &[("100.0", "6.0")], ASKS),
    );
    let summary = run_local(&src, &out, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap();
    assert_eq!((summary.chain_breaks, summary.outages), (0, 0));
}

#[tokio::test]
async fn aster_unusable_snapshot_is_an_outage() {
    let h0 = hour_ns(2026, 12, 20, 12);
    let bad_ns = h0 + 2 * NS_PER_SEC;
    for (label, bad, crossed_books) in [
        ("noop", without_levels(snap_rows(bad_ns, 100, BIDS, &[])), 0),
        ("no_asks", snap_rows(bad_ns, 100, BIDS, &[]), 1),
        (
            "crossed",
            snap_rows(bad_ns, 100, BIDS, &[("99.0", "5.0")]),
            1,
        ),
    ] {
        let tmp = TempDir::new(&format!("aster_{label}"));
        let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
        let path = |hour| {
            src.join(format!(
                "aster_futures/2026-12-20/{hour}/TESTUSDT_orderbook.parquet"
            ))
        };
        let mut ob = snap_rows(h0, 100, BIDS, ASKS);
        ob.extend(bad);
        ob.extend(snap_rows(h0 + 5 * NS_PER_SEC, 500, BIDS, ASKS));
        write_orderbook_parquet(&path(12), &ob);
        write_orderbook_parquet(&path(13), &snap_rows(h0 + NS_PER_HOUR, 500, BIDS, ASKS));
        let summary = run_local(&src, &out, h0, h0 + 30 * NS_PER_SEC)
            .await
            .unwrap();
        assert_eq!(summary.crossed_books, crossed_books, "{label}");
        assert_eq!(summary.outages, 1, "{label}");
        assert_eq!(summary.total_outage_ns, 3 * NS_PER_SEC, "{label}");
        assert_eq!(summary.snapshots_written, 3, "{label}");
    }
}

/// Several extra snapshots in a row are all ignored, whether the book continues
/// with an update, the next hour's opening snapshot, or after more of them in
/// that hour. Ones after a real reconnect are checked against the new book.
#[tokio::test]
async fn legacy_extra_snapshots_in_a_row_are_ignored() {
    let h0 = hour_ns(2026, 10, 4, 12);
    let h1 = h0 + NS_PER_HOUR;
    for case in [shared_case("bybit"), shared_case("lighter")] {
        let step = if case.bybit_mode { 1 } else { 5 };
        let snapshot = |at, id| shared_snap_rows(case.symbol, at, id, BIDS, ASKS);
        let update =
            |at, prev, size| shared_upd_rows(case, at, prev + step, prev, &[("100.0", size)], &[]);
        let good = 100 + step;
        let late = h1 - 5 * NS_PER_SEC;
        // Messages after the first update, the next hour's, and the expected
        // extra snapshots, chain breaks and updates.
        let cases = [
            (
                "update",
                [
                    snapshot(late, 999),
                    snapshot(late + 1, 1999),
                    update(late + 2, good, "7.0"),
                ]
                .concat(),
                snapshot(h1, good + step),
                (2, 0, 2),
            ),
            (
                "next_hour",
                [snapshot(late, 999), snapshot(late + 1, 1999)].concat(),
                [snapshot(h1, good), update(h1 + 1, good, "7.0")].concat(),
                (2, 0, 2),
            ),
            (
                "both_hours",
                snapshot(late, 999),
                [snapshot(h1, 1999), update(h1 + 1, good, "7.0")].concat(),
                (2, 0, 2),
            ),
            (
                "reconnect",
                [
                    snapshot(late, 500),
                    snapshot(late + 1, 999),
                    update(late + 2, 500, "7.0"),
                ]
                .concat(),
                snapshot(h1, 500 + step),
                (1, 1, 2),
            ),
        ];
        for (label, rest, next_hour, (extra, breaks, updates)) in cases {
            let label = format!("{} {label}", case.spec.chd_exchange);
            let tmp = TempDir::new(&label.replace(' ', "_"));
            let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
            let path = |hour| shared_parquet_path_on(&src, case, "2026-10-04", hour, "orderbook");
            let mut ob = snapshot(h0, 100);
            ob.extend(update(h1 - 10 * NS_PER_SEC, 100, "6.0"));
            ob.extend(rest);
            write_orderbook_parquet(&path(12), &ob);
            write_orderbook_parquet(&path(13), &next_hour);
            let last = if label.ends_with("reconnect") {
                500 + step
            } else {
                good + step
            };
            write_orderbook_parquet(&path(14), &snapshot(h1 + NS_PER_HOUR, last));
            let summary =
                run_local_shared(&src, &out, case.spec, case.symbol, h0, h1 + 30 * NS_PER_SEC)
                    .await
                    .unwrap();
            assert_eq!(summary.extra_snapshots_ignored, extra, "{label}");
            assert_eq!(summary.chain_breaks, breaks, "{label}");
            assert_eq!(summary.outages, breaks, "{label}");
            assert_eq!(summary.l2_updates_written, updates, "{label}");
        }
    }
}

/// An hour can hold nothing but extra snapshots. It is not a missing hour, and
/// extra snapshots that open the hour after it are ignored too.
#[tokio::test]
async fn legacy_hour_of_only_extra_snapshots_keeps_the_book() {
    let h0 = hour_ns(2026, 10, 4, 12);
    let (h1, h2) = (h0 + NS_PER_HOUR, h0 + 2 * NS_PER_HOUR);
    for case in [shared_case("bybit"), shared_case("lighter")] {
        let step = if case.bybit_mode { 1 } else { 5 };
        let snapshot = |at, id| shared_snap_rows(case.symbol, at, id, BIDS, ASKS);
        let update =
            |at, prev, size| shared_upd_rows(case, at, prev + step, prev, &[("100.0", size)], &[]);
        let good = 100 + step;
        for (label, third_hour, extra) in [
            (
                "same_book",
                [snapshot(h2, good), update(h2 + 1, good, "7.0")].concat(),
                2,
            ),
            (
                "extra",
                [snapshot(h2, 2999), update(h2 + 1, good, "7.0")].concat(),
                3,
            ),
        ] {
            // The range ends in the third hour, then right before the second.
            for (end, extra, updates) in [(h2 + 30 * NS_PER_SEC, extra, 2), (h1, 0, 1)] {
                let label = format!("{} {label} {updates}", case.spec.chd_exchange);
                let tmp = TempDir::new(&label.replace(' ', "_"));
                let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
                let path =
                    |hour| shared_parquet_path_on(&src, case, "2026-10-04", hour, "orderbook");
                let first = [snapshot(h0, 100), update(h1 - 10 * NS_PER_SEC, 100, "6.0")].concat();
                write_orderbook_parquet(&path(12), &first);
                write_orderbook_parquet(
                    &path(13),
                    &[snapshot(h1, 999), snapshot(h1 + 1, 1999)].concat(),
                );
                write_orderbook_parquet(&path(14), &third_hour);
                write_orderbook_parquet(&path(15), &snapshot(h2 + NS_PER_HOUR, good + step));
                let summary = run_local_shared(&src, &out, case.spec, case.symbol, h0, end)
                    .await
                    .unwrap();
                assert_eq!((summary.outages, summary.chain_breaks), (0, 0), "{label}");
                assert_eq!(summary.extra_snapshots_ignored, extra, "{label}");
                assert_eq!(summary.l2_updates_written, updates, "{label}");
            }
        }
    }
}

/// CryptoHFTData sorts trades by trade time, so a trade recovered after a
/// reconnect is listed before trades that arrived first. All of them are
/// written in the order they arrived, even into the next hour, and whether the
/// range is imported at once or split at that hour.
#[tokio::test]
async fn late_trades_do_not_hold_back_newer_ones() {
    let h0 = hour_ns(2026, 12, 20, 12);
    let h1 = h0 + NS_PER_HOUR;
    let trades = |symbol, rows: &[(i64, i64, i64)]| -> Vec<_> {
        rows.iter()
            .map(|&(trade_id, traded, received)| SyntheticTradeRow {
                received_time: received,
                event_time: traded / NS_PER_MS,
                trade_time: traded / NS_PER_MS,
                symbol,
                trade_id,
                price: "100.5".to_owned(),
                quantity: "1.0".to_owned(),
                is_buyer_maker: false,
                order_type: "MARKET",
            })
            .collect()
    };
    let end = h1 + 30 * NS_PER_SEC;
    let sec = NS_PER_SEC;
    // (ID, trade time, receive time): trade 1 arrives after 2 and 3, and
    // trade 4 arrives in the next hour, after trade 5.
    let first = [
        (1, h0 + sec, h0 + 21 * sec),
        (2, h0 + 2 * sec, h0 + 2 * sec),
        (3, h0 + 3 * sec, h0 + 3 * sec),
        (4, h1 - 5 * sec, h1 + 9 * sec),
    ];
    let second = [(5, h1 + sec, h1 + sec), (6, h1 + 10 * sec, h1 + 10 * sec)];
    let received = |out: PathBuf, instrument: &str| -> Vec<i64> {
        HistoricalMarketDataReader::new(Some(out))
            .unwrap()
            .load_packets(&InstrumentId::new(instrument), h0 as u64, end as u64)
            .unwrap()
            .iter()
            .flat_map(|packet| packet.updates())
            .filter(|update| matches!(update.payload, MarketDataUpdatePayload::PublicTrade(_)))
            .map(|update| (update.header.timestamp_ns as i64 - h0) / NS_PER_SEC)
            .collect()
    };
    let expected = [2, 3, 21, 3601, 3609, 3610];

    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("late_trades_{}", case.spec.chd_exchange));
        let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
        for (hour, at, rows) in [
            (12, h0, &first[..]),
            (13, h1, &second[..]),
            (14, h1 + NS_PER_HOUR, &[][..]),
        ] {
            write_orderbook_parquet(
                &shared_parquet_path(&src, case, hour, "orderbook"),
                &shared_snap_rows(case.symbol, at, 100, BIDS, ASKS),
            );
            write_trades_parquet(
                &shared_parquet_path(&src, case, hour, "trades"),
                &trades(case.symbol, rows),
            );
        }
        let split = tmp.path().join("split");
        for (out, start, end) in [(&out, h0, end), (&split, h0, h1), (&split, h1, end)] {
            run_local_shared(&src, out, case.spec, case.symbol, start, end)
                .await
                .unwrap();
        }
        for out in [out, split] {
            assert_eq!(
                received(out, case.instrument),
                expected,
                "{}",
                case.spec.chd_exchange
            );
        }
    }

    let tmp = TempDir::new("late_trades_aster");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    for (hour, at, rows) in [
        (12, h0, &first[..]),
        (13, h1, &second[..]),
        (14, h1 + NS_PER_HOUR, &[][..]),
    ] {
        let path = |kind| {
            src.join(format!(
                "aster_futures/2026-12-20/{hour}/TESTUSDT_{kind}.parquet"
            ))
        };
        write_orderbook_parquet(&path("orderbook"), &snap_rows(at, 100, BIDS, ASKS));
        write_trades_parquet(&path("trades"), &trades("TESTUSDT", rows));
    }
    let split = tmp.path().join("split");
    for (out, start, end) in [(&out, h0, end), (&split, h0, h1), (&split, h1, end)] {
        run_local(&src, out, start, end).await.unwrap();
    }
    // Aster's book skips a trade whose ID is below the last one, as it does live.
    for out in [out, split] {
        assert_eq!(received(out, "ASTER.TESTUSDTP"), [2, 3, 3601, 3610]);
    }
}

/// Older Lighter files don't say which update each one follows, so a missing
/// update can't be found. They are refused instead of losing most of the book.
#[tokio::test]
async fn lighter_updates_without_previous_ids_are_refused() {
    let case = shared_case("lighter");
    let h0 = hour_ns(2026, 9, 10, 12);
    let tmp = TempDir::new("lighter_no_prev");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    let mut ob = shared_snap_rows(case.symbol, h0, 100, BIDS, ASKS);
    let mut update = shared_upd_rows(case, h0 + NS_PER_SEC, 105, 100, &[("100.0", "6.0")], &[]);
    for row in &mut update {
        row.prev_final_update_id = None;
    }
    ob.extend(update);
    write_orderbook_parquet(
        &shared_parquet_path_on(&src, case, "2026-09-10", 12, "orderbook"),
        &ob,
    );
    let error = run_local_shared(&src, &out, case.spec, case.symbol, h0, h0 + 30 * NS_PER_SEC)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("September 2026"), "{error}");
}

/// A book message listed after one received later gets that one's time, so rows
/// stay in receive order, trades between them included. So does the snapshot
/// that opens the next hour.
#[tokio::test]
async fn book_receive_times_never_go_backward() {
    let h0 = hour_ns(2026, 12, 30, 12);
    let h1 = h0 + NS_PER_HOUR;
    for case in SHARED_CASES {
        let tmp = TempDir::new(&format!("receive_order_{}", case.spec.chd_exchange));
        let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
        let path = |hour, kind| shared_parquet_path_on(&src, case, "2026-12-30", hour, kind);
        let step = if case.bybit_mode { 1 } else { 5 };
        let mut ob = shared_snap_rows(case.symbol, h1 - 40 * NS_PER_SEC, 100, BIDS, ASKS);
        for (i, seconds) in [-30, -10, -12, -8, 2].into_iter().enumerate() {
            let prev = 100 + step * i as i64;
            let size = format!("{}.0", 6 + i);
            ob.extend(shared_upd_rows(
                case,
                h1 + seconds * NS_PER_SEC,
                prev + step,
                prev,
                &[("100.0", &size)],
                &[],
            ));
        }
        let last = 100 + 5 * step;
        write_orderbook_parquet(&path(12, "orderbook"), &ob);
        let opening = |at| shared_snap_rows(case.symbol, at, last, &[("100.0", "10.0")], ASKS);
        write_orderbook_parquet(&path(13, "orderbook"), &opening(h1));
        write_orderbook_parquet(&path(14, "orderbook"), &opening(h1 + NS_PER_HOUR));
        let trade_ns = h1 - 11 * NS_PER_SEC;
        write_trades_parquet(
            &path(12, "trades"),
            &[SyntheticTradeRow {
                received_time: trade_ns,
                event_time: trade_ns / NS_PER_MS,
                trade_time: trade_ns / NS_PER_MS,
                symbol: case.symbol,
                trade_id: 1,
                price: "100.0".to_owned(),
                quantity: "1.0".to_owned(),
                is_buyer_maker: true,
                order_type: "MARKET",
            }],
        );
        let (start, end) = (h1 - 40 * NS_PER_SEC, h1 + 30 * NS_PER_SEC);
        let summary = run_local_shared(&src, &out, case.spec, case.symbol, start, end)
            .await
            .unwrap();
        let label = case.spec.chd_exchange;
        assert_eq!(summary.clamped_book_updates, 2, "{label}");
        assert_eq!((summary.chain_breaks, summary.outages), (0, 0), "{label}");
        let times: Vec<i64> = HistoricalMarketDataReader::new(Some(out))
            .unwrap()
            .load_packets(
                &InstrumentId::new(case.instrument),
                start as u64,
                end as u64,
            )
            .unwrap()
            .iter()
            .map(|packet| (packet.timestamp() as i64 - h1) / NS_PER_SEC)
            .collect();
        // The one at 0 is the minute book image.
        assert_eq!(times, [-40, -30, -11, -10, -8, 0, 2], "{label}");
    }
}

#[tokio::test]
async fn aster_receive_times_never_go_backward() {
    let tmp = TempDir::new("receive_order_aster");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    let h0 = hour_ns(2026, 12, 20, 12);
    let path = |hour| {
        src.join(format!(
            "aster_futures/2026-12-20/{hour}/TESTUSDT_orderbook.parquet"
        ))
    };
    let mut ob = snap_rows(h0, 100, BIDS, ASKS);
    for (i, seconds) in [1, 31, 29, 32].into_iter().enumerate() {
        let prev = 100 + 5 * i as i64;
        let size = format!("{}.0", 6 + i);
        let at = h0 + seconds * NS_PER_SEC;
        ob.extend(upd_rows(
            at,
            prev + 1,
            prev + 5,
            prev,
            &[("100.0", &size)],
            &[],
        ));
    }
    write_orderbook_parquet(&path(12), &ob);
    write_orderbook_parquet(
        &path(13),
        &snap_rows(h0 + NS_PER_HOUR, 120, &[("100.0", "9.0")], ASKS),
    );
    let end = h0 + 50 * NS_PER_SEC;
    let summary = run_local(&src, &out, h0, end).await.unwrap();
    assert_eq!(summary.clamped_book_updates, 1);
    assert_eq!((summary.chain_breaks, summary.outages), (0, 0));
    let times: Vec<i64> = HistoricalMarketDataReader::new(Some(out))
        .unwrap()
        .load_packets(&InstrumentId::new("ASTER.TESTUSDTP"), h0 as u64, end as u64)
        .unwrap()
        .iter()
        .map(|packet| (packet.timestamp() as i64 - h0) / NS_PER_SEC)
        .collect();
    assert_eq!(times, [0, 1, 31, 32]);
}

/// CryptoHFTData's receive times are not our recorder's, in either format.
#[tokio::test]
async fn imports_are_refused_as_our_own_receive_times() {
    let h0 = hour_ns(2026, 12, 20, 12);
    let end = h0 + 30 * NS_PER_SEC;
    let tmp = TempDir::new("own_receive_times");
    let (src, out) = (tmp.path().join("src"), tmp.path().join("archive"));
    for hour in [12, 13] {
        let at = h0 + i64::from(hour - 12) * NS_PER_HOUR;
        write_orderbook_parquet(
            &src.join(format!(
                "aster_futures/2026-12-20/{hour}/TESTUSDT_orderbook.parquet"
            )),
            &snap_rows(at, 100, BIDS, ASKS),
        );
        for case in SHARED_CASES {
            write_orderbook_parquet(
                &shared_parquet_path(&src, case, hour, "orderbook"),
                &shared_snap_rows(case.symbol, at, 100, BIDS, ASKS),
            );
        }
    }
    run_local(&src, &out, h0, end).await.unwrap();
    for case in SHARED_CASES {
        run_local_shared(&src, &out, case.spec, case.symbol, h0, end)
            .await
            .unwrap();
    }
    let reader = HistoricalMarketDataReader::new(Some(out)).unwrap();
    for instrument in SHARED_CASES
        .iter()
        .map(|case| case.instrument)
        .chain(["ASTER.TESTUSDTP"])
    {
        let error = reader
            .check_own_receive_times(&InstrumentId::new(instrument), h0 as u64, end as u64)
            .unwrap_err()
            .to_string();
        assert!(error.to_lowercase().contains("cryptohftdata"), "{error}");
    }
}
