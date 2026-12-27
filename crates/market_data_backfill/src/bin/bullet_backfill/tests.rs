//! Invented-data unit and integration tests for `bullet_backfill`.

use crate::backfill::{
    BackfillConfig, DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS, MAX_DEPTH_PER_SIDE, run_backfill,
};
use crate::client::{
    BulletArchiveClient, BulletArchiveOrigin, MAX_RETRY_AFTER, fetch_capped_bytes,
    parse_retry_after,
};
use apache_avro::Codec;
use monte_core::InstrumentId;
use monte_market_data::replay::HistoricalMarketDataReader;
use parquet::basic::{ConvertedType, DecimalType, LogicalType, Repetition, Type as PhysicalType};
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const US_PER_SEC: i64 = 1_000_000;
const US_PER_HOUR: i64 = 3_600 * US_PER_SEC;
/// 2026-12-20 00:00:00 UTC in microseconds.
const DAY_BASE_US: i64 = 1_797_724_800 * US_PER_SEC;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("monte-bullet-bf-{name}-{nanos}"));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn decimal_bytes(val_scaled: i128) -> FixedLenByteArray {
    FixedLenByteArray::from(val_scaled.to_be_bytes().to_vec())
}

fn write_markets_and_manifest(archive_root: &Path, l2_dates: &[&str], trade_dates: &[&str]) {
    let v1 = archive_root.join("v1");
    fs::create_dir_all(&v1).unwrap();
    fs::write(
        v1.join("markets.json"),
        r#"{
          "version": 1,
          "markets": [
            {"marketId": 1, "symbol": "BTC-USD", "baseAsset": "BTC", "quoteAsset": "USD", "tickSize": "1", "stepSize": "0.0001"}
          ]
        }"#,
    )
    .unwrap();
    let manifest = serde_json::json!({
        "version": 1,
        "datasets": {
            "l2": l2_dates,
            "trades": trade_dates,
        }
    });
    fs::write(
        v1.join("manifest.json"),
        serde_json::to_string(&manifest).unwrap(),
    )
    .unwrap();
}

#[allow(clippy::type_complexity)]
fn write_l2_parquet(path: &Path, rows: &[(i64, &str, u64, &str, &str, f64, f64)]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    Type::primitive_type_builder("ts_event", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::TIMESTAMP_MICROS)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("epoch", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("sequence", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("event_type", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("side", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("price", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("size", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap(),
    );
    let file = File::create(path).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, schema, Arc::new(WriterProperties::builder().build()))
            .unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let ts: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let ep: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.1)).collect();
    let sq: Vec<i64> = rows.iter().map(|r| r.2 as i64).collect();
    let et: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.3)).collect();
    let sd: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.4)).collect();
    let px: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.5 * 1e9).round() as i128))
        .collect();
    let sz: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.6 * 1e9).round() as i128))
        .collect();

    macro_rules! write_col {
        ($ty:ty, $vals:expr) => {{
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<$ty>().write_batch(&$vals, None, None).unwrap();
            col.close().unwrap();
        }};
    }
    write_col!(parquet::data_type::Int64Type, ts);
    write_col!(parquet::data_type::ByteArrayType, ep);
    write_col!(parquet::data_type::Int64Type, sq);
    write_col!(parquet::data_type::ByteArrayType, et);
    write_col!(parquet::data_type::ByteArrayType, sd);
    write_col!(parquet::data_type::FixedLenByteArrayType, px);
    write_col!(parquet::data_type::FixedLenByteArrayType, sz);
    rg.close().unwrap();
    writer.close().unwrap();
}

fn write_trades_parquet(path: &Path, rows: &[(i64, i64, &str, f64, f64, bool)]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    Type::primitive_type_builder("ts_event", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::TIMESTAMP_MICROS)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("trade_id", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("symbol", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_converted_type(ConvertedType::UTF8)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("price", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("size", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_repetition(Repetition::REQUIRED)
                        .with_length(16)
                        .with_precision(38)
                        .with_scale(9)
                        .with_logical_type(Some(LogicalType::Decimal(DecimalType {
                            scale: 9,
                            precision: 38,
                        })))
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("is_buyer_maker", PhysicalType::BOOLEAN)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap(),
    );
    let file = File::create(path).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, schema, Arc::new(WriterProperties::builder().build()))
            .unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let ts: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let tid: Vec<i64> = rows.iter().map(|r| r.1).collect();
    let sym: Vec<ByteArray> = rows.iter().map(|r| ByteArray::from(r.2)).collect();
    let px: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.3 * 1e9).round() as i128))
        .collect();
    let sz: Vec<FixedLenByteArray> = rows
        .iter()
        .map(|r| decimal_bytes((r.4 * 1e9).round() as i128))
        .collect();
    let bm: Vec<bool> = rows.iter().map(|r| r.5).collect();

    macro_rules! write_col {
        ($ty:ty, $vals:expr) => {{
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<$ty>().write_batch(&$vals, None, None).unwrap();
            col.close().unwrap();
        }};
    }
    write_col!(parquet::data_type::Int64Type, ts);
    write_col!(parquet::data_type::Int64Type, tid);
    write_col!(parquet::data_type::ByteArrayType, sym);
    write_col!(parquet::data_type::FixedLenByteArrayType, px);
    write_col!(parquet::data_type::FixedLenByteArrayType, sz);
    write_col!(parquet::data_type::BoolType, bm);
    rg.close().unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn conflates_to_100ms_caps_at_100_levels_and_replays_cleanly() {
    let dir = temp_dir("conflate_top100");
    let archive = dir.join("archive");
    let out_root = dir.join("out");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let mut l2 = Vec::new();
    for i in 0..105 {
        l2.push((
            DAY_BASE_US,
            "ep1",
            1,
            "snapshot",
            "bid",
            1000.0 + i as f64,
            1.0,
        ));
    }
    l2.push((DAY_BASE_US, "ep1", 1, "snapshot", "ask", 1200.0, 2.0));
    l2.push((DAY_BASE_US, "ep1", 1, "snapshot", "ask", 1201.0, 3.0));
    l2.push((DAY_BASE_US + 20_000, "ep1", 2, "delta", "bid", 1105.0, 5.0));
    l2.push((DAY_BASE_US + 60_000, "ep1", 3, "delta", "bid", 1105.0, 4.0));
    l2.push((
        DAY_BASE_US + 9 * US_PER_SEC,
        "ep1",
        4,
        "delta",
        "ask",
        1200.0,
        1.5,
    ));

    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &l2,
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(DAY_BASE_US + 50_000, 9001, "BTC-USD", 1105.0, 1.0, true)],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let cfg = BackfillConfig {
        market_data_root: out_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: DAY_BASE_US * 1_000,
        write_end_ns: (DAY_BASE_US + 15 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: DEFAULT_SYNTHETIC_RECEIVE_DELAY_MS,
        overwrite: false,
    };
    let summary = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(summary.markets_written, 1);
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.l2_updates_written, 1);
    assert_eq!(summary.holes, 0);

    let reader = HistoricalMarketDataReader::new(Some(out_root.clone())).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (DAY_BASE_US * 1_000) as u64,
            ((DAY_BASE_US + 15 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let mut seen_snap_bids = Vec::new();
    let mut seen_trades = 0usize;
    for pkt in &packets {
        for upd in pkt.updates() {
            if let Some(snap) = upd.as_book_snapshot() {
                assert!(snap.bids.len() <= MAX_DEPTH_PER_SIDE);
                seen_snap_bids.push(snap.bids.len());
            }
            if upd.as_trade_update().is_some() {
                seen_trades += 1;
            }
        }
    }
    assert_eq!(seen_trades, 1);
    assert!(seen_snap_bids.iter().all(|&n| n == 100));
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn mid_hour_snapshot_and_hourly_comparison_mark_holes_and_keep_trades() {
    let dir = temp_dir("holes_and_hourly_check");
    let archive = dir.join("archive");
    let out_root = dir.join("out");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);

    let h0 = DAY_BASE_US;
    let h1 = DAY_BASE_US + US_PER_HOUR;
    let l2 = vec![
        // 00:00:00 normal hourly snapshot
        (h0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
        (h0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
        // 00:00:05 delta
        (h0 + 5 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 3.0),
        // 00:01:05 mid-hour snapshot (>1s after hour) -> 60s hole from 00:00:05 to 00:01:05!
        (
            h0 + 65 * US_PER_SEC,
            "ep1",
            10,
            "snapshot",
            "bid",
            102.0,
            4.0,
        ),
        (
            h0 + 65 * US_PER_SEC,
            "ep1",
            10,
            "snapshot",
            "ask",
            103.0,
            4.0,
        ),
        // 01:00:00.050 normal hourly snapshot (<=1s after hour) with a deliberate mismatch (bid 102=5 instead of 4)
        (h1 + 50_000, "ep1", 20, "snapshot", "bid", 102.0, 5.0),
        (h1 + 50_000, "ep1", 20, "snapshot", "ask", 103.0, 4.0),
    ];
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &l2,
    );
    // Trade inside the 60s hole must be kept!
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(h0 + 30 * US_PER_SEC, 42, "BTC-USD", 101.0, 0.5, true)],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let cfg = BackfillConfig {
        market_data_root: out_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: h0 * 1_000,
        write_end_ns: (h1 + 10 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(3600),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let summary = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(summary.holes, 1);
    assert_eq!(summary.hole_total_ns, 60 * 1_000_000_000);
    assert_eq!(summary.trades_written, 1);
    assert_eq!(summary.hourly_snapshots_checked, 1);
    assert_eq!(summary.hourly_snapshot_mismatches, 1);
    assert_eq!(summary.hourly_snapshot_top100_mismatches, 1);

    let reader = HistoricalMarketDataReader::new(Some(out_root.clone())).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (h0 * 1_000) as u64,
            ((h1 + 10 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let empty_snaps = packets
        .iter()
        .flat_map(|p| p.updates())
        .filter(|u| {
            u.as_book_snapshot()
                .is_some_and(|s| s.bids.is_empty() && s.asks.is_empty())
        })
        .count();
    assert_eq!(empty_snaps, 1);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn back_to_back_ranges_across_two_days_match_single_range_without_overwrite() {
    let dir = temp_dir("back_to_back_two_days");
    let archive = dir.join("archive");
    write_markets_and_manifest(
        &archive,
        &["2026-12-20", "2026-12-21"],
        &["2026-12-20", "2026-12-21"],
    );

    let d1_end = DAY_BASE_US + 24 * US_PER_HOUR;
    let a_us = d1_end - 900 * US_PER_SEC; // 23:45:00 Dec 20
    let b_us = d1_end; // 00:00:00 Dec 21 (midnight boundary)
    let c_us = d1_end + 900 * US_PER_SEC; // 00:15:00 Dec 21

    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (
                a_us - 300 * US_PER_SEC,
                "ep1",
                1,
                "snapshot",
                "bid",
                100.0,
                1.0,
            ),
            (
                a_us - 300 * US_PER_SEC,
                "ep1",
                1,
                "snapshot",
                "ask",
                101.0,
                1.0,
            ),
            (a_us + 10 * US_PER_SEC, "ep1", 2, "delta", "bid", 100.0, 2.5),
            // Just before midnight: with 106ms delay, recv_ns crosses into Dec 21 [b, c)!
            (b_us - 50_000, "ep1", 3, "delta", "ask", 101.0, 3.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (a_us + 20 * US_PER_SEC, 1, "BTC-USD", 100.0, 0.2, true),
            (b_us - 20_000, 2, "BTC-USD", 101.0, 0.3, false),
        ],
    );
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[
            (b_us + 10_000, "ep1", 4, "snapshot", "bid", 100.0, 2.5),
            (b_us + 10_000, "ep1", 4, "snapshot", "ask", 101.0, 3.0),
            (b_us + 12 * US_PER_SEC, "ep1", 5, "delta", "bid", 100.0, 4.0),
        ],
    );
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-21.parquet"),
        &[(b_us + 15 * US_PER_SEC, 3, "BTC-USD", 100.0, 0.4, true)],
    );

    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let split_root = dir.join("split");
    let whole_root = dir.join("whole");

    // Import [a, b) then [b, c) with overwrite=false (no segment collision!).
    let cfg_ab = BackfillConfig {
        market_data_root: split_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: a_us * 1_000,
        write_end_ns: b_us * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 106,
        overwrite: false,
    };
    let cfg_bc = BackfillConfig {
        write_start_ns: b_us * 1_000,
        write_end_ns: c_us * 1_000,
        ..cfg_ab.clone()
    };
    let cfg_ac = BackfillConfig {
        market_data_root: whole_root.clone(),
        write_start_ns: a_us * 1_000,
        write_end_ns: c_us * 1_000,
        ..cfg_ab.clone()
    };

    run_backfill(&mut client, &cfg_ab).await.unwrap();
    run_backfill(&mut client, &cfg_bc).await.unwrap();
    run_backfill(&mut client, &cfg_ac).await.unwrap();

    let inst = InstrumentId::from("BULLET.BTCUSDCP");
    let p_split = HistoricalMarketDataReader::new(Some(split_root))
        .unwrap()
        .load_packets(&inst, (a_us * 1_000) as u64, (c_us * 1_000) as u64)
        .unwrap();
    let p_whole = HistoricalMarketDataReader::new(Some(whole_root))
        .unwrap()
        .load_packets(&inst, (a_us * 1_000) as u64, (c_us * 1_000) as u64)
        .unwrap();
    assert_eq!(
        p_split, p_whole,
        "split [a,b)+[b,c) must replay identically to [a,c)"
    );
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn missing_trades_while_l2_exists_errors_using_manifest() {
    let dir = temp_dir("missing_trades_manifest");
    let archive = dir.join("archive");
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[
            (DAY_BASE_US, "ep1", 1, "snapshot", "bid", 100.0, 1.0),
            (DAY_BASE_US, "ep1", 1, "snapshot", "ask", 101.0, 1.0),
        ],
    );

    // 1. Not listed in manifest -> "not published yet"
    write_markets_and_manifest(&archive, &["2026-12-20"], &[]);
    let mut client =
        BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone())).unwrap();
    let cfg = BackfillConfig {
        market_data_root: dir.join("out1"),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: DAY_BASE_US * 1_000,
        write_end_ns: (DAY_BASE_US + 60 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let err1 = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(
        format!("{err1:#}").contains("not published yet"),
        "got: {err1:#}"
    );

    // 2. Listed in manifest -> "missing"
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    let err2 = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(format!("{err2:#}").contains("is missing"), "got: {err2:#}");
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn rejects_wrong_symbol_in_trades_and_enforces_http_caps() {
    let dir = temp_dir("wrong_sym_and_caps");
    let archive = dir.join("archive");
    write_markets_and_manifest(&archive, &["2026-12-20"], &["2026-12-20"]);
    write_trades_parquet(
        &archive.join("v1/trades/symbol=BTC-USD/date=2026-12-20.parquet"),
        &[(DAY_BASE_US + 1_000, 1, "SOL-USD", 100.0, 1.0, false)],
    );
    let mut client = BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive)).unwrap();
    let cfg = BackfillConfig {
        market_data_root: dir.join("out"),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: DAY_BASE_US * 1_000,
        write_end_ns: (DAY_BASE_US + 60 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let err = run_backfill(&mut client, &cfg).await.unwrap_err();
    assert!(format!("{err:#}").contains("SOL-USD"), "got: {err:#}");

    let ok_val = reqwest::header::HeaderValue::from_static("60");
    assert_eq!(
        parse_retry_after(Some(&ok_val)).unwrap(),
        Some(Duration::from_secs(60))
    );
    let big_val = reqwest::header::HeaderValue::from_static("9999");
    assert!(parse_retry_after(Some(&big_val)).is_err());
    assert_eq!(MAX_RETRY_AFTER, Duration::from_secs(300));

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    async fn serve(raw: &'static [u8]) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let h = tokio::spawn(async move {
            if let Ok((mut s, _)) = listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = s.read(&mut buf).await;
                let _ = s.write_all(raw).await;
                let _ = s.shutdown().await;
            }
        });
        (format!("http://{addr}/v1/markets.json"), h)
    }
    let http = reqwest::Client::new();
    let (u1, h1) =
        serve(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n").await;
    assert!(fetch_capped_bytes(&http, &u1, 32).await.is_err());
    h1.await.unwrap();

    let (u2, h2) = serve(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n28\r\n0123456789012345678901234567890123456789\r\n0\r\n\r\n",
    )
    .await;
    assert!(fetch_capped_bytes(&http, &u2, 32).await.is_err());
    h2.await.unwrap();

    fs::remove_dir_all(dir).unwrap();
}
