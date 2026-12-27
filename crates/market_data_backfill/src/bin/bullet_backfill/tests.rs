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

fn write_markets_json(archive_root: &Path) {
    let path = archive_root.join("v1").join("markets.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        &path,
        r#"{
          "version": 1,
          "markets": [
            {"marketId": 1, "symbol": "BTC-USD", "baseAsset": "BTC", "quoteAsset": "USD", "tickSize": "1", "stepSize": "0.0001"}
          ]
        }"#,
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
    write_markets_json(&archive);

    // Seed with 105 bid levels (1000..1104) and 2 ask levels (1200, 1201).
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
    // Two changes in the same 100ms bucket (20ms and 60ms): new best bid 1105 evicts rank-100 bid 1005.
    l2.push((DAY_BASE_US + 20_000, "ep1", 2, "delta", "bid", 1105.0, 5.0));
    l2.push((DAY_BASE_US + 60_000, "ep1", 3, "delta", "bid", 1105.0, 4.0));
    // Change >= 8s later triggers periodic full snapshot.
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
    assert_eq!(summary.l2_updates_written, 1); // 20ms and 60ms conflated into 1 update
    assert_eq!(summary.snapshots_written, 2); // opening + >= 8s periodic snapshot
    assert_eq!(summary.outages, 0);
    assert_eq!(summary.missing_hours, 0);

    // Replay through Monte's real HistoricalMarketDataReader and verify top-100 cap + eviction.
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
    assert_eq!(seen_snap_bids, vec![100, 100]);

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn missing_hour_records_gap_not_quiet_market_and_empty_range_writes_nothing() {
    let dir = temp_dir("missing_hour_gap");
    let archive = dir.join("archive");
    let out_root = dir.join("out");
    write_markets_json(&archive);

    // Hour 0 has data; Hour 1 is completely missing; Hour 2 resumes with a snapshot.
    let h0 = DAY_BASE_US;
    let h2 = DAY_BASE_US + 2 * US_PER_HOUR;
    let l2 = vec![
        (h0, "ep1", 1, "snapshot", "bid", 100.0, 2.0),
        (h0, "ep1", 1, "snapshot", "ask", 101.0, 2.0),
        (h0 + 1_000_000, "ep1", 2, "delta", "bid", 100.0, 3.0),
        (h2, "ep1", 10, "snapshot", "bid", 102.0, 4.0),
        (h2, "ep1", 10, "snapshot", "ask", 103.0, 4.0),
    ];
    write_l2_parquet(
        &archive.join("v1/l2/symbol=BTC-USD/date=2026-12-20.parquet"),
        &l2,
    );

    let mut client =
        BulletArchiveClient::new(BulletArchiveOrigin::LocalDir(archive.clone())).unwrap();
    let cfg = BackfillConfig {
        market_data_root: out_root.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: h0 * 1_000,
        write_end_ns: (h2 + 60 * US_PER_SEC) * 1_000,
        segment_duration: Duration::from_secs(3600),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let summary = run_backfill(&mut client, &cfg).await.unwrap();
    assert_eq!(summary.missing_hours, 1);
    assert_eq!(summary.outages, 1);

    // Verify replay sees an empty snapshot invalidation marker for hour 1.
    let reader = HistoricalMarketDataReader::new(Some(out_root.clone())).unwrap();
    let packets = reader
        .load_packets(
            &InstrumentId::from("BULLET.BTCUSDCP"),
            (h0 * 1_000) as u64,
            ((h2 + 60 * US_PER_SEC) * 1_000) as u64,
        )
        .unwrap();
    let mut empty_snaps = 0usize;
    for pkt in &packets {
        for upd in pkt.updates() {
            if let Some(snap) = upd.as_book_snapshot() {
                if snap.bids.is_empty() && snap.asks.is_empty() {
                    empty_snaps += 1;
                }
            }
        }
    }
    assert_eq!(empty_snaps, 1);

    // Completely missing day writes NO files.
    let empty_out = dir.join("empty_out");
    let missing_day = DAY_BASE_US + 48 * US_PER_HOUR;
    let empty_cfg = BackfillConfig {
        market_data_root: empty_out.clone(),
        symbols: vec!["BTC-USD".to_owned()],
        write_start_ns: missing_day * 1_000,
        write_end_ns: (missing_day + US_PER_HOUR) * 1_000,
        segment_duration: Duration::from_secs(900),
        codec: Codec::Null,
        synthetic_delay_ms: 100,
        overwrite: false,
    };
    let empty_summary = run_backfill(&mut client, &empty_cfg).await.unwrap();
    assert_eq!(empty_summary.markets_written, 0);
    assert_eq!(empty_summary.segments_written, 0);
    assert!(!empty_out.exists());

    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn rejects_wrong_symbol_in_trades_and_enforces_http_caps() {
    let dir = temp_dir("wrong_sym_and_caps");
    let archive = dir.join("archive");
    write_markets_json(&archive);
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

    // Retry-After cap.
    let ok_val = reqwest::header::HeaderValue::from_static("60");
    assert_eq!(
        parse_retry_after(Some(&ok_val)).unwrap(),
        Some(Duration::from_secs(60))
    );
    let big_val = reqwest::header::HeaderValue::from_static("9999");
    assert!(parse_retry_after(Some(&big_val)).is_err());
    assert_eq!(MAX_RETRY_AFTER, Duration::from_secs(300));

    // HTTP Content-Length + streamed byte cap.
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
