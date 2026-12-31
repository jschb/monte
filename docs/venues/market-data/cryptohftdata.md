# CryptoHFTData Backfill

Use [CryptoHFTData](https://www.cryptohftdata.com/) to download free historical
USDT perpetual futures market data for **Aster**, **Binance**, **Bybit**,
**OKX**, and **Bitget**, and USDC perpetuals for **Lighter**, and replay it
through Monte's existing readers without a new schema.

| CryptoHFTData `exchange` | Symbol format | Monte instrument | Archive path under `MARKET_DATA_ROOT` | Continuity rule | Snapshot |
| --- | --- | --- | --- | --- | --- |
| `aster_futures` | `<BASE>USDT` | `ASTER.<BASE>USDTP` | `aster/events/<SYMBOL>/` | `prev_final_update_id == prev` | 500 levels/side on reconnect; ~1,000–2,170 total hourly |
| `binance_futures` | `<BASE>USDT` | `BINANCE.<BASE>USDTP` | `cryptohftdata/binance-futures/events/<SYMBOL>/` | `prev_final_update_id == prev` | Varies; may include scattered far prices |
| `bybit` | `<BASE>USDT` | `BYBIT.<BASE>USDTP` | `cryptohftdata/bybit/events/<SYMBOL>/` | `final_update_id == prev + 1` | Up to 10,000 levels/side since December 27, 2026; 50 before |
| `okx_futures` | `<BASE>-USDT-SWAP` | `OKX.<BASE>USDTP` | `cryptohftdata/okex-swap/events/<SYMBOL>/` | `prev_final_update_id == prev` | Up to 400 levels/side |
| `bitget_futures` | `<BASE>USDT` | `BITGET.<BASE>USDTP` | `cryptohftdata/bitget-futures/events/<SYMBOL>/` | `prev_final_update_id == prev` | Up to 1,000 levels/side since December 29, 2026; 200 before |
| `lighter` | `<BASE>` | `LIGHTER.<BASE>USDCP` | `cryptohftdata/lighter/events/<SYMBOL>/` | `prev_final_update_id == prev` | Whole book |

- **Aster** is written in Monte's native Aster format
  ([`aster_market_event.avsc`](../../../crates/market_data/schemas/aster_market_event.avsc))
  (data available from midday UTC on September 29, 2025).
- **Binance, Bybit, OKX, Bitget, and Lighter** are written in Monte's shared
  format ([`tardis_market_event.avsc`](../../../crates/market_data/schemas/tardis_market_event.avsc))
  under `cryptohftdata/<monte_exchange>/events/<SYMBOL>/`, and replayed by the
  existing shared reader (`crates/market_data/src/replay/tardis.rs`).
- Store all CryptoHFTData files in a **separate archive** (suggested colo name:
  `chft`, analogous to `trds` for [Tardis](tardis.md)). Never mix CryptoHFTData
  files with live recordings or Tardis files in the same archive root; replay
  stops with an error if both `tardis/` and `cryptohftdata/` exist for the same
  market in one root. Automatic replay fallback (`fallback_colos`) is not
  supported for CryptoHFTData (`trds` only).

::: warning License and redistribution
CryptoHFTData allows personal and internal company use only. Its
[Terms of Service](https://www.cryptohftdata.com/terms) forbid sharing,
republishing, or redistributing the data, with no exception for small samples.
Each user must download their own files; Monte provides only the importer.
Never commit CryptoHFTData files or excerpts to git, fixtures, docs, or PRs.
:::

## What This Data Is Good For — and What It Isn't

CryptoHFTData is useful for mid-price, spread, and trade-flow research,
multi-venue signal prototyping, and coarse backtests when live or Tardis
archives are unavailable. Keep original receive timestamps as recorded —
`cryptohftdata_backfill` does not reorder them (aside from the narrow
post-reconnect clamping rule below).

**Do not rely on CryptoHFTData archives for:**

1. **Exact queue position:** CryptoHFTData's collector sits about 120 ms from
   the Tokyo matching engines (~117–136 ms median book delay) and receives
   trades and books over separate connections. By receive time, the book update
   arrived before its matching trade in 3.4%–4.6% of matched Aster trades,
   6%–35% of matched Binance/Bybit/OKX/Bitget trades (highest on Bybit), and
   15.4% of matched Lighter SOL trades on Dec 23 (17.5% on DOGE). These files
   also had no best bid/ask updates between depth updates; newer ones do, see
   [Best bid/ask updates](#best-bid-and-ask-updates).
2. **Comparing arrival times with recordings made elsewhere:** Receive
   timestamps (`receivedTimestampNs`) reflect CryptoHFTData's collector
   location in Europe. Data reaches it about 120 ms after it reaches Tokyo, and
   those receive timestamps cannot be compared with Tokyo or US recordings for
   cross-venue lead–lag studies.
3. **Fast reactions:** Because events arrive about 120 ms after they reach the
   Tokyo matching engines, a strategy reacting to these timestamps is about
   120 ms behind colocated participants. Archives are not suitable for studying
   colocated or sub-120 ms reactions, and simulated orders run on receive time
   inherit that delay.
4. **Depth beyond what each snapshot covers:** Each exchange's snapshot depth
   is bounded (400 levels/side on OKX, 1,000 on Bitget, and less on Bitget and
   Bybit in files from before the [December 2026 change](#best-bid-and-ask-updates)).
   Binance and Aster snapshots vary and include scattered far prices, leaving
   Aster `BTCUSDT` complete only to roughly 140 bps from mid on Dec 23; see
   [Depth Far from the Price](#depth-far-from-the-price). Signals or strategies
   that depend on deeper book levels should not rely on CryptoHFTData archives.

## How CryptoHFTData Differs from Monte's Live Aster Recorder

Keep original receive timestamps as recorded — `cryptohftdata_backfill` does
not reorder or "correct" them, with one narrow monotonicity exception noted
below. Account for three differences when researching with CryptoHFTData
archives:

1. **Faster depth feed (`@depth@0ms` vs. `@depth@100ms`):** CryptoHFTData
   recorded Aster's `@depth@0ms` stream, whereas Monte's live Aster recorder
   subscribes to `@depth@100ms`. The reconstructed books agree at shared update
   IDs near the best price, but CryptoHFTData contains more intermediate updates
   between 100 ms ticks. Its snapshots are also shallower; see
   [Depth far from the price](#depth-far-from-the-price).
2. **Different recording location (Europe):** CryptoHFTData recorded Aster from
   Europe. Its receive timestamps (`receivedTimestampNs`) cannot be compared
   with a Tokyo recording; do not use CryptoHFTData archives for cross-venue
   lead–lag studies against recordings from another location.
3. **Trades and books arrived over separate connections:** By receive time, the
   book update arrived before the matching trade print in 3.4% to 4.6% of
   matched trades, compared with 0.1% by exchange timestamp. Monte's own
   recordings also show trades first on most but not all matches; see
   [Trades and book alignment](aster.md#trades-and-book-alignment). Do not read
   the arrival order as Aster's matching-engine behavior.

**Post-reconnect timestamp clamping:** After a collector reconnect, CryptoHFTData
occasionally writes the first depth update(s) following a new snapshot with a
`received_time` earlier than the snapshot's `received_time` (for example,
`197 ms` earlier at `01:18:14 UTC` on `2026-12-23`, occurring after 3 of 6
reconnects that day). `cryptohftdata_backfill` never writes a book update with a
`receivedTimestampNs` earlier than the snapshot it follows: it clamps those
updates' `receivedTimestampNs` to the snapshot's `receivedTimestampNs` and
reports the count as `clamped_book_updates`.

## Depth Far from the Price

The book is reliable near the current price, but can be missing levels far from
it. Be careful with Signals that add up size over many levels.

After each reconnect, CryptoHFTData starts from a snapshot of the best 500
levels per side. On 2026-12-23 that reached about 150 to 180 basis points
(hundredths of a percent) from the mid price on `BTCUSDT`. After that it records
updates at every price. A level that was outside the snapshot stays missing until
its size changes. The snapshot at the start of each hourly file doesn't add the
missing levels: in the `BTCUSDT` files checked, it was a copy of CryptoHFTData's
own book.

For example, suppose the snapshot reaches down to 46,300 and the price falls to
46,200. A bid placed at 46,250 before the snapshot, and unchanged since, is not in
the book.

The importer accepts this and keeps the book, because levels usually change as
the price gets close to them. It applies updates at any price, including beyond
the snapshot, and clears the book only if a side is empty or the best bid and ask
cross. It does not report when the price has left the snapshot's range.

One measurement supports this for `BTCUSDT`. Before the 20:41 UTC reconnect on
2026-12-23, the last reconnect snapshot reached only 45 basis points above the
mid price. Within 100 basis points, the book had 310 ask levels against 394 in the
new snapshot, but only 3% less total value. No reconnect that day happened while
the price was outside the range, so that case is not measured.

## Best Bid and Ask Updates

Since late December 2026, CryptoHFTData merges each venue's fast best bid/ask
stream into the order book files, as `update` rows in the same update chain.
Earlier files hold depth updates only. The importer reads both kinds the same
way.

Each collector restarted with the new format. In the `SOL` files checked, the
book has a gap of up to two and a half minutes at that point, reported as an
outage:

| Venue | New format from (UTC) | Snapshot depth per side |
| --- | --- | --- |
| Bybit | 2026-12-27 17:01 | 50 levels before, up to 10,000 after |
| OKX | 2026-12-29 20:30 | 400 levels |
| Lighter | 2026-12-29 21:29 | Whole book |
| Bitget | 2026-12-29 22:29 | 200 levels before, 1,000 after |
| Binance | 2026-12-29 23:31 | Varies |
| Aster | 2026-12-29 21:29 | Varies |

Other symbols may have switched at slightly different times. Don't compare
results across the change without checking them: in the hours checked, the newer
files have about three times as many book updates on Binance, and seven or more
times as many on Bitget. On Bitget, about 0.2% of updates have a matching time up
to 8 ms before the update they follow.

## Shared-Venue Notes

- **Symbol mapping:** Binance, Bybit, and Bitget accept `<BASE>USDT` and map it
  to `<VENUE>.<BASE>USDTP`; OKX accepts `<BASE>-USDT-SWAP` and maps it to
  `OKX.<BASE>USDTP`; Lighter accepts the bare base symbol `<BASE>` and maps it
  to `LIGHTER.<BASE>USDCP` (USDC perpetual). All mapping is offline with no
  exchange REST calls. Spot names such as `ETH_USDC`, lowercase or malformed
  bases, and Lighter names with a quote suffix are rejected. Like Aster, book
  updates are accepted at any price; the book is cleared only if a side is empty
  or the best bid crosses the best ask, never by an outer-price limit.
- **Binance non-`MARKET` trades:** Every Binance trade whose `order_type` is
  not `MARKET` (including `0`/`0`/`NA` placeholder rows, `RPI`, `ADL`, and
  `INSURANCE_FUND`) is skipped and counted in `non_market_trades_dropped`,
  matching `binance_recorder`.
- **Bybit continuity:** Bybit continuity checks `final_update_id == prev + 1`;
  `last_update_id` is a separate counter and is not used. Its hourly snapshot
  carries both counters; the importer takes the chain ID from `final_update_id`.
- **Lighter continuity and book:** Lighter continuity checks
  `prev_final_update_id == previous final_update_id`; `last_update_id` is a
  different counter and is ignored. Its snapshot is the whole book. In the
  files checked, each hour's opening snapshot continued from the previous
  hour's last update, so hour boundaries join without a gap.
- **Lighter trades:** `liquidation` rows are kept. Zero-price `deleveraging`
  rows are archived too, matching `lighter_recorder`, and replay drops trades
  without a positive price and size. The aggressor side comes from
  `is_buyer_maker` (a maker ask means a buy), as in the live recorder.
- **Empty snapshots (`side = noop`):** CryptoHFTData publishes an empty snapshot
  as one row with `side = noop` and zero price and quantity. The importer clears
  the book and starts an outage until the next real snapshot, just as for any
  other reconnect. A snapshot with only one side, or whose best bid is at
  or above its best ask, also starts an outage and is counted in
  `crossed_books`. Before October 5, 2026, 16:00 UTC, those files left empty
  snapshots out completely, so an old book can stay in place too long.
- **Empty updates (`side = noop`):** An update with no price levels is also one
  `noop` row. It changes no level, but its ID keeps the update chain unbroken.
- **Binance updates older than the snapshot:** Binance snapshots come from a REST
  request, separate from the update stream, so the first updates after one can
  already be included in it. The importer skips updates with a lower ID until one
  links to the snapshot. After that, a lower ID is a chain break.
- **Venue time of book rows:** Book rows use the file's `transaction_time`, when
  the matching engine changed the book, and fall back to `event_time`, when the
  venue sent the message. OKX sends only one time, so its rows always use
  `event_time`. The snapshot that opens an hour has no matching time and keeps
  the time of the last update before it.
- **Late trades:** CryptoHFTData sorts trades by trade time and adds trades it
  recovers after a reconnect, which arrive late. The importer writes trades in
  the order they were received, so a late trade doesn't hold back newer ones. It
  also reads the trade file of the hour before the range, for trades that
  arrived inside it.
  In 19 hours of `SOL` on December 30, only Bybit had any: 2 of its files listed
  a trade received up to 21 seconds after the trades below it. A late trade can
  be far from the current price, so a simulation may fill orders on it that
  would not have filled. The Aster import skips a trade whose ID is below the
  last one, as the live recorder does.
- **OKX contract sizes (`quantity_multiplier`):** CryptoHFTData stores OKX
  perpetual swap order book and trade quantities in **contracts**, and
  `cryptohftdata_backfill` archives them unchanged. Replay automatically scales
  them to base units using `quantity_multiplier` in
  `crates/market_data/config/instrument-metadata.json` (for example,
  `OKX.MONUSDTP` has `quantity_multiplier: 10` so `1` archived contract replays
  as `10` MON; `OKX.SOLUSDTP` has `quantity_multiplier: 1`). Ensure any OKX
  swap you replay has an accurate entry there; see
  [OKX Market Data — Units](okx.md#instruments).
- **OKX sequence resets:** If `final_update_id` moves backward without a new
  snapshot, the importer treats it as an outage and clears the book until the
  next snapshot.

### Files from Before October 5, 2026, 16:00 UTC

CryptoHFTData changed its files at that hour; see their
[data gaps and corrections](https://www.cryptohftdata.com/docs/data-gaps-and-corrections).
Older files need these caveats:

- **Extra snapshots on Bybit and Lighter:** Older Bybit and Lighter files can
  contain snapshots that are not part of the update chain. When the update after
  one or more such snapshots continues from the update before them, or the next
  hour opens with the same book, the importer ignores them, counts them in
  `extra_snapshots_ignored`, and keeps the book. Otherwise the first snapshot is
  treated as a real reconnect (chain break and outage) as usual. This check
  applies only to snapshots received before the cutoff.
- **Lighter book `event_time` was the collector's clock:** Before the cutoff,
  Lighter's book `event_time` was the collector's clock, not Lighter's. Those
  files cannot be used on venue time (including `clock = "venue"` and
  venue-time simulation); receive timestamps remain the collector's receive
  time.
- **Lighter liquidation trades were missing:** Older Lighter files do not
  contain liquidation trades.
- **Lighter files from before CryptoHFTData's September 2026 release are
  refused:** Their updates have no `prev_final_update_id`, so missing updates
  can't be detected. Of the `SOL` files checked, September 24 has none and
  September 28 has them.

## Populate a `chft` Archive

Create a recorded-instruments JSON file naming each perpetual to import:

```json
{
  "instruments": [
    {"exchange": "aster_futures", "symbol": "BTCUSDT"},
    {"exchange": "binance_futures", "symbol": "SOLUSDT"},
    {"exchange": "bybit", "symbol": "SOLUSDT"},
    {"exchange": "okx_futures", "symbol": "SOL-USDT-SWAP"},
    {"exchange": "bitget_futures", "symbol": "SOLUSDT"},
    {"exchange": "lighter", "symbol": "SOL"}
  ]
}
```

Run the standard [backfill workflow](../../operations/data-backfill/README.md#cryptohftdata)
into a dedicated archive root (for example `/data/market_data/chft`):

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=./cryptohftdata-instruments.json \
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange cryptohftdata \
  --start 2026-12-01T00:00:00Z \
  --end 2026-12-01T01:00:00Z \
  --market-data-root /data/market_data/chft \
  --segment-seconds 900
```

Each finalized Avro segment is written to:

```text
MARKET_DATA_ROOT/   # e.g. /data/market_data/chft
  aster/
    events/<SYMBOL>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
  cryptohftdata/
    <binance-futures|bybit|okex-swap|bitget-futures|lighter>/
      events/<SYMBOL>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

Every segment header embeds `data_source = cryptohftdata` alongside
`market_definition` so replay and catalog tools identify the instrument without
extra configuration.

## Gaps, Chain Checks, and Rate Limits

- **Missing files are not proof of a quiet hour:** CryptoHFTData can have
  missing hourly `orderbook` or `trades` files (HTTP 404). Every missing file is
  logged and counted in the summary. Check
  [CryptoHFTData Data Gaps and Corrections](https://www.cryptohftdata.com/docs/data-gaps-and-corrections)
  for known outages.
- **Update chain continuity (Aster):** The importer reuses Aster's `Book` and
  USD-M sequence checks (`pu == previous u`) within and across hour boundaries.
  A sequence break clears the book until the next `snapshot` reseeds it.
  Non-`MARKET` trades (such as liquidations or ADL) are dropped, matching
  `aster_recorder`.
- **Visible book gaps & outage lookahead:** The importer looks ahead in the
  orderbook stream (including across hour boundaries, and peeking at the first
  message of the hour after the requested range without writing from it or
  counting it in file totals). Whenever a reconnect/chain-break snapshot,
  update gap, or missing hourly `orderbook` file follows, it emits an empty
  `Snapshot` invalidation row immediately after the last good update — before
  any 1-minute images during the silence — so an old book is never carried
  forward through an outage. The summary reports `outages` and
  `total_outage_ns`. When a range ends at the newest available hour, the next
  hour's file does not exist yet, so the import records a very short outage at
  the end; re-importing that same range later may need `--overwrite`.
- **Re-running into an existing archive:** Repeated runs produce identical
  segment filenames, decoded Avro metadata, and decoded records, but
  `apache_avro::Writer` serializes Avro header metadata from a `HashMap` whose
  key order can differ across processes. To import the same range again, first
  delete [that run's staging directory](../../operations/data-backfill/README.md),
  because the writer refuses to replace its finished files. Then pass
  `--overwrite` to `backfill.py run` to replace the segments in the archive.
- **Rate limits and caching:** Without an account, CryptoHFTData allows 60 file
  downloads per minute. `cryptohftdata_backfill` defaults to 50 requests/minute,
  honors `Retry-After` on HTTP 429 (capped at 300 s), stops immediately on HTTP
  403/418/451, validates each downloaded Parquet file in a temporary path before
  moving it into the local cache, and never logs or saves temporary signed
  redirect URLs.

## Simulation

- **Aster:** execution simulation is **not supported** on either receive time
  or venue time. See [Aster Market Data — Simulation](aster.md#simulation).
- **Binance, Bybit, OKX, Bitget, and Lighter:** replay through Monte's standard
  `Levels` simulator, subject to the caveats above. Lighter's faster `ticker`
  best bid/ask feed is included only in files from after the
  [December 2026 change](#best-bid-and-ask-updates).
  - **Use `ConstantReceive` (`clock = "receive"`, the default):** because
    CryptoHFTData's collector sits about 120 ms from the exchanges,
    `ConstantVenue` adds that ~120 ms collector transit to every order's
    effective submit/cancel delay. Choose `ConstantReceive` unless you
    specifically want to model a strategy running ~120 ms from the exchanges.
  - **`trades_lead_the_book`:** In files from before the
    [December 2026 change](#best-bid-and-ask-updates), which have no best bid/ask
    updates, trades can arrive ahead of the conflated depth updates even though
    Monte's live-recording defaults leave `trades_lead_the_book` off on Binance
    and Bitget. Setting `trades_lead_the_book: true` helped there and hurt on
    the newer files. This is the change in average mid-price error against the
    next book update, measured at each trade in one hour of `SOLUSDT`
    (14:00 UTC):

    | Venue | December 1 (older files) | December 30 (newer files) |
    | --- | --- | --- |
    | Binance | 11.9% lower | 13.7% higher |
    | Bitget | 17.1% lower | Higher |

    So use `true` for older Binance and Bitget files, and keep the default for
    newer ones. That is one hour of one market; test the setting on your own.
    Bybit and OKX keep `trades_lead_the_book` enabled by default.
  - **Lighter:** We have not measured whether subtracting trades helps. By
    receive time, the batched `order_book` update arrived before its matching
    trade in 15.4% of matched SOL trades on Dec 23 (17.5% on DOGE); in the rest
    the trade arrived first. Those files hold only Lighter's
    `order_book` stream, without its faster `ticker` best bid/ask feed.
  - **Lighter tick size and minimum size:** the shared-format Lighter
    definition does not carry Lighter's tick size or order minimums. Set
    `tick_sizes`, `size_steps`, and `min_order_notionals` in the simulation
    config from Lighter's `orderBooks` metadata (for SOL: tick and size step
    `0.001`, minimum notional `10` USDC, minimum base `0.055` SOL); otherwise
    the simulator falls back to `default_tick_size` and applies no minimum.

## Configuration

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `MARKET_DATA_RECORDED_INSTRUMENTS` | Yes | *(none)* | Path to JSON listing `{"exchange": "...", "symbol": "..."}` entries |
| `MARKET_DATA_SEGMENT_SPOOL` | Yes | *(none)* | Segment spool path, or `none` for local/unregistered runs |
| `WRITE_START_NS` / `WRITE_END_NS` | Yes | *(none)* | Inclusive start and exclusive end in Unix epoch nanoseconds (set by `backfill.py`) |
| `SEGMENT_SECONDS` | No | `900` | UTC-aligned segment window in seconds |
| `AVRO_CODEC` | No | `zstandard` | `zstandard`, `deflate`, or `null` |
| `CRYPTOHFTDATA_API_URL` | No | `https://api.cryptohftdata.com/download` | Download endpoint (also accepts `file:///path` for local files) |
| `CRYPTOHFTDATA_CACHE_DIR` | No | `$XDG_CACHE_HOME/monte/cryptohftdata` | Directory for validated hourly Parquet cache |
| `CRYPTOHFTDATA_RATE_LIMIT_PER_MIN` | No | `50` | Must be `< 60` (unauthenticated API limit is 60/min) |
| `ASTER_REST_URL` | No | `https://fapi.asterdex.com` | Used only for `aster_futures` `exchangeInfo` market definitions |
| `CRYPTOHFTDATA_EXCHANGE_INFO_PATH` | No | *(none)* | Optional local `exchangeInfo` JSON file for offline `aster_futures` runs |
