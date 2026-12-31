//! Funding payments from `userFundings`.
//!
//! Each subscription starts with a snapshot of recent payments. The first one
//! is from before this session, so none of it counts. A later one, after a
//! reconnect, holds the payments missed while disconnected.

use monte_core::InstrumentId;
use monte_execution::FundingPayment;
use serde_json::Value;
use std::collections::HashSet;

pub(super) struct Funding {
    instrument: InstrumentId,
    coin: String,
    /// Times, in milliseconds, of the payments already handled.
    seen: HashSet<u64>,
    first_snapshot_seen: bool,
}

impl Funding {
    pub(super) fn new(instrument: InstrumentId, coin: String) -> Self {
        Self {
            instrument,
            coin,
            seen: HashSet::new(),
            first_snapshot_seen: false,
        }
    }

    pub(super) fn on_text(&mut self, text: &str) -> Vec<FundingPayment> {
        // Every order update and fill comes through here too.
        if !text.contains("userFundings") {
            return Vec::new();
        }
        serde_json::from_str(text).map_or_else(|_| Vec::new(), |message| self.on_message(&message))
    }

    /// The payments in `message` to report. A row that cannot be read is
    /// logged and left out: funding never stops trading.
    pub(super) fn on_message(&mut self, message: &Value) -> Vec<FundingPayment> {
        if message["channel"] != "userFundings" {
            return Vec::new();
        }
        let data = &message["data"];
        let Some(rows) = data["fundings"].as_array() else {
            eprintln!("Hyperliquid funding without payments, not counted: {message}");
            return Vec::new();
        };
        // Hourly payments leave `isSnapshot` out.
        let history = data["isSnapshot"] == true && !self.first_snapshot_seen;
        self.first_snapshot_seen |= history;
        let mut payments = Vec::new();
        for row in rows {
            let usdc = row["usdc"]
                .as_str()
                .and_then(|usdc| usdc.parse::<f64>().ok())
                .filter(|usdc| usdc.is_finite());
            let (Some(coin), Some(time_ms), Some(usdc)) =
                (row["coin"].as_str(), row["time"].as_u64(), usdc)
            else {
                eprintln!(
                    "Hyperliquid funding without a valid coin, time and usdc, not counted: {row}"
                );
                continue;
            };
            if coin == self.coin && self.seen.insert(time_ms) && !history {
                payments.push(FundingPayment {
                    instrument: self.instrument.clone(),
                    quote: usdc,
                    timestamp: time_ms.saturating_mul(1_000_000),
                });
            }
        }
        payments
    }
}
