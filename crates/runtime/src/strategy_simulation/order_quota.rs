//! What a venue charges for orders beyond the quota that trading earns, as
//! Lighter Premium and Hyperliquid do. The spec gives each venue's rates, and
//! the summary reports the cost apart from `pnl`. It never refuses an order.
use super::summary::SimulationSummary;
use anyhow::{Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_post_trade::{ActionRecord, FillRecord};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// One venue's rates. All of its instruments share one quota.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrderQuotaSpec {
    /// Quota earned per unit of quote traded, maker or taker.
    earned_per_quote: f64,
    /// What one more unit of quota costs, in quote.
    price_quote: f64,
    /// The quota held at the start of the run.
    #[serde(default)]
    starting: f64,
    /// One order in every this many seconds needs no quota.
    #[serde(default)]
    free_every_s: Option<f64>,
    /// Whether a cancel uses quota as a new order or a modify does.
    #[serde(default)]
    count_cancels: bool,
}

pub(crate) type OrderQuotaSpecs = BTreeMap<String, OrderQuotaSpec>;

/// Check every entry's rates, and that its venue is simulated.
pub(crate) fn check_order_quota(
    specs: &OrderQuotaSpecs,
    simulated: &BTreeSet<&InstrumentId>,
) -> Result<()> {
    for (venue, spec) in specs {
        ensure!(
            simulated.iter().any(|id| venue_of(id) == venue),
            "order_quota.{venue}: no instrument of this venue is simulated"
        );
        for (name, value) in [
            ("earned_per_quote", spec.earned_per_quote),
            ("price_quote", spec.price_quote),
            ("starting", spec.starting),
        ] {
            ensure!(
                value.is_finite() && value >= 0.0,
                "order_quota.{venue}.{name} must be finite and not negative, not {value}"
            );
        }
        if let Some(seconds) = spec.free_every_s {
            ensure!(
                seconds.is_finite() && seconds > 0.0,
                "order_quota.{venue}.free_every_s must be positive and finite, not {seconds}"
            );
        }
    }
    Ok(())
}

fn venue_of(instrument: &InstrumentId) -> &str {
    let id = instrument.as_str();
    id.split_once('.').map_or(id, |(venue, _)| venue)
}

/// One venue's quota in a summary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct OrderQuotaSummary {
    /// Requests that used quota.
    pub(crate) used: u64,
    /// Requests that needed none, one every `free_every_s`.
    pub(crate) free: u64,
    /// Quota earned by trading.
    pub(crate) earned: f64,
    /// Quota bought because none was left when a request needed it.
    pub(crate) bought: f64,
    pub(crate) cost_quote: f64,
}

#[derive(Clone, Copy, Debug)]
struct VenueQuota {
    spec: OrderQuotaSpec,
    left: f64,
    last_free: Option<Timestamp>,
    totals: OrderQuotaSummary,
}

impl VenueQuota {
    fn request(&mut self, at: Timestamp) {
        if let Some(seconds) = self.spec.free_every_s {
            let wait = (seconds * 1e9) as Timestamp;
            if (self.last_free).is_none_or(|last| at.saturating_sub(last) >= wait) {
                self.last_free = Some(at);
                self.totals.free += 1;
                return;
            }
        }
        self.totals.used += 1;
        // Quota earned later cannot pay for a request sent now.
        let short = (1.0 - self.left).max(0.0);
        self.totals.bought += short;
        self.left = (self.left - 1.0).max(0.0);
    }

    fn trade(&mut self, quote: f64) {
        let earned = quote * self.spec.earned_per_quote;
        self.totals.earned += earned;
        self.left += earned;
    }
}

/// The quota one case uses at each venue the spec lists.
#[derive(Clone, Debug)]
pub(crate) struct OrderQuotas(BTreeMap<String, VenueQuota>);

impl OrderQuotas {
    /// `None` when the spec lists no venue.
    pub(crate) fn new(specs: &OrderQuotaSpecs) -> Option<Self> {
        let venues = (specs.iter())
            .map(|(venue, &spec)| {
                let quota = VenueQuota {
                    spec,
                    left: spec.starting,
                    last_free: None,
                    totals: OrderQuotaSummary::default(),
                };
                (venue.clone(), quota)
            })
            .collect::<BTreeMap<_, _>>();
        (!venues.is_empty()).then_some(Self(venues))
    }

    pub(crate) fn record_action(&mut self, action: &ActionRecord) {
        let (submits, cancels) = action.action_type.submit_and_cancel_counts();
        self.request(&action.instrument, action.timestamp, submits, cancels);
    }

    /// A modify, one submit and one cancel, is a single request.
    fn request(&mut self, id: &InstrumentId, at: Timestamp, submits: usize, cancels: usize) {
        if let Some(quota) = self.0.get_mut(venue_of(id))
            && (submits > 0 || (cancels > 0 && quota.spec.count_cancels))
        {
            quota.request(at);
        }
    }

    pub(crate) fn record_fill(&mut self, fill: &FillRecord) {
        self.trade(&fill.instrument, fill.price * fill.quantity);
    }

    fn trade(&mut self, id: &InstrumentId, quote: f64) {
        if let Some(quota) = self.0.get_mut(venue_of(id)) {
            quota.trade(quote);
        }
    }

    pub(crate) fn add_to_summary(&self, summary: &mut SimulationSummary) {
        let by_venue = self.by_venue();
        summary.order_quota_quote = Some(by_venue.values().map(|quota| quota.cost_quote).sum());
        summary.order_quota = by_venue;
    }

    fn by_venue(&self) -> BTreeMap<String, OrderQuotaSummary> {
        (self.0.iter())
            .map(|(venue, quota)| {
                let summary = OrderQuotaSummary {
                    cost_quote: quota.totals.bought * quota.spec.price_quote,
                    ..quota.totals
                };
                (venue.clone(), summary)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SECOND: Timestamp = 1_000_000_000;

    fn quotas(spec: serde_json::Value) -> OrderQuotas {
        OrderQuotas::new(&serde_json::from_value(json!({ "LIGHTER": spec })).unwrap()).unwrap()
    }

    fn lighter() -> InstrumentId {
        "LIGHTER.DOGEUSDCP".into()
    }

    #[test]
    fn orders_use_what_trading_earned_and_the_rest_is_bought() {
        let mut quotas = quotas(json!({
            "earned_per_quote": 0.5, "price_quote": 0.01, "starting": 1
        }));
        let id = lighter();
        // The first order uses the starting quota, the second is bought.
        quotas.request(&id, 0, 1, 0);
        quotas.request(&id, 0, 1, 0);
        // $5 earns 2.5, shared by the venue's instruments: two orders, and half
        // of a third.
        quotas.trade(&"LIGHTER.BTCUSDCP".into(), 5.0);
        for _ in 0..3 {
            quotas.request(&id, SECOND, 1, 0);
        }
        // Another venue is not metered.
        quotas.request(&"BYBIT.DOGEUSDTP".into(), SECOND, 1, 0);
        quotas.trade(&"BYBIT.DOGEUSDTP".into(), 1e6);
        // Too late to pay for the orders before it.
        quotas.trade(&id, 100.0);
        let expected = OrderQuotaSummary {
            used: 5,
            free: 0,
            earned: 52.5,
            bought: 1.5,
            cost_quote: 0.015,
        };
        assert_eq!(
            quotas.by_venue(),
            BTreeMap::from([("LIGHTER".into(), expected)])
        );
    }

    #[test]
    fn one_order_in_each_interval_is_free() {
        let mut quotas = quotas(json!({
            "earned_per_quote": 0, "price_quote": 1, "free_every_s": 15
        }));
        for at in [0, 1, 14, 15, 29, 40] {
            quotas.request(&lighter(), at * SECOND, 1, 0);
        }
        let totals = quotas.by_venue()["LIGHTER"];
        assert_eq!((totals.free, totals.used, totals.bought), (3, 3, 3.0));
    }

    #[test]
    fn a_cancel_uses_quota_only_where_the_venue_counts_it() {
        for (count_cancels, expected) in [(false, 2), (true, 3)] {
            let mut quotas = quotas(json!({
                "earned_per_quote": 1, "price_quote": 1, "count_cancels": count_cancels
            }));
            // A submit, a cancel, and a modify, which is one request.
            for (submits, cancels) in [(1, 0), (0, 1), (1, 1)] {
                quotas.request(&lighter(), 0, submits, cancels);
            }
            assert_eq!(quotas.by_venue()["LIGHTER"].used, expected);
        }
    }

    #[test]
    fn bad_specs_are_refused() {
        let error = |venue: &str, spec: serde_json::Value| {
            let specs = serde_json::from_value(json!({ venue: spec })).unwrap();
            check_order_quota(&specs, &BTreeSet::from([&lighter()]))
                .unwrap_err()
                .to_string()
        };
        let good = json!({"earned_per_quote": 1, "price_quote": 0.0005});
        assert!(error("HYPERLIQUID", good).contains("no instrument of this venue"));
        for (field, value) in [
            ("earned_per_quote", -1.0),
            ("price_quote", -1.0),
            ("starting", -1.0),
            ("free_every_s", 0.0),
        ] {
            let mut spec = json!({"earned_per_quote": 1, "price_quote": 0.0005});
            spec[field] = json!(value);
            assert!(error("LIGHTER", spec).contains(&format!("order_quota.LIGHTER.{field}")));
        }
        assert!(OrderQuotas::new(&BTreeMap::new()).is_none());
    }
}
