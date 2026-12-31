use super::OrderBookExchangeSimulator;
use monte_core::Timestamp;
use monte_execution::OrderEvent;

/// A request reaching the venue or a fill there, for venues that charge by
/// how much of each there is.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VenueActivity {
    /// The venue's time, not when we sent the request or heard of the fill.
    pub at: Timestamp,
    pub kind: VenueActivityKind,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VenueActivityKind {
    /// A new order or a modify.
    Order,
    Cancel,
    /// A fill the strategy has received, worth `quote`.
    Fill { quote: f64 },
}

impl OrderBookExchangeSimulator {
    /// Keep every [`VenueActivity`] from here on.
    pub(crate) fn log_activity(&mut self) {
        self.activity.get_or_insert_default();
    }

    /// In the order the strategy sent the requests and received the fills.
    pub(crate) fn activity(&self) -> &[VenueActivity] {
        self.activity.as_deref().unwrap_or_default()
    }

    pub(super) fn record_request(&mut self, at: Timestamp, kind: VenueActivityKind) {
        if let Some(activity) = &mut self.activity {
            activity.push(VenueActivity { at, kind });
        }
    }

    /// `events` must still have the venue's times.
    pub(super) fn record_fills(&mut self, events: &[OrderEvent]) {
        let Some(activity) = &mut self.activity else {
            return;
        };
        for event in events {
            if let OrderEvent::Filled {
                timestamp,
                price,
                quantity,
                ..
            } = event
            {
                let quote = price * quantity;
                activity.push(VenueActivity {
                    at: *timestamp,
                    kind: VenueActivityKind::Fill { quote },
                });
            }
        }
    }
}
