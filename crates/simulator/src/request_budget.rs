use crate::RequestLimit;
use monte_core::Timestamp;
use std::collections::VecDeque;

/// What is left of a venue's [`RequestLimit`].
#[derive(Clone, Debug)]
pub(crate) struct RequestBudget {
    limit: RequestLimit,
    /// When each request of the current window was taken, oldest first.
    taken: VecDeque<Timestamp>,
}

impl RequestBudget {
    pub(crate) fn new(limit: RequestLimit) -> Self {
        Self {
            limit,
            taken: VecDeque::new(),
        }
    }

    pub(crate) fn limit(&self) -> RequestLimit {
        self.limit
    }

    /// Whether the venue takes a request sent at `now`, using up one if so.
    /// Requests come in time order.
    pub(crate) fn take(&mut self, now: Timestamp) -> bool {
        while self
            .taken
            .front()
            .is_some_and(|&at| now.saturating_sub(at) >= self.limit.window_ns)
        {
            self.taken.pop_front();
        }
        let takes = self.taken.len() < self.limit.max_requests as usize;
        if takes {
            self.taken.push_back(now);
        }
        takes
    }
}
