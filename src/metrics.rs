use std::sync::atomic::{AtomicU64, Ordering};

/// Metrics for the shared broadcast channel used by SSE/WebSocket consumers.
///
/// Tracks how often a consumer fell behind the channel capacity (`Lagged`)
/// and how many messages were skipped as a result, so silent event loss is
/// observable instead of hidden.
#[derive(Debug, Default)]
pub struct BroadcastMetrics {
    lagged_receivers: AtomicU64,
    dropped_messages: AtomicU64,
}

impl BroadcastMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that a receiver observed `RecvError::Lagged(n)`.
    pub fn record_lagged(&self, missed: u64) {
        self.lagged_receivers.fetch_add(1, Ordering::Relaxed);
        self.dropped_messages.fetch_add(missed, Ordering::Relaxed);
    }

    /// Number of times a consumer lagged behind the broadcast channel.
    pub fn lagged_receivers(&self) -> u64 {
        self.lagged_receivers.load(Ordering::Relaxed)
    }

    /// Total number of messages skipped due to lagging consumers.
    pub fn dropped_messages(&self) -> u64 {
        self.dropped_messages.load(Ordering::Relaxed)
    }
}
