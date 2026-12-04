//! The events Horizon dispatches, as Laravel Rust events: `Laravel\Horizon\Events`.

/// A queue's jobs would wait longer than its `waits` threshold to run: `LongWaitDetected`.
///
/// The master supervisor checks the wait of every queue its supervisors work once a minute, one
/// machine at a time, and dispatches this event for each queue over its threshold. Listen for it
/// to send a notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongWaitDetected {
    /// The queue connection's name.
    pub connection: String,
    /// The queue's name.
    pub queue: String,
    /// How many seconds the queue's jobs would wait.
    pub seconds: u64,
}
