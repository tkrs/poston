/// An error returned by [`Client`](crate::Client).
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum ClientError {
    /// The record could not be serialized.
    #[error("failed to serialize the record: {0}")]
    Buffer(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The worker thread has stopped, so the record is not queued.
    #[error("the worker has stopped")]
    SendChannel,
    /// The worker thread stopped before confirming termination.
    #[error("the worker stopped before confirming termination")]
    ReceiveChannel,
    /// The queue limit set by
    /// [`RecoverySettings::with_max_queued_entries`](crate::RecoverySettings::with_max_queued_entries)
    /// is reached, so the record is not queued.
    #[error("the queue is full; the record is not queued")]
    QueueFull,
    /// [`Client::terminate`](crate::Client::terminate) was already called, so the record
    /// is not queued.
    #[error("the client is terminated; the record is not queued")]
    Terminated,
}
