use crossbeam_channel::{RecvError, SendError};

use crate::{buffer::BufferError, worker::Message};

/// An error returned by [`Client`](crate::Client).
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum ClientError {
    /// The record could not be serialized.
    #[error("buffer error")]
    Buffer(#[from] BufferError),
    /// The worker thread has stopped.
    #[error("send error")]
    SendChannel(#[from] SendError<Message>),
    /// The worker thread stopped before confirming termination.
    #[error("receive error")]
    ReceiveChannel(#[from] RecvError),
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
