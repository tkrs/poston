use crate::buffer::Buffer;
use crate::connect;
use crate::error::ClientError;
use crate::queue::RecoverySettings;
use crate::worker::{Held, Message, Worker};
use crossbeam_channel::{Sender, bounded, unbounded};
use log::{debug, error, info};
use serde::Serialize;
use std::fmt::Debug;
use std::io;
use std::net::ToSocketAddrs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, SystemTime};

pub trait Client {
    /// Queues a record to be sent to fluentd.
    ///
    /// Records are sent asynchronously by a worker thread, so returning `Ok` does not mean
    /// that the record has been delivered. It may still be discarded later, for example when
    /// sending fails in [`RecoveryMode::Discard`](crate::RecoveryMode::Discard) or when the
    /// worker's queue is full. Such losses are reported only in the logs.
    ///
    /// With [`RecoverySettings::with_max_queued_entries`](crate::RecoverySettings::with_max_queued_entries),
    /// this returns [`ClientError::QueueFull`] without blocking when that many records are
    /// already held (in the channel to the worker and in its queue), and the record is not
    /// queued. After [`Client::terminate`], this
    /// returns [`ClientError::Terminated`].
    fn send<A>(&self, tag: String, a: &A, timestamp: SystemTime) -> Result<(), ClientError>
    where
        A: Serialize;
    fn terminate(&self) -> Result<(), ClientError>;
}

pub struct WorkerPool {
    worker: Worker,
    sender: Sender<Message>,
    /// Records waiting in the channel and in the worker's queue.
    held: Arc<Held>,
    /// Limit of the records held; `send` returns `QueueFull` when it is reached.
    max_held: Option<usize>,
    /// Whether `terminate` was called. `send` holds the read lock from its final check
    /// until the record is in the channel (not while serializing), so that a concurrent
    /// `terminate` cannot put the terminating message ahead of a record that `send`
    /// reports as queued.
    terminated: RwLock<bool>,
    /// A copy of `terminated` for the cheap check before serializing, without the lock.
    terminated_hint: AtomicBool,
    /// The outcome of the first `terminate`, set once it has finished, so that later calls
    /// can wait for it and report the same outcome.
    terminate_done: (Mutex<Option<TerminateOutcome>>, Condvar),
}

impl WorkerPool {
    pub fn create<A>(addr: &A) -> io::Result<Self>
    where
        A: ToSocketAddrs + Clone + Debug + Send + 'static,
    {
        Self::with_settings(addr, &Default::default())
    }
    pub fn with_settings<A>(addr: &A, settings: &Settings) -> io::Result<Self>
    where
        A: ToSocketAddrs + Clone + Debug + Send + 'static,
    {
        // The channel itself is unbounded (a bounded one would allocate its whole capacity
        // up front); the queue limit is enforced on the `held` counts instead.
        let (sender, receiver) = unbounded();
        let held = Arc::new(Held::default());

        info!("Worker creating...");

        let conn_settings = connect::ConnectionSettings {
            connect_retry_initial_delay: settings.connection_retry_initial_delay,
            connect_retry_max_delay: settings.connection_retry_max_delay,
            connect_retry_timeout: settings.connection_retry_timeout,
            write_timeout: settings.write_timeout,
            read_timeout: settings.read_timeout,
            write_retry_initial_delay: settings.write_retry_initial_delay,
            write_retry_max_delay: settings.write_retry_max_delay,
            write_retry_timeout: settings.write_retry_timeout,
            read_retry_initial_delay: settings.read_retry_initial_delay,
            read_retry_max_delay: settings.read_retry_max_delay,
            read_retry_timeout: settings.read_retry_timeout,
        };
        let worker = Worker::create(
            addr.clone(),
            conn_settings,
            receiver,
            held.clone(),
            settings.flush_period,
            settings.max_flush_entries,
            settings.recovery_settings,
        )?;

        Ok(Self {
            worker,
            sender,
            held,
            max_held: settings.recovery_settings.max_queued_entries(),
            terminated: RwLock::new(false),
            terminated_hint: AtomicBool::new(false),
            terminate_done: (Mutex::new(None), Condvar::new()),
        })
    }
}

impl Client for WorkerPool {
    fn send<A>(&self, tag: String, a: &A, timestamp: SystemTime) -> Result<(), ClientError>
    where
        A: Serialize,
    {
        // Cheap checks first, so that a refused record is not serialized.
        if self.is_terminated() {
            debug!("Worker does already closed.");
            return Err(ClientError::Terminated);
        }
        if self.queue_is_full() {
            return Err(self.queue_full_error());
        }

        // Serialize without holding the lock: the caller's `Serialize` code may be slow, or
        // may even call `send` on this pool, which would deadlock with a waiting
        // `terminate`.
        let buf = a.pack().map_err(|e| ClientError::Buffer(Box::new(e)))?;

        let terminated = self.terminated.read().unwrap_or_else(|e| e.into_inner());
        if *terminated {
            return Err(ClientError::Terminated);
        }
        if !self.reserve() {
            return Err(self.queue_full_error());
        }
        self.sender
            .send(Message::Queuing(tag, timestamp, buf))
            .map_err(|_| {
                self.held.pending.fetch_sub(1, Ordering::AcqRel);
                ClientError::SendChannel
            })
    }

    fn terminate(&self) -> Result<(), ClientError> {
        let receiver = {
            let mut terminated = self.terminated.write().unwrap_or_else(|e| e.into_inner());
            if *terminated {
                drop(terminated);
                info!("Worker does already terminated; waiting for it to finish.");
                return self.wait_for_termination().into_result();
            }
            *terminated = true;
            self.terminated_hint.store(true, Ordering::Release);

            info!("Sending terminate message to worker.");
            let (sender, receiver) = bounded::<()>(0);
            if self.sender.send(Message::Terminating(sender)).is_err() {
                self.finish_termination(TerminateOutcome::SendChannel);
                return Err(ClientError::SendChannel);
            }
            receiver
        };
        let outcome = match receiver.recv() {
            Ok(()) => TerminateOutcome::Done,
            Err(_) => TerminateOutcome::ReceiveChannel,
        };
        self.finish_termination(outcome);
        outcome.into_result()
    }
}

impl WorkerPool {
    /// `QueueFull`, or `SendChannel` if the worker has stopped: the counter is decremented
    /// only by the worker, so it would otherwise stay at the limit for good.
    fn queue_full_error(&self) -> ClientError {
        if self.worker.is_alive() {
            ClientError::QueueFull
        } else {
            ClientError::SendChannel
        }
    }

    fn finish_termination(&self, outcome: TerminateOutcome) {
        let (done, cvar) = &self.terminate_done;
        *done.lock().unwrap_or_else(|e| e.into_inner()) = Some(outcome);
        cvar.notify_all();
    }

    /// Waits for the first `terminate` to finish, and returns its outcome.
    fn wait_for_termination(&self) -> TerminateOutcome {
        let (done, cvar) = &self.terminate_done;
        let done = done.lock().unwrap_or_else(|e| e.into_inner());
        let done = cvar
            .wait_while(done, |done| done.is_none())
            .unwrap_or_else(|e| e.into_inner());
        done.unwrap_or(TerminateOutcome::ReceiveChannel)
    }

    fn is_terminated(&self) -> bool {
        self.terminated_hint.load(Ordering::Acquire)
    }

    fn queue_is_full(&self) -> bool {
        self.max_held.is_some_and(|max| self.held.total() >= max)
    }

    /// Reserves room for one record under the queue limit, which covers the records in
    /// the channel (`pending`) and in the worker's queue (`queued`) together. On success,
    /// increments `pending`. Returns false if the limit is reached; `pending` is not
    /// changed then, so a refused send never makes others fail.
    fn reserve(&self) -> bool {
        let pending = &self.held.pending;
        match self.max_held {
            None => {
                pending.fetch_add(1, Ordering::AcqRel);
                true
            }
            Some(max) => {
                let mut n = pending.load(Ordering::Acquire);
                loop {
                    let queued = self.held.queued.load(Ordering::Acquire);
                    if n.saturating_add(queued) >= max {
                        // The worker moves a record from `pending` to `queued` in two steps,
                        // so the two loads may count it twice; check `pending` again.
                        let current = pending.load(Ordering::Acquire);
                        if current < n {
                            n = current;
                            continue;
                        }
                        return false;
                    }
                    match pending.compare_exchange_weak(
                        n,
                        n + 1,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return true,
                        Err(current) => n = current,
                    }
                }
            }
        }
    }
}

/// How the first `terminate` ended.
#[derive(Debug, Clone, Copy)]
enum TerminateOutcome {
    Done,
    SendChannel,
    ReceiveChannel,
}

impl TerminateOutcome {
    fn into_result(self) -> Result<(), ClientError> {
        match self {
            TerminateOutcome::Done => Ok(()),
            TerminateOutcome::SendChannel => Err(ClientError::SendChannel),
            TerminateOutcome::ReceiveChannel => Err(ClientError::ReceiveChannel),
        }
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        if let Err(e) = self.terminate() {
            error!("Failed to terminate worker: {:?}", e);
        }
        let wkr = &mut self.worker;

        info!("Shutting down worker.");

        wkr.join_handler();
    }
}

#[derive(Clone)]
pub struct Settings {
    pub flush_period: Duration,
    pub max_flush_entries: usize,
    pub connection_retry_initial_delay: Duration,
    pub connection_retry_max_delay: Duration,
    /// How long to keep trying to connect, including a reconnect inside a write retry
    /// (see `write_retry_timeout`).
    pub connection_retry_timeout: Duration,
    pub write_timeout: Duration,
    pub read_timeout: Duration,

    pub write_retry_initial_delay: Duration,
    pub write_retry_max_delay: Duration,
    /// How long to keep retrying to write a chunk and read its ack. It is checked only
    /// between attempts, and each attempt may reconnect (up to `connection_retry_timeout`)
    /// and wait for the ack (up to `read_retry_timeout`), so sending one chunk can take
    /// longer than this.
    pub write_retry_timeout: Duration,
    pub read_retry_initial_delay: Duration,
    pub read_retry_max_delay: Duration,
    pub read_retry_timeout: Duration,

    pub recovery_settings: RecoverySettings,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            flush_period: Duration::from_millis(256),
            max_flush_entries: 1024,
            connection_retry_initial_delay: Duration::from_millis(50),
            connection_retry_max_delay: Duration::from_secs(5),
            connection_retry_timeout: Duration::from_secs(60),
            write_retry_initial_delay: Duration::from_millis(5),
            write_retry_max_delay: Duration::from_secs(5),
            write_retry_timeout: Duration::from_secs(30),
            read_retry_initial_delay: Duration::from_millis(5),
            read_retry_max_delay: Duration::from_secs(5),
            read_retry_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(1),
            read_timeout: Duration::from_secs(1),
            recovery_settings: RecoverySettings::default(),
        }
    }
}

#[cfg(test)]
mod test {}
