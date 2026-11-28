use crate::connect::*;
use crate::queue::*;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use log::{error, info, trace, warn};
use std::fmt::Debug;
use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

#[derive(Debug)]
pub struct Worker {
    handler: Option<thread::JoinHandle<()>>,
    /// Cleared when the worker thread ends, including by a panic.
    alive: Arc<AtomicBool>,
}

/// Clears the flag when dropped, so that it is cleared even if the thread panics.
struct AliveGuard(Arc<AtomicBool>);

impl Drop for AliveGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Worker {
    pub fn create<A>(
        addr: A,
        conn_settings: ConnectionSettings,
        receiver: Receiver<Message>,
        pending: Arc<AtomicUsize>,
        flush_period: Duration,
        flush_size: usize,
        recovery_settings: RecoverySettings,
    ) -> io::Result<Self>
    where
        A: ToSocketAddrs + Clone + Debug + Send + 'static,
    {
        let mut stream: Stream<A, TcpStream> = Stream::connect(addr, conn_settings)?;
        let alive = Arc::new(AtomicBool::new(true));
        let guard = AliveGuard(alive.clone());
        let thread_builder = thread::Builder::new().name("fluent-worker-pool".to_owned());
        let handler = thread_builder.spawn(move || {
            let _guard = guard;
            start_worker(
                &mut stream,
                receiver,
                &pending,
                flush_period,
                flush_size,
                recovery_settings,
            );
            if let Err(e) = stream.close() {
                warn!("Failed to shutdown the stream: {:?}", e);
            }
        })?;

        Ok(Self {
            handler: Some(handler),
            alive,
        })
    }

    /// Whether the worker thread is still running.
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub fn join_handler(&mut self) {
        if let Some(h) = self.handler.take()
            && let Err(e) = h.join()
        {
            error!("Couldn't join on the associated thread: {:?}", e);
        }
    }
}

pub enum Message {
    Queuing(String, SystemTime, Vec<u8>),
    Terminating(Sender<()>),
}

/// `pending` counts the records sent to the channel and not yet received; the worker
/// decrements it on each record it receives.
fn start_worker<S: WriteRead>(
    stream: S,
    receiver: Receiver<Message>,
    pending: &AtomicUsize,
    flush_period: Duration,
    flush_size: usize,
    recovery_settings: RecoverySettings,
) {
    let mut queue = QueueHandler::new(stream, recovery_settings);
    let mut now = Instant::now();

    loop {
        match receiver.recv_timeout(flush_period) {
            Ok(msg) => {
                if matches!(msg, Message::Queuing(..)) {
                    pending.fetch_sub(1, Ordering::AcqRel);
                }
                match handle_message(msg, &now, flush_period, flush_size, &mut queue) {
                    HandleResult::Queued => (),
                    HandleResult::Flushed => now = Instant::now(),
                    HandleResult::Terminated => break,
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                trace!("Start force flush messages");
                queue.flush(Some(flush_size));
                now = Instant::now();
            }
            Err(RecvTimeoutError::Disconnected) => {
                warn!("Channel disconnected without a terminating message");
                queue.flush_on_shutdown(flush_size);
                log_remaining(&queue);
                break;
            }
        };
    }
}

fn handle_message(
    msg: Message,
    now: &Instant,
    flush_period: Duration,
    flush_size: usize,
    queue: &mut dyn Queue,
) -> HandleResult {
    match msg {
        Message::Queuing(tag, tm, msg) => {
            trace!(
                "Received a queuing message, tag: {}, time: {:?}, size: {}",
                tag,
                tm,
                msg.len()
            );
            queue.push(tag, tm, msg);
            if now.elapsed() >= flush_period {
                trace!("Start flushing messages");
                queue.flush(Some(flush_size));
                trace!("Flushed messages");
                HandleResult::Flushed
            } else {
                HandleResult::Queued
            }
        }
        Message::Terminating(sender) => {
            info!("Received a terminating message");
            queue.flush_on_shutdown(flush_size);
            log_remaining(queue);
            if let Err(e) = sender.send(()) {
                warn!("Failed to notify termination: {:?}", e);
            }
            HandleResult::Terminated
        }
    }
}

fn log_remaining(queue: &dyn Queue) {
    let remaining = queue.len();
    if remaining > 0 {
        error!(
            "Failed to flush on shutdown, {} entries are discarded",
            remaining
        );
    } else {
        info!("Flushed all entries");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connect::ConnectionSettings;
    use crossbeam_channel::{bounded, unbounded};

    #[test]
    fn worker_create_should_return_err_when_the_connection_open_is_failed() {
        let addr = "127.0.0.1:9";
        let settings = ConnectionSettings {
            connect_retry_initial_delay: Duration::new(0, 1),
            connect_retry_max_delay: Duration::new(0, 1),
            connect_retry_timeout: Duration::from_millis(10),
            ..Default::default()
        };
        let (_, receiver) = unbounded();
        let ret = Worker::create(
            addr,
            settings,
            receiver,
            Arc::new(AtomicUsize::new(0)),
            Duration::from_millis(1),
            1,
            RecoverySettings::default(),
        );
        assert!(ret.is_err(), "got: {:?}", ret)
    }

    struct Q;
    impl Queue for Q {
        fn push(&mut self, _tag: String, _tm: SystemTime, _msg: Vec<u8>) {}
        fn flush(&mut self, _size: Option<usize>) {}
        fn flush_on_shutdown(&mut self, _size: usize) {}
        fn len(&self) -> usize {
            0
        }
    }

    #[test]
    fn test_handle_message_queued() {
        let msg = Message::Queuing("tag".into(), SystemTime::now(), vec![1, 2, 4]);
        let now = Instant::now();
        let flush_period = Duration::from_secs(100);
        let flush_size = 2;
        let mut queue = Q;

        assert_eq!(
            handle_message(msg, &now, flush_period, flush_size, &mut queue),
            HandleResult::Queued
        );
    }

    #[test]
    fn test_handle_message_flushed() {
        let now = Instant::now();
        let flush_period = Duration::from_nanos(1);

        assert_eq!(
            handle_message(
                Message::Queuing("tag".into(), SystemTime::now(), vec![1, 2, 4]),
                &(now - flush_period),
                flush_period,
                1,
                &mut Q
            ),
            HandleResult::Flushed
        );
    }

    #[test]
    fn test_handle_message_terminated() {
        let (sender, receiver) = bounded::<()>(1);
        assert_eq!(
            handle_message(
                Message::Terminating(sender),
                &Instant::now(),
                Duration::from_nanos(1),
                1,
                &mut Q
            ),
            HandleResult::Terminated
        );
        receiver.recv_timeout(Duration::from_millis(100)).unwrap();
    }

    struct WR;
    impl WriteRead for WR {
        fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
            Ok(())
        }
    }

    #[test]
    fn test_start_worker_terminate() {
        let (sender, receiver) = unbounded();
        let (sender2, receiver2) = bounded::<()>(1);

        thread::spawn(move || {
            start_worker(
                WR,
                receiver,
                &AtomicUsize::new(0),
                Duration::from_nanos(1),
                1,
                RecoverySettings::default(),
            )
        });
        sender.send(Message::Terminating(sender2)).unwrap();

        receiver2.recv_timeout(Duration::from_millis(100)).unwrap();
    }

    #[test]
    fn test_start_worker_exits_on_disconnect() {
        let (sender, receiver) = unbounded::<Message>();
        let (done_tx, done_rx) = bounded::<()>(1);

        thread::spawn(move || {
            start_worker(
                WR,
                receiver,
                &AtomicUsize::new(0),
                Duration::from_millis(1),
                1,
                RecoverySettings::default(),
            );
            done_tx.send(()).unwrap();
        });
        drop(sender);

        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    }

    #[test]
    fn worker_is_not_alive_after_its_thread_ends() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (sender, receiver) = unbounded();
        let worker = Worker::create(
            addr,
            ConnectionSettings::default(),
            receiver,
            Arc::new(AtomicUsize::new(0)),
            Duration::from_millis(1),
            1,
            RecoverySettings::default(),
        )
        .unwrap();
        assert!(worker.is_alive());

        // Dropping the sender disconnects the channel, so the worker thread ends.
        drop(sender);
        let deadline = Instant::now() + Duration::from_secs(5);
        while worker.is_alive() {
            assert!(Instant::now() < deadline, "the worker thread did not end");
            thread::sleep(Duration::from_millis(5));
        }
    }
}
