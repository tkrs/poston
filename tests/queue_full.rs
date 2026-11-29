//! Checks that `send` returns `ClientError::QueueFull` when the queue limit is reached (the
//! records in the channel to the worker plus those in its queue). Uses a server that
//! accepts connections but never acks, so the worker blocks while waiting for an ack and
//! records pile up. Does not need fluentd.

use poston::{Client, ClientError, RecoveryMode, RecoverySettings, Settings, WorkerPool};
use serde::Serialize;
use std::io::Read;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

#[derive(Serialize)]
struct Rec {
    seq: u32,
}

/// A server that accepts connections and reads everything, but never replies.
struct SilentServer {
    addr: String,
    /// Bytes received so far.
    received: Arc<AtomicUsize>,
}

impl SilentServer {
    fn start() -> SilentServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let received = Arc::new(AtomicUsize::new(0));
        let counter = received.clone();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(mut conn) = conn else { continue };
                let counter = counter.clone();
                thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    while let Ok(n @ 1..) = conn.read(&mut buf) {
                        counter.fetch_add(n, Ordering::SeqCst);
                    }
                });
            }
        });
        SilentServer { addr, received }
    }

    /// Waits until some bytes arrive: the worker has written a chunk and is now waiting
    /// for the ack.
    fn wait_for_data(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.received.load(Ordering::SeqCst) == 0 {
            assert!(
                Instant::now() < deadline,
                "the worker did not send anything"
            );
            thread::sleep(Duration::from_millis(5));
        }
    }
}

fn settings(max_queued_entries: Option<usize>) -> Settings {
    // The worker blocks for up to 3s waiting for an ack that never comes.
    let wait = Duration::from_secs(3);
    let mut recovery = RecoverySettings::new(RecoveryMode::Discard);
    if let Some(n) = max_queued_entries {
        recovery = recovery.with_max_queued_entries(n);
    }
    Settings {
        flush_period: Duration::from_millis(10),
        read_timeout: Duration::from_millis(50),
        read_retry_timeout: wait,
        write_retry_timeout: wait,
        connection_retry_timeout: wait,
        recovery_settings: recovery,
        ..Default::default()
    }
}

fn send(pool: &WorkerPool, seq: u32) -> Result<(), ClientError> {
    pool.send("it.a".to_string(), &Rec { seq }, SystemTime::now())
}

#[test]
fn send_returns_queue_full_when_the_queue_limit_is_reached() {
    let server = SilentServer::start();
    let pool = WorkerPool::with_settings(&server.addr, &settings(Some(2))).expect("connect");

    // The worker takes the first record, flushes it, and blocks waiting for the ack. That
    // record still counts as held.
    send(&pool, 0).expect("first send");
    server.wait_for_data();

    // With a limit of 2, one more record fits, and the next is refused.
    send(&pool, 1).expect("2nd record held");
    let err = send(&pool, 2).expect_err("2 records are held");
    assert!(matches!(err, ClientError::QueueFull), "got {:?}", err);

    // Terminating does not wait for the channel to have room.
    pool.terminate().expect("terminate");
}

#[test]
fn send_always_returns_queue_full_with_a_zero_limit() {
    let server = SilentServer::start();
    let pool = WorkerPool::with_settings(&server.addr, &settings(Some(0))).expect("connect");
    for seq in 0..10 {
        let err = send(&pool, seq).expect_err("a zero limit refuses every record");
        assert!(matches!(err, ClientError::QueueFull), "got {:?}", err);
    }
    pool.terminate().expect("terminate");
}

#[test]
fn send_after_terminate_returns_terminated() {
    let server = SilentServer::start();
    let pool = WorkerPool::with_settings(&server.addr, &settings(None)).expect("connect");
    pool.terminate().expect("terminate");
    let err = send(&pool, 0).expect_err("terminated");
    assert!(matches!(err, ClientError::Terminated), "got {:?}", err);
}

#[test]
fn a_terminate_after_the_first_has_finished_returns_the_same_outcome() {
    let server = SilentServer::start();
    let pool = WorkerPool::with_settings(&server.addr, &settings(None)).expect("connect");
    pool.terminate().expect("first terminate");
    pool.terminate().expect("second terminate");
}

#[test]
fn send_does_not_fail_without_a_queue_limit() {
    let server = SilentServer::start();
    let pool = WorkerPool::with_settings(&server.addr, &settings(None)).expect("connect");
    send(&pool, 0).expect("first send");
    server.wait_for_data();
    for seq in 1..100 {
        send(&pool, seq).expect("an unbounded channel never fills up");
    }
    pool.terminate().expect("terminate");
}

#[test]
fn a_second_terminate_waits_for_the_first_to_finish() {
    let server = SilentServer::start();
    let pool = WorkerPool::with_settings(&server.addr, &settings(None)).expect("connect");
    // Make the worker block waiting for an ack, so the first terminate takes a while.
    send(&pool, 0).expect("first send");
    server.wait_for_data();

    thread::scope(|s| {
        let first = s.spawn(|| pool.terminate());
        thread::sleep(Duration::from_millis(100));
        let start = Instant::now();
        pool.terminate().expect("second terminate");
        // The worker was blocked for up to 3s; the second call waited for it.
        assert!(
            start.elapsed() >= Duration::from_millis(500),
            "returned after {:?}",
            start.elapsed()
        );
        first.join().unwrap().expect("first terminate");
    });
}
