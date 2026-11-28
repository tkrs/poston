//! Checks that `send` returns `ClientError::QueueFull` when the channel to the worker is
//! full. Uses a server that accepts connections but never acks, so the worker blocks while
//! waiting for an ack and the channel fills up. Does not need fluentd.

use poston::{Client, ClientError, RecoveryMode, RecoverySettings, Settings, WorkerPool};
use serde::Serialize;
use std::io::Read;
use std::net::TcpListener;
use std::thread;
use std::time::{Duration, SystemTime};

#[derive(Serialize)]
struct Rec {
    seq: u32,
}

/// Accepts connections and reads everything, but never replies.
fn silent_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut conn) = conn else { continue };
            thread::spawn(move || {
                let mut buf = [0u8; 4096];
                while matches!(conn.read(&mut buf), Ok(n) if n > 0) {}
            });
        }
    });
    addr
}

fn settings(max_queued_entries: Option<usize>) -> Settings {
    // The worker blocks for up to 1.5s waiting for an ack that never comes.
    let wait = Duration::from_millis(1500);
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
fn send_returns_queue_full_when_the_channel_is_full() {
    let pool = WorkerPool::with_settings(&silent_server(), &settings(Some(2))).expect("connect");

    // The worker takes the first record, flushes it, and blocks waiting for the ack.
    send(&pool, 0).expect("first send");
    thread::sleep(Duration::from_millis(300));

    // Meanwhile the channel holds 2 records, and the 3rd is refused.
    send(&pool, 1).expect("1st record in the channel");
    send(&pool, 2).expect("2nd record in the channel");
    let err = send(&pool, 3).expect_err("the channel is full");
    assert!(matches!(err, ClientError::QueueFull), "got {:?}", err);

    // Terminating does not wait for the channel to have room.
    pool.terminate().expect("terminate");
}

#[test]
fn send_always_returns_queue_full_with_a_zero_limit() {
    let pool = WorkerPool::with_settings(&silent_server(), &settings(Some(0))).expect("connect");
    for seq in 0..10 {
        let err = send(&pool, seq).expect_err("a zero limit refuses every record");
        assert!(matches!(err, ClientError::QueueFull), "got {:?}", err);
    }
    pool.terminate().expect("terminate");
}

#[test]
fn send_after_terminate_returns_terminated() {
    let pool = WorkerPool::with_settings(&silent_server(), &settings(None)).expect("connect");
    pool.terminate().expect("terminate");
    let err = send(&pool, 0).expect_err("terminated");
    assert!(matches!(err, ClientError::Terminated), "got {:?}", err);
}

#[test]
fn send_does_not_fail_without_a_queue_limit() {
    let pool = WorkerPool::with_settings(&silent_server(), &settings(None)).expect("connect");
    send(&pool, 0).expect("first send");
    thread::sleep(Duration::from_millis(300));
    for seq in 1..100 {
        send(&pool, seq).expect("an unbounded channel never fills up");
    }
    pool.terminate().expect("terminate");
}
