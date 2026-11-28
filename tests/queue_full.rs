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

#[test]
fn send_returns_queue_full_when_the_channel_is_full() {
    let addr = silent_server();
    let short = Duration::from_millis(500);
    let settings = Settings {
        flush_period: Duration::from_millis(10),
        read_timeout: Duration::from_millis(50),
        read_retry_timeout: short,
        write_retry_timeout: short,
        connection_retry_timeout: short,
        recovery_settings: RecoverySettings::new(RecoveryMode::Discard).with_max_queued_entries(2),
        ..Default::default()
    };
    let pool = WorkerPool::with_settings(&addr, &settings).expect("connect");

    // The worker takes the first record and then blocks waiting for the ack, so the
    // channel (capacity 2) fills up.
    let mut queue_full = None;
    for seq in 0..20 {
        match pool.send("it.a".to_string(), &Rec { seq }, SystemTime::now()) {
            Ok(()) => thread::sleep(Duration::from_millis(20)),
            Err(e) => {
                queue_full = Some((seq, e));
                break;
            }
        }
    }
    let (seq, err) = queue_full.expect("send should return an error once the channel is full");
    assert!(matches!(err, ClientError::QueueFull), "got {:?}", err);
    assert!(
        seq >= 2,
        "the channel should hold 2 records first, failed at {}",
        seq
    );

    // Terminating still works while the channel is full: it waits for space.
    pool.terminate().expect("terminate");
}

#[test]
fn send_does_not_fail_without_a_queue_limit() {
    let addr = silent_server();
    let short = Duration::from_millis(200);
    let settings = Settings {
        flush_period: Duration::from_millis(10),
        read_timeout: Duration::from_millis(50),
        read_retry_timeout: short,
        write_retry_timeout: short,
        connection_retry_timeout: short,
        ..Default::default()
    };
    let pool = WorkerPool::with_settings(&addr, &settings).expect("connect");
    for seq in 0..100 {
        pool.send("it.a".to_string(), &Rec { seq }, SystemTime::now())
            .expect("an unbounded channel never fills up");
    }
    pool.terminate().expect("terminate");
}
