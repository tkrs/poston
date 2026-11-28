//! Cuts the connection to a real fluentd while sending records in Enqueue mode,
//! and checks that the failed chunks are retried and every entry is acknowledged
//! once the connection is back.

mod common;

use common::{CaptureLogger, Proxy, Rec, TAGS};
use log::Level;
use poston::{Client, RecoveryMode, RecoverySettings, Settings, WorkerPool};
use std::thread;
use std::time::{Duration, SystemTime};

const RECORDS: u32 = 750;

#[test]
fn failed_chunks_are_retried_after_an_outage() {
    let Some(addr) = common::fluentd_addr() else {
        return;
    };
    let logger = CaptureLogger::install();
    let proxy = Proxy::start(addr).expect("start proxy");

    // Short retry timeouts so that failures reach the Enqueue retry queue.
    let retry = Duration::from_millis(300);
    let settings = Settings {
        flush_period: Duration::from_millis(10),
        max_flush_entries: 100,
        connection_retry_timeout: retry,
        write_retry_timeout: retry,
        read_retry_timeout: retry,
        // The queue limit also limits the client channel; 10_000 is well above the 750
        // records sent here, so `send` never returns `QueueFull` in this test.
        // A short retry interval, so that the retried chunks are sent well before shutdown
        // instead of depending on the 1s-10s default.
        recovery_settings: RecoverySettings::new(RecoveryMode::Enqueue)
            .with_max_queued_entries(10_000)
            .with_retry_interval(Duration::from_millis(100), Duration::from_millis(500)),
        ..Default::default()
    };
    let pool = WorkerPool::with_settings(&proxy.addr(), &settings).expect("connect to proxy");

    thread::scope(|s| {
        let pool = &pool;
        s.spawn(move || {
            for seq in 0..RECORDS {
                let tag = TAGS[seq as usize % TAGS.len()].to_string();
                pool.send(tag, &Rec { thread: 0, seq }, SystemTime::now())
                    .expect("send");
                thread::sleep(Duration::from_millis(4));
            }
        });

        // Cut the connection for a while in the middle of sending. The outage is much longer
        // than the 300ms retry timeouts, so that chunks reach the retry queue even on a slow
        // runner.
        thread::sleep(Duration::from_millis(500));
        proxy.set_down();
        thread::sleep(Duration::from_millis(1500));
        proxy.set_up();
    });
    // Give the worker time to send the chunks kept for retry before shutting down,
    // so that the result does not depend on a single shutdown flush.
    thread::sleep(Duration::from_secs(3));
    pool.terminate().expect("terminate");

    assert!(
        logger.count(Level::Warn, "will be retried") > 0,
        "the outage should make some chunks go through the retry queue"
    );
    assert_eq!(logger.count(Level::Error, "discarded"), 0);
    assert_eq!(logger.count(Level::Info, "Flushed all entries"), 1);
}
