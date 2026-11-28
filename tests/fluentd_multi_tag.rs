//! Sends records with several tags from several threads to a real fluentd,
//! and checks that every chunk is acknowledged.

mod common;

use common::{CaptureLogger, Rec, TAGS};
use log::Level;
use poston::{Client, RecoveryMode, RecoverySettings, Settings, WorkerPool};
use std::thread;
use std::time::{Duration, SystemTime};

const THREADS: u32 = 4;
const PER_THREAD: u32 = 250;

#[test]
fn every_chunk_with_several_tags_is_acknowledged() {
    let Some(addr) = common::fluentd_addr() else {
        return;
    };
    let logger = CaptureLogger::install();

    let settings = Settings {
        flush_period: Duration::from_millis(10),
        max_flush_entries: 100,
        // Generous timeouts so that a slow ack on a busy CI runner does not fail the test.
        read_timeout: Duration::from_secs(5),
        read_retry_timeout: Duration::from_secs(30),
        recovery_settings: RecoverySettings::new(RecoveryMode::Enqueue),
        ..Default::default()
    };
    let pool = WorkerPool::with_settings(&addr, &settings).expect("connect to fluentd");

    thread::scope(|s| {
        for t in 0..THREADS {
            let pool = &pool;
            s.spawn(move || {
                for seq in 0..PER_THREAD {
                    let tag = TAGS[((t + seq) as usize) % TAGS.len()].to_string();
                    pool.send(tag, &Rec { thread: t, seq }, SystemTime::now())
                        .expect("send");
                    if seq % 50 == 0 {
                        thread::sleep(Duration::from_millis(15));
                    }
                }
            });
        }
    });
    pool.terminate().expect("terminate");

    assert_eq!(logger.count_at_most(Level::Error), 0, "no errors expected");
    assert_eq!(logger.count(Level::Warn, "will be retried"), 0);
    assert_eq!(logger.count(Level::Info, "Flushed all entries"), 1);
}
