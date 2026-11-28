use log::{debug, error, warn};
use uuid::Uuid;

use crate::connect::*;
use crate::emitter::{Emitter, EmitterError};
use std::cmp;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant, SystemTime};

/// Minimum interval between reports of entries discarded by the queue limit.
const DISCARD_REPORT_INTERVAL: Duration = Duration::from_secs(10);

pub trait Queue {
    fn push(&mut self, tag: String, tm: SystemTime, msg: Vec<u8>);
    fn flush(&mut self, size: Option<usize>);
    /// Last flush before shutdown: sends every entry in chunks of at most `size` entries.
    ///
    /// It stops at the first network error, so that shutdown waits for at most one chunk's
    /// retries. Other failures do not wait for retries, so the remaining chunks are still
    /// sent. Entries left are reported as discarded.
    fn flush_on_shutdown(&mut self, size: usize);
    fn len(&self) -> usize;
}

pub struct QueueHandler<S: WriteRead> {
    messages: VecDeque<Message>,
    failed_emitters: VecDeque<Emitter>,
    /// Total number of entries in `failed_emitters`.
    failed_entries: usize,
    flusher: S,
    recovery_settings: RecoverySettings,
    /// New entries discarded by the queue limit since the last report.
    discarded: usize,
    /// When discarded entries were last reported.
    last_discard_report: Option<Instant>,
    /// When the warning about the queue limit was last logged.
    last_discard_warning: Option<Instant>,
}

/// What to do with the remaining chunks after one fails.
#[derive(Debug, Clone, Copy, PartialEq)]
enum OnFailure {
    /// Normal flush: in Enqueue mode, stop at the first failure kept for retry,
    /// so that newer records never overtake older ones.
    KeepOrder,
    /// Shutdown flush: stop at the first network error, so that shutdown does not block
    /// for the retry timeout once per remaining chunk. Other failures (pack failure, ack
    /// mismatch, malformed reply) are not retried, so the remaining chunks are still sent.
    Shutdown,
}

type Entries = Vec<(SystemTime, Vec<u8>)>;

#[derive(Debug, Clone)]
struct Message {
    tag: String,
    tm: SystemTime,
    raw: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RecoverySettings {
    recovery_mode: RecoveryMode,
    max_queued_entries: Option<usize>,
}
impl RecoverySettings {
    pub fn new(recovery_mode: RecoveryMode) -> Self {
        Self {
            recovery_mode,
            max_queued_entries: None,
        }
    }

    /// Limits the number of entries held in the worker's queue: entries waiting
    /// to be sent plus, in [`RecoveryMode::Enqueue`], entries kept for retry.
    ///
    /// When the limit is reached, newly received entries are discarded and entries
    /// already held (including those kept for retry) are kept. A warning is logged
    /// when entries start to be discarded, and the number of discarded entries is
    /// logged at error level; each of them at most every 10 seconds, and the number
    /// is also logged on shutdown. Without this setting, entries are kept without limit.
    ///
    /// This limit applies only to the worker's queue. Entries sent by
    /// [`Client::send`](crate::Client::send) first go through an unbounded channel,
    /// and they keep piling up there while the worker is blocked in a write,
    /// read, or reconnect retry; the limit applies once the worker receives them.
    ///
    /// `0` discards every entry.
    pub fn with_max_queued_entries(mut self, max_queued_entries: usize) -> Self {
        self.max_queued_entries = Some(max_queued_entries);
        self
    }
}

/// What to do with a chunk that could not be sent.
///
/// In both modes, a chunk is retried within the write, read, and reconnect retry timeouts
/// before it counts as failed. If a chunk is written but its ack is not received (for
/// example on a read timeout), the chunk is sent again, so fluentd may receive the same
/// records twice.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum RecoveryMode {
    /// Discard chunks that fail to be sent.
    #[default]
    Discard,
    /// Keep chunks that fail to be sent because of a network error, and retry them on the
    /// next flush (at-least-once delivery). Chunks that fail for another reason (for
    /// example an ack mismatch) are discarded.
    Enqueue,
}

impl<S: WriteRead> QueueHandler<S> {
    pub fn new(flusher: S, recovery_settings: RecoverySettings) -> Self {
        Self {
            messages: VecDeque::new(),
            failed_emitters: VecDeque::new(),
            failed_entries: 0,
            flusher,
            recovery_settings,
            discarded: 0,
            last_discard_report: None,
            last_discard_warning: None,
        }
    }

    fn pop_failed(&mut self) -> Option<Emitter> {
        let emitter = self.failed_emitters.pop_front()?;
        self.failed_entries -= emitter.len();
        Some(emitter)
    }

    fn push_failed_front(&mut self, emitter: Emitter) {
        self.failed_entries += emitter.len();
        self.failed_emitters.push_front(emitter);
    }

    fn is_full(&self) -> bool {
        self.recovery_settings
            .max_queued_entries
            .is_some_and(|max| self.len() >= max)
    }

    /// Reports discarded entries, at most once per [`DISCARD_REPORT_INTERVAL`] unless `force`.
    fn report_discarded(&mut self, force: bool) {
        let recently_reported = self
            .last_discard_report
            .is_some_and(|t| t.elapsed() < DISCARD_REPORT_INTERVAL);
        if self.discarded == 0 || (!force && recently_reported) {
            return;
        }
        self.last_discard_report = Some(Instant::now());
        let discarded = std::mem::take(&mut self.discarded);
        error!(
            "Queue reached the limit ({}); {} new entries are discarded",
            self.recovery_settings
                .max_queued_entries
                .unwrap_or_default(),
            discarded
        );
    }

    /// Takes up to `size` messages and groups them by tag, keeping the order of first appearance.
    fn grouped_emitters(&mut self, size: Option<usize>) -> Vec<Emitter> {
        let mes_len = self.messages.len();
        let size = cmp::min(mes_len, size.unwrap_or(mes_len));

        let mut index: HashMap<String, usize> = HashMap::new();
        let mut groups: Vec<(String, Entries)> = Vec::new();
        for Message { tag, tm, raw } in self.messages.drain(0..size) {
            match index.get(&tag) {
                Some(&i) => groups[i].1.push((tm, raw)),
                None => {
                    index.insert(tag.clone(), groups.len());
                    groups.push((tag, vec![(tm, raw)]));
                }
            }
        }

        groups
            .into_iter()
            .map(|(tag, entries)| Emitter::new(tag, Uuid::new_v4(), entries))
            .collect()
    }

    /// Emits pending entries, up to `size` entries, keeping delivery order.
    fn emit_pending(&mut self, size: Option<usize>) {
        if self.messages.is_empty() && self.failed_emitters.is_empty() {
            return;
        }

        // Re-emit previously failed emitters first to keep delivery order,
        // counting their entries against `size`.
        let mut emitters = Vec::new();
        let mut budget = size.unwrap_or(usize::MAX);
        while let Some(emitter) = self.failed_emitters.front() {
            // Always take at least one so that an emitter larger than `size` is not stuck.
            if emitter.len() > budget && !emitters.is_empty() {
                break;
            }
            budget = budget.saturating_sub(emitter.len());
            emitters.extend(self.pop_failed());
        }

        // New messages are taken only after all failed emitters have been taken,
        // otherwise newer records would overtake older ones.
        if self.failed_emitters.is_empty() {
            emitters.extend(self.grouped_emitters(size.map(|_| budget)));
        }

        self.emit(emitters, OnFailure::KeepOrder);
    }

    /// Emits `emitters` in order. Emitters that fail and are kept for retry, and those
    /// not attempted, are put back to the front of the retry queue in order.
    fn emit(&mut self, emitters: Vec<Emitter>, on_failure: OnFailure) {
        let recovery_mode = self.recovery_settings.recovery_mode;
        let mut newly_failed = Vec::new();

        let mut emitters = emitters.into_iter();
        while let Some(emitter) = emitters.next() {
            let Err(err) = emitter.emit(&mut self.flusher) else {
                continue;
            };
            let retried = should_retry(recovery_mode, &err);
            if retried {
                warn!(
                    "Tag '{}' error occurred during emitting messages; they will be retried on the next attempt, chunk: {}. cause: '{:?}'",
                    emitter.tag(),
                    emitter.chunk_id(),
                    err
                );
                newly_failed.push(emitter);
            } else {
                error!(
                    "Tag '{}' error occurred during emitting messages; they will be discarded. chunk: {}, cause: '{:?}'",
                    emitter.tag(),
                    emitter.chunk_id(),
                    err
                );
            }

            let stop = should_stop(on_failure, retried, &err);
            if stop {
                let remaining = emitters.len();
                if remaining > 0 {
                    match on_failure {
                        OnFailure::KeepOrder => debug!(
                            "{} remaining chunks are postponed to the next attempt",
                            remaining
                        ),
                        OnFailure::Shutdown => warn!(
                            "{} remaining chunks are not sent before shutdown",
                            remaining
                        ),
                    }
                    // Keep them in the queue: retried on the next flush, or counted as
                    // discarded on shutdown.
                    newly_failed.extend(emitters.by_ref());
                }
                break;
            }
        }

        // Emitters that failed or were not attempted in this round are older than
        // the ones still waiting.
        for emitter in newly_failed.into_iter().rev() {
            self.push_failed_front(emitter);
        }
    }
}

impl<S: WriteRead> Queue for QueueHandler<S> {
    fn push(&mut self, tag: String, tm: SystemTime, msg: Vec<u8>) {
        // Flushing never increases the number of held entries, so checking here is enough.
        if self.is_full() {
            if self
                .last_discard_warning
                .is_none_or(|t| t.elapsed() >= DISCARD_REPORT_INTERVAL)
            {
                self.last_discard_warning = Some(Instant::now());
                warn!(
                    "Queue reached the limit ({}); new entries are discarded",
                    self.recovery_settings
                        .max_queued_entries
                        .unwrap_or_default()
                );
            }
            self.discarded += 1;
            return;
        }
        self.messages.push_back(Message { tag, tm, raw: msg });
    }

    fn flush(&mut self, size: Option<usize>) {
        self.emit_pending(size);
        self.report_discarded(false);
    }

    fn flush_on_shutdown(&mut self, size: usize) {
        // Failed emitters first, then pending messages in chunks of at most `size` entries,
        // so that a backlog is not packed into one huge chunk.
        let size = size.max(1);
        let mut emitters = Vec::new();
        while let Some(emitter) = self.pop_failed() {
            emitters.push(emitter);
        }
        while !self.messages.is_empty() {
            emitters.extend(self.grouped_emitters(Some(size)));
        }
        self.emit(emitters, OnFailure::Shutdown);
        self.report_discarded(true);
    }

    fn len(&self) -> usize {
        self.messages.len() + self.failed_entries
    }
}

/// Whether a chunk that failed with `err` should be kept for retry.
///
/// Only network errors (connect, write, or read failed) are retried. They affect every
/// chunk alike while fluentd is unreachable, so stopping at the first one keeps the order
/// without holding back chunks that could be sent. Other errors (pack failure, ack
/// mismatch, malformed reply) concern one chunk, and retrying it could block every later
/// chunk, so that chunk is discarded.
fn should_retry(mode: RecoveryMode, err: &EmitterError) -> bool {
    mode == RecoveryMode::Enqueue && is_network_error(err)
}

/// Whether `err` is a network error (connect, write, or read failed).
fn is_network_error(err: &EmitterError) -> bool {
    matches!(err, EmitterError::Stream(StreamError::Network(_)))
}

/// Whether to stop emitting the remaining chunks after a chunk failed with `err`.
fn should_stop(on_failure: OnFailure, retried: bool, err: &EmitterError) -> bool {
    match on_failure {
        OnFailure::KeepOrder => retried,
        OnFailure::Shutdown => is_network_error(err),
    }
}

impl<S: WriteRead> Drop for QueueHandler<S> {
    fn drop(&mut self) {
        // Report entries discarded since the last report.
        self.report_discarded(true);
    }
}

#[derive(PartialEq, Debug)]
pub enum HandleResult {
    Queued,
    Flushed,
    Terminated,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn network_err() -> StreamError {
        StreamError::Network(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
    }
    use itertools::Itertools;

    #[test]
    fn test_grouped_emitters() {
        struct W;
        impl WriteRead for W {
            fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                Ok(())
            }
        }

        let mut queue = QueueHandler::new(W, RecoverySettings::new(RecoveryMode::Discard));

        let now = SystemTime::now();

        queue.push("a".to_string(), now, vec![0u8, 9u8]);
        queue.push("b".to_string(), now, vec![1u8, 8u8]);
        queue.push("a".to_string(), now, vec![2u8, 7u8]);
        queue.push("b".to_string(), now, vec![3u8, 6u8]);
        queue.push("c".to_string(), now, vec![4u8, 5u8]);

        assert_eq!(
            queue
                .grouped_emitters(Some(3))
                .iter()
                .map(|v| (v.tag().to_string(), v.entries().clone()))
                .sorted()
                .collect::<Vec<_>>(),
            vec![
                (
                    "a".to_string(),
                    vec![(now, vec![0u8, 9u8]), (now, vec![2u8, 7u8])]
                ),
                ("b".to_string(), vec![(now, vec![1u8, 8u8])]),
            ]
        );

        assert_eq!(
            queue
                .grouped_emitters(Some(3))
                .iter()
                .map(|v| (v.tag().to_string(), v.entries().clone()))
                .sorted()
                .collect::<Vec<_>>(),
            vec![
                ("b".to_string(), vec![(now, vec![3u8, 6u8])]),
                ("c".to_string(), vec![(now, vec![4u8, 5u8])]),
            ]
        );
    }

    #[test]
    fn test_push_flush() {
        struct W;
        impl WriteRead for W {
            fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                Ok(())
            }
        }

        let mut queue = QueueHandler::new(W, RecoverySettings::new(RecoveryMode::Enqueue));

        let now = SystemTime::now();

        queue.push("a".to_string(), now, vec![0u8, 9u8]);
        queue.push("b".to_string(), now, vec![1u8, 8u8]);
        queue.push("a".to_string(), now, vec![2u8, 7u8]);
        queue.push("b".to_string(), now, vec![3u8, 6u8]);
        queue.push("c".to_string(), now, vec![4u8, 5u8]);

        assert_eq!(queue.len(), 5);

        queue.flush(Some(3));

        assert_eq!(queue.len(), 2);

        queue.flush(None);

        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_flush_failed() {
        struct W;
        impl WriteRead for W {
            fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                Err(network_err())
            }
        }

        let mut queue = QueueHandler::new(W, RecoverySettings::new(RecoveryMode::Enqueue));

        let now = SystemTime::now();

        queue.push("a".to_string(), now, vec![0u8, 9u8]);
        queue.push("b".to_string(), now, vec![1u8, 8u8]);
        queue.push("a".to_string(), now, vec![2u8, 7u8]);
        queue.push("b".to_string(), now, vec![3u8, 6u8]);
        queue.push("c".to_string(), now, vec![4u8, 5u8]);

        queue.flush(Some(3));
        assert_eq!(queue.len(), 5);
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .clone()
                .map(|e| (e.tag().to_string(), e.entries().clone()))
                .sorted()
                .collect::<Vec<_>>(),
            vec![
                (
                    "a".to_string(),
                    vec![(now, vec![0u8, 9u8]), (now, vec![2u8, 7u8])]
                ),
                ("b".to_string(), vec![(now, vec![1u8, 8u8])]),
            ]
        );

        queue.flush(None);
        assert!(queue.messages.is_empty());
        assert_eq!(queue.len(), 5);
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .clone()
                .map(|e| (e.tag().to_string(), e.entries().clone()))
                .sorted()
                .collect::<Vec<_>>(),
            vec![
                (
                    "a".to_string(),
                    vec![(now, vec![0u8, 9u8]), (now, vec![2u8, 7u8])]
                ),
                ("b".to_string(), vec![(now, vec![1u8, 8u8])]),
                ("b".to_string(), vec![(now, vec![3u8, 6u8])]),
                ("c".to_string(), vec![(now, vec![4u8, 5u8])]),
            ]
        );
    }

    #[test]
    fn test_flush_retries_failed_emitters_without_new_messages() {
        struct W {
            fail: bool,
            sent: usize,
        }
        impl WriteRead for &mut W {
            fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                if self.fail {
                    Err(network_err())
                } else {
                    self.sent += 1;
                    Ok(())
                }
            }
        }

        let mut w = W {
            fail: true,
            sent: 0,
        };
        {
            let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
            let now = SystemTime::now();
            queue.push("a".to_string(), now, vec![0u8]);
            queue.push("b".to_string(), now, vec![1u8]);

            queue.flush(None);
            assert!(queue.messages.is_empty());
            assert_eq!(queue.failed_emitters.len(), 2);

            queue.flusher.fail = false;
            // No new messages, but failed emitters must still be retried.
            queue.flush(None);
            assert_eq!(queue.len(), 0);
        }
        assert_eq!(w.sent, 2);
    }

    struct Recorder {
        fail: bool,
        sent: Vec<usize>,
    }
    impl WriteRead for &mut Recorder {
        fn write_and_read(&mut self, buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
            if self.fail {
                Err(network_err())
            } else {
                // buf = [0x93, tag("a"), array_len(n), ...]; n < 16 in these tests.
                self.sent.push((buf[3] & 0x0f) as usize);
                Ok(())
            }
        }
    }

    #[test]
    fn test_flush_failed_emitters_respect_size_and_order() {
        let mut w = Recorder {
            fail: true,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));

        // Three failed chunks of tag "a": sizes 2, 2, 1 (in this order).
        for n in [2, 2, 1] {
            for _ in 0..n {
                queue.push("a".to_string(), now, vec![0xc0]);
            }
            queue.flush(None);
        }
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .map(|e| e.len())
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );

        // A new message arrives while fluentd is still down.
        queue.push("a".to_string(), now, vec![0xc0]);
        queue.flush(Some(3));
        // Only the first failed chunk fits in the budget; order must be kept.
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .map(|e| e.len())
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        assert_eq!(queue.messages.len(), 1);

        queue.flusher.fail = false;
        queue.flush(Some(3));
        // 2 fits, the next 2 would exceed the remaining budget of 1.
        assert_eq!(queue.flusher.sent, vec![2]);
        queue.flush(Some(3));
        // 2 + 1 = 3; the new message must wait until the next flush.
        assert_eq!(queue.flusher.sent, vec![2, 2, 1]);
        assert_eq!(queue.messages.len(), 1);
        queue.flush(Some(3));
        assert_eq!(queue.flusher.sent, vec![2, 2, 1, 1]);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_flush_takes_at_least_one_failed_emitter() {
        let mut w = Recorder {
            fail: true,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
        for _ in 0..5 {
            queue.push("a".to_string(), now, vec![0xc0]);
        }
        queue.flush(None);
        queue.flusher.fail = false;
        queue.flush(Some(2));
        assert_eq!(queue.flusher.sent, vec![5]);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_new_entries_are_discarded_when_full() {
        let mut w = Recorder {
            fail: true,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let settings = RecoverySettings::new(RecoveryMode::Enqueue).with_max_queued_entries(4);
        let mut queue = QueueHandler::new(&mut w, settings);

        // A failed chunk of 3 entries is kept for retry.
        for _ in 0..3 {
            queue.push("a".to_string(), now, vec![0xc0]);
        }
        queue.flush(None);
        assert_eq!(queue.failed_entries, 3);

        // Only one more entry fits; the rest are discarded, keeping the retry data.
        for _ in 0..3 {
            queue.push("a".to_string(), now, vec![0xc0]);
        }
        assert_eq!(queue.discarded, 2);
        assert_eq!(queue.len(), 4);

        queue.flush(None);
        assert_eq!(queue.discarded, 0, "the first report is logged right away");
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .map(|e| e.len())
                .collect::<Vec<_>>(),
            vec![3, 1]
        );

        // Still full: more entries are discarded, but not reported until the interval passes.
        queue.push("a".to_string(), now, vec![0xc0]);
        queue.flush(None);
        assert_eq!(queue.discarded, 1);

        queue.flusher.fail = false;
        queue.flush(None);
        assert_eq!(queue.flusher.sent, vec![3, 1]);
        assert_eq!(queue.len(), 0);

        // A new entry is accepted again; the discarded entries are reported on shutdown.
        queue.push("a".to_string(), now, vec![0xc0]);
        assert_eq!(queue.len(), 1);
        queue.flush_on_shutdown(100);
        assert_eq!(queue.discarded, 0);
    }

    #[test]
    fn test_limit_covers_pending_messages_while_failed_emitters_remain() {
        let mut w = Recorder {
            fail: true,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let settings = RecoverySettings::new(RecoveryMode::Enqueue).with_max_queued_entries(5);
        let mut queue = QueueHandler::new(&mut w, settings);

        // Two failed chunks of 2 entries each.
        for _ in 0..2 {
            for _ in 0..2 {
                queue.push("a".to_string(), now, vec![0xc0]);
            }
            queue.flush(None);
        }
        assert_eq!(queue.len(), 4);

        // While failed chunks remain, new messages are not taken by a size-limited flush,
        // but the queue as a whole must stay within the limit.
        for _ in 0..10 {
            queue.push("a".to_string(), now, vec![0xc0]);
            queue.flush(Some(2));
            assert!(queue.len() <= 5, "len: {}", queue.len());
        }
    }

    #[test]
    fn test_limit_applies_in_discard_mode() {
        let mut w = Recorder {
            fail: false,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let settings = RecoverySettings::new(RecoveryMode::Discard).with_max_queued_entries(3);
        let mut queue = QueueHandler::new(&mut w, settings);

        for i in 0..5u8 {
            queue.push("a".to_string(), now, vec![i]);
        }
        // The newest two messages are discarded.
        assert_eq!(
            queue
                .messages
                .iter()
                .map(|m| m.raw.clone())
                .collect::<Vec<_>>(),
            vec![vec![0], vec![1], vec![2]]
        );
        queue.flush(None);
        assert_eq!(queue.flusher.sent, vec![3]);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_grouped_emitters_keep_order_of_first_appearance() {
        let mut w = Recorder {
            fail: false,
            sent: Vec::new(),
        };
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::default());
        let now = SystemTime::now();
        for tag in ["c", "a", "c", "b", "a"] {
            queue.push(tag.to_string(), now, vec![0xc0]);
        }
        assert_eq!(
            queue
                .grouped_emitters(None)
                .iter()
                .map(|e| (e.tag().to_string(), e.len()))
                .collect::<Vec<_>>(),
            vec![
                ("c".to_string(), 2),
                ("a".to_string(), 2),
                ("b".to_string(), 1)
            ]
        );
    }

    #[test]
    fn test_should_retry() {
        use crate::buffer::BufferError;
        use rmp_serde::encode::Error as EncodeError;

        let buffer_err =
            || EmitterError::Buffer(BufferError::Pack(EncodeError::Syntax("x".into())));
        let network = || EmitterError::Stream(network_err());
        let ack_mismatch =
            || EmitterError::Stream(StreamError::AckUnmatched("x".into(), "y".into()));

        assert!(should_retry(RecoveryMode::Enqueue, &network()));
        assert!(!should_retry(RecoveryMode::Enqueue, &ack_mismatch()));
        assert!(!should_retry(RecoveryMode::Enqueue, &buffer_err()));
        assert!(!should_retry(RecoveryMode::Discard, &network()));
        assert!(!should_retry(RecoveryMode::Discard, &ack_mismatch()));
        assert!(!should_retry(RecoveryMode::Discard, &buffer_err()));
    }

    #[test]
    fn test_flush_stops_after_a_failure_to_keep_order() {
        struct FailFirst {
            calls: usize,
            sent: Vec<u8>,
        }
        impl WriteRead for &mut FailFirst {
            fn write_and_read(&mut self, buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                self.calls += 1;
                if self.calls == 1 {
                    Err(network_err())
                } else {
                    // buf = [0x93, 0xa1, tag, ...] for one-character tags.
                    self.sent.push(buf[2]);
                    Ok(())
                }
            }
        }

        let mut w = FailFirst {
            calls: 0,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
        queue.push("a".to_string(), now, vec![0xc0]);
        queue.push("b".to_string(), now, vec![0xc0]);
        queue.push("a".to_string(), now, vec![0xc0]);

        // "a" fails; "b" must not be sent in the same flush.
        queue.flush(None);
        assert_eq!(queue.flusher.calls, 1);
        assert!(queue.flusher.sent.is_empty());
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .map(|e| (e.tag().to_string(), e.len()))
                .collect::<Vec<_>>(),
            vec![("a".to_string(), 2), ("b".to_string(), 1)]
        );

        // A newer "a" arrives; it must be sent after the retried chunks.
        queue.push("a".to_string(), now, vec![0xc0]);
        queue.flush(None);
        assert_eq!(queue.flusher.sent, vec![b'a', b'b', b'a']);
        assert_eq!(queue.len(), 0);
    }

    struct FailFirstWithAckMismatch {
        calls: usize,
        sent: Vec<u8>,
    }
    impl WriteRead for &mut FailFirstWithAckMismatch {
        fn write_and_read(&mut self, buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
            self.calls += 1;
            if self.calls == 1 {
                Err(StreamError::AckUnmatched("x".into(), "y".into()))
            } else {
                // buf = [0x93, 0xa1, tag, ...] for one-character tags.
                self.sent.push(buf[2]);
                Ok(())
            }
        }
    }

    #[test]
    fn test_non_network_failure_is_discarded_and_later_chunks_are_sent() {
        let mut w = FailFirstWithAckMismatch {
            calls: 0,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
        for tag in ["a", "b", "c"] {
            queue.push(tag.to_string(), now, vec![0xc0]);
        }

        queue.flush(None);
        // "a" is discarded instead of blocking "b" and "c".
        assert_eq!(queue.flusher.sent, vec![b'b', b'c']);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_flush_on_shutdown_continues_after_a_non_network_failure() {
        let mut w = FailFirstWithAckMismatch {
            calls: 0,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
        for tag in ["a", "b", "c"] {
            queue.push(tag.to_string(), now, vec![0xc0]);
        }

        queue.flush_on_shutdown(100);
        // "a" fails with an ack mismatch and is discarded; "b" and "c" are still sent.
        assert_eq!(queue.flusher.sent, vec![b'b', b'c']);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_flush_on_shutdown_splits_backlog_into_chunks() {
        let mut w = Recorder {
            fail: false,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
        for _ in 0..5 {
            queue.push("a".to_string(), now, vec![0xc0]);
        }
        queue.flush_on_shutdown(2);
        assert_eq!(queue.flusher.sent, vec![2, 2, 1]);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_flush_on_shutdown_stops_when_unreachable() {
        struct Down {
            calls: usize,
        }
        impl WriteRead for &mut Down {
            fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                self.calls += 1;
                Err(StreamError::Network(std::io::Error::from(
                    std::io::ErrorKind::ConnectionRefused,
                )))
            }
        }

        let mut w = Down { calls: 0 };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, RecoverySettings::new(RecoveryMode::Enqueue));
        for tag in ["a", "b", "c"] {
            queue.push(tag.to_string(), now, vec![0xc0]);
        }
        queue.flush_on_shutdown(100);
        // Only the first chunk is attempted; the rest are left (and reported as discarded).
        assert_eq!(queue.flusher.calls, 1);
        assert_eq!(queue.len(), 3);
    }

    #[test]
    fn test_should_stop() {
        use crate::buffer::BufferError;
        use rmp_serde::encode::Error as EncodeError;

        let pack_err = EmitterError::Buffer(BufferError::Pack(EncodeError::Syntax("x".into())));
        let network = EmitterError::Stream(network_err());
        let ack_mismatch = EmitterError::Stream(StreamError::AckUnmatched("x".into(), "y".into()));

        assert!(should_stop(OnFailure::KeepOrder, true, &network));
        assert!(!should_stop(OnFailure::KeepOrder, false, &ack_mismatch));
        assert!(!should_stop(OnFailure::KeepOrder, false, &pack_err));

        assert!(should_stop(OnFailure::Shutdown, false, &network));
        assert!(!should_stop(OnFailure::Shutdown, false, &ack_mismatch));
        assert!(!should_stop(OnFailure::Shutdown, false, &pack_err));
    }
}
