use log::{debug, error, warn};
use uuid::Uuid;

use crate::connect::*;
use crate::emitter::{Emitter, EmitterError};
use std::cmp;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant, SystemTime};

/// Minimum interval between reports of entries discarded by the queue limit.
const DISCARD_REPORT_INTERVAL: Duration = Duration::from_secs(10);

/// Default initial interval before retrying after fluentd was unreachable.
const DEFAULT_RETRY_INITIAL_INTERVAL: Duration = Duration::from_secs(1);
/// Default maximum interval before retrying after fluentd was unreachable.
const DEFAULT_RETRY_MAX_INTERVAL: Duration = Duration::from_secs(10);
/// Floor of the initial retry interval, so that it can grow.
const MIN_RETRY_INTERVAL: Duration = Duration::from_millis(1);
/// Wait used when the retry interval is too large to add to `Instant`.
const MAX_RETRY_WAIT: Duration = Duration::from_secs(365 * 24 * 60 * 60);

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
    /// No chunk is sent before this time, after fluentd was found unreachable.
    retry_at: Option<Instant>,
    /// The interval used for the last `retry_at`; doubles on each consecutive failure.
    retry_interval: Option<Duration>,
}

/// Which flush is emitting chunks.
///
/// Both stop at the first network error: fluentd then seems unreachable, every remaining
/// chunk would likely fail too, and each attempt could block until the retry timeout.
/// Other failures (pack failure, ack mismatch, malformed reply) concern one chunk and do
/// not wait for retries, so the remaining chunks are still sent.
#[derive(Debug, Clone, Copy, PartialEq)]
enum FlushKind {
    /// Normal flush: the remaining chunks are postponed to the next flush, which waits for
    /// the retry interval.
    Normal,
    /// Last flush before shutdown: the remaining chunks are reported as discarded.
    Shutdown,
}

type Entries = Vec<(SystemTime, Vec<u8>)>;

#[derive(Debug, Clone)]
struct Message {
    tag: String,
    tm: SystemTime,
    raw: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RecoverySettings {
    recovery_mode: RecoveryMode,
    max_queued_entries: Option<usize>,
    max_retries: Option<u32>,
    retry_initial_interval: Duration,
    retry_max_interval: Duration,
}

impl Default for RecoverySettings {
    fn default() -> Self {
        Self::new(RecoveryMode::default())
    }
}

impl RecoverySettings {
    pub fn new(recovery_mode: RecoveryMode) -> Self {
        Self {
            recovery_mode,
            max_queued_entries: None,
            max_retries: None,
            retry_initial_interval: DEFAULT_RETRY_INITIAL_INTERVAL,
            retry_max_interval: DEFAULT_RETRY_MAX_INTERVAL,
        }
    }

    /// Limits how many times a chunk kept for retry in [`RecoveryMode::Enqueue`] is
    /// sent again. A chunk that still fails after `max_retries` retries is discarded with
    /// an error log. Without this setting, chunks are retried without limit.
    ///
    /// Chunks that were not attempted because an earlier chunk failed do not count.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// Sets how long to wait before sending again after fluentd was found unreachable
    /// (a network error after the write, read, and reconnect retries). An ack that does not
    /// come within `read_retry_timeout` also counts, since fluentd is then likely overloaded.
    ///
    /// The wait starts at `initial` and doubles on each consecutive failure up to `max`,
    /// and goes back to `initial` once fluentd answers, or when a failing attempt starts
    /// more than `max` after the last wait ended. `initial` is capped at `max`; a zero
    /// `max` turns the wait off. Chunks are sent on flushes, so the wait is effectively at
    /// least the flush period. While waiting, new entries are
    /// queued (see [`RecoverySettings::with_max_queued_entries`]). The defaults are 1 second
    /// and 10 seconds. The last flush before shutdown does not wait.
    pub fn with_retry_interval(mut self, initial: Duration, max: Duration) -> Self {
        self.retry_initial_interval = initial;
        self.retry_max_interval = max;
        self
    }

    /// Limits the number of entries held in the worker's queue: entries waiting to be sent,
    /// chunks postponed after a network error (in both modes), and in
    /// [`RecoveryMode::Enqueue`], chunks kept for retry.
    ///
    /// When the limit is reached, newly received entries are discarded and entries
    /// already held (including those kept for retry) are kept. A warning is logged
    /// when entries start to be discarded, and the number of discarded entries is
    /// logged at error level; each of them at most every 10 seconds, and the number
    /// is also logged on shutdown. Without this setting, entries are kept without limit.
    ///
    /// Entries sent by [`Client::send`](crate::Client::send) first go through a channel
    /// to the worker, which is also limited to `max_queued_entries` entries. The worker
    /// takes entries from it only between sends, so while it waits for an ack or retries
    /// a write, read, or reconnect, the channel fills up; then `send` returns
    /// [`ClientError::QueueFull`](crate::ClientError::QueueFull) and the record is not
    /// queued. Choose a limit that covers the entries arriving during such waits. Up to
    /// twice `max_queued_entries` entries are held in total. Without this setting, the
    /// channel is unbounded too.
    ///
    /// With `0`, every `send` returns `QueueFull`.
    pub fn with_max_queued_entries(mut self, max_queued_entries: usize) -> Self {
        self.max_queued_entries = Some(max_queued_entries);
        self
    }

    pub(crate) fn max_queued_entries(&self) -> Option<usize> {
        self.max_queued_entries
    }
}

/// What to do with a chunk that could not be sent.
///
/// In both modes, a chunk is retried within the write, read, and reconnect retry timeouts
/// before it counts as failed. If a chunk is written but its ack is not received (for
/// example on a read timeout), the chunk is sent again, so fluentd may receive the same
/// records twice.
///
/// In both modes, when a chunk fails with a network error, the chunks after it in the same
/// flush are not attempted; they are sent on a later flush, after the retry interval (see
/// [`RecoverySettings::with_retry_interval`]).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum RecoveryMode {
    /// Discard chunks that fail to be sent. A chunk whose ack read timed out may still have
    /// been delivered.
    ///
    /// While fluentd is unreachable, only the chunk that failed is discarded; the untried
    /// chunks and new entries are held until fluentd is back, so memory use grows during an
    /// outage. Set [`RecoverySettings::with_max_queued_entries`] to bound it.
    #[default]
    Discard,
    /// Keep chunks that fail to be sent because of a network error, and retry them on a
    /// later flush (at-least-once delivery); see [`RecoverySettings::with_max_retries`].
    /// Chunks that fail for another reason (for example an ack mismatch) are discarded.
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
            retry_at: None,
            retry_interval: None,
        }
    }

    /// Whether to wait before sending again, after fluentd was found unreachable.
    fn waiting_for_retry(&self) -> bool {
        self.retry_at.is_some_and(|t| Instant::now() < t)
    }

    /// Schedules the next attempt after fluentd was found unreachable by an attempt that
    /// started at `attempt_start`.
    fn schedule_retry(&mut self, attempt_start: Instant) {
        let settings = &self.recovery_settings;
        // An attempt that started long after the last wait ended begins a new outage: for
        // example, the last held chunk was discarded and nothing was sent since. Measured
        // from the start of the attempt, since a failing attempt can take a long time
        // (reconnect and write retries) before it returns.
        let new_outage = self.retry_at.is_some_and(|t| {
            attempt_start.saturating_duration_since(t) > settings.retry_max_interval
        });
        let now = Instant::now();
        let interval = match self.retry_interval {
            Some(prev) if !new_outage => prev.saturating_mul(2).min(settings.retry_max_interval),
            // A zero initial interval would never grow; use a small floor unless the
            // max is zero too (no waiting at all).
            _ => settings
                .retry_initial_interval
                .max(MIN_RETRY_INTERVAL)
                .min(settings.retry_max_interval),
        };
        self.retry_interval = Some(interval);
        // An interval too large for `Instant` waits for a long time rather than not at all.
        self.retry_at = now
            .checked_add(interval)
            .or_else(|| now.checked_add(MAX_RETRY_WAIT))
            .or_else(|| now.checked_add(Duration::from_secs(1)));
        if interval.is_zero() {
            debug!("fluentd seems unreachable; trying again on the next flush");
        } else {
            warn!(
                "fluentd seems unreachable; the next attempt is in {:?}",
                interval
            );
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
        if self.waiting_for_retry() {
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

        self.emit(emitters, FlushKind::Normal);
    }

    /// Emits `emitters` in order. Emitters that fail and are kept for retry, and those
    /// not attempted, are put back to the front of the retry queue in order.
    fn emit(&mut self, emitters: Vec<Emitter>, kind: FlushKind) {
        let settings = self.recovery_settings;
        let mut kept = Vec::new();

        let mut emitters = emitters.into_iter();
        while let Some(mut emitter) = emitters.next() {
            let attempt_start = Instant::now();
            let result = emitter.emit(&mut self.flusher);
            if fluentd_answered(&result) {
                self.retry_interval = None;
                self.retry_at = None;
            }
            let Err(err) = result else {
                continue;
            };
            let network = is_network_error(&err);
            if kind == FlushKind::Shutdown && network {
                // No later attempt; counted as discarded by the caller.
                warn!(
                    "Tag '{}' error occurred during emitting messages before shutdown; they are not sent. chunk: {}, cause: '{:?}'",
                    emitter.tag(),
                    emitter.chunk_id(),
                    err
                );
                kept.push(emitter);
            } else if settings.recovery_mode == RecoveryMode::Enqueue && network {
                let failures = emitter.record_failure();
                if settings.max_retries.is_some_and(|max| failures > max) {
                    error!(
                        "Tag '{}' error occurred during emitting messages; they are discarded after {} retries. chunk: {}, cause: '{:?}'",
                        emitter.tag(),
                        failures - 1,
                        emitter.chunk_id(),
                        err
                    );
                } else {
                    warn!(
                        "Tag '{}' error occurred during emitting messages; they will be retried on a later attempt, chunk: {}. cause: '{:?}'",
                        emitter.tag(),
                        emitter.chunk_id(),
                        err
                    );
                    kept.push(emitter);
                }
            } else {
                error!(
                    "Tag '{}' error occurred during emitting messages; they will be discarded. chunk: {}, cause: '{:?}'",
                    emitter.tag(),
                    emitter.chunk_id(),
                    err
                );
            }

            if network {
                let remaining = emitters.len();
                match kind {
                    FlushKind::Normal => {
                        if remaining > 0 {
                            debug!(
                                "{} remaining chunks are postponed to a later attempt",
                                remaining
                            );
                        }
                        self.schedule_retry(attempt_start);
                    }
                    FlushKind::Shutdown if remaining > 0 => warn!(
                        "{} remaining chunks are not sent before shutdown",
                        remaining
                    ),
                    FlushKind::Shutdown => {}
                }
                // Keep them in the queue: sent on a later flush, or counted as discarded
                // on shutdown.
                kept.extend(emitters.by_ref());
                break;
            }
        }

        // Emitters kept in this round are older than the ones still waiting.
        for emitter in kept.into_iter().rev() {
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
        self.emit(emitters, FlushKind::Shutdown);
        self.report_discarded(true);
    }

    fn len(&self) -> usize {
        self.messages.len() + self.failed_entries
    }
}

/// Whether fluentd answered: the chunk was sent, or fluentd replied with a mismatched ack or
/// a malformed reply. A pack failure happens before contacting fluentd, so it does not count.
fn fluentd_answered(result: &Result<(), EmitterError>) -> bool {
    match result {
        Ok(()) => true,
        Err(EmitterError::Stream(StreamError::Network(_))) => false,
        Err(EmitterError::Stream(_)) => true,
        Err(EmitterError::Buffer(_)) => false,
    }
}

/// Whether `err` is a network error (connect, write, or read failed).
///
/// Only network errors are retried in Enqueue mode, and they stop a flush. They affect
/// every chunk alike while fluentd is unreachable. Other errors (pack failure, ack
/// mismatch, malformed reply) concern one chunk, and retrying it could block every later
/// chunk, so that chunk is discarded.
fn is_network_error(err: &EmitterError) -> bool {
    matches!(err, EmitterError::Stream(StreamError::Network(_)))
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

    /// Settings that retry right away, so that tests do not wait for the retry interval.
    fn no_wait(mode: RecoveryMode) -> RecoverySettings {
        RecoverySettings::new(mode).with_retry_interval(Duration::ZERO, Duration::ZERO)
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

        let mut queue = QueueHandler::new(W, no_wait(RecoveryMode::Discard));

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

        let mut queue = QueueHandler::new(W, no_wait(RecoveryMode::Enqueue));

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

        let mut queue = QueueHandler::new(W, no_wait(RecoveryMode::Enqueue));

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
            let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));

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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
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
        let settings = no_wait(RecoveryMode::Enqueue).with_max_queued_entries(4);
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
        let settings = no_wait(RecoveryMode::Enqueue).with_max_queued_entries(5);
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
        let settings = no_wait(RecoveryMode::Discard).with_max_queued_entries(3);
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Discard));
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
    fn test_is_network_error() {
        use crate::buffer::BufferError;
        use rmp_serde::encode::Error as EncodeError;

        let pack_err = EmitterError::Buffer(BufferError::Pack(EncodeError::Syntax("x".into())));
        let ack_mismatch = EmitterError::Stream(StreamError::AckUnmatched("x".into(), "y".into()));

        assert!(is_network_error(&EmitterError::Stream(network_err())));
        assert!(!is_network_error(&ack_mismatch));
        assert!(!is_network_error(&pack_err));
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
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
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
        for tag in ["a", "b", "c"] {
            queue.push(tag.to_string(), now, vec![0xc0]);
        }
        queue.flush_on_shutdown(100);
        // Only the first chunk is attempted; the rest are left (and reported as discarded).
        assert_eq!(queue.flusher.calls, 1);
        assert_eq!(queue.len(), 3);
    }

    /// Fails with a network error while `down`, and records the tags of sent chunks.
    struct Switch {
        down: bool,
        calls: usize,
        sent: Vec<u8>,
    }
    impl WriteRead for &mut Switch {
        fn write_and_read(&mut self, buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
            self.calls += 1;
            if self.down {
                Err(network_err())
            } else {
                // buf = [0x93, 0xa1, tag, ...] for one-character tags.
                self.sent.push(buf[2]);
                Ok(())
            }
        }
    }

    fn switch(down: bool) -> Switch {
        Switch {
            down,
            calls: 0,
            sent: Vec::new(),
        }
    }

    #[test]
    fn test_waits_for_the_retry_interval_after_a_network_error() {
        let mut w = switch(true);
        let now = SystemTime::now();
        let settings = RecoverySettings::new(RecoveryMode::Enqueue)
            .with_retry_interval(Duration::from_secs(3600), Duration::from_secs(3600));
        let mut queue = QueueHandler::new(&mut w, settings);
        queue.push("a".to_string(), now, vec![0xc0]);

        queue.flush(None);
        assert_eq!(queue.flusher.calls, 1);

        // Within the retry interval, nothing is sent, even with new entries.
        queue.push("b".to_string(), now, vec![0xc0]);
        queue.flush(None);
        assert_eq!(queue.flusher.calls, 1);
        assert_eq!(queue.len(), 2);

        // Once the interval has passed and fluentd is back, the chunks are sent in order
        // and the interval is reset.
        queue.retry_at = Some(Instant::now());
        queue.flusher.down = false;
        queue.flush(None);
        assert_eq!(queue.flusher.sent, vec![b'a', b'b']);
        assert_eq!(queue.retry_interval, None);
        assert_eq!(queue.retry_at, None);
    }

    #[test]
    fn test_retry_interval_doubles_up_to_the_max() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Enqueue)
            .with_retry_interval(Duration::from_secs(1), Duration::from_secs(3));
        let mut queue = QueueHandler::new(&mut w, settings);
        let mut intervals = Vec::new();
        for _ in 0..4 {
            queue.schedule_retry(Instant::now());
            intervals.push(queue.retry_interval.unwrap().as_secs());
        }
        assert_eq!(intervals, vec![1, 2, 3, 3]);
    }

    #[test]
    fn test_chunk_is_discarded_after_max_retries() {
        let mut w = switch(true);
        let now = SystemTime::now();
        let mut queue =
            QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue).with_max_retries(2));
        queue.push("a".to_string(), now, vec![0xc0]);

        // The first attempt and 2 retries fail; the chunk is kept until then.
        for failures in 1..=2 {
            queue.flush(None);
            assert_eq!(queue.failed_emitters[0].failures(), failures);
        }
        // The 3rd failure exceeds 2 retries, so the chunk is discarded.
        queue.flush(None);
        assert_eq!(queue.flusher.calls, 3);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_postponed_chunks_do_not_count_as_failures() {
        let mut w = switch(true);
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
        queue.push("a".to_string(), now, vec![0xc0]);
        queue.push("b".to_string(), now, vec![0xc0]);

        queue.flush(None);
        assert_eq!(queue.flusher.calls, 1);
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .map(|e| (e.tag().to_string(), e.failures()))
                .collect::<Vec<_>>(),
            vec![("a".to_string(), 1), ("b".to_string(), 0)]
        );
    }

    #[test]
    fn test_discard_mode_postpones_untried_chunks_after_a_network_error() {
        let mut w = switch(true);
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Discard));
        for tag in ["a", "b", "c"] {
            queue.push(tag.to_string(), now, vec![0xc0]);
        }

        // "a" fails and is discarded; "b" and "c" are not attempted and are kept.
        queue.flush(None);
        assert_eq!(queue.flusher.calls, 1);
        assert_eq!(queue.len(), 2);

        queue.flusher.down = false;
        queue.flush(None);
        assert_eq!(queue.flusher.sent, vec![b'b', b'c']);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_retry_initial_interval_is_capped_at_the_max() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Enqueue)
            .with_retry_interval(Duration::from_secs(30), Duration::from_secs(5));
        let mut queue = QueueHandler::new(&mut w, settings);
        queue.schedule_retry(Instant::now());
        assert_eq!(queue.retry_interval, Some(Duration::from_secs(5)));
    }

    #[test]
    fn test_retry_interval_resets_when_fluentd_answers_with_a_non_network_error() {
        let mut w = FailFirstWithAckMismatch {
            calls: 0,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
        queue.retry_interval = Some(Duration::from_secs(10));
        queue.push("a".to_string(), now, vec![0xc0]);

        // The ack mismatch shows that fluentd is reachable.
        queue.flush(None);
        assert_eq!(queue.retry_interval, None);
    }

    #[test]
    fn test_zero_initial_retry_interval_still_grows() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Enqueue)
            .with_retry_interval(Duration::ZERO, Duration::from_secs(10));
        let mut queue = QueueHandler::new(&mut w, settings);
        for _ in 0..3 {
            queue.schedule_retry(Instant::now());
        }
        assert_eq!(queue.retry_interval, Some(Duration::from_millis(4)));
    }

    #[test]
    fn test_huge_retry_interval_still_waits() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Enqueue)
            .with_retry_interval(Duration::MAX, Duration::MAX);
        let mut queue = QueueHandler::new(&mut w, settings);
        queue.schedule_retry(Instant::now());
        assert!(queue.waiting_for_retry());
    }

    #[test]
    fn test_shutdown_failure_is_not_counted_as_a_retry() {
        let mut w = switch(true);
        let now = SystemTime::now();
        let mut queue = QueueHandler::new(&mut w, no_wait(RecoveryMode::Enqueue));
        queue.push("a".to_string(), now, vec![0xc0]);
        queue.flush_on_shutdown(100);
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.failed_emitters[0].failures(), 0);
    }

    #[test]
    fn test_fluentd_answered() {
        use crate::buffer::BufferError;
        use rmp_serde::encode::Error as EncodeError;

        let pack_err = EmitterError::Buffer(BufferError::Pack(EncodeError::Syntax("x".into())));
        let ack_mismatch = EmitterError::Stream(StreamError::AckUnmatched("x".into(), "y".into()));

        assert!(fluentd_answered(&Ok(())));
        assert!(fluentd_answered(&Err(ack_mismatch)));
        assert!(!fluentd_answered(&Err(EmitterError::Stream(network_err()))));
        assert!(!fluentd_answered(&Err(pack_err)));
    }

    #[test]
    fn test_retry_interval_keeps_growing_while_failures_continue() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Discard)
            .with_retry_interval(Duration::from_secs(1), Duration::from_secs(10));
        let mut queue = QueueHandler::new(&mut w, settings);
        queue.schedule_retry(Instant::now());
        // The next failure comes right after the wait (here: before it even ended).
        queue.schedule_retry(Instant::now());
        assert_eq!(queue.retry_interval, Some(Duration::from_secs(2)));
    }

    #[test]
    fn test_retry_interval_restarts_for_a_failure_long_after_the_last_wait() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Discard)
            .with_retry_interval(Duration::from_secs(1), Duration::from_secs(10));
        let mut queue = QueueHandler::new(&mut w, settings);
        let Some(long_ago) = Instant::now().checked_sub(Duration::from_secs(20)) else {
            return; // The clock started too recently to test this.
        };
        queue.retry_interval = Some(Duration::from_secs(10));
        queue.retry_at = Some(long_ago);
        queue.schedule_retry(Instant::now());
        assert_eq!(queue.retry_interval, Some(Duration::from_secs(1)));
    }

    #[test]
    fn test_retry_interval_grows_even_when_failing_attempts_are_slow() {
        let mut w = switch(true);
        let settings = RecoverySettings::new(RecoveryMode::Discard)
            .with_retry_interval(Duration::from_secs(1), Duration::from_secs(10));
        let mut queue = QueueHandler::new(&mut w, settings);
        let Some(start) = Instant::now().checked_sub(Duration::from_secs(60)) else {
            return; // The clock started too recently to test this.
        };
        // The first failing attempt started 60s ago and waited 1s.
        queue.schedule_retry(start);
        queue.retry_at = start.checked_add(Duration::from_secs(1));
        // The next attempt started right after the wait but took ~59s to fail.
        queue.schedule_retry(start + Duration::from_secs(1));
        assert_eq!(queue.retry_interval, Some(Duration::from_secs(2)));
    }
}
