use itertools::Itertools;
use log::{error, warn};
use uuid::Uuid;

use crate::connect::*;
use crate::emitter::Emitter;
use std::cmp;
use std::collections::VecDeque;
use std::time::SystemTime;

pub trait Queue {
    fn push(&mut self, tag: String, tm: SystemTime, msg: Vec<u8>);
    fn flush(&mut self, size: Option<usize>);
    fn len(&self) -> usize;
}

pub struct QueueHandler<S: WriteRead> {
    messages: VecDeque<Message>,
    failed_emitters: VecDeque<Emitter>,
    flusher: S,
    recovery_settings: RecoverySettings,
}

#[derive(Debug, Clone)]
struct Message {
    tag: String,
    tm: SystemTime,
    raw: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RecoverySettings {
    recovery_mode: RecoveryMode,
    max_failed_entries: Option<usize>,
}
impl RecoverySettings {
    pub fn new(recovery_mode: RecoveryMode) -> Self {
        Self {
            recovery_mode,
            max_failed_entries: None,
        }
    }

    /// Limits the number of entries kept for retry in [`RecoveryMode::Enqueue`].
    ///
    /// When the limit is exceeded, the oldest chunks are discarded with an error log.
    /// Without this setting, failed entries are kept without limit.
    pub fn with_max_failed_entries(mut self, max_failed_entries: usize) -> Self {
        self.max_failed_entries = Some(max_failed_entries);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum RecoveryMode {
    #[default]
    Discard,
    Enqueue,
}

impl<S: WriteRead> QueueHandler<S> {
    pub fn new(flusher: S, recovery_settings: RecoverySettings) -> Self {
        Self {
            messages: VecDeque::new(),
            failed_emitters: VecDeque::new(),
            flusher,
            recovery_settings,
        }
    }

    fn failed_entries(&self) -> usize {
        self.failed_emitters.iter().map(|e| e.len()).sum()
    }

    /// Discards the oldest failed emitters until the retained entries fit in the limit.
    fn evict_failed_emitters(&mut self) {
        let Some(max) = self.recovery_settings.max_failed_entries else {
            return;
        };
        let mut retained = self.failed_entries();
        while retained > max {
            let Some(emitter) = self.failed_emitters.pop_front() else {
                break;
            };
            retained -= emitter.len();
            error!(
                "Tag '{}' failed entries exceeded the limit ({}); {} entries are discarded. chunk: {}",
                emitter.tag(),
                max,
                emitter.len(),
                emitter.chunk_id()
            );
        }
    }

    fn grouped_emitters(&mut self, size: Option<usize>) -> Vec<Emitter> {
        let mes_len = self.messages.len();
        let size = cmp::min(mes_len, size.unwrap_or(mes_len));
        self.messages
            .drain(0..size)
            .map(|Message { tag, tm, raw }| (tag, (tm, raw)))
            .into_group_map()
            .into_iter()
            .map(|(tag, entries)| Emitter::new(tag, Uuid::new_v4(), entries))
            .collect()
    }
}

impl<S: WriteRead> Queue for QueueHandler<S> {
    fn push(&mut self, tag: String, tm: SystemTime, msg: Vec<u8>) {
        self.messages.push_back(Message { tag, tm, raw: msg });
    }

    fn flush(&mut self, size: Option<usize>) {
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
            emitters.extend(self.failed_emitters.pop_front());
        }

        // New messages are taken only after all failed emitters have been taken,
        // otherwise newer records would overtake older ones.
        if self.failed_emitters.is_empty() {
            emitters.extend(self.grouped_emitters(size.map(|_| budget)));
        }

        let recovery_mode = &self.recovery_settings.recovery_mode;
        let mut newly_failed = Vec::new();

        for emitter in emitters {
            if let Err(err) = emitter.emit(&mut self.flusher) {
                match recovery_mode {
                    RecoveryMode::Discard => {
                        error!(
                            "Tag '{}' error occurred during emitting messages; they will be discarded. chunk: {}, cause: '{:?}'",
                            emitter.tag(),
                            emitter.chunk_id(),
                            err
                        );
                    }
                    RecoveryMode::Enqueue => {
                        warn!(
                            "Tag '{}' error occurred during emitting messages; they will be retried on the next attempt, chunk: {}. cause: '{:?}'",
                            emitter.tag(),
                            emitter.chunk_id(),
                            err
                        );
                        newly_failed.push(emitter);
                    }
                }
            }
        }

        // Emitters that failed in this round are older than the ones still waiting.
        for emitter in newly_failed.into_iter().rev() {
            self.failed_emitters.push_front(emitter);
        }

        self.evict_failed_emitters();
    }

    fn len(&self) -> usize {
        self.messages.len() + self.failed_entries()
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

    #[test]
    fn test_grouped_emitters() {
        struct W;
        impl WriteRead for W {
            fn write_and_read(&mut self, _buf: &[u8], _chunk: &str) -> Result<(), StreamError> {
                Ok(())
            }
        }

        let mut queue = QueueHandler {
            messages: VecDeque::new(),
            failed_emitters: VecDeque::new(),
            flusher: W,
            recovery_settings: RecoverySettings::new(RecoveryMode::Discard),
        };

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

        let messages = VecDeque::new();
        let failed_emitters = VecDeque::new();
        let flusher = W;

        let mut queue = QueueHandler {
            messages,
            failed_emitters,
            flusher,
            recovery_settings: RecoverySettings::new(RecoveryMode::Enqueue),
        };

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
                Err(StreamError::AckUnmatched("x".into(), "y".into()))
            }
        }

        let messages = VecDeque::new();
        let failed_emitters = VecDeque::new();
        let flusher = W;

        let mut queue = QueueHandler {
            messages,
            failed_emitters,
            flusher,
            recovery_settings: RecoverySettings::new(RecoveryMode::Enqueue),
        };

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
                    Err(StreamError::AckUnmatched("x".into(), "y".into()))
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
                Err(StreamError::AckUnmatched("x".into(), "y".into()))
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
    fn test_failed_emitters_are_evicted_over_the_limit() {
        let mut w = Recorder {
            fail: true,
            sent: Vec::new(),
        };
        let now = SystemTime::now();
        let settings = RecoverySettings::new(RecoveryMode::Enqueue).with_max_failed_entries(4);
        let mut queue = QueueHandler::new(&mut w, settings);

        // Failed chunks of sizes 2, 1, 2 (oldest first); total 5 exceeds the limit of 4.
        for n in [2, 1, 2] {
            for _ in 0..n {
                queue.push("a".to_string(), now, vec![0xc0]);
            }
            queue.flush(None);
        }
        // The oldest chunk (2 entries) is discarded.
        assert_eq!(
            queue
                .failed_emitters
                .iter()
                .map(|e| e.len())
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(queue.len(), 3);
    }
}
