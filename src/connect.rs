use crate::buffer::{AckReply, BufferError};
use backon::BlockingRetryable;
use log::{debug, error, warn};
use std::fmt::Debug;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

pub trait Connect<T> {
    fn connect<A>(addr: A, settings: ConnectionSettings) -> io::Result<T>
    where
        A: ToSocketAddrs + Clone + Debug;

    fn close(&mut self) -> io::Result<()>;
}

pub trait WriteRead {
    fn write_and_read(&mut self, buf: &[u8], chunk: &str) -> Result<(), StreamError>;
}

#[derive(Debug)]
pub struct Stream<A, S> {
    addr: A,
    stream: S,
    settings: ConnectionSettings,
    should_reconnect: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct ConnectionSettings {
    pub connect_retry_initial_delay: Duration,
    pub connect_retry_max_delay: Duration,
    pub connect_retry_timeout: Duration,
    pub write_timeout: Duration,
    pub read_timeout: Duration,

    pub write_retry_timeout: Duration,
    pub write_retry_max_delay: Duration,
    pub write_retry_initial_delay: Duration,

    pub read_retry_timeout: Duration,
    pub read_retry_max_delay: Duration,
    pub read_retry_initial_delay: Duration,
}

impl<A, S> Stream<A, S>
where
    A: ToSocketAddrs + Clone + Debug,
    S: Connect<S>,
{
    pub fn connect(addr: A, settings: ConnectionSettings) -> io::Result<Stream<A, S>> {
        let stream = connect_with_retry(addr.clone(), settings)?;
        Ok(Self {
            addr,
            stream,
            settings,
            should_reconnect: false,
        })
    }

    pub fn close(&mut self) -> io::Result<()> {
        if std::mem::replace(&mut self.should_reconnect, true) {
            // Already closed; avoid shutting down the socket twice.
            return Ok(());
        }
        self.stream.close()
    }

    fn should_reconnect(&self) -> bool {
        self.should_reconnect
    }

    fn write_retry_initial_delay(&self) -> Duration {
        self.settings.write_retry_initial_delay
    }
    fn write_retry_timeout(&self) -> Duration {
        self.settings.write_retry_timeout
    }
    fn write_retry_max_delay(&self) -> Duration {
        self.settings.write_retry_max_delay
    }

    fn read_retry_initial_delay(&self) -> Duration {
        self.settings.read_retry_initial_delay
    }
    fn read_retry_timeout(&self) -> Duration {
        self.settings.read_retry_timeout
    }
    fn read_retry_max_delay(&self) -> Duration {
        self.settings.read_retry_max_delay
    }
}

impl<A, S> Stream<A, S>
where
    A: ToSocketAddrs + Clone + Debug,
    S: Connect<S>,
{
    /// Reconnects, retrying for at most `limit` (or the connect retry timeout if shorter).
    fn reconnect_within(&mut self, limit: Duration) -> io::Result<()> {
        debug!("Start reconnect()");
        let settings = ConnectionSettings {
            connect_retry_timeout: self.settings.connect_retry_timeout.min(limit),
            ..self.settings
        };
        let stream = connect_with_retry(self.addr.clone(), settings)?;
        self.should_reconnect = false;
        self.stream = stream;
        debug!("End reconnect()");
        Ok(())
    }
}

impl<A, S> Write for Stream<A, S>
where
    S: Write,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl<A, S> Read for Stream<A, S>
where
    S: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf)
    }
}

impl<A, S> WriteRead for &mut Stream<A, S>
where
    A: ToSocketAddrs + Clone + Debug,
    S: Connect<S> + Read + Write,
{
    fn write_and_read(&mut self, buf: &[u8], chunk: &str) -> Result<(), StreamError> {
        let backoff = Backoff {
            initial_delay: self.write_retry_initial_delay(),
            max_delay: self.write_retry_max_delay(),
            timeout: self.write_retry_timeout(),
        };
        let start = Instant::now();

        let op = || {
            if self.should_reconnect() {
                // Reconnect within the time left for this write, so that a reconnect with a
                // longer connect retry timeout does not hold the write past its timeout.
                let left = backoff.timeout.saturating_sub(start.elapsed());
                self.reconnect_within(left)
                    .map_err(|e| RetryError::Transient(StreamError::Network(e)))?;
            }
            self.write_all(buf)
                .and_then(|_| self.flush())
                .map_err(|e| {
                    warn!("Failed to write message, chunk: {}. cause: {:?}", chunk, e);
                    if let Err(err) = self.close() {
                        debug!("Failed to close the stream, cause: {:?}", err);
                    }
                    RetryError::Transient(StreamError::Network(e))
                })?;

            let read_backoff = Backoff {
                initial_delay: self.read_retry_initial_delay(),
                max_delay: self.read_retry_max_delay(),
                timeout: self.read_retry_timeout(),
            };

            let mut resp_buf = [0u8; 55];
            // Bytes of the reply received so far. Kept across read retries, so that a reply
            // split across a read timeout is not misaligned.
            let mut filled = 0;

            let read_op = || {
                while filled < resp_buf.len() {
                    let e = match self.read(&mut resp_buf[filled..]) {
                        Ok(0) => io::Error::from(io::ErrorKind::UnexpectedEof),
                        Ok(n) => {
                            filled += n;
                            continue;
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => e,
                    };
                    debug!("Failed to read response, chunk: {}, cause: {:?}", chunk, e);
                    use io::ErrorKind::*;
                    return Err(match e.kind() {
                        WouldBlock | TimedOut => RetryError::Transient(StreamError::Network(e)),
                        UnexpectedEof | BrokenPipe | ConnectionAborted | ConnectionRefused
                        | ConnectionReset => {
                            if let Err(err) = self.close() {
                                debug!("Failed to close the stream, cause: {:?}", err);
                            }
                            RetryError::Permanent(StreamError::Network(e))
                        }
                        _ => {
                            // Part of the reply may be left in the socket; reconnect before
                            // the chunk is written again.
                            if let Err(err) = self.close() {
                                debug!("Failed to close the stream, cause: {:?}", err);
                            }
                            RetryError::Permanent(StreamError::Network(e))
                        }
                    });
                }
                Ok(())
            };

            read_backoff.retry(read_op).map_err(|e| {
                warn!("Failed to read response, chunk: {}, cause: {:?}", chunk, e);
                match e {
                    RetryError::Permanent(e) => RetryError::Transient(e),
                    RetryError::Transient(e) => {
                        // close stream and retry will be skipped if it is WouldBlock/TimeOut.
                        if let Err(err) = self.close() {
                            debug!("Failed to close the stream, cause: {:?}", err);
                        }
                        RetryError::Permanent(e)
                    }
                }
            })?;

            // On a malformed or mismatched reply, the replies on this connection may be out of
            // step, so close it; the next chunk is sent on a new connection. Otherwise every
            // later chunk on this connection would get a mismatched reply. The error is
            // permanent: retrying would not wait for anything useful, and only network errors
            // are worth retrying.
            let reply = match AckReply::try_from(resp_buf.as_ref()) {
                Ok(reply) => reply,
                Err(e) => {
                    warn!(
                        "Failed to decode response, chunk: {}, cause: {:?}",
                        chunk, e
                    );
                    if let Err(err) = self.close() {
                        debug!("Failed to close the stream, cause: {:?}", err);
                    }
                    return Err(RetryError::Permanent(StreamError::Buffer(e)));
                }
            };
            if reply.ack == chunk {
                Ok(())
            } else {
                warn!(
                    "Did not match ack and chunk, ack: {}, chunk: {}",
                    reply.ack, chunk
                );
                if let Err(err) = self.close() {
                    debug!("Failed to close the stream, cause: {:?}", err);
                }

                Err(RetryError::Permanent(StreamError::AckUnmatched(
                    reply.ack,
                    chunk.to_string(),
                )))
            }
        };

        backoff.retry(op).map_err(RetryError::into_inner)
    }
}

impl Connect<TcpStream> for TcpStream {
    fn connect<A>(addr: A, settings: ConnectionSettings) -> io::Result<TcpStream>
    where
        A: ToSocketAddrs + Clone + Debug,
    {
        let s = TcpStream::connect(addr)?;
        s.set_nodelay(true)?;
        if !settings.read_timeout.is_zero() {
            s.set_read_timeout(Some(settings.read_timeout))?;
        }
        if !settings.write_timeout.is_zero() {
            s.set_write_timeout(Some(settings.write_timeout))?;
        }
        Ok(s)
    }

    fn close(&mut self) -> io::Result<()> {
        self.shutdown(Shutdown::Both)
    }
}

fn connect_with_retry<C, A>(addr: A, settings: ConnectionSettings) -> io::Result<C>
where
    A: ToSocketAddrs + Clone + Debug,
    C: Connect<C>,
{
    let backoff = Backoff {
        initial_delay: settings.connect_retry_initial_delay,
        max_delay: settings.connect_retry_max_delay,
        timeout: settings.connect_retry_timeout,
    };

    let op = || {
        let addr = addr.clone();
        debug!("Start connect to {:?}", addr);
        C::connect(&addr, settings).map_err(|err| {
            warn!("Failed to connect to {:?}", addr);
            RetryError::Transient(err)
        })
    };

    backoff.retry(op).map_err(|e| {
        let err = e.into_inner();
        error!("Failed to connect to server, cause: {:?}", err);
        err
    })
}

/// Error from one attempt in a retry loop.
#[derive(Debug)]
enum RetryError<E> {
    /// Worth retrying.
    Transient(E),
    /// Not worth retrying; stops the loop.
    Permanent(E),
}

impl<E> RetryError<E> {
    fn into_inner(self) -> E {
        match self {
            RetryError::Transient(e) | RetryError::Permanent(e) => e,
        }
    }
}

/// Exponential backoff for a retry loop.
#[derive(Debug, Clone, Copy)]
struct Backoff {
    initial_delay: Duration,
    /// Caps the interval before randomization, so a single delay can be up to 1.5x this
    /// (the same as the `backoff` crate this replaces).
    max_delay: Duration,
    /// Retries stop once this much time has passed since the first attempt, counting the
    /// time spent in the attempts as well as the sleeps.
    timeout: Duration,
}

impl Backoff {
    const MIN_INITIAL_DELAY: Duration = Duration::from_millis(1);

    /// Calls `op` until it succeeds, returns [`RetryError::Permanent`], or the timeout passes.
    fn retry<T, E>(self, op: impl FnMut() -> Result<T, RetryError<E>>) -> Result<T, RetryError<E>> {
        op.retry(self.delays(Instant::now()))
            .sleep(std::thread::sleep)
            .when(|e| matches!(e, RetryError::Transient(_)))
            .call()
    }

    fn delays(self, start: Instant) -> Delays {
        Delays {
            // A zero initial delay would never grow and retry without sleeping.
            current: self.initial_delay.max(Self::MIN_INITIAL_DELAY),
            max: self.max_delay,
            start,
            timeout: self.timeout,
        }
    }
}

/// Delays between attempts, computed the same way as the `backoff` crate's
/// `ExponentialBackoff` that this replaces (randomization factor 0.5, multiplier 1.5).
#[derive(Debug)]
struct Delays {
    /// The current interval before randomization; it grows by 1.5x up to `max`.
    current: Duration,
    max: Duration,
    start: Instant,
    timeout: Duration,
}

impl Delays {
    const MULTIPLIER: f64 = 1.5;
    const RANDOMIZATION_FACTOR: f64 = 0.5;
}

impl Iterator for Delays {
    type Item = Duration;

    fn next(&mut self) -> Option<Duration> {
        // A random delay in [0.5, 1.5) times the current interval.
        let factor =
            1.0 - Self::RANDOMIZATION_FACTOR + 2.0 * Self::RANDOMIZATION_FACTOR * fastrand::f64();
        let delay = saturating_mul(self.current, factor);
        self.current = if self.current.as_secs_f64() >= self.max.as_secs_f64() / Self::MULTIPLIER {
            self.max
        } else {
            saturating_mul(self.current, Self::MULTIPLIER)
        };
        // Stop instead of sleeping past the timeout (an overflow counts as past it).
        self.start
            .elapsed()
            .checked_add(delay)
            .is_some_and(|end| end <= self.timeout)
            .then_some(delay)
    }
}

/// `d * factor`, saturating at `Duration::MAX` instead of panicking on overflow.
fn saturating_mul(d: Duration, factor: f64) -> Duration {
    Duration::try_from_secs_f64(d.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(thiserror::Error, Debug)]
pub enum StreamError {
    #[error("network error")]
    Network(#[from] std::io::Error),
    #[error("buffer error")]
    Buffer(#[from] BufferError),
    #[error("request chunk and response ack-id did not match, {0} /= {1}")]
    AckUnmatched(String, String),
}

#[cfg(test)]
mod tests {
    use super::{Connect, ConnectionSettings, Stream};
    use super::{Duration, ToSocketAddrs, io};
    use std::collections::VecDeque;
    use std::convert::From;
    use std::io::{Read, Write};
    use std::sync::LazyLock;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    pub struct TestStream(AtomicUsize);

    mod s {
        use super::*;

        static CONN_COUNT: AtomicUsize = AtomicUsize::new(1);

        impl Connect<TestStream> for TestStream {
            fn connect<A>(addr: A, _s: ConnectionSettings) -> io::Result<TestStream>
            where
                A: ToSocketAddrs + Clone,
            {
                if addr.to_socket_addrs().is_ok() {
                    let count = CONN_COUNT.fetch_add(1, Ordering::SeqCst);
                    if count.is_multiple_of(20) {
                        Ok(TestStream(AtomicUsize::new(1)))
                    } else {
                        Err(io::Error::from(io::ErrorKind::ConnectionRefused))
                    }
                } else {
                    Err(io::Error::from(io::ErrorKind::ConnectionRefused))
                }
            }
            fn close(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Write for TestStream {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                let c = self.0.fetch_add(1, Ordering::SeqCst);
                if c == 10 {
                    Ok(buf.len())
                } else {
                    Err(io::Error::from(io::ErrorKind::TimedOut))
                }
            }
            fn flush(&mut self) -> io::Result<()> {
                Err(io::Error::from(io::ErrorKind::TimedOut))
            }
        }
        impl Read for TestStream {
            fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::from(io::ErrorKind::WouldBlock))
            }
        }
    }

    #[test]
    fn connect() {
        let addr = "127.0.0.1:80".to_string();
        let settings = ConnectionSettings {
            connect_retry_initial_delay: Duration::new(0, 1),
            connect_retry_max_delay: Duration::new(0, 1),
            connect_retry_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        Stream::<String, TestStream>::connect(addr, settings).unwrap();
    }

    #[test]
    fn connect_giveup() {
        let addr = "127.0.0.1".to_string();
        let settings = ConnectionSettings {
            connect_retry_initial_delay: Duration::from_millis(1),
            connect_retry_max_delay: Duration::from_millis(1),
            connect_retry_timeout: Duration::from_millis(5),
            ..Default::default()
        };
        let ret = Stream::<String, TestStream>::connect(addr, settings);
        assert_eq!(ret.err().unwrap().kind(), io::ErrorKind::ConnectionRefused);
    }

    #[test]
    fn reconnect() {
        let addr = "127.0.0.1:80".to_string();
        let settings = ConnectionSettings {
            connect_retry_initial_delay: Duration::new(0, 1),
            connect_retry_max_delay: Duration::new(0, 1),
            connect_retry_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        let mut ret = Stream::<String, TestStream>::connect(addr, settings).unwrap();
        ret.reconnect_within(Duration::MAX).unwrap();
    }

    #[test]
    fn read_and_write() {
        use super::*;
        use std::cell::RefCell;

        #[derive(Debug)]
        struct TS;
        #[allow(clippy::type_complexity)]
        static QUEUE: LazyLock<Mutex<RefCell<VecDeque<Result<usize, io::Error>>>>> =
            LazyLock::new(|| {
                let mut q = VecDeque::new();

                let scenario = vec![
                    Err(io::Error::from(io::ErrorKind::TimedOut)), // write ng.
                    Err(io::Error::from(io::ErrorKind::BrokenPipe)), // write ng.
                    Ok(1),                                         // write ok.
                    Err(io::Error::from(io::ErrorKind::WouldBlock)), // read ng.
                    Ok(55),                                        // read ok.
                ];
                for s in scenario {
                    q.push_back(s);
                }
                Mutex::new(RefCell::new(q))
            });

        impl Connect<TS> for TS {
            fn connect<A>(_addr: A, _s: ConnectionSettings) -> io::Result<TS>
            where
                A: ToSocketAddrs + Clone,
            {
                Ok(TS)
            }

            fn close(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Write for TS {
            fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
                let q = QUEUE.lock().unwrap();
                let mut q = q.borrow_mut();
                q.pop_front().unwrap()
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Read for TS {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let q = QUEUE.lock().unwrap();
                let mut q = q.borrow_mut();
                let a = q.pop_front().unwrap();
                if a.is_ok() {
                    let ack: [u8; 55] = [
                        0x81, 0xa3, 0x61, 0x63, 0x6b, 0xd9, 0x30, 0x5a, 0x6d, 0x46, 0x6c, 0x4e,
                        0x57, 0x5a, 0x6a, 0x4e, 0x6a, 0x45, 0x74, 0x59, 0x32, 0x55, 0x77, 0x5a,
                        0x43, 0x30, 0x30, 0x4e, 0x47, 0x45, 0x35, 0x4c, 0x57, 0x49, 0x31, 0x5a,
                        0x54, 0x4d, 0x74, 0x4d, 0x32, 0x59, 0x7a, 0x5a, 0x6a, 0x68, 0x69, 0x4e,
                        0x54, 0x51, 0x33, 0x5a, 0x6d, 0x45, 0x77,
                    ];
                    for (i, b) in ack.iter().enumerate() {
                        buf[i] = *b;
                    }
                    a
                } else {
                    a
                }
            }
        }

        let settings = ConnectionSettings {
            write_retry_timeout: Duration::from_secs(30),
            write_retry_max_delay: Duration::from_secs(1),
            write_retry_initial_delay: Duration::from_millis(10),
            read_retry_timeout: Duration::from_secs(30),
            read_retry_max_delay: Duration::from_secs(1),
            read_retry_initial_delay: Duration::from_millis(10),
            ..Default::default()
        };

        let mut stream: Stream<String, TS> = Stream::connect("addr".to_string(), settings).unwrap();
        (&mut stream)
            .write_and_read(&[0x01], "ZmFlNWZjNjEtY2UwZC00NGE5LWI1ZTMtM2YzZjhiNTQ3ZmEw")
            .unwrap()
    }

    #[test]
    fn close_twice_shuts_down_only_once() {
        use std::sync::atomic::AtomicUsize;

        static CLOSED: AtomicUsize = AtomicUsize::new(0);

        #[derive(Debug)]
        struct CS;
        impl Connect<CS> for CS {
            fn connect<A>(_addr: A, _s: ConnectionSettings) -> io::Result<CS>
            where
                A: ToSocketAddrs + Clone,
            {
                Ok(CS)
            }
            fn close(&mut self) -> io::Result<()> {
                if CLOSED.fetch_add(1, Ordering::SeqCst) == 0 {
                    Ok(())
                } else {
                    Err(io::Error::from(io::ErrorKind::NotConnected))
                }
            }
        }

        let mut stream: Stream<String, CS> =
            Stream::connect("addr".to_string(), ConnectionSettings::default()).unwrap();
        stream.close().unwrap();
        stream.close().unwrap();
        assert_eq!(CLOSED.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn reconnect_after_ack_mismatch() {
        use super::*;
        use std::sync::atomic::AtomicUsize;

        static CONNECTS: AtomicUsize = AtomicUsize::new(0);
        static READS: AtomicUsize = AtomicUsize::new(0);

        const CHUNK: &str = "ZmFlNWZjNjEtY2UwZC00NGE5LWI1ZTMtM2YzZjhiNTQ3ZmEw";

        #[derive(Debug)]
        struct MS;
        impl Connect<MS> for MS {
            fn connect<A>(_addr: A, _s: ConnectionSettings) -> io::Result<MS>
            where
                A: ToSocketAddrs + Clone,
            {
                CONNECTS.fetch_add(1, Ordering::SeqCst);
                Ok(MS)
            }
            fn close(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Write for MS {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Read for MS {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                // {"ack": CHUNK}; the first reply has a different ack.
                let mut reply = vec![0x81, 0xa3, b'a', b'c', b'k', 0xd9, 0x30];
                reply.extend_from_slice(CHUNK.as_bytes());
                if READS.fetch_add(1, Ordering::SeqCst) == 0 {
                    *reply.last_mut().unwrap() = b'x';
                }
                buf[..reply.len()].copy_from_slice(&reply);
                Ok(reply.len())
            }
        }

        let settings = ConnectionSettings {
            write_retry_timeout: Duration::from_secs(5),
            write_retry_max_delay: Duration::from_millis(10),
            write_retry_initial_delay: Duration::from_millis(1),
            read_retry_timeout: Duration::from_secs(5),
            read_retry_max_delay: Duration::from_millis(10),
            read_retry_initial_delay: Duration::from_millis(1),
            ..Default::default()
        };
        let mut stream: Stream<String, MS> = Stream::connect("addr".to_string(), settings).unwrap();

        // The mismatched reply fails the chunk right away and closes the connection.
        let ret = (&mut stream).write_and_read(&[0x01], CHUNK);
        assert!(
            matches!(ret, Err(StreamError::AckUnmatched(_, _))),
            "{:?}",
            ret
        );
        assert_eq!(READS.load(Ordering::SeqCst), 1);
        assert_eq!(CONNECTS.load(Ordering::SeqCst), 1);

        // The next chunk is sent on a new connection.
        (&mut stream).write_and_read(&[0x01], CHUNK).unwrap();
        assert_eq!(CONNECTS.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn read_continues_after_a_partial_reply() {
        use super::*;
        use std::sync::atomic::AtomicUsize;

        static READS: AtomicUsize = AtomicUsize::new(0);
        const CHUNK: &str = "ZmFlNWZjNjEtY2UwZC00NGE5LWI1ZTMtM2YzZjhiNTQ3ZmEw";

        #[derive(Debug)]
        struct PS;
        impl Connect<PS> for PS {
            fn connect<A>(_addr: A, _s: ConnectionSettings) -> io::Result<PS>
            where
                A: ToSocketAddrs + Clone,
            {
                Ok(PS)
            }
            fn close(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Write for PS {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Read for PS {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let mut reply = vec![0x81, 0xa3, b'a', b'c', b'k', 0xd9, 0x30];
                reply.extend_from_slice(CHUNK.as_bytes());
                // The reply arrives in two parts with a read timeout in between.
                let (part, n) = match READS.fetch_add(1, Ordering::SeqCst) {
                    0 => (&reply[..20], 20),
                    1 => return Err(io::Error::from(io::ErrorKind::WouldBlock)),
                    _ => (&reply[20..], reply.len() - 20),
                };
                buf[..n].copy_from_slice(part);
                Ok(n)
            }
        }

        let settings = ConnectionSettings {
            write_retry_timeout: Duration::from_secs(5),
            write_retry_max_delay: Duration::from_millis(10),
            write_retry_initial_delay: Duration::from_millis(1),
            read_retry_timeout: Duration::from_secs(5),
            read_retry_max_delay: Duration::from_millis(10),
            read_retry_initial_delay: Duration::from_millis(1),
            ..Default::default()
        };
        let mut stream: Stream<String, PS> = Stream::connect("addr".to_string(), settings).unwrap();
        (&mut stream).write_and_read(&[0x01], CHUNK).unwrap();
        assert_eq!(READS.load(Ordering::SeqCst), 3);
    }

    mod backoff {
        use super::super::{Backoff, RetryError};
        use std::cell::Cell;
        use std::time::{Duration, Instant};

        fn backoff(timeout: Duration) -> Backoff {
            Backoff {
                initial_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(5),
                timeout,
            }
        }

        #[test]
        fn retries_transient_errors_until_success() {
            let calls = Cell::new(0);
            let ret = backoff(Duration::from_secs(5)).retry(|| {
                calls.set(calls.get() + 1);
                if calls.get() < 3 {
                    Err(RetryError::Transient("transient"))
                } else {
                    Ok(calls.get())
                }
            });
            assert_eq!(ret.unwrap(), 3);
        }

        #[test]
        fn stops_at_a_permanent_error() {
            let calls = Cell::new(0);
            let ret: Result<(), _> = backoff(Duration::from_secs(5)).retry(|| {
                calls.set(calls.get() + 1);
                Err(RetryError::Permanent("permanent"))
            });
            assert!(matches!(ret, Err(RetryError::Permanent("permanent"))));
            assert_eq!(calls.get(), 1);
        }

        #[test]
        fn timeout_counts_the_time_spent_in_attempts() {
            // Each attempt takes 30ms, much longer than the sleeps between them, so the
            // timeout is reached by the time spent in the attempts.
            let calls = Cell::new(0);
            let start = Instant::now();
            let ret: Result<(), _> = backoff(Duration::from_millis(100)).retry(|| {
                calls.set(calls.get() + 1);
                std::thread::sleep(Duration::from_millis(30));
                Err(RetryError::Transient("transient"))
            });
            assert!(matches!(ret, Err(RetryError::Transient("transient"))));
            assert!(calls.get() >= 2, "calls: {}", calls.get());
            // Generous bound for slow runners; without the timeout this would never end.
            assert!(start.elapsed() < Duration::from_secs(2));
        }

        #[test]
        fn delays_do_not_sleep_past_the_timeout() {
            let b = Backoff {
                initial_delay: Duration::from_millis(50),
                max_delay: Duration::from_secs(5),
                timeout: Duration::from_millis(20),
            };
            // The first delay is at least 25ms, which would cross the 20ms timeout.
            assert_eq!(b.delays(Instant::now()).next(), None);
        }

        #[test]
        fn delays_saturate_instead_of_overflowing() {
            let huge = Backoff {
                initial_delay: Duration::MAX,
                max_delay: Duration::MAX,
                timeout: Duration::MAX,
            };
            // Neither the delay nor the timeout check panics.
            let mut delays = huge.delays(Instant::now());
            for _ in 0..5 {
                delays.next();
            }

            // With a normal timeout, such delays are past it.
            let b = Backoff {
                timeout: Duration::from_secs(3600),
                ..huge
            };
            assert_eq!(b.delays(Instant::now()).next(), None);
        }

        #[test]
        fn zero_initial_delay_still_grows() {
            let b = Backoff {
                initial_delay: Duration::ZERO,
                max_delay: Duration::from_secs(1),
                timeout: Duration::from_secs(3600),
            };
            let delays: Vec<_> = b.delays(Instant::now()).take(20).collect();
            assert!(delays.iter().all(|d| !d.is_zero()));
            assert!(delays.last().unwrap() > &Duration::from_millis(100));
        }

        #[test]
        fn delays_grow_by_1_5x_with_0_5_randomization_up_to_the_max() {
            let b = Backoff {
                initial_delay: Duration::from_millis(100),
                max_delay: Duration::from_millis(400),
                timeout: Duration::from_secs(3600),
            };
            // Intervals before randomization: 100, 150, 225, 337.5, then capped at 400.
            let intervals = [100.0, 150.0, 225.0, 337.5, 400.0, 400.0];
            for _ in 0..100 {
                for (delay, interval) in b.delays(Instant::now()).zip(intervals) {
                    let ms = delay.as_secs_f64() * 1000.0;
                    assert!(
                        ms >= interval * 0.5 - 1e-6 && ms < interval * 1.5 + 1e-6,
                        "delay {ms}ms for interval {interval}ms"
                    );
                }
            }
        }
    }

    #[test]
    fn reconnect_within_stops_at_the_limit() {
        use super::*;

        #[derive(Debug)]
        struct Refuse;
        impl Connect<Refuse> for Refuse {
            fn connect<A>(_addr: A, _s: ConnectionSettings) -> io::Result<Refuse>
            where
                A: ToSocketAddrs + Clone,
            {
                Err(io::Error::from(io::ErrorKind::ConnectionRefused))
            }
            fn close(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let settings = ConnectionSettings {
            connect_retry_initial_delay: Duration::from_millis(1),
            connect_retry_max_delay: Duration::from_millis(10),
            connect_retry_timeout: Duration::from_secs(60),
            ..Default::default()
        };
        let mut stream = Stream {
            addr: "addr".to_string(),
            stream: Refuse,
            settings,
            should_reconnect: true,
        };
        let start = Instant::now();
        assert!(stream.reconnect_within(Duration::from_millis(50)).is_err());
        // Stops around 50ms instead of the 60s connect retry timeout.
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}
