//! Helpers for integration tests that talk to a real fluentd.
//!
//! The tests run only when `FLUENTD_ADDR` is set (for example `127.0.0.1:24224`),
//! and they are skipped otherwise.

#![allow(dead_code)]

use log::{Level, LevelFilter, Log, Metadata, Record};
use serde::Serialize;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;

pub const TAGS: [&str; 5] = ["it.a", "it.b", "it.c", "it.d", "it.e"];

#[derive(Serialize)]
pub struct Rec {
    pub thread: u32,
    pub seq: u32,
}

/// Returns the fluentd address, or `None` to skip the test.
pub fn fluentd_addr() -> Option<String> {
    match std::env::var("FLUENTD_ADDR") {
        Ok(addr) if !addr.is_empty() => Some(addr),
        _ => {
            eprintln!("FLUENTD_ADDR is not set; skipping the test");
            None
        }
    }
}

/// Collects log messages from poston so that tests can check what happened.
pub struct CaptureLogger {
    records: Mutex<Vec<(Level, String)>>,
}

impl Log for CaptureLogger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        metadata.target().starts_with("poston") && metadata.level() <= Level::Info
    }

    fn log(&self, record: &Record) {
        if self.enabled(record.metadata()) {
            let msg = record.args().to_string();
            if record.level() <= Level::Warn {
                eprintln!("[{}] {}", record.level(), msg);
            }
            self.records.lock().unwrap().push((record.level(), msg));
        }
    }

    fn flush(&self) {}
}

impl CaptureLogger {
    /// Installs the logger once per test binary.
    pub fn install() -> &'static CaptureLogger {
        static LOGGER: OnceLock<CaptureLogger> = OnceLock::new();
        let logger = LOGGER.get_or_init(|| CaptureLogger {
            records: Mutex::new(Vec::new()),
        });
        if log::set_logger(logger).is_ok() {
            log::set_max_level(LevelFilter::Info);
        }
        logger
    }

    pub fn count(&self, level: Level, needle: &str) -> usize {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|(l, m)| *l == level && m.contains(needle))
            .count()
    }

    pub fn count_at_most(&self, level: Level) -> usize {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|(l, _)| *l <= level)
            .count()
    }
}

/// A TCP proxy in front of fluentd that can simulate an outage.
pub struct Proxy {
    addr: SocketAddr,
    down: Arc<AtomicBool>,
    conns: Arc<Mutex<Vec<TcpStream>>>,
}

impl Proxy {
    pub fn start(upstream: String) -> io::Result<Proxy> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let down = Arc::new(AtomicBool::new(false));
        let conns = Arc::new(Mutex::new(Vec::new()));

        let (down2, conns2) = (down.clone(), conns.clone());
        thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { continue };
                if down2.load(Ordering::SeqCst) {
                    // Refuse while down: close the connection right away.
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                // Connect to upstream before taking the lock, so that a slow connect does not
                // delay `set_down`.
                let Ok(server) = TcpStream::connect(&upstream) else {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                };
                // Check `down` again and register the connection under the lock, so that
                // `set_down` cannot miss a connection accepted at the same time.
                let mut conns = conns2.lock().unwrap();
                if down2.load(Ordering::SeqCst) {
                    let _ = client.shutdown(Shutdown::Both);
                    let _ = server.shutdown(Shutdown::Both);
                    continue;
                }
                conns.push(client.try_clone().unwrap());
                conns.push(server.try_clone().unwrap());
                drop(conns);
                pipe(client.try_clone().unwrap(), server.try_clone().unwrap());
                pipe(server, client);
            }
        });

        Ok(Proxy { addr, down, conns })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Starts an outage: closes the current connections and refuses new ones.
    pub fn set_down(&self) {
        let mut conns = self.conns.lock().unwrap();
        self.down.store(true, Ordering::SeqCst);
        for conn in conns.drain(..) {
            let _ = conn.shutdown(Shutdown::Both);
        }
    }

    /// Ends the outage.
    pub fn set_up(&self) {
        self.down.store(false, Ordering::SeqCst);
    }
}

fn pipe(mut from: TcpStream, mut to: TcpStream) {
    thread::spawn(move || {
        let mut buf = [0u8; 8192];
        loop {
            match from.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if to.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
            }
        }
        let _ = to.shutdown(Shutdown::Both);
        let _ = from.shutdown(Shutdown::Both);
    });
}
