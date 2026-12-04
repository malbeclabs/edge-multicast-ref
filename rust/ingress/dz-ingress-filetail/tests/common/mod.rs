//! What the behavior suites share: a clock that advances itself, a way to
//! poll a future without waiting, and a file series in a temporary directory.
//!
//! # How these suites stay free of sleeps
//!
//! The clock is a [`TestClock`], which advances when it is asked to wait, so a
//! one-second liveness cadence or a five-second grace costs nothing. And
//! [`Harness::block_on`] **panics on a `Pending` that did not wake itself**:
//! a future that waits on anything but the clock fails the suite instead of
//! hanging it. The one test that does wait, on inotify, says so and runs its
//! own runtime.

#![allow(dead_code)]

use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use dz_adapter_core::ConnectionId;
use dz_ingress_core::{BoxFuture, Clock, IngressError, Input, Received};
use dz_ingress_filetail::{FileTailConfig, FileTailInput};

pub const CONNECTION: ConnectionId = ConnectionId::new("book-a");

/// The wall clock's first reading. Every reading after it is one more, so two
/// reads never share a stamp and a test can tell which read a line came in.
///
/// It is in October 2025, before any file these suites write, so a file's
/// real mtime always counts as a recent write at rotation and the old file
/// enters grace. A test about finished files sets their mtimes with
/// [`set_mtime`].
pub const WALL_NS: u64 = 1_760_000_000_000_000_000;

/// A clock that advances when it is asked to wait, and remembers by how much.
#[derive(Default)]
pub struct TestClock {
    steady_ns: Mutex<u64>,
    wall_reads: AtomicU64,
    slept: Mutex<Vec<Duration>>,
}

impl TestClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Moves time on without a wait.
    pub fn advance(&self, by: Duration) {
        let mut steady = self.steady_ns.lock().expect("clock");
        *steady = steady.saturating_add(u64::try_from(by.as_nanos()).expect("a test duration"));
    }

    /// Every wait asked for, in order.
    pub fn slept(&self) -> Vec<Duration> {
        self.slept.lock().expect("clock").clone()
    }

    /// The steady reading now, without going through the trait.
    pub fn steady_ns_now(&self) -> u64 {
        *self.steady_ns.lock().expect("clock")
    }

    /// The wall reading the next call will return.
    pub fn next_wall_ns(&self) -> u64 {
        WALL_NS + self.wall_reads.load(Ordering::SeqCst)
    }
}

impl Clock for TestClock {
    fn wall_ns(&self) -> u64 {
        WALL_NS + self.wall_reads.fetch_add(1, Ordering::SeqCst)
    }

    fn steady_ns(&self) -> u64 {
        *self.steady_ns.lock().expect("clock")
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        self.slept.lock().expect("clock").push(duration);
        self.advance(duration);
        Box::pin(std::future::ready(()))
    }
}

/// A waker that counts its wakes.
#[derive(Default)]
pub struct CountingWaker {
    pub wakes: AtomicUsize,
}

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

/// A runtime to be inside of, and a way to poll by hand inside it.
///
/// Inside, because the inotify wake registers with the runtime's reactor at
/// connect. By hand, because nothing in these suites should ever need the
/// reactor to fire: the clock is ready at once.
pub struct Harness {
    runtime: tokio::runtime::Runtime,
    pub waker: Arc<CountingWaker>,
    /// How many times a future returned `Pending` having woken itself.
    pub yields: usize,
}

impl Harness {
    pub fn new() -> Self {
        Self {
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()
                .expect("a runtime"),
            waker: Arc::new(CountingWaker::default()),
            yields: 0,
        }
    }

    /// Polls `future` to completion, re-polling only when it woke itself.
    pub fn block_on<F: Future>(&mut self, future: F) -> F::Output {
        let _inside = self.runtime.enter();
        let waker = Waker::from(Arc::clone(&self.waker));
        let mut context = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            let before = self.waker.wakes.load(Ordering::SeqCst);
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => {
                    assert!(
                        self.waker.wakes.load(Ordering::SeqCst) > before,
                        "a future in this suite waited on something outside the process; the \
                         transport may only await the clock it was given, or yield to itself"
                    );
                    self.yields += 1;
                }
            }
        }
    }

    /// The runtime, for the one test that really waits.
    pub fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }
}

/// What one receive gave, owned so the test can hold it past the next one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Got {
    Line(String),
    Liveness,
    Idle,
}

impl Got {
    pub fn line(text: &str) -> Self {
        Self::Line(text.to_string())
    }
}

/// One receive, owned.
pub fn recv(
    harness: &mut Harness,
    input: &mut FileTailInput,
    budget: Option<Duration>,
) -> Result<Got, IngressError> {
    harness.block_on(async {
        Ok(match input.recv(budget).await? {
            Received::Payload { bytes, .. } => {
                Got::Line(String::from_utf8(bytes.to_vec()).expect("test lines are UTF-8"))
            }
            Received::Liveness => Got::Liveness,
            Received::Idle => Got::Idle,
        })
    })
}

/// One receive that must be a line, with its stamp.
pub fn recv_stamped(harness: &mut Harness, input: &mut FileTailInput) -> (String, Option<u64>) {
    harness.block_on(async {
        match input.recv(None).await {
            Ok(Received::Payload { bytes, ts_ns }) => {
                (String::from_utf8(bytes.to_vec()).expect("UTF-8"), ts_ns)
            }
            other => panic!("expected a line, got {other:?}"),
        }
    })
}

/// The next line, past any liveness. Panics on anything else.
pub fn next_line(harness: &mut Harness, input: &mut FileTailInput) -> String {
    for _ in 0..10 {
        match recv(harness, input, None) {
            Ok(Got::Line(line)) => return line,
            Ok(Got::Liveness) => continue,
            other => panic!("expected a line, got {other:?}"),
        }
    }
    panic!("ten liveness answers and no line");
}

pub fn connect(harness: &mut Harness, input: &mut FileTailInput) -> Result<(), IngressError> {
    harness.block_on(input.connect(Duration::from_secs(5)))
}

pub fn shutdown(harness: &mut Harness, input: &mut FileTailInput) {
    harness.block_on(input.shutdown());
}

/// A temporary directory holding one file series.
pub struct Series {
    pub dir: tempfile::TempDir,
}

impl Series {
    pub fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("a temporary directory"),
        }
    }

    /// The root every hourly series in these suites shares.
    pub fn root(&self) -> PathBuf {
        self.dir.path().join("hourly")
    }

    /// `<root>/{yyyy}{mm}{dd}/{H}`.
    pub fn pattern(&self) -> String {
        format!("{}/{{yyyy}}{{mm}}{{dd}}/{{H}}", self.root().display())
    }

    /// A path below the root, as `20261203/14`.
    pub fn file(&self, below_root: &str) -> PathBuf {
        self.root().join(below_root)
    }

    /// Appends `bytes` to a file below the root, creating it and its
    /// directory as needed.
    pub fn append(&self, below_root: &str, bytes: &[u8]) {
        let path = self.file(below_root);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("the directory");
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .expect("the file opens");
        file.write_all(bytes).expect("the write");
    }

    /// The table, with `extra` lines after `path`.
    pub fn config(&self, extra: &str) -> FileTailConfig {
        let text = format!("path = \"{}\"\n{extra}", self.pattern());
        toml::from_str(&text).expect("the table parses")
    }

    pub fn input(&self, clock: &Arc<TestClock>, extra: &str) -> FileTailInput {
        let clock: Arc<dyn Clock> = Arc::clone(clock) as Arc<dyn Clock>;
        FileTailInput::new(CONNECTION, &self.config(extra), clock).expect("the table is valid")
    }
}

pub fn truncate(path: &Path, len: u64) {
    File::options()
        .write(true)
        .open(path)
        .expect("opens")
        .set_len(len)
        .expect("truncates");
}

/// Sets a file's mtime to `ns` after the Unix epoch.
pub fn set_mtime(path: &Path, ns: u64) {
    File::options()
        .write(true)
        .open(path)
        .expect("opens")
        .set_modified(std::time::UNIX_EPOCH + Duration::from_nanos(ns))
        .expect("sets the mtime");
}

/// A path whose permissions are set to `mode` until this is dropped, when
/// they go back to what they were, so the temporary directory can be
/// removed even when the test fails.
pub struct Chmod {
    path: PathBuf,
    was: std::fs::Permissions,
}

impl Chmod {
    pub fn new(path: &Path, mode: u32) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let was = std::fs::metadata(path).expect("exists").permissions();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
        Self {
            path: path.to_path_buf(),
            was,
        }
    }
}

impl Drop for Chmod {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(&self.path, self.was.clone());
    }
}

/// Whether permissions bind this process: they do not for root, and a test
/// that needs a refusal has nothing to show then.
pub fn permissions_bind(series: &Series) -> bool {
    let probe = series.dir.path().join("probe");
    std::fs::create_dir(&probe).expect("the probe directory");
    let refused = {
        let _closed = Chmod::new(&probe, 0o000);
        std::fs::read_dir(&probe).is_err()
    };
    std::fs::remove_dir(&probe).expect("the probe goes");
    if !refused {
        eprintln!("permissions do not bind this process; the test has nothing to show");
    }
    refused
}

/// The next answer that is not liveness, within `tries` receives.
pub fn past_liveness(
    harness: &mut Harness,
    input: &mut FileTailInput,
    tries: usize,
) -> Result<Got, IngressError> {
    for _ in 0..tries {
        match recv(harness, input, None) {
            Ok(Got::Liveness) => continue,
            other => return other,
        }
    }
    panic!("{tries} liveness answers in a row");
}
