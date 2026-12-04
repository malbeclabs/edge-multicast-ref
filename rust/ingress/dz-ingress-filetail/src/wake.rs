//! What wakes a connection waiting at the end of its files.
//!
//! On Linux, inotify: a directory watch reports a write to any file in it
//! within microseconds of the writer's `write`, where a timer cannot go below
//! the tokio timer's millisecond. A rescan once a second sits behind it and
//! catches what inotify misses: an overflowed queue, or a filesystem that does
//! not report. Elsewhere, a 10 ms wait on the injected clock, and every wake
//! at the end of a file rescans.
//!
//! The inotify instance is created at connect, not with the transport: the
//! venue's constructor runs before the runtime exists, and `AsyncFd` needs
//! one. The `notify` crate is not used because it starts a thread, and the
//! ingress crates start none.

use std::io;
use std::path::Path;
use std::time::Duration;

use dz_ingress_core::Clock;

/// How long a wait lasts where nothing reports a write.
#[cfg(not(target_os = "linux"))]
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// The wake for one connection.
pub(crate) struct Wake {
    #[cfg(target_os = "linux")]
    inotify: tokio::io::unix::AsyncFd<linux::Watcher>,
    /// Events are read into this fixed buffer and only `wd` and `mask` are
    /// parsed: `nix`'s `read_events` allocates per event.
    #[cfg(target_os = "linux")]
    events: Box<[u8; 4096]>,
    /// An event other than a write arrived, or the queue overflowed: a file
    /// may have been created, moved or removed, so a rescan is due now.
    rescan_due: bool,
    /// A watch could not be added. The once-a-second rescan still finds new
    /// files, so this is reported once and not treated as a fault.
    watch_failed: bool,
}

impl Wake {
    /// A wake for one connection.
    ///
    /// # Errors
    ///
    /// On Linux, the inotify instance could not be created. `EMFILE` and
    /// `ENOSPC` are the host's inotify limits.
    pub(crate) fn new() -> io::Result<Self> {
        Ok(Self {
            #[cfg(target_os = "linux")]
            inotify: linux::instance()?,
            #[cfg(target_os = "linux")]
            events: Box::new([0; 4096]),
            rescan_due: false,
            watch_failed: false,
        })
    }

    /// Whether this wake is a timer and nothing reports a write: every wake
    /// at the end of a file then rescans.
    pub(crate) const fn polled() -> bool {
        cfg!(not(target_os = "linux"))
    }

    /// Watches a directory the walk listed. A directory watch reports writes
    /// to the files in it, so no file watch is needed.
    pub(crate) fn watch(&mut self, dir: &Path) {
        #[cfg(target_os = "linux")]
        if let Err(error) = linux::watch(self.inotify.get_ref(), dir) {
            if !self.watch_failed {
                eprintln!(
                    "dz-ingress-filetail: no inotify watch on {} ({error}); new lines there are \
                     found by the rescan, up to a second late. Raise fs.inotify.max_user_watches \
                     if the host is at its limit.",
                    dir.display()
                );
            }
            self.watch_failed = true;
        }
        #[cfg(not(target_os = "linux"))]
        let _ = dir;
    }

    /// Whether a rescan is due because of what the wake saw, clearing it.
    pub(crate) fn take_rescan_due(&mut self) -> bool {
        std::mem::take(&mut self.rescan_due)
    }

    /// Waits for the first of a reported change and `duration` on `clock`.
    pub(crate) async fn wait(&mut self, clock: &dyn Clock, duration: Duration) {
        #[cfg(target_os = "linux")]
        {
            let mut sleep = clock.sleep(duration);
            let inotify = &self.inotify;
            let events = &mut self.events;
            let rescan_due = &mut self.rescan_due;
            std::future::poll_fn(|cx| {
                if linux::poll_events(inotify, events, rescan_due, cx).is_ready() {
                    return std::task::Poll::Ready(());
                }
                sleep.as_mut().poll(cx)
            })
            .await;
        }
        #[cfg(not(target_os = "linux"))]
        {
            clock.sleep(duration.min(POLL_INTERVAL)).await;
            self.rescan_due = true;
        }
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::io;
    use std::os::fd::{AsFd, AsRawFd, RawFd};
    use std::path::Path;
    use std::task::{Context, Poll};

    use nix::sys::inotify::{AddWatchFlags, InitFlags, Inotify};
    use tokio::io::unix::AsyncFd;

    /// What every watched directory reports: a write, and anything that may
    /// add, move or remove a file of the series.
    const MASK: AddWatchFlags = AddWatchFlags::IN_MODIFY
        .union(AddWatchFlags::IN_CREATE)
        .union(AddWatchFlags::IN_MOVED_TO)
        .union(AddWatchFlags::IN_MOVED_FROM)
        .union(AddWatchFlags::IN_DELETE)
        .union(AddWatchFlags::IN_DELETE_SELF)
        .union(AddWatchFlags::IN_MOVE_SELF);

    /// The fixed part of one event: `wd`, `mask`, `cookie`, `len`.
    const HEADER: usize = 16;

    /// The instance, as a descriptor tokio can register.
    pub(super) struct Watcher(Inotify);

    impl AsRawFd for Watcher {
        fn as_raw_fd(&self) -> RawFd {
            self.0.as_fd().as_raw_fd()
        }
    }

    pub(super) fn instance() -> io::Result<AsyncFd<Watcher>> {
        let inotify = Inotify::init(InitFlags::IN_NONBLOCK | InitFlags::IN_CLOEXEC)
            .map_err(io::Error::from)?;
        AsyncFd::new(Watcher(inotify))
    }

    pub(super) fn watch(watcher: &Watcher, dir: &Path) -> io::Result<()> {
        watcher
            .0
            .add_watch(dir, MASK)
            .map(drop)
            .map_err(io::Error::from)
    }

    /// Reads every queued event when the descriptor is readable, marking a
    /// rescan due for anything but a write. `Ready` when anything was read.
    ///
    /// `Pending` only from `poll_read_ready`, which is what registers the
    /// task's waker. A readiness with nothing behind it, an epoll report for
    /// events an earlier call already read, is cleared and readiness polled
    /// again: returning `Pending` straight after it would leave no waker on
    /// the descriptor, and a write then would wait for the next timer.
    pub(super) fn poll_events(
        inotify: &AsyncFd<Watcher>,
        events: &mut [u8; 4096],
        rescan_due: &mut bool,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        loop {
            let mut guard = match inotify.poll_read_ready(cx) {
                Poll::Ready(Ok(guard)) => guard,
                Poll::Ready(Err(_)) => {
                    // The descriptor is unusable as a wake. The rescan still
                    // runs on the clock, so fall back to it rather than spin.
                    *rescan_due = true;
                    return Poll::Pending;
                }
                Poll::Pending => return Poll::Pending,
            };
            let mut read_any = false;
            loop {
                let read = guard.try_io(|watcher| {
                    nix::unistd::read(watcher.get_ref().0.as_fd(), &mut events[..])
                        .map_err(io::Error::from)
                });
                match read {
                    // `WouldBlock`: `try_io` has cleared the readiness.
                    Err(_) => break,
                    // Not something inotify returns; cleared so the next
                    // poll waits rather than spins.
                    Ok(Ok(0)) => {
                        guard.clear_ready();
                        break;
                    }
                    Ok(Ok(n)) => {
                        read_any = true;
                        if any_but_writes(&events[..n]) {
                            *rescan_due = true;
                        }
                    }
                    Ok(Err(_)) => {
                        read_any = true;
                        *rescan_due = true;
                        break;
                    }
                }
            }
            if read_any {
                return Poll::Ready(());
            }
        }
    }

    /// Whether any event in `bytes` is other than `IN_MODIFY`: a create, a
    /// move, a delete, the queue overflowing, or a watch going away.
    fn any_but_writes(bytes: &[u8]) -> bool {
        let modify = AddWatchFlags::IN_MODIFY.bits();
        let mut at = 0;
        while at + HEADER <= bytes.len() {
            let field = |offset: usize| {
                let mut word = [0u8; 4];
                word.copy_from_slice(&bytes[at + offset..at + offset + 4]);
                u32::from_ne_bytes(word)
            };
            let mask = field(4);
            let len = field(12) as usize;
            if mask & !modify != 0 {
                return true;
            }
            at += HEADER + len;
        }
        false
    }

    #[cfg(test)]
    mod tests {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::task::{Wake, Waker};
        use std::time::Duration;

        use super::*;

        /// The task's waker, remembering whether it was woken through here.
        struct Forward {
            woken: AtomicBool,
            task: Waker,
        }

        impl Wake for Forward {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.woken.store(true, Ordering::SeqCst);
                self.task.wake_by_ref();
            }
        }

        #[test]
        fn a_readiness_with_nothing_behind_it_leaves_the_waker_registered() {
            // An epoll report for events an earlier call already read: the
            // first read finds nothing. Returning `Pending` then, with no
            // waker on the descriptor, left the next write unseen until a
            // timer fired.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()
                .expect("a runtime");
            runtime.block_on(async {
                let dir = tempfile::tempdir().expect("a temporary directory");
                let inotify = instance().expect("an inotify instance");
                watch(inotify.get_ref(), dir.path()).expect("a watch");
                std::fs::write(dir.path().join("a"), b"x").expect("written");

                // Ready, and the readiness kept; then the events read behind
                // its back, so the next read finds nothing.
                drop(inotify.readable().await.expect("readable"));
                let mut drained = [0u8; 4096];
                let n = nix::unistd::read(inotify.get_ref().0.as_fd(), &mut drained)
                    .expect("the events");
                assert!(n > 0);

                // The descriptor is polled with a waker that says whether it
                // was woken. The timeout's timer wakes the task too, and a
                // poll then finds the write, so only the waker tells an
                // inotify wake from a timer one.
                let mut events = Box::new([0u8; 4096]);
                let mut rescan_due = false;
                let mut forward: Option<Arc<Forward>> = None;
                let read = tokio::time::timeout(
                    Duration::from_secs(2),
                    std::future::poll_fn(|cx| {
                        let first = forward.is_none();
                        let forward = forward.get_or_insert_with(|| {
                            Arc::new(Forward {
                                woken: AtomicBool::new(false),
                                task: cx.waker().clone(),
                            })
                        });
                        let waker = Waker::from(Arc::clone(forward));
                        let mut inner = Context::from_waker(&waker);
                        let polled =
                            poll_events(&inotify, &mut events, &mut rescan_due, &mut inner);
                        if first {
                            assert!(polled.is_pending(), "nothing to read yet");
                            std::fs::write(dir.path().join("b"), b"y").expect("written");
                        }
                        polled
                    }),
                )
                .await;
                assert!(read.is_ok(), "the write was never read");
                assert!(
                    forward.is_some_and(|forward| forward.woken.load(Ordering::SeqCst)),
                    "the write after the empty read did not wake the waker it was polled with"
                );
            });
        }

        fn event(mask: u32, name: &[u8]) -> Vec<u8> {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&1i32.to_ne_bytes());
            bytes.extend_from_slice(&mask.to_ne_bytes());
            bytes.extend_from_slice(&0u32.to_ne_bytes());
            bytes.extend_from_slice(&(name.len() as u32).to_ne_bytes());
            bytes.extend_from_slice(name);
            bytes
        }

        #[test]
        fn only_a_queue_of_writes_leaves_the_rescan_on_its_clock() {
            let modify = AddWatchFlags::IN_MODIFY.bits();
            let create = AddWatchFlags::IN_CREATE.bits();
            let overflow = AddWatchFlags::IN_Q_OVERFLOW.bits();
            // A name whose bytes would read as a create if the parse did not
            // step over names by their length.
            let tricky_name = event(create, &[]);
            let writes: Vec<u8> = [event(modify, &tricky_name), event(modify, &[])].concat();
            assert!(
                !any_but_writes(&writes),
                "names are stepped over, not parsed"
            );
            let with_create: Vec<u8> = [event(modify, &[0; 16]), event(create, &[0; 16])].concat();
            assert!(
                any_but_writes(&with_create),
                "an event after a named one is read"
            );
            assert!(any_but_writes(&event(overflow, &[])));
        }
    }
}
