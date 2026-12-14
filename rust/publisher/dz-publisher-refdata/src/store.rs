//! Where the persisted state lives, behind a trait, and the two writers that
//! must never both be it.

use std::sync::{Arc, Mutex, MutexGuard};

/// The persisted state, as this crate reaches it.
///
/// Five operations, in the order they are called: claim the directory, read
/// what is in it, cut a torn end off it, replace it, and add to it. Everything
/// about *what* is written is [`StateRecord`](crate::StateRecord)'s;
/// everything about *where* is an implementation of this.
///
/// # Why this is a trait
///
/// So that every property this crate promises is testable without a
/// filesystem: a claim that is already held, a read that fails, a write that
/// fails, and a record that is present but damaged are four behaviours a real
/// directory will only produce if a test can arrange a broken one, and
/// arranging one costs privileges a test suite should not need. They are all
/// four reachable through [`MemoryStore`].
///
/// It is also what the recorder needs. Re-running a venue's listings offline
/// must mint the same `Instrument ID`s the capture carries, and must not write
/// a single byte into the live publisher's state directory while doing it.
///
/// # The order is not a suggestion
///
/// [`Registry::open`](crate::Registry::open) calls [`claim`](Self::claim)
/// before [`load`](Self::load), and never calls [`store`](Self::store) without
/// having claimed. An implementation may assume that order; it may not rely on
/// the caller for the exclusion itself, because the caller is what the
/// exclusion is protecting the directory from.
pub trait StateStore {
    /// Take exclusive use of the state directory for as long as this store
    /// lives.
    ///
    /// # Errors
    ///
    /// [`StateError::AlreadyHeld`] when another live writer holds it, which is
    /// the single-writer guard refusing to start a second publisher on one
    /// directory. Any other [`StateError`] is a directory that could not be
    /// claimed at all.
    fn claim(&mut self) -> Result<(), StateError>;

    /// The persisted record, or `Ok(None)` for a directory that holds none.
    ///
    /// `Ok(None)` and `Err` are kept apart deliberately: the first is a
    /// publisher that has never minted an ID, and the second is one whose
    /// minted IDs are unreadable. Those take opposite actions.
    ///
    /// # Errors
    ///
    /// [`StateError::Read`] for a record that exists and could not be read.
    fn load(&mut self) -> Result<Option<Vec<u8>>, StateError>;

    /// Replace the persisted record.
    ///
    /// Must be atomic against a reader: after this returns, whether it returned
    /// an error or not, a subsequent [`load`](Self::load) sees either the whole
    /// previous record or the whole new one. A partially written record would
    /// be read back as a damaged one, and a damaged one stops the publisher
    /// starting.
    ///
    /// # Errors
    ///
    /// [`StateError::NotReplaced`] when the record is still the previous one,
    /// and nothing of the new one is left taking up room in the directory.
    /// The caller can go on appending to it, which is what a compaction that
    /// failed on a full disk does.
    ///
    /// [`StateError::Write`] when which of the two a later load sees is not
    /// known. The caller treats this as a fault and mints nothing further: an
    /// `Instrument ID` that was published but not persisted is one that
    /// resolves to nothing after a restart.
    fn store(&mut self, record: &[u8]) -> Result<(), StateError>;

    /// Add bytes to the end of the persisted record.
    ///
    /// The bytes are durable when this returns `Ok`. After an error, a
    /// subsequent [`load`](Self::load) sees the record without them, with a
    /// prefix of them, or with all of them: a flush that fails does not take
    /// back the write before it. A prefix of one line has no newline, and the
    /// reader drops exactly that. A whole line reads back as the mint or
    /// restatement it is, of an instrument that was never admitted, which
    /// costs an ID that is never re-issued and nothing else. It is never
    /// called on a directory holding no record: the first write is always a
    /// [`store`](Self::store).
    ///
    /// # Errors
    ///
    /// [`StateError::Write`]. The caller treats this as the fault
    /// [`store`](Self::store) is treated as.
    fn append(&mut self, bytes: &[u8]) -> Result<(), StateError>;

    /// Add bytes to the end of the persisted record, leaving them to the next
    /// [`flush`](Self::flush) to make durable.
    ///
    /// How a listings poll that mints many IDs pays for one flush rather than
    /// one each: nothing a poll admits reaches the wire before the poll ends,
    /// and the poll's end flushes. The bytes are in the record as far as a
    /// later [`load`](Self::load) in this process is concerned; what waits is
    /// only their survival of a power loss. The default appends and flushes at
    /// once, which is always correct and only slower.
    ///
    /// # Errors
    ///
    /// [`StateError::Write`], treated as [`append`](Self::append)'s is.
    fn append_unflushed(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        self.append(bytes)
    }

    /// Make every byte appended through
    /// [`append_unflushed`](Self::append_unflushed) since the last flush
    /// durable. Nothing to do when there are none.
    ///
    /// # Errors
    ///
    /// [`StateError::Write`]. The caller treats this as the fault a failed
    /// [`append`](Self::append) is: the lines are in the record, and whether
    /// they would survive a power loss is not known.
    fn flush(&mut self) -> Result<(), StateError> {
        Ok(())
    }

    /// Cut the persisted record back to its first `len` bytes, durably.
    ///
    /// How a torn final line is taken off at open. Shortening a file needs no
    /// free space, so a publisher whose last append ran the disk out of room
    /// still starts and serves every `Instrument ID` it had minted, where a
    /// rewrite would need room for the whole record.
    ///
    /// # Errors
    ///
    /// [`StateError::Write`]. The caller refuses to start: the next append
    /// would otherwise run on from the torn line.
    fn truncate(&mut self, len: usize) -> Result<(), StateError>;
}

/// What the state directory can refuse.
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    /// Another live writer holds this directory.
    ///
    /// **The holder wins.** See
    /// [`Registry::open`](crate::Registry::open) for why the newcomer is the
    /// one that fails.
    #[error("the state directory is held by another live writer")]
    AlreadyHeld,

    #[error("the state directory could not be claimed")]
    Claim(#[source] std::io::Error),

    #[error("the persisted record could not be read")]
    Read(#[source] std::io::Error),

    #[error("the persisted record could not be written")]
    Write(#[source] std::io::Error),

    /// A [`store`](StateStore::store) that failed and left the previous
    /// record in place.
    #[error("the persisted record could not be replaced, and is the one it was")]
    NotReplaced(#[source] std::io::Error),
}

/// A state directory that is not one.
///
/// Cloning hands back **another writer onto the same directory**, which is what
/// makes the single-writer guard testable: two clones are two publishers
/// pointed at one `state_dir`, and the second [`claim`](StateStore::claim) is
/// refused exactly as the filesystem would refuse it. Dropping the writer that
/// holds the claim releases it, which is what happens to a real claim when the
/// process holding it dies.
///
/// This is also the store an offline re-run uses, where nothing should reach a
/// disk at all.
#[derive(Debug, Default)]
pub struct MemoryStore {
    directory: Arc<Mutex<Directory>>,
    /// Whether this particular writer is the one holding the claim, so that
    /// dropping a refused writer does not release the incumbent's.
    holds_claim: bool,
}

impl Clone for MemoryStore {
    /// Another writer onto the same directory, holding no claim of its own.
    ///
    /// Written out rather than derived: a derived clone of the writer that
    /// holds the claim would hold it too, and dropping that clone would
    /// release the incumbent's claim without the incumbent stopping - which is
    /// the one state the guard exists to make impossible.
    fn clone(&self) -> Self {
        Self {
            directory: Arc::clone(&self.directory),
            holds_claim: false,
        }
    }
}

#[derive(Debug, Default)]
struct Directory {
    record: Option<Vec<u8>>,
    claimed: bool,
    read_fails: Option<String>,
    write_fails: Option<String>,
    store_fails: Option<String>,
    flush_fails: Option<String>,
    stores: usize,
    appends: usize,
    /// Appended and not yet flushed.
    unflushed: bool,
    flushes: usize,
}

impl MemoryStore {
    /// An empty directory, unclaimed.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The record as it stands, for a caller checking what was persisted.
    #[must_use]
    pub fn record(&self) -> Option<Vec<u8>> {
        self.lock().record.clone()
    }

    /// How many times the record has been replaced whole.
    #[must_use]
    pub fn stores(&self) -> usize {
        self.lock().stores
    }

    /// How many times appended bytes have been flushed, by
    /// [`append`](StateStore::append) or by [`flush`](StateStore::flush).
    #[must_use]
    pub fn flushes(&self) -> usize {
        self.lock().flushes
    }

    /// How many times bytes have been appended to the record.
    #[must_use]
    pub fn appends(&self) -> usize {
        self.lock().appends
    }

    /// Put bytes in the directory without going through a writer, to stand in
    /// for a record damaged by something outside this process.
    pub fn set_record(&self, record: Vec<u8>) {
        self.lock().record = Some(record);
    }

    /// Make every read fail, standing in for a record that exists and cannot be
    /// read.
    pub fn break_reads(&self, message: &str) {
        self.lock().read_fails = Some(message.to_owned());
    }

    /// Make every write fail, whole or appended, standing in for a full or
    /// read-only directory.
    pub fn break_writes(&self, message: &str) {
        self.lock().write_fails = Some(message.to_owned());
    }

    /// Make every replacement of the record fail and leave it as it was,
    /// while appends go on landing: a disk with room for a line and not for
    /// the whole record.
    pub fn break_stores(&self, message: &str) {
        self.lock().store_fails = Some(message.to_owned());
    }

    /// Make every write land whole and then fail, standing in for a
    /// `sync_data` that fails after the write before it went through, or a
    /// directory sync that fails after the rename.
    pub fn break_flushes(&self, message: &str) {
        self.lock().flush_fails = Some(message.to_owned());
    }

    /// Let writes through again.
    pub fn repair_writes(&self) {
        let mut directory = self.lock();
        directory.write_fails = None;
        directory.store_fails = None;
        directory.flush_fails = None;
    }

    fn lock(&self) -> MutexGuard<'_, Directory> {
        self.directory
            .lock()
            .unwrap_or_else(|held| held.into_inner())
    }
}

impl StateStore for MemoryStore {
    fn claim(&mut self) -> Result<(), StateError> {
        let mut directory = self.lock();
        if directory.claimed {
            return Err(StateError::AlreadyHeld);
        }
        directory.claimed = true;
        drop(directory);
        self.holds_claim = true;
        Ok(())
    }

    fn load(&mut self) -> Result<Option<Vec<u8>>, StateError> {
        let directory = self.lock();
        if let Some(message) = &directory.read_fails {
            return Err(StateError::Read(std::io::Error::other(message.clone())));
        }
        Ok(directory.record.clone())
    }

    fn store(&mut self, record: &[u8]) -> Result<(), StateError> {
        let mut directory = self.lock();
        if let Some(message) = directory
            .write_fails
            .as_ref()
            .or(directory.store_fails.as_ref())
        {
            return Err(StateError::NotReplaced(std::io::Error::other(
                message.clone(),
            )));
        }
        // Assigned whole, so a reader never sees half of it - the same property
        // the atomic rename buys on a real filesystem.
        directory.record = Some(record.to_vec());
        directory.stores += 1;
        if let Some(message) = &directory.flush_fails {
            return Err(StateError::Write(std::io::Error::other(message.clone())));
        }
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        let mut directory = self.lock();
        if let Some(message) = &directory.write_fails {
            return Err(StateError::Write(std::io::Error::other(message.clone())));
        }
        directory
            .record
            .get_or_insert_with(Vec::new)
            .extend_from_slice(bytes);
        // Counted before the flush can fail: the bytes are in the record
        // either way.
        directory.appends += 1;
        if let Some(message) = &directory.flush_fails {
            return Err(StateError::Write(std::io::Error::other(message.clone())));
        }
        directory.flushes += 1;
        directory.unflushed = false;
        Ok(())
    }

    fn append_unflushed(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        let mut directory = self.lock();
        if let Some(message) = &directory.write_fails {
            return Err(StateError::Write(std::io::Error::other(message.clone())));
        }
        directory
            .record
            .get_or_insert_with(Vec::new)
            .extend_from_slice(bytes);
        directory.appends += 1;
        directory.unflushed = true;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), StateError> {
        let mut directory = self.lock();
        if !directory.unflushed {
            return Ok(());
        }
        if let Some(message) = &directory.flush_fails {
            return Err(StateError::Write(std::io::Error::other(message.clone())));
        }
        directory.flushes += 1;
        directory.unflushed = false;
        Ok(())
    }

    fn truncate(&mut self, len: usize) -> Result<(), StateError> {
        let mut directory = self.lock();
        if let Some(message) = &directory.write_fails {
            return Err(StateError::Write(std::io::Error::other(message.clone())));
        }
        if let Some(record) = &mut directory.record {
            record.truncate(len);
        }
        Ok(())
    }
}

impl Drop for MemoryStore {
    fn drop(&mut self) {
        if self.holds_claim {
            self.lock().claimed = false;
        }
    }
}
