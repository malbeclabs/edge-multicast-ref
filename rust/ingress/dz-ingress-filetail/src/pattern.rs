//! The path pattern: which files belong to a file series, and in what order.
//!
//! A writer that rotates by the hour names its files after the hour, and the
//! names do not sort. `9` comes after `10` in byte order, and a reader that
//! followed name order would read the tenth hour before the ninth. Modification
//! times are no better: they move with every write and say nothing about which
//! file the writer opened first. So the order comes from the fields of the
//! pattern, read as numbers, compared in a fixed significance: year, month,
//! day, hour, sequence. See the design, Part 2, "The path pattern".

use std::cmp::Ordering;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// One field a component of the pattern may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    /// `{yyyy}`: four digits.
    Year,
    /// `{mm}`: two digits, `01` to `12`.
    Month,
    /// `{dd}`: two digits, `01` to `31`.
    Day,
    /// `{HH}`: two digits, `00` to `23`.
    HourPadded,
    /// `{H}`: `0` to `23`, no leading zero.
    Hour,
    /// `{seq}`: one to 19 digits, compared as a number.
    Seq,
}

impl Field {
    /// The field a name between braces stands for.
    fn named(name: &str) -> Option<Self> {
        match name {
            "yyyy" => Some(Self::Year),
            "mm" => Some(Self::Month),
            "dd" => Some(Self::Day),
            "HH" => Some(Self::HourPadded),
            "H" => Some(Self::Hour),
            "seq" => Some(Self::Seq),
            _ => None,
        }
    }

    /// Its place in the key, most significant first. Both hour spellings are
    /// one place: a pattern holds at most one of them.
    const fn rank(self) -> usize {
        match self {
            Self::Year => 0,
            Self::Month => 1,
            Self::Day => 2,
            Self::HourPadded | Self::Hour => 3,
            Self::Seq => 4,
        }
    }

    /// Whether the field's width depends on its value. Such a field must end
    /// where its digits end, so a name has one reading.
    const fn is_variable(self) -> bool {
        matches!(self, Self::Hour | Self::Seq)
    }

    /// Reads the field at the front of `text`, returning its value and the
    /// number of bytes it took, or `None` when `text` does not start with a
    /// value this field accepts.
    fn read(self, text: &[u8]) -> Option<(u64, usize)> {
        let digits = text.iter().take_while(|byte| byte.is_ascii_digit()).count();
        let width = match self {
            Self::Year => 4,
            Self::Month | Self::Day | Self::HourPadded => 2,
            Self::Hour | Self::Seq => digits,
        };
        if width == 0 || digits < width {
            return None;
        }
        let taken = &text[..width];
        // Every byte is an ASCII digit, so this is valid UTF-8 and a number of
        // at most 19 digits for the one field that may run long.
        let value: u64 = std::str::from_utf8(taken).ok()?.parse().ok()?;
        let accepted = match self {
            Self::Year => true,
            Self::Month => (1..=12).contains(&value),
            Self::Day => (1..=31).contains(&value),
            Self::HourPadded => value <= 23,
            // No leading zero: `09` is not an unpadded hour, and accepting it
            // would give two names, `9` and `09`, one key.
            Self::Hour => value <= 23 && (width == 1 || taken[0] != b'0'),
            Self::Seq => width <= 19,
        };
        accepted.then_some((value, width))
    }
}

/// One piece of a component: literal bytes, or a field.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Field(Field),
}

/// One component of the pattern below its root.
#[derive(Debug, Clone)]
struct Level {
    segments: Vec<Segment>,
    /// The key places stated at this level or above it, as a bit per rank.
    /// What a partial key at this level is compared on.
    through: u8,
}

/// A file's place in its series: `(yyyy, mm, dd, hour, seq)`, with a field
/// the pattern does not state held at 0.
///
/// `Ord` is the tuple's, field by field in that order, which is the whole
/// point: two files compare by value and by significance, never by name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileKey {
    /// `{yyyy}`.
    pub yyyy: u64,
    /// `{mm}`.
    pub mm: u64,
    /// `{dd}`.
    pub dd: u64,
    /// `{HH}` or `{H}`.
    pub hour: u64,
    /// `{seq}`.
    pub seq: u64,
}

/// The fields one component of a name matched, with every other field at 0.
///
/// The walk merges the partial keys of the components along a path and
/// compares the result with the current file's key cut to the same depth, so
/// it can pass over a directory that holds only older files without listing
/// it.
pub type PartialKey = FileKey;

impl FileKey {
    fn set(&mut self, rank: usize, value: u64) {
        match rank {
            0 => self.yyyy = value,
            1 => self.mm = value,
            2 => self.dd = value,
            3 => self.hour = value,
            _ => self.seq = value,
        }
    }

    fn get(&self, rank: usize) -> u64 {
        match rank {
            0 => self.yyyy,
            1 => self.mm,
            2 => self.dd,
            3 => self.hour,
            _ => self.seq,
        }
    }

    /// This key with `other`'s fields added. The fields of two components of
    /// one pattern never overlap, since a field appears at most once.
    #[must_use]
    pub fn merged(mut self, other: PartialKey) -> Self {
        for rank in 0..5 {
            if other.get(rank) != 0 {
                self.set(rank, other.get(rank));
            }
        }
        self
    }

    /// This key with only the places in `mask` kept.
    fn cut(mut self, mask: u8) -> Self {
        for rank in 0..5 {
            if mask & (1 << rank) == 0 {
                self.set(rank, 0);
            }
        }
        self
    }
}

/// A parsed `path`: the root that must exist, and the components below it
/// that may hold fields.
#[derive(Debug, Clone)]
pub struct PathPattern {
    text: String,
    root: PathBuf,
    levels: Vec<Level>,
}

impl PathPattern {
    /// Parses `path`, refusing it with the rule it breaks.
    ///
    /// # Errors
    ///
    /// The rule, as a sentence fragment the configuration error completes:
    /// a field named twice, fields out of significance order, a variable-width
    /// field not followed by a literal or the end of its component, `..`, an
    /// empty component, or a `{` that opens no field.
    pub fn parse(path: &str) -> Result<Self, &'static str> {
        let Some(rest) = path.strip_prefix('/') else {
            return Err("it is not absolute");
        };
        let components: Vec<&str> = rest.split('/').collect();
        if components.iter().any(|component| component.is_empty()) {
            return Err("it has an empty component (`//`, or a trailing `/`), or names no file");
        }
        if components.contains(&"..") {
            return Err("it has a `..` component");
        }

        let mut parsed = Vec::with_capacity(components.len());
        let mut seen_rank: Option<usize> = None;
        let mut seen = 0u8;
        let mut hours = 0;
        for component in &components {
            let segments = segments_of(component)?;
            for (index, segment) in segments.iter().enumerate() {
                let Segment::Field(field) = segment else {
                    continue;
                };
                if matches!(field, Field::Hour | Field::HourPadded) {
                    hours += 1;
                    if hours > 1 {
                        return Err("it states an hour twice; use one of `{H}` and `{HH}`");
                    }
                }
                let rank = field.rank();
                if seen & (1 << rank) != 0 {
                    return Err("it states a field more than once");
                }
                if seen_rank.is_some_and(|last| rank < last) {
                    return Err("its fields are out of order; they run `{yyyy}`, `{mm}`, \
                         `{dd}`, the hour, `{seq}` from the root outward");
                }
                seen_rank = Some(rank);
                seen |= 1 << rank;
                if field.is_variable() {
                    match segments.get(index + 1) {
                        None => {}
                        Some(Segment::Literal(next)) if !next.as_bytes()[0].is_ascii_digit() => {}
                        Some(_) => {
                            return Err("`{H}` or `{seq}` is followed by another field or a \
                                 digit; a variable-width field must end at a literal \
                                 character that is not a digit, or at the end of its \
                                 component")
                        }
                    }
                }
            }
            parsed.push(segments);
        }

        // The root: every leading component with no field, and never the last
        // one, which names the file. A pattern with no field at all is one
        // fixed file whose directory is the root.
        let fixed = parsed
            .iter()
            .take(parsed.len() - 1)
            .take_while(|segments| {
                segments
                    .iter()
                    .all(|segment| matches!(segment, Segment::Literal(_)))
            })
            .count();
        let mut root = PathBuf::from("/");
        for component in &components[..fixed] {
            root.push(component);
        }
        let mut through = 0u8;
        let levels = parsed
            .into_iter()
            .skip(fixed)
            .map(|segments| {
                for segment in &segments {
                    if let Segment::Field(field) = segment {
                        through |= 1 << field.rank();
                    }
                }
                Level { segments, through }
            })
            .collect();
        Ok(Self {
            text: path.to_string(),
            root,
            levels,
        })
    }

    /// The pattern as the document stated it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The longest leading run of components with no field, never including
    /// the file name. It must exist at connect.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// How many components lie below the root. The last of them names files;
    /// every one before it names directories.
    #[must_use]
    pub fn depth(&self) -> usize {
        self.levels.len()
    }

    /// Matches one name at `depth` below the root, returning the fields it
    /// carries, or `None` when the name is not one of this series'.
    ///
    /// A name that does not match is not an error: a writer's temporary file,
    /// an index or a lock file sits beside the series and is passed over.
    #[must_use]
    pub fn match_component(&self, depth: usize, name: &str) -> Option<PartialKey> {
        let level = self.levels.get(depth)?;
        let bytes = name.as_bytes();
        let mut at = 0;
        let mut key = FileKey::default();
        for segment in &level.segments {
            match segment {
                Segment::Literal(literal) => {
                    if !bytes[at..].starts_with(literal.as_bytes()) {
                        return None;
                    }
                    at += literal.len();
                }
                Segment::Field(field) => {
                    let (value, width) = field.read(&bytes[at..])?;
                    key.set(field.rank(), value);
                    at += width;
                }
            }
        }
        (at == bytes.len()).then_some(key)
    }

    /// The key of a whole path, or `None` when it is not a file of this
    /// series.
    #[must_use]
    pub fn key_of(&self, path: &Path) -> Option<FileKey> {
        let below = path.strip_prefix(&self.root).ok()?;
        let mut key = FileKey::default();
        let mut depth = 0;
        for component in below.components() {
            let std::path::Component::Normal(name) = component else {
                return None;
            };
            key = key.merged(self.match_component(depth, name.to_str()?)?);
            depth += 1;
        }
        (depth == self.levels.len()).then_some(key)
    }

    /// Compares a partial key found at `depth` with `key` cut to the same
    /// depth: `Less` means every file below that entry is older than `key`.
    #[must_use]
    pub fn compare_at(&self, depth: usize, partial: &PartialKey, key: &FileKey) -> Ordering {
        let mask = self.levels.get(depth).map_or(0, |level| level.through);
        partial.cut(mask).cmp(&key.cut(mask))
    }
}

/// A file of the series, as a walk found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    /// Where it is.
    pub path: PathBuf,
    /// Its place in the series.
    pub key: FileKey,
    /// Its size when the walk listed it.
    pub size: u64,
    /// `(device, inode)`: what tells a file replaced under the same name from
    /// the file that was there.
    pub id: (u64, u64),
}

impl PathPattern {
    /// The newest file of the series, found by descending largest key first
    /// and backing out of a directory that holds no matching file.
    ///
    /// `watch` is told every directory listed, which is how the inotify wake
    /// learns what to watch.
    ///
    /// # Errors
    ///
    /// The root, or a directory or file below it, could not be read; or the
    /// newest place has two names. See [`newer_than`](Self::newer_than).
    pub fn newest(&self, watch: &mut dyn FnMut(&Path)) -> io::Result<Option<Found>> {
        let entries = self.list(&self.root, 0, watch)?;
        let Some(newest) = self.newest_among(entries, 0, watch)? else {
            return Ok(None);
        };
        // The descent stops at the first file it finds, so a second name for
        // the same place is found by walking from it.
        self.newer_than(&newest.key, &newest.path, watch)?;
        Ok(Some(newest))
    }

    /// Every file of the series newer than `key`, the key of the file at
    /// `current`, in key order.
    ///
    /// At each level it lists only the entries whose partial key is at least
    /// `key` cut to that level, so a directory of older files is never
    /// listed and the cost does not grow with what the writer retains.
    ///
    /// # Errors
    ///
    /// Two files at `key` or after it are one place in the series: `{seq}`
    /// takes leading zeros, so `part-9.log` and `part-09.log` have one key.
    /// Which the writer wrote first is unknown, and once either is current
    /// the other is not newer than it and would never be read. The error is
    /// [`io::ErrorKind::InvalidData`] and names both. Files before `key` are
    /// not listed, so two names there are not seen.
    ///
    /// The root, or a directory or file below it, could not be read, with the
    /// path in the message. A directory or file that vanished since its
    /// parent was listed is passed over: a writer removing old directories
    /// while the walk runs is not a fault. One that is there and cannot be
    /// read is: passing over it would move the reader past every file in it,
    /// and the next walk lists only files newer than the one read after it.
    pub fn newer_than(
        &self,
        key: &FileKey,
        current: &Path,
        watch: &mut dyn FnMut(&Path),
    ) -> io::Result<Vec<Found>> {
        let mut out = Vec::new();
        let entries = self.list(&self.root, 0, watch)?;
        self.newer_among(entries, 0, key, current, watch, &mut out)?;
        out.sort_by(|a, b| (a.key, &a.path).cmp(&(b.key, &b.path)));
        if let Some(same) = out.iter().find(|found| found.key == *key) {
            return Err(self.one_place(current, &same.path));
        }
        if let Some(pair) = out.windows(2).find(|pair| pair[0].key == pair[1].key) {
            return Err(self.one_place(&pair[0].path, &pair[1].path));
        }
        Ok(out)
    }

    /// Two files whose names give one key.
    fn one_place(&self, first: &Path, second: &Path) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} and {} are one place in {}, a field written with and without leading \
                 zeros, so which comes first is unknown; remove or rename one",
                first.display(),
                second.display(),
                self.text
            ),
        )
    }

    fn newer_among(
        &self,
        entries: Vec<(FileKey, PathBuf)>,
        depth: usize,
        key: &FileKey,
        current: &Path,
        watch: &mut dyn FnMut(&Path),
        out: &mut Vec<Found>,
    ) -> io::Result<()> {
        for (partial, path) in entries {
            if self.compare_at(depth, &partial, key) == Ordering::Less {
                continue;
            }
            if depth + 1 == self.levels.len() {
                // At the key too, for a second name of the current file's
                // place, which `newer_than` refuses.
                if partial >= *key && path != current {
                    out.extend(found_file(path, partial)?);
                }
            } else if let Some(below) = self.list_below(&path, depth + 1, watch)? {
                let below = below
                    .into_iter()
                    .map(|(more, path)| (partial.merged(more), path))
                    .collect();
                self.newer_among(below, depth + 1, key, current, watch, out)?;
            }
        }
        Ok(())
    }

    fn newest_among(
        &self,
        mut entries: Vec<(FileKey, PathBuf)>,
        depth: usize,
        watch: &mut dyn FnMut(&Path),
    ) -> io::Result<Option<Found>> {
        entries.sort_by(|a, b| b.cmp(a));
        for (key, path) in entries {
            if depth + 1 == self.levels.len() {
                if let Some(found) = found_file(path, key)? {
                    return Ok(Some(found));
                }
            } else if let Some(below) = self.list_below(&path, depth + 1, watch)? {
                let below = below
                    .into_iter()
                    .map(|(partial, path)| (key.merged(partial), path))
                    .collect();
                if let Some(found) = self.newest_among(below, depth + 1, watch)? {
                    return Ok(Some(found));
                }
            }
        }
        Ok(None)
    }

    /// The entries of a directory below the root, or `None` when `path` is
    /// not a directory or vanished since its parent was listed.
    fn list_below(
        &self,
        path: &Path,
        depth: usize,
        watch: &mut dyn FnMut(&Path),
    ) -> io::Result<Option<Vec<(FileKey, PathBuf)>>> {
        match std::fs::metadata(path) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Ok(None),
            Err(error) if vanished(&error) => return Ok(None),
            Err(error) => return Err(with_path(path, &error)),
        }
        match self.list(path, depth, watch) {
            Ok(entries) => Ok(Some(entries)),
            Err(error) if vanished(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The entries of `dir` that match the component at `depth`, with their
    /// partial keys.
    fn list(
        &self,
        dir: &Path,
        depth: usize,
        watch: &mut dyn FnMut(&Path),
    ) -> io::Result<Vec<(FileKey, PathBuf)>> {
        watch(dir);
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(dir).map_err(|error| with_path(dir, &error))? {
            let entry = entry.map_err(|error| with_path(dir, &error))?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(partial) = self.match_component(depth, name) {
                entries.push((partial, entry.path()));
            }
        }
        Ok(entries)
    }
}

/// The file at `path`, when it is a regular file. Symbolic links are
/// followed, as an open would follow them. `None` too when it vanished since
/// its directory was listed.
fn found_file(path: PathBuf, key: FileKey) -> io::Result<Option<Found>> {
    let metadata = match std::fs::metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if vanished(&error) => return Ok(None),
        Err(error) => return Err(with_path(&path, &error)),
    };
    Ok(metadata.is_file().then(|| Found {
        path,
        key,
        size: metadata.len(),
        id: (metadata.dev(), metadata.ino()),
    }))
}

/// Whether `error` says the entry is no longer there, or a directory in its
/// path no longer is one: what a writer removing old files causes.
fn vanished(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}

/// `error`, of the same kind, with the path it was about in its message.
fn with_path(path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// Splits one component into literals and fields.
fn segments_of(component: &str) -> Result<Vec<Segment>, &'static str> {
    const STRAY: &str = "a `{` opens no field; the fields are `{yyyy}`, `{mm}`, `{dd}`, \
                         `{HH}`, `{H}` and `{seq}`";
    let mut segments = Vec::new();
    let mut rest = component;
    while let Some(open) = rest.find('{') {
        if open > 0 {
            segments.push(Segment::Literal(rest[..open].to_string()));
        }
        let after = &rest[open + 1..];
        let close = after.find('}').ok_or(STRAY)?;
        let field = Field::named(&after[..close]).ok_or(STRAY)?;
        segments.push(Segment::Field(field));
        rest = &after[close + 1..];
    }
    if !rest.is_empty() {
        segments.push(Segment::Literal(rest.to_string()));
    }
    Ok(segments)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_root_stops_at_the_first_field_and_never_takes_the_file_name() {
        let pattern = PathPattern::parse("/data/book-a/hourly/{yyyy}{mm}{dd}/{H}").expect("parses");
        assert_eq!(pattern.root(), Path::new("/data/book-a/hourly"));
        assert_eq!(pattern.depth(), 2);

        let fixed = PathPattern::parse("/data/book-a/current.log").expect("parses");
        assert_eq!(fixed.root(), Path::new("/data/book-a"));
        assert_eq!(fixed.depth(), 1);
        assert_eq!(
            fixed.key_of(Path::new("/data/book-a/current.log")),
            Some(FileKey::default())
        );
        assert_eq!(fixed.key_of(Path::new("/data/book-a/other.log")), None);
    }

    #[test]
    fn a_partial_key_compares_only_on_the_places_stated_so_far() {
        let pattern = PathPattern::parse("/s/{yyyy}{mm}{dd}/{H}").expect("parses");
        let current = pattern
            .key_of(Path::new("/s/20261203/14"))
            .expect("matches");
        let today = pattern.match_component(0, "20261203").expect("matches");
        let yesterday = pattern.match_component(0, "20261202").expect("matches");
        assert_eq!(pattern.compare_at(0, &today, &current), Ordering::Equal);
        assert_eq!(pattern.compare_at(0, &yesterday, &current), Ordering::Less);
    }
}
