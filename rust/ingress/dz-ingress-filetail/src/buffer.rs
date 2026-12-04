//! Lines out of reads.
//!
//! A read ends wherever the file ends, and a writer that is mid-line leaves
//! the file ending mid-line. So a read's bytes are not lines: the whole lines
//! in them are handed out, and the partial tail is held until the read that
//! brings its `\n`. A payload is a whole line or nothing, never a truncated
//! one. See the design, Part 2, "Lines, partial lines and the maximum".

use std::ops::Range;

/// The buffer a series starts with: 1 MiB, allocated at the first read and
/// kept across reconnects. A buffer grown past it for a longer line shrinks
/// back to it when [released](LineBuffer::release).
pub(crate) const INITIAL_BUFFER: usize = 1024 * 1024;

/// A partial line grew past `max_line_bytes` with no `\n`, or a whole line
/// was longer than that.
///
/// Nothing is consumed when this is returned: the line still starts where it
/// did, so the cursor names the line that was too long, and the restart
/// passes over exactly that line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Oversize;

/// What one look for the next `\n` found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Next {
    /// A whole line, without its `\n`, as a range of
    /// [`bytes`](LineBuffer::bytes).
    Line(Range<usize>),
    /// A `\n` that ends no payload: an empty line, or the end of a line being
    /// passed over.
    Passed,
    /// No `\n` held: what is held is a partial line, or nothing.
    Partial,
}

/// One file's unread bytes.
///
/// `buf[start..end]` is held: whole lines not yet handed out, then the partial
/// tail. `scan` is where the search for the next `\n` resumes, so a long
/// partial line is scanned once and not once per read.
#[derive(Debug)]
pub(crate) struct LineBuffer {
    buf: Vec<u8>,
    start: usize,
    end: usize,
    scan: usize,
    max_line: usize,
    /// The stamp of the last read. Every line handed out before the next read
    /// had its `\n` brought in by that read, because a read happens only once
    /// no whole line is left.
    stamp: Option<u64>,
    /// Discard bytes through the next `\n` before handing out a line: the
    /// reader attached mid-line, or is passing over a line that was too long.
    skip: bool,
}

impl LineBuffer {
    /// An empty buffer for lines of at most `max_line` bytes. Allocates
    /// nothing until the first read.
    pub(crate) fn new(max_line: usize) -> Self {
        Self {
            buf: Vec::new(),
            start: 0,
            end: 0,
            scan: 0,
            max_line,
            stamp: None,
            skip: false,
        }
    }

    /// Looks for the next `\n`, and consumes at most one.
    ///
    /// An empty line is passed over: it carries nothing for the adapter, and
    /// a payload of no bytes is one no adapter is written to expect. A `\r`
    /// before the `\n` stays, because the payload is the writer's bytes less
    /// the delimiter and nothing else.
    ///
    /// One `\n` per call, so the caller counts every line found, empty ones
    /// included, against its yield: 256 KiB of empty lines is 262,144 of
    /// them, and skipping them all in one call would be unbounded work
    /// between two yields.
    pub(crate) fn next_line(&mut self) -> Result<Next, Oversize> {
        let Some(at) = self.buf[self.scan..self.end]
            .iter()
            .position(|byte| *byte == b'\n')
        else {
            self.scan = self.end;
            if self.skip {
                // Nothing held is a line yet, so nothing need be kept: the
                // bytes being passed over do not count against the cap.
                self.start = self.end;
            }
            return Ok(Next::Partial);
        };
        let newline = self.scan + at;
        let line = self.start..newline;
        let next = if self.skip {
            self.skip = false;
            Next::Passed
        } else if line.len() > self.max_line {
            return Err(Oversize);
        } else if line.is_empty() {
            Next::Passed
        } else {
            Next::Line(line)
        };
        self.start = newline + 1;
        self.scan = self.start;
        Ok(next)
    }

    /// The held bytes a [`Next::Line`] range indexes.
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.buf
    }

    /// Where the next read lands: at most `read_chunk` bytes after what is
    /// held. Called only once [`next_line`](Self::next_line) has returned
    /// [`Next::Partial`], so what is held is a partial line.
    ///
    /// The partial line moves to the front first. When too little room is
    /// left behind it, the buffer doubles, up to `max_line` plus
    /// `read_chunk`. Growth and the shrink in [`release`](Self::release) are
    /// the only allocations after the first read, and both happen only
    /// around a line longer than [`INITIAL_BUFFER`].
    ///
    /// # Errors
    ///
    /// [`Oversize`] when the partial line is already longer than `max_line`.
    /// A line of exactly `max_line` bytes is delivered.
    pub(crate) fn space_for_read(&mut self, read_chunk: usize) -> Result<&mut [u8], Oversize> {
        if self.start > 0 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.scan -= self.start;
            self.start = 0;
        }
        if self.end > self.max_line {
            return Err(Oversize);
        }
        let cap = self.max_line.saturating_add(read_chunk);
        if self.buf.len() - self.end < read_chunk && self.buf.len() < cap {
            let mut len = self.buf.len().max(INITIAL_BUFFER.min(cap));
            while len - self.end < read_chunk && len < cap {
                len = len.saturating_mul(2).min(cap);
            }
            self.buf.resize(len, 0);
        }
        let room = (self.buf.len() - self.end).min(read_chunk);
        Ok(&mut self.buf[self.end..self.end + room])
    }

    /// Takes `n` bytes just read into [`space_for_read`](Self::space_for_read)'s
    /// slice, read at `stamp`.
    pub(crate) fn commit(&mut self, n: usize, stamp: u64) {
        self.end += n;
        self.stamp = Some(stamp);
    }

    /// The stamp of the read that brought in the last line handed out.
    pub(crate) fn stamp(&self) -> Option<u64> {
        self.stamp
    }

    /// The bytes held and not yet handed out as part of a whole line. The
    /// cursor is the file position less this.
    pub(crate) fn partial_len(&self) -> usize {
        self.end - self.start
    }

    /// Discard bytes through the next `\n` before the next line.
    pub(crate) fn skip_to_next_line(&mut self) {
        self.skip = true;
    }

    /// Whether bytes are being passed over until the next line starts.
    pub(crate) fn skipping(&self) -> bool {
        self.skip
    }

    /// Drops what is held and keeps the allocation, for a new file or a new
    /// connection.
    pub(crate) fn clear(&mut self) {
        self.start = 0;
        self.end = 0;
        self.scan = 0;
        self.stamp = None;
        self.skip = false;
    }

    /// Drops what is held, as [`clear`](Self::clear) does, and shrinks a
    /// buffer grown past [`INITIAL_BUFFER`] back to it: for a file that
    /// closes, and for a line dropped as oversize.
    ///
    /// Growth for one long line could otherwise pin up to `max_line` plus a
    /// read, 64 MiB at the default and 1 GiB at the most, for the life of the
    /// process. A buffer at or below [`INITIAL_BUFFER`] keeps its
    /// allocation, so a steady rotation still allocates nothing.
    pub(crate) fn release(&mut self) {
        self.clear();
        if self.buf.capacity() > INITIAL_BUFFER {
            self.buf.truncate(INITIAL_BUFFER);
            self.buf.shrink_to(INITIAL_BUFFER);
        }
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.buf.len()
    }

    /// What the allocation holds, which [`capacity`](Self::capacity), the
    /// length the reads may fill, can be less than.
    #[cfg(test)]
    fn allocated(&self) -> usize {
        self.buf.capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Feeds `bytes` as one read, stamped `stamp`.
    fn feed(buffer: &mut LineBuffer, bytes: &[u8], stamp: u64) {
        let mut rest = bytes;
        while !rest.is_empty() {
            let space = buffer
                .space_for_read(rest.len())
                .expect("room for the read");
            let n = space.len().min(rest.len());
            space[..n].copy_from_slice(&rest[..n]);
            buffer.commit(n, stamp);
            rest = &rest[n..];
        }
    }

    /// Every whole line held, as owned bytes.
    fn lines(buffer: &mut LineBuffer) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            match buffer.next_line().expect("no line is too long") {
                Next::Line(range) => out.push(buffer.bytes()[range].to_vec()),
                Next::Passed => {}
                Next::Partial => return out,
            }
        }
    }

    #[test]
    fn a_line_split_across_reads_is_delivered_once_and_whole() {
        // A read ends wherever the writer had got to. Handing out what a read
        // ended on would give the adapter half a record now and the other half
        // as a second record later, and both would fail to parse or, worse,
        // parse as something else.
        let mut buffer = LineBuffer::new(1024);
        feed(&mut buffer, b"ab", 1);
        assert!(lines(&mut buffer).is_empty(), "no line yet after `ab`");
        feed(&mut buffer, b"cd", 2);
        assert!(lines(&mut buffer).is_empty(), "no line yet after `cd`");
        feed(&mut buffer, b"e\nf", 3);
        assert_eq!(lines(&mut buffer), vec![b"abcde".to_vec()]);
        assert_eq!(buffer.partial_len(), 1, "`f` stays held");
        assert_eq!(
            buffer.stamp(),
            Some(3),
            "the line carries the read that ended it"
        );
    }

    #[test]
    fn a_crlf_line_keeps_its_carriage_return() {
        let mut buffer = LineBuffer::new(1024);
        feed(&mut buffer, b"one\r\ntwo\n", 1);
        assert_eq!(lines(&mut buffer), vec![b"one\r".to_vec(), b"two".to_vec()]);
    }

    #[test]
    fn an_empty_line_is_skipped() {
        let mut buffer = LineBuffer::new(1024);
        feed(&mut buffer, b"\none\n\n\ntwo\n", 1);
        // Each empty line is its own call, so the caller can count it.
        assert_eq!(buffer.next_line(), Ok(Next::Passed));
        assert_eq!(buffer.next_line(), Ok(Next::Line(1..4)));
        assert_eq!(lines(&mut buffer), vec![b"two".to_vec()]);
        assert_eq!(buffer.partial_len(), 0);
    }

    #[test]
    fn the_buffer_grows_to_exactly_the_cap_for_a_line_of_the_maximum() {
        // A line of exactly `max_line` bytes is delivered, and the buffer never
        // grows past the maximum plus one read.
        let max_line = 1024;
        let chunk = 100;
        let mut buffer = LineBuffer::new(max_line);
        let line = vec![b'x'; max_line];
        for piece in line.chunks(chunk) {
            assert!(lines(&mut buffer).is_empty());
            let space = buffer.space_for_read(chunk).expect("not past the maximum");
            space[..piece.len()].copy_from_slice(piece);
            buffer.commit(piece.len(), 1);
            assert!(buffer.capacity() <= max_line + chunk);
        }
        feed(&mut buffer, b"\n", 2);
        assert_eq!(lines(&mut buffer), vec![line]);
        assert_eq!(
            buffer.capacity(),
            max_line + chunk,
            "grown to exactly the cap"
        );
    }

    #[test]
    fn a_partial_line_one_byte_past_the_maximum_is_oversize() {
        let mut buffer = LineBuffer::new(1024);
        feed(&mut buffer, &[b'x'; 1025], 1);
        assert_eq!(buffer.next_line(), Ok(Next::Partial));
        assert_eq!(
            buffer.space_for_read(256).map(|space| space.len()),
            Err(Oversize)
        );
        assert_eq!(buffer.partial_len(), 1025, "nothing consumed");
    }

    #[test]
    fn a_whole_line_past_the_maximum_is_oversize_whatever_the_reads() {
        // The same line must be refused whether it arrived over many reads or
        // in one; otherwise the outcome would depend on where a read ended.
        let mut buffer = LineBuffer::new(4);
        feed(&mut buffer, b"ok\ntoolong\nnext\n", 1);
        assert_eq!(buffer.next_line(), Ok(Next::Line(0..2)));
        assert_eq!(buffer.next_line(), Err(Oversize));
        assert_eq!(
            buffer.partial_len(),
            b"toolong\nnext\n".len(),
            "nothing consumed"
        );
        buffer.skip_to_next_line();
        assert_eq!(lines(&mut buffer), vec![b"next".to_vec()]);
    }

    #[test]
    fn a_grown_buffer_shrinks_back_when_released() {
        // One 4 MiB line would otherwise keep its 4 MiB for as long as the
        // process runs, in each of up to five buffers per connection.
        let mut buffer = LineBuffer::new(64 * 1024 * 1024);
        feed(&mut buffer, &vec![b'x'; 4 * 1024 * 1024], 1);
        assert!(lines(&mut buffer).is_empty());
        assert!(buffer.allocated() > INITIAL_BUFFER, "grown for the line");
        buffer.release();
        assert_eq!(buffer.allocated(), INITIAL_BUFFER);
        assert_eq!(buffer.capacity(), INITIAL_BUFFER);
        assert_eq!(buffer.partial_len(), 0, "the partial line is dropped");
        feed(&mut buffer, b"next\n", 2);
        assert_eq!(lines(&mut buffer), vec![b"next".to_vec()]);
    }

    #[test]
    fn an_ungrown_buffer_keeps_its_allocation_when_released() {
        // The spares a rotation reuses are released buffers. Freeing and
        // allocating them again would make every rotation allocate.
        let mut buffer = LineBuffer::new(64 * 1024 * 1024);
        feed(&mut buffer, b"a\npartial", 1);
        assert_eq!(lines(&mut buffer), vec![b"a".to_vec()]);
        let before = buffer.bytes().as_ptr();
        buffer.release();
        assert_eq!(buffer.allocated(), INITIAL_BUFFER);
        assert_eq!(buffer.bytes().as_ptr(), before, "the same allocation");
        assert_eq!(buffer.partial_len(), 0);
    }

    #[test]
    fn skipping_passes_over_bytes_until_the_next_line_starts() {
        let mut buffer = LineBuffer::new(4);
        buffer.skip_to_next_line();
        // Longer than the maximum, and still not oversize: nothing skipped is
        // held.
        feed(&mut buffer, b"tail-of-a-line", 1);
        assert!(lines(&mut buffer).is_empty());
        assert_eq!(buffer.partial_len(), 0);
        feed(&mut buffer, b"\nab\n", 2);
        assert_eq!(lines(&mut buffer), vec![b"ab".to_vec()]);
    }
}
