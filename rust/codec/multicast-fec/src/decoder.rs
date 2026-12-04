use crate::{field, zeroed, Code, Error};

/// Result of inserting a valid row, including rows previously reconstructed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Insert {
    New,
    Duplicate,
}

/// Stores owned copies of a single block's rows until reset.
pub struct Decoder {
    code: Code,
    cells: Vec<u8>,
    present: [bool; 255],
    extent: Option<u8>,
    count: u8,
    stored_inputs: u8,
    // Exclusive end of the highest systematic row received.
    input_end: u8,
}

impl Decoder {
    pub fn new(code: Code) -> Result<Self, Error> {
        let cells = zeroed(code.decoder_bytes())?;
        Ok(Self {
            code,
            cells,
            present: [false; 255],
            extent: None,
            count: 0,
            stored_inputs: 0,
            input_end: 0,
        })
    }

    fn validate_extent(&self, n: u8) -> Result<(), Error> {
        if n == 0 || n > self.code.k() {
            return Err(Error::InvalidExtent);
        }
        if self.extent.is_some_and(|known| known != n) || self.input_end > n {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Fixes the input count. Repeating the same extent is idempotent.
    pub fn shorten(&mut self, n: u8) -> Result<(), Error> {
        self.validate_extent(n)?;
        self.extent = Some(n);
        Ok(())
    }

    /// Copies a received row. A first repair needs the closed input count,
    /// either supplied here or installed through `shorten`.
    pub fn insert(&mut self, index: u8, cell: &[u8], n: Option<u8>) -> Result<Insert, Error> {
        let k = self.code.k();
        if index >= k + self.code.r() {
            return Err(Error::InvalidIndex);
        }
        if cell.len() != self.code.cell_bytes() {
            return Err(Error::CellLength);
        }
        if let Some(n) = n {
            self.validate_extent(n)?;
        }
        let extent = n.or(self.extent);
        if index < k {
            if extent.is_some_and(|n| index >= n) {
                return Err(Error::Conflict);
            }
        } else {
            let n = extent.ok_or(Error::InvalidExtent)?;
            if index - k >= self.code.repair_count(n) {
                return Err(Error::InvalidIndex);
            }
        }

        let slot = usize::from(index);
        let start = slot * cell.len();
        let stored = &mut self.cells[start..start + cell.len()];
        let result = if self.present[slot] {
            if stored != cell {
                return Err(Error::Conflict);
            }
            Insert::Duplicate
        } else {
            stored.copy_from_slice(cell);
            self.present[slot] = true;
            self.count += 1;
            if index < k {
                self.stored_inputs += 1;
                self.input_end = self.input_end.max(index + 1);
            }
            Insert::New
        };
        self.extent = extent;
        Ok(result)
    }

    /// Reconstructs and stores missing input cells, calling the sink in increasing
    /// index order. A second successful call yields zero cells. Insufficient
    /// rank leaves the block untouched and invokes no callbacks.
    pub fn recover_into(&mut self, mut missing: impl FnMut(u8, &[u8])) -> Result<u8, Error> {
        let k = self.code.k();
        let n = self.extent.unwrap_or(k);
        if self.count < n {
            return Err(Error::InsufficientRank);
        }
        if self.stored_inputs == n {
            return Ok(0);
        }
        let width = self.code.cell_bytes();

        // Interpolate at the missing x coordinates using K distinct points:
        // all received input cells, the virtual zeros, and just enough repairs.
        let mut points = [0; 255];
        let points = &mut points[..usize::from(k)];
        let slots =
            (0..k + self.code.r()).filter(|&i| (n..k).contains(&i) || self.present[usize::from(i)]);
        for (dst, i) in points.iter_mut().zip(slots) {
            *dst = i;
        }
        let mut weights = [0; 255];
        let mut coefficients = [0; 255];
        field::weights(points, &mut weights);
        let mut recovered = 0;
        for i in 0..n {
            if self.present[usize::from(i)] {
                continue;
            }
            field::coefficients(points, &weights, i, &mut coefficients);
            // A missing cell is never an interpolation point, so its slot is
            // disjoint from every row read below.
            let start = usize::from(i) * width;
            let (before, rest) = self.cells.split_at_mut(start);
            let (output, after) = rest.split_at_mut(width);
            output.fill(0);
            for (&point, &factor) in points.iter().zip(&coefficients) {
                if (n..k).contains(&point) {
                    continue;
                }
                debug_assert_ne!(point, i);
                let row = usize::from(point) * width;
                let row = if row < start {
                    &before[row..row + width]
                } else {
                    &after[row - start - width..][..width]
                };
                field::accumulate(output, factor, row);
            }
            self.present[usize::from(i)] = true;
            self.stored_inputs += 1;
            self.count += 1;
            recovered += 1;
            missing(i, output);
        }
        Ok(recovered)
    }

    /// Forgets rows and shortening information, retaining preallocated slots.
    pub fn reset(&mut self) {
        self.present.fill(false);
        self.extent = None;
        self.count = 0;
        self.stored_inputs = 0;
        self.input_end = 0;
    }
}
