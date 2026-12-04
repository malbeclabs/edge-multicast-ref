use crate::{field, zeroed, Code, Error};

/// Incremental block encoder. Input slices are consumed within `push`.
pub struct Encoder {
    code: Code,
    parity: Vec<u8>,
    n: u8,
}

impl Encoder {
    pub fn new(code: Code) -> Result<Self, Error> {
        let parity = zeroed(code.encoder_bytes())?;
        Ok(Self { code, parity, n: 0 })
    }

    /// Adds one input cell and returns its systematic index.
    pub fn push(&mut self, cell: &[u8]) -> Result<u8, Error> {
        if cell.len() != self.code.cell_bytes() {
            return Err(Error::CellLength);
        }
        if self.n == self.code.k() {
            return Err(Error::BlockFull);
        }
        let index = self.n;
        for (j, dst) in self.parity.chunks_exact_mut(cell.len()).enumerate() {
            field::accumulate(dst, self.code.coefficient(j, index), cell);
        }
        self.n += 1;
        Ok(index)
    }

    /// Input cells pushed into the current block. Read it before `finish` to
    /// frame each repair with the closed extent.
    pub fn len(&self) -> u8 {
        self.n
    }

    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Visits each transmitted repair synchronously, returns the input count,
    /// and opens a fresh block. An empty block yields no repair.
    pub fn finish(&mut self, mut repair: impl FnMut(u8, &[u8])) -> u8 {
        let n = self.n;
        let count = usize::from(self.code.repair_count(n));
        for (j, cell) in self
            .parity
            .chunks_exact(self.code.cell_bytes())
            .take(count)
            .enumerate()
        {
            repair(self.code.k() + j as u8, cell);
        }
        self.reset();
        n
    }

    /// Discards the current block, retaining its allocation.
    pub fn reset(&mut self) {
        self.parity.fill(0);
        self.n = 0;
    }
}
