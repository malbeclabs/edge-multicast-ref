use std::sync::Arc;

use crate::{field, zeroed, Error};

#[derive(Debug)]
struct Profile {
    k: u8,
    r: u8,
    width: usize,
    repairs: Vec<u8>,
}

/// Validated, immutable code. Clones share the generator coefficients.
#[derive(Clone, Debug)]
pub struct Code(Arc<Profile>);

impl Code {
    /// Constructs a systematic code with K input rows, R repair rows and
    /// equally sized, nonempty cells. K + R must fit in 255 field points.
    pub fn new(k: u8, r: u8, cell_bytes: usize) -> Result<Self, Error> {
        let rows = usize::from(k) + usize::from(r);
        if k == 0 || r == 0 || rows > 255 || cell_bytes == 0 {
            return Err(Error::InvalidProfile);
        }
        if rows
            .checked_mul(cell_bytes)
            .is_none_or(|n| n > isize::MAX as usize)
        {
            return Err(Error::SizeOverflow);
        }
        let count = usize::from(k);
        let mut points = [0; 255];
        for (i, point) in points[..count].iter_mut().enumerate() {
            *point = i as u8;
        }
        let mut weights = [0; 255];
        field::weights(&points[..count], &mut weights[..count]);
        let mut repairs = zeroed(count * usize::from(r))?;
        for (j, row) in repairs.chunks_exact_mut(count).enumerate() {
            field::coefficients(&points[..count], &weights[..count], k + j as u8, row);
        }
        Ok(Self(Arc::new(Profile {
            k,
            r,
            width: cell_bytes,
            repairs,
        })))
    }

    pub fn k(&self) -> u8 {
        self.0.k
    }
    pub fn r(&self) -> u8 {
        self.0.r
    }
    pub fn cell_bytes(&self) -> usize {
        self.0.width
    }

    /// Required caller-owned recovery scratch in bytes.
    pub fn scratch_bytes(&self) -> usize {
        self.0.width
    }

    /// Bytes of cell storage reserved by each encoder.
    pub fn encoder_bytes(&self) -> usize {
        usize::from(self.r()) * self.cell_bytes()
    }

    /// Bytes of cell storage reserved by each decoder.
    pub fn decoder_bytes(&self) -> usize {
        (usize::from(self.k()) + usize::from(self.r())) * self.cell_bytes()
    }

    pub(crate) fn repair_count(&self, n: u8) -> u8 {
        (u16::from(n) * u16::from(self.r())).div_ceil(u16::from(self.k())) as u8
    }

    pub(crate) fn coefficient(&self, repair: usize, input_index: u8) -> u8 {
        self.0.repairs[repair * usize::from(self.k()) + usize::from(input_index)]
    }
}
