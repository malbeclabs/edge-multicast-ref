#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
mod code;
mod decoder;
mod encoder;
mod field;

pub use code::Code;
pub use decoder::{Decoder, Insert};
pub use encoder::Encoder;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    InvalidProfile,
    SizeOverflow,
    Allocation,
    CellLength,
    BlockFull,
    InvalidIndex,
    InvalidExtent,
    Conflict,
    InsufficientRank,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidProfile => "invalid code dimensions",
            Self::SizeOverflow => "code storage exceeds addressable memory",
            Self::Allocation => "cell storage allocation failed",
            Self::CellLength => "cell length differs from the code profile",
            Self::InvalidIndex => "row index outside the transmitted code",
            Self::InvalidExtent => "missing or invalid input count",
            Self::Conflict => "row or extent conflicts with the stored block",
            Self::InsufficientRank => "more independent rows are needed",
            Self::BlockFull => "encoder block is full",
        })
    }
}

impl std::error::Error for Error {}

fn zeroed(bytes: usize) -> Result<Vec<u8>, Error> {
    let mut storage = Vec::new();
    storage
        .try_reserve_exact(bytes)
        .map_err(|_| Error::Allocation)?;
    storage.resize(bytes, 0);
    // Commit writable cell storage at construction, including lazy zero pages.
    // An opaque value stops the optimizer from folding these stores into a
    // zeroed allocation.
    for page in storage.chunks_mut(4096) {
        page[0] = std::hint::black_box(0);
    }
    // An unaligned allocation can end on a page beyond the last stride.
    if let Some(last) = storage.last_mut() {
        *last = std::hint::black_box(0);
    }
    Ok(storage)
}
