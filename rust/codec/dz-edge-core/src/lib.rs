//! Shared wire primitives for the DoubleZero Edge feed family.
//!
//! Venue-agnostic, zero-I/O, zero-async. Every feed in the family uses the
//! 24-byte datagram header and 4-byte message header defined here.
//!
//! It also holds the payloads two feeds in the family share byte for byte:
//! the control messages every feed carries, and the three the depth feeds
//! share, `BatchBoundary`, `InstrumentReset` and `SnapshotEnd`. A payload lives
//! here only when one layout serves several feeds. Which feed carries it is
//! each feed's own `CARRIES` table's answer, not this crate's.

#![forbid(unsafe_code)]

pub mod ascii;
pub mod batch_boundary;
pub mod channel;
pub mod constants;
pub mod datagram;
pub mod encode_error;
pub mod end_of_session;
pub mod error;
pub mod feed;
pub mod fixed_point;
pub mod heartbeat;
pub mod instrument_reset;
pub mod message;
pub mod port_role;
pub mod snapshot_end;
pub mod walk;

pub use ascii::{pad_ascii, pad_text, Fit};
pub use batch_boundary::BatchBoundary;
pub use channel::{ChannelSequence, ResetCount};
pub use constants::*;
pub use datagram::{DatagramBuilder, DatagramHeader};
pub use encode_error::EncodeError;
pub use end_of_session::EndOfSession;
pub use error::DecodeError;
pub use feed::Feed;
pub use fixed_point::{parse_signed, parse_unsigned, ScaleError};
pub use heartbeat::Heartbeat;
pub use instrument_reset::{
    InstrumentReset, RESET_OTHER, RESET_PUBLISHER_INCONSISTENCY, RESET_UNSPECIFIED,
    RESET_UPSTREAM_GAP, RESET_VENUE_RESYNC,
};
pub use message::AppMessage;
pub use port_role::PortRole;
pub use snapshot_end::SnapshotEnd;
pub use walk::{Datagram, MessageRef, Messages};
