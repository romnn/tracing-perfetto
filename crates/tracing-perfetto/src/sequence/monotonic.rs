//! The sequence clock where no boot time reading is available, which counts
//! [`Instant`] time from the layer's epoch.

use super::{SEQUENCE_CLOCK_ID, duration_nanos, realtime_clock, snapshot_clock};
use crate::idl;
use std::time::Instant;

/// The clock that trace processor converts every timestamp to.
///
/// No boot time reading is available here, so the wall clock is the trace clock.
pub(super) const TRACE_CLOCK: idl::BuiltinClock = idl::BuiltinClock::Realtime;

/// The zero point of the sequence clock.
pub(super) struct Epoch(Instant);

impl Epoch {
    /// Returns an epoch at the current instant.
    pub(super) fn now() -> Self {
        Self(Instant::now())
    }

    /// Returns the nanoseconds since the epoch.
    pub(super) fn elapsed_nanos(&self) -> u64 {
        let Self(epoch) = self;
        duration_nanos(epoch.elapsed())
    }

    /// Returns the clocks of the preamble's snapshot: the sequence clock and the wall clock, read
    /// back to back so that the snapshot pins their offset.
    pub(super) fn snapshot_clocks(&self) -> Vec<idl::clock_snapshot::Clock> {
        let sequence_clock = snapshot_clock(Some(SEQUENCE_CLOCK_ID), self.elapsed_nanos());
        vec![sequence_clock, realtime_clock()]
    }
}
