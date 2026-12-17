//! The sequence clock on Linux and Android, which counts boot time from the layer's epoch.

use super::{SEQUENCE_CLOCK_ID, builtin_clock_id, duration_nanos, realtime_clock, snapshot_clock};
use crate::idl;
use std::time::Duration;

/// The clock that trace processor converts every timestamp to.
///
/// A system trace that `traced` records on Linux or Android is timestamped in boot time.
/// Trace processor follows the trace clock that a snapshot declares only until it converts its
/// first timestamp, so in a concatenated file the leading trace's declaration stays.
/// Declaring boot time here, as `traced` does, aligns the layer's slices with such a trace
/// exactly in either order, and never through the wall clock, which NTP steps and slews.
pub(super) const TRACE_CLOCK: idl::BuiltinClock = idl::BuiltinClock::Boottime;

/// The zero point of the sequence clock, in boot time nanoseconds.
pub(super) struct Epoch(u64);

impl Epoch {
    /// Returns an epoch at the current boot time.
    pub(super) fn now() -> Self {
        Self(boot_time_nanos())
    }

    /// Returns the nanoseconds of boot time since the epoch.
    pub(super) fn elapsed_nanos(&self) -> u64 {
        self.since(boot_time_nanos())
    }

    /// Returns the clocks of the preamble's snapshot: the sequence clock, boot time and the wall
    /// clock, read back to back so that the snapshot pins their offsets.
    pub(super) fn snapshot_clocks(&self) -> Vec<idl::clock_snapshot::Clock> {
        // One boot time reading yields both the sequence clock and boot time, so their pairing
        // is exact.
        let boot_time = boot_time_nanos();
        let realtime_clock = realtime_clock();
        vec![
            snapshot_clock(Some(SEQUENCE_CLOCK_ID), self.since(boot_time)),
            snapshot_clock(builtin_clock_id(idl::BuiltinClock::Boottime), boot_time),
            realtime_clock,
        ]
    }

    /// Returns the nanoseconds from the epoch to the boot time `boot_time`.
    fn since(&self, boot_time: u64) -> u64 {
        let Self(epoch) = self;
        boot_time.saturating_sub(*epoch)
    }
}

/// Returns the current boot time in nanoseconds, which counts the time the system is suspended.
fn boot_time_nanos() -> u64 {
    let boot_time = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    Duration::try_from(boot_time).map_or(0, duration_nanos)
}
