//! The counter tracks that the numeric `counter.*` fields of events write to.

use crate::fields::CounterSample;
use crate::sink::TraceSink;
use crate::writer::PerfettoWriter;
use crate::{idl, packets};
use std::collections::HashMap;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

/// The counter tracks of a layer's event counters, one per counter name and unit.
///
/// Every track is a child of the process track, so the values of one counter from every thread
/// are one series.
#[derive(Default)]
pub(crate) struct EventCounterTracks {
    /// The tracks by counter name and unit, which together stand for the event field, so two fields
    /// that differ only in their unit are two series.
    ///
    /// The lock is held across the write of an event's counter values, so whether a track is
    /// described changes only together with the write that describes it.
    tracks: parking_lot::Mutex<HashMap<(&'static str, Option<&'static str>), EventCounterTrack>>,
    /// The writes that found the lock held, so tests know when a write waits for another.
    #[cfg(test)]
    contentions: AtomicUsize,
}

struct EventCounterTrack {
    uuid: u64,
    /// Whether a message with the track's descriptor was written.
    described: bool,
}

impl EventCounterTracks {
    /// Writes `samples` at `timestamp` through `sink`, as one message that describes each track
    /// that is not described yet before its first value.
    ///
    /// A track counts as described only once that message is written, so no value lands on an
    /// undescribed track.
    /// Every write holds the lock of the tracks until its message is written, so counter writes
    /// go one at a time.
    /// A first value on another thread therefore waits for the write that describes its track,
    /// and each track is described once.
    pub(crate) fn write<W: PerfettoWriter>(
        &self,
        sink: &TraceSink<W>,
        samples: Vec<CounterSample>,
        timestamp: u64,
    ) {
        if samples.is_empty() {
            return;
        }
        let mut tracks = cfg_select! {
            test => crate::sink::lock_counting_contention(&self.tracks, &self.contentions),
            _ => self.tracks.lock(),
        };

        let sequence = sink.sequence();
        let mut trace_packets = Vec::with_capacity(2 * samples.len());
        let mut described_now = Vec::new();
        for CounterSample { name, unit, value } in samples {
            let track = tracks
                .entry((name, unit))
                .or_insert_with(|| EventCounterTrack {
                    uuid: sequence.unique_uuid(),
                    described: false,
                });
            if !track.described {
                // Taken for described while the message is built, so that a counter which the
                // event names twice is described once.
                track.described = true;
                described_now.push((name, unit));
                trace_packets.push(packets::track_descriptor_packet(idl::TrackDescriptor {
                    uuid: Some(track.uuid),
                    parent_uuid: Some(sequence.process_track_uuid()),
                    static_or_dynamic_name: Some(packets::track_name(name)),
                    counter: Some(counter_descriptor(unit)),
                    ..Default::default()
                }));
            }
            trace_packets.push(idl::TracePacket {
                data: Some(idl::trace_packet::Data::TrackEvent(packets::counter_event(
                    track.uuid, value,
                ))),
                ..sequence.packet_at(timestamp)
            });
        }

        let written = sink.write(&idl::Trace {
            packet: trace_packets,
        });
        if !written {
            for counter in described_now {
                if let Some(track) = tracks.get_mut(&counter) {
                    track.described = false;
                }
            }
        }
    }

    /// Returns how many writes had to wait for another write.
    #[cfg(test)]
    pub(crate) fn contentions(&self) -> usize {
        self.contentions.load(Ordering::Relaxed)
    }
}

/// Returns the descriptor of a counter whose unit is `unit`.
///
/// A unit that the descriptor knows is its built-in unit, and any other one its free-form unit
/// name.
fn counter_descriptor(unit: Option<&str>) -> idl::CounterDescriptor {
    let mut counter = idl::CounterDescriptor::default();
    match unit {
        Some("bytes") => counter.set_unit(idl::counter_descriptor::Unit::SizeBytes),
        Some("ns") => counter.set_unit(idl::counter_descriptor::Unit::TimeNs),
        Some("count") => counter.set_unit(idl::counter_descriptor::Unit::Count),
        Some(unit_name) => counter.unit_name = Some(unit_name.to_owned()),
        None => {}
    }
    counter
}
