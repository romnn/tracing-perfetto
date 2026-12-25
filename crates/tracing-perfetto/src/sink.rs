//! The sink that owns a layer's output stream: the writer, the packet sequence it carries, and
//! the gate that keeps the stream readable when a write fails and ends it when the trace ends.

use crate::idl;
use crate::sequence::TraceSequence;
use crate::writer::PerfettoWriter;
use bytes::BytesMut;
use prost::Message;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};

/// The message of the error that a writer's panic leaves in the gate.
pub(crate) const WRITER_PANICKED: &str = "the trace's writer panicked";

/// The only path from a layer and its process-memory sampler to the writer.
///
/// The sequence's preamble precedes every other message, because every packet that reads the
/// sequence clock must follow the clock snapshot that defines it.
/// After the first failed write the sink writes nothing more, so the output is the trace up to
/// that write, possibly followed by the part of the failed message that the writer took.
/// A writer that panics fails the same way, and is not called again, not even to flush it.
/// Once [closed](CloseSink::close), the sink writes nothing more either.
pub(crate) struct TraceSink<W> {
    writer: W,
    sequence: TraceSequence,
    gate: Arc<WriteGate>,
}

/// Whether a sink's writes reach its writer, shared with the [`FinishHandle`]s that end the
/// trace and report the first error.
///
/// Every write, and the flush that closes the gate, happens under its state lock, so they reach
/// the writer one at a time and in the order in which they took the lock.
///
/// [`FinishHandle`]: crate::FinishHandle
pub(crate) struct WriteGate {
    state: parking_lot::Mutex<GateState>,
    /// Whether the gate is closed, by the end of the trace or by a failed write, which only the
    /// holder of the state lock changes.
    ///
    /// Once set, no write reaches the writer.
    /// It is separate from the state so that a closed gate is seen without the lock.
    closed: AtomicBool,
    /// The call to the writer that a thread makes while it holds the state lock, while one does.
    ///
    /// It lets a finish from inside the writer see that it cannot take the lock that its own
    /// write holds, and leave closing the gate to that write.
    /// Its lock is never held across anything else.
    writer_call: parking_lot::Mutex<Option<WriterCall>>,
    /// The closes that found the state lock held, so tests release a held write only once a
    /// finish waits for it.
    #[cfg(test)]
    close_contentions: AtomicUsize,
}

/// A call to the writer, made by a thread that holds the state lock.
struct WriterCall {
    /// The [`thread_id::get`] of the calling thread.
    ///
    /// [`thread_id::get`] reads no thread-local value, so it works in every destructor that runs
    /// at thread exit, where the layer still writes.
    /// That includes a destructor that runs after the standard library has destroyed the thread's
    /// handle, which it does once the `thread_local!` destructors have run, and where
    /// [`std::thread::current`] panics.
    thread: usize,
    /// Whether a finish from inside the call asked to close the gate once the call returns.
    close_requested: bool,
}

#[derive(Default)]
struct GateState {
    /// Whether the preamble is written, with which the first write begins.
    preamble_written: bool,
    /// Whether the writer is never called again, because the trace ended with its flush or the
    /// writer panicked.
    writer_done: bool,
    /// The first error of a write or of the flush, until a [`FinishHandle`] reports it, which is
    /// [`WRITER_PANICKED`] for a writer that panicked.
    ///
    /// It is reported only once the writer is done, so no later failure takes its place.
    ///
    /// [`FinishHandle`]: crate::FinishHandle
    error: Option<std::io::Error>,
}

impl WriteGate {
    /// Returns the error of the write or flush that failed first, unless it was taken already.
    ///
    /// Waits for the write in progress, so the calling thread must not be inside a call to the
    /// writer.
    pub(crate) fn take_error(&self) -> Option<std::io::Error> {
        self.state.lock().error.take()
    }

    /// Returns whether the gate is closed, after which no write reaches the writer.
    ///
    /// It takes no lock.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Returns whether a write by the calling thread is dropped, because the gate is closed or
    /// the thread is inside a call to the writer.
    ///
    /// The layer's callbacks ask before they build what they would write.
    pub(crate) fn drops_writes(&self) -> bool {
        self.is_closed() || self.is_calling_writer()
    }

    /// Closes the gate for `error`, and keeps it unless an earlier one is kept.
    ///
    /// The caller holds the state lock.
    fn fail(&self, state: &mut GateState, error: std::io::Error) {
        self.closed.store(true, Ordering::Release);
        state.error.get_or_insert(error);
    }

    /// Returns whether the calling thread is inside a call to the writer, holding the state lock.
    ///
    /// Nothing that the thread records there is written, see [`TraceSink::write`].
    fn is_calling_writer(&self) -> bool {
        self.writer_call
            .lock()
            .as_ref()
            .is_some_and(|call| call.thread == thread_id::get())
    }

    /// Fails the gate for a writer that panicked, unless it failed before, and closes it
    /// without flushing, so the writer is never called again.
    ///
    /// The caller holds the state lock.
    fn fail_for_writer_panic(&self, state: &mut GateState) {
        state.writer_done = true;
        self.fail(state, std::io::Error::other(WRITER_PANICKED));
    }

    /// Asks the call to the writer that the calling thread is inside, if it is inside one, to
    /// close the gate once that call returns.
    ///
    /// Returns whether the calling thread is inside a call to the writer, holding the state lock.
    /// A finish there cannot take the lock, nor wait for anything that waits for it, such as
    /// the sampler's next write.
    pub(crate) fn request_close_from_writer(&self) -> bool {
        let mut writer_call = self.writer_call.lock();
        match writer_call.as_mut() {
            Some(call) if call.thread == thread_id::get() => {
                call.close_requested = true;
                true
            }
            _ => false,
        }
    }

    /// Returns how many closes had to wait for the state lock.
    #[cfg(test)]
    pub(crate) fn close_contentions(&self) -> usize {
        self.close_contentions.load(Ordering::Relaxed)
    }
}

/// Locks `mutex`, and counts in `contentions` a lock that had to wait for another thread.
///
/// A test that observes the count knows that a thread waits for the lock, which it holds until
/// it releases what the test blocked, so a thread that never waits leaves the count unchanged.
#[cfg(test)]
pub(crate) fn lock_counting_contention<'mutex, T>(
    mutex: &'mutex parking_lot::Mutex<T>,
    contentions: &AtomicUsize,
) -> parking_lot::MutexGuard<'mutex, T> {
    mutex.try_lock().unwrap_or_else(|| {
        contentions.fetch_add(1, Ordering::Relaxed);
        mutex.lock()
    })
}

/// Holds the state lock for calls to the writer, and marks the calling thread as the one
/// calling the writer, until it is dropped.
///
/// Dropping it clears the mark before it releases the lock.
/// Dropped without [`Self::returned`], because the writer panicked and the panic unwinds
/// through the sink, it fails the gate with [`WRITER_PANICKED`] and closes it, without
/// flushing, so the writer is never called again.
/// A writer that panicked may be broken for good: tracing-subscriber's writer for a
/// `std::sync::Mutex` panics on every call once the panic poisoned the mutex.
/// The panic itself keeps unwinding to the code that recorded the span or event.
struct CallingWriter<'gate> {
    gate: &'gate WriteGate,
    state: parking_lot::MutexGuard<'gate, GateState>,
    /// Whether the calls to the writer returned instead of unwinding.
    ///
    /// Every exit from the calls to the writer that does not unwind must set it through
    /// [`Self::returned`], or the gate fails as if the writer panicked.
    /// It is set on return instead of read from [`std::thread::panicking`], which is also `true`
    /// for a write that returns while another panic unwinds, such as the end of a span whose
    /// guard that unwinding drops.
    returned: bool,
}

impl<'gate> CallingWriter<'gate> {
    /// Marks the calling thread, which holds `state`, as the one calling the writer.
    fn enter(gate: &'gate WriteGate, state: parking_lot::MutexGuard<'gate, GateState>) -> Self {
        *gate.writer_call.lock() = Some(WriterCall {
            thread: thread_id::get(),
            close_requested: false,
        });
        Self {
            gate,
            state,
            returned: false,
        }
    }

    /// Ends the calls to the writer, which returned, and releases the state lock.
    fn returned(mut self) {
        self.returned = true;
    }

    /// Returns whether a finish from inside this call asked to close the gate.
    fn close_requested(&self) -> bool {
        self.gate
            .writer_call
            .lock()
            .as_ref()
            .is_some_and(|call| call.close_requested)
    }
}

impl Drop for CallingWriter<'_> {
    fn drop(&mut self) {
        *self.gate.writer_call.lock() = None;
        if self.returned {
            return;
        }

        // The writer panicked
        self.gate.fail_for_writer_panic(&mut self.state);
    }
}

impl<W> TraceSink<W> {
    /// Returns a sink that writes to `writer` on a new sequence.
    pub(crate) fn new(writer: W) -> Self {
        Self {
            writer,
            sequence: TraceSequence::new(),
            gate: Arc::new(WriteGate {
                state: parking_lot::Mutex::default(),
                closed: AtomicBool::new(false),
                writer_call: parking_lot::Mutex::default(),
                #[cfg(test)]
                close_contentions: AtomicUsize::new(0),
            }),
        }
    }

    /// Returns the sequence that every packet written through this sink belongs to.
    pub(crate) fn sequence(&self) -> &TraceSequence {
        &self.sequence
    }

    /// Returns the gate that decides whether writes reach the writer and holds the first error.
    pub(crate) fn gate(&self) -> &Arc<WriteGate> {
        &self.gate
    }
}

impl<W: PerfettoWriter> TraceSink<W> {
    /// Writes `trace` as one message, preceded by the sequence's preamble on the first write.
    ///
    /// Returns whether `trace` reached the writer, so that state which a later packet relies on,
    /// such as a described track, advances only once its message is written.
    /// A failed write, of `trace` or of the preamble, fails the gate for good: this and every
    /// later write return `false`, and the gate keeps the error.
    /// A closed gate writes nothing and returns `false`.
    /// A finish from inside the writer closes the gate when this write returns.
    /// A writer that panics fails and closes the gate, and the panic propagates to the caller,
    /// unless another panic unwinds already, as [`call_writer`] says.
    /// A write from inside a call to the writer, on the thread that calls it, writes nothing and
    /// returns `false`.
    pub(crate) fn write(&self, trace: &idl::Trace) -> bool {
        // A span or event that the writer records, also through a panic hook that records the
        // writer's panic, would wait for the state lock that its own thread holds.
        if self.gate.drops_writes() {
            return false;
        }
        let Some(message) = encode(trace) else {
            return false;
        };

        let mut calling_writer = CallingWriter::enter(&self.gate, self.gate.state.lock());
        let written = self.write_locked(&mut calling_writer.state, message);
        // A finish from inside the writer could not take the lock that this write holds.
        if calling_writer.close_requested() {
            self.close_locked(&mut calling_writer.state);
        }
        calling_writer.returned();
        written
    }

    /// Writes `message`, preceded by the preamble if nothing was written yet, unless the gate
    /// is closed.
    fn write_locked(&self, state: &mut GateState, message: BytesMut) -> bool {
        if self.gate.is_closed() {
            return false;
        }
        if !state.preamble_written {
            let Some(preamble) = encode(&self.sequence.preamble_trace()) else {
                return false;
            };
            if !self.write_message(state, preamble) {
                return false;
            }
            state.preamble_written = true;
        }
        self.write_message(state, message)
    }

    /// Hands `message` to the writer, and closes the gate if the write fails.
    fn write_message(&self, state: &mut GateState, message: BytesMut) -> bool {
        match call_writer(|| self.writer.write_log(message)) {
            Some(Ok(())) => true,
            Some(Err(err)) => {
                self.gate.fail(state, err);
                false
            }
            None => {
                self.gate.fail_for_writer_panic(state);
                false
            }
        }
    }

    /// Closes the gate and flushes the writer, unless the writer is done already.
    ///
    /// The caller holds the state lock and has marked itself as [`CallingWriter`], so that a
    /// finish from inside the flush does not wait for that lock.
    /// The writer is flushed after a failed write too, which lets a buffering writer pass on the
    /// whole messages it took before the failure.
    /// The error of a failed flush is kept, unless a write failed before.
    fn close_locked(&self, state: &mut GateState) {
        if state.writer_done {
            return;
        }
        state.writer_done = true;
        self.gate.closed.store(true, Ordering::Release);
        match call_writer(|| self.writer.flush()) {
            Some(Ok(())) => {}
            Some(Err(err)) => self.gate.fail(state, err),
            None => self.gate.fail_for_writer_panic(state),
        }
    }
}

/// Ends a sink's stream, for the [`FinishHandle`](crate::FinishHandle)s, which do not know the
/// type of its writer.
pub(crate) trait CloseSink: Send + Sync {
    /// Closes the gate, so that no later write reaches the writer, and flushes the writer once.
    ///
    /// Waits for the write in progress, which holds the state lock, so every write that took the
    /// lock before has reached the writer when this returns.
    /// A flush error is kept like a write error, unless a write failed before.
    /// A flush that panics fails the gate too, and the panic propagates to the caller.
    /// Closing again has no further effect.
    /// The calling thread must not be inside a call to the writer, since this waits for the lock
    /// that such a call holds.
    fn close(&self);
}

impl<W: PerfettoWriter + Send + Sync> CloseSink for TraceSink<W> {
    fn close(&self) {
        let state = cfg_select! {
            test => lock_counting_contention(&self.gate.state, &self.gate.close_contentions),
            _ => self.gate.state.lock(),
        };
        let mut calling_writer = CallingWriter::enter(&self.gate, state);
        self.close_locked(&mut calling_writer.state);
        calling_writer.returned();
    }
}

/// Calls the writer through `call`, and returns `None` if the writer panicked while another
/// panic unwinds.
///
/// A panic that left the writer then would escape a destructor during cleanup, such as a span
/// guard's or the layer's, which aborts the process, so it is caught, and its payload leaked,
/// since dropping the payload could panic again.
/// The caller fails the gate, so the writer that the caught panic may have broken is never
/// called again, which is why the call needs no unwind safety.
/// Outside an unwind, the writer's panic propagates, and [`CallingWriter`] fails the gate.
fn call_writer<T>(call: impl FnOnce() -> T) -> Option<T> {
    if !std::thread::panicking() {
        return Some(call());
    }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(call)) {
        Ok(returned) => Some(returned),
        Err(payload) => {
            std::mem::forget(payload);
            None
        }
    }
}

/// Encodes `trace` into one buffer.
///
/// Returns `None` if encoding fails, which a growable buffer never makes it do.
fn encode(trace: &idl::Trace) -> Option<BytesMut> {
    let mut buf = BytesMut::with_capacity(trace.encoded_len());
    trace.encode(&mut buf).ok()?;
    Some(buf)
}
