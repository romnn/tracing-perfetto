# Changelog

## Unreleased

- **Sampling the process memory on Linux costs the same whatever the process's size.** The sampler
  reads `/proc/self/statm`, where it read `/proc/self/smaps`, which took about 60 ms per sample in a
  process with 2 GiB resident.
- **Counters that differ only in the last segment of their name get a track each.**
  `counter.cache.hits` and `counter.cache.misses` were written to one track, with the unit of the first
  value.
- **A span carries only the latest value of a field that is recorded again.** Every earlier value stayed
  in memory until the span closed and was written with it.
- **Thread tracks carry the kernel's thread ID on Android, and on Linux without procfs.** Their
  slices then line up with the scheduler data of a system trace.
- **A layer whose trace ended costs almost nothing.** After `FinishHandle::finish` or a failed write it
  no longer builds and encodes what it then throws away, and a failed write ends the process-memory
  sampler.
- **Recording a span takes about half the time with a buffered writer.** The layer reads the process ID
  once, where each span made six `getpid` system calls.
- **The crate compiles in seconds and records spans with less memory.** Its bindings hold only the
  Perfetto messages and fields that it writes, instead of the whole trace schema.
- **An event of a span no longer shows inside the span's child.** While a child is open on the span's
  track, the event goes on the track of the thread that records it.
- **Overlapping children of same-named spans share one merged track.** The Perfetto UI showed one row for
  each such child, because their tracks had different parents.
