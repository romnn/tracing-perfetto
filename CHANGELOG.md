# Changelog

## Unreleased

- **Sampling the process memory on Linux costs the same whatever the process's size.** The sampler
  reads `/proc/self/statm`, where it read `/proc/self/smaps`, which took about 60 ms per sample in a
  process with 2 GiB resident.
- **Thread tracks carry the kernel's thread ID on Android, and on Linux without procfs.** Their
  slices then line up with the scheduler data of a system trace.
