# Changelog

## Unreleased

- Initial pre-alpha development baseline: synchronous and asynchronous SRTP drivers, typed reference-memory reads, compiled plans, local symbol catalogs and managed polling.
- Explicitly authorized limited scalar writes, optional readback verification and uncertain-write handling without automatic replay.
- Standard-library synthetic regression tests and source/distribution audit utilities.
- Track physical settlement of abandoned reads so logically admitted operations can wait within their deadline rather than being spuriously rejected at capacity one.
- Settle interrupted synchronous subscription delivery waits before releasing the consumer lock.
- Use deterministic due-time control for the dynamic subscription membership regression.

Physical-controller compatibility has not yet been verified. No public package release has been made.
