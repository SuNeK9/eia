# Changelog

## 0.2.0 — 2026-12-27

Changes since `v0.1.0`:

### Added

- Added the `contended_lease_commits` stats field and `eia_contended_lease_commits_total` metric. It counts successful lease commits that saw at least one WAIT reply, separately from the existing retry-inclusive WAIT counter.
- Added a manually triggered four-track benchmark workflow: raw throughput against installed external servers, synthetic eviction pressure, public trace replay, and an end-to-end lease lifecycle comparison. The streaming Wikimedia 2019 `cache-t` adapter reports hit-rate and separately labeled TTFB latency-proxy modes. Recorded measured snapshots in `docs/BENCHMARKS.md`.
- Added INFO and Prometheus reporting for pending read observations, a configurable pending-miss lifetime, and connection limits for RESP and metrics listeners.
- Added RESP2 `QUIT` handling and `SELECT 0` compatibility, with focused protocol and accounting tests.

### Fixed and performance

- Enabled `TCP_NODELAY` on accepted RESP connections to remove the observed approximately 40 ms delayed-ACK stall in one-client P=16 tests.
- Bounded pipelined reply batching to a reusable 64 KiB buffer and preserved reply order when `QUIT` closes a connection.
- Improved validation and reporting for expired writes, lease limits, cache sequence exhaustion, and malformed request boundaries.

### Documentation and accounting

- Clarified that v1 `stampede_avoided_micro_usd` is a retry-inclusive WAIT-reply-weighted estimate, distinct from measured prevented fills and eviction savings.
- Documented that Adaptive remains strictly cost-only on unpriced traffic. No unit-cost fallback was added. `SPEC.md` remains the unchanged v1 record.

### Known limitations

- In two shared-VM snapshots, Adaptive's 64-client P=16 GET median was 2.43×–2.78× below EIA LRU; EIA LRU was 2.26×–4.51× below Redis on the same-run RESP2 comparison. Shared-VM variation limits comparisons across runs.
- Direct LFU had a higher hit rate than cost-only Adaptive on the unpriced Wikimedia replay. TTFB in that dataset is a latency proxy, not verified origin recomputation cost or USD.
- EIA remains a RESP2 command subset with a single in-memory state mutex; it has no built-in authentication, TLS, or persistence.
