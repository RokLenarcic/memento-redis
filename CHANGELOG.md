# Changelog

## 3.1.x

See the [Upgrade Guide](doc/upgrade.md#upgrading-to-31x) before upgrading from 3.0.x: a coordinated
stop is required across the 3.0 -> 3.1 boundary, the default cache starts cold, and old 3.0 keys
should be cleared with the 3.0 `memento.redis/nuke!!` helper (or `FLUSHDB` on a dedicated database)
before cutover.

### Breaking Changes

- Requires Memento `3.1.104` or later.
- **Equibytes canonical binary key and digest format:** Default Redis keys (`default-keys-generator`)
  and `memento.redis/sha1` / `memento.redis/sha256` now use [Equibytes](https://github.com/RokLenarcic/equibytes)
  canonical encoding (Redis now defaults to `:clojure` numeric equality; set `:memento.redis/numbers`
  to `:value` to keep the previous 3.1 keyspace or to `:strict` for per-type equality),
  The one-argument digest helpers still use `:value`), with
  automatic streaming SHA-256 hashing on argument and secondary-ID tails over 128 bytes,
  and automatic JDK DEFLATE compression on cached values and trailing `as-map` metadata over 2 KB
  (avoiding Airlift LZ4 / `sun.misc.Unsafe` warnings on Java 24+).
  `as-map` recovers segment IDs and projected argument keys from optional trailing metadata in
  `EntryEnvelope` rather than deserializing Redis keys. Existing 3.0 keys and digest-based keys will
  not match 3.1 lookups or invalidations.
- `memento.redis.load_marker_fade` must now be at least `5` seconds (default `5`), and
  `memento.redis.daemon_interval` is validated against one third of both
  `memento.redis.load_marker_fade` and `memento.redis.active_invalidation_fade`.

### Improvements & Fixes

- Upgraded Equibytes to `0.1.21` and Memento to `3.1.108`.
- Nested key encodings no longer share SHA-256 state. Malformed entries are discarded only
  if they have not been replaced since the read, and invalidation discovers connections
  that became available after cache creation.
- Equal argument sequences, nested collections, numbers, metadata-bearing values, and secondary IDs
  now produce identical Redis keys and digests across direct calls, `apply`, `if-cached`,
  `memo-add!`, `memo-clear!`, `memo-clear-sec-id!`, and `with-invalidation`.
- Segment and cache clears now verify `KeysGenerator` ownership predicates before deleting scanned
  keys so broad custom wildcards cannot delete neighboring segments or metadata keys.
- Secondary-ID invalidation epoch history is bounded (16,384 recent secondary IDs per domain with a
  safe pruning cutoff), and large index/invalidation operations execute in bounded Redis batches.
- `memento.redis/remove-load-markers!` now cancels in-flight local loads cleanly (delivering
  `CancellationException` to pending local callers instead of stranding them) and attempts cleanup
  across all connections before reporting errors.
- Dynamic `mr/conn` pool rotation updates invalidation and cleanup targets automatically, `nil`
  dynamic connections bypass caching cleanly, and `memento.redis/retire-conn!` unregisters
  permanently shut-down Redis connections.
- `memento.redis/nuke!!` and `memento.redis/retire-conn!` now traverse composed caches (`tiered`,
  `consulting`, `daisy`) and act on every Redis tier found.
- `if-cached` now applies `mr/hit-detect?` metadata on hits and preserves external thread
  interruption if a Redis call is interrupted.
- External thread interruption is preserved when abandoning a Redis load marker on exit.
- Background secondary-index cleanup only registers a namespace once an indexed entry is stored.
- Java compilation targets `--release 11` using the default dependency basis without test libraries.

## 3.0.40

- Upgraded Carmine to `3.8.0` and declared Timbre `6.8.0` explicitly.
- Upgraded to Memento `3.1.103`, supporting Redis settings directly in `defmemo` root metadata.
- Secondary IDs and `do-not-cache` annotations propagate across composed caches. Older indexed
  entries lacking secondary IDs in their envelope remain readable and invalidatable in Redis without
  being promoted to upstream cache tiers.
- Cache-level `mc/ret-fn` and `mr/ttl-fn` receive unwrapped values, preserving result annotations.
- Returning `nil` from `mc/ret-ex-fn` preserves the original thrown exception.

## 3.0.35

### Breaking Changes

- Requires Memento `3.0.89` or later and its secondary-ID API (`with-sec-id`, `memo-clear-sec-id!`,
  `with-invalidation`), replacing Memento 2.x tag invalidation.
- **Secondary-index layout changed:** secondary indexes are shared per Redis database and key
  generator rather than scoped by cache name, and entries maintain reverse-index records. Clear
  existing Memento Redis keys before upgrading from 2.x, and do not run 2.x and 3.0 writers
  concurrently. See the [Upgrade Guide](doc/upgrade.md).
- **Custom `KeysGenerator` implementations must be updated** for the 3.0 secondary-index and
  active-invalidation key methods.

### Secondary Invalidation & Load Coordination

- Distributed `with-invalidation` uses leased Redis lockout records so concurrent readers wait and
  overlapping loads across JVMs cannot publish stale entries during database writes.
- Removed the legacy Pub/Sub listener in favor of batched daemon status polling for foreign loads
  and active invalidations.
- Every load claim attempt uses a fresh ownership token, ensuring waiters never extend a foreign
  loader's lease.
- Secondary-ID invalidation waits remain interruptible with a configurable diagnostic timeout
  (`memento.redis.invalidation_wait_timeout`, default 60s), while foreign-load waits remain
  interruptible without an artificial timeout.

## 2.0.x

- **Breaking Redis wire-format change:** Entries written by 1.x are dropped and recomputed on first
  read (or can be cleared up front with `memento.redis/nuke!!`). Do not run 1.x and 2.0.x writers
  concurrently. See the [Upgrade Guide](doc/upgrade.md).
- Requires Memento `2.1.74` or later.
- Cached `nil` values round-trip properly and appear in `as-map`.
- `if-cached` never blocks on in-flight loads or rethrows loader exceptions, returning absent when
  no completed entry is available.
- Same-JVM callers arriving during an in-flight load reliably coalesce onto that load.
- Improved cleanup of load markers and invalidation metadata.

## 1.1.30

- Updated for Memento 2.1.x invalidation epoch APIs with Redis-authoritative tag epochs so loads
  invalidated mid-flight are rejected and recomputed.
- Bumped Pub/Sub invalidation channel to `mem-redis-inval-v2`.

## 1.0.24

- Moved target baseline to Java 11.

## 0.5.23

- Upgraded Carmine dependency.
- Added Redis Pub/Sub listener for cross-JVM secondary-index invalidations and fixed secondary-index
  maintenance.

## 0.4.22

- Rewrote loader in Java, fixing concurrent Redis access races and sharing thrown exceptions across
  threads awaiting the same load.
- Added per-entry TTL via `:memento.redis/ttl-fn` and function-bind expiry overrides.
- Invalidations during a load trigger recalculation.

## 0.3.21

- Added compatibility with Memento 1.2.x.

## 0.2.20

- Added cache hit detection (`:memento.redis/hit-detect?`).
