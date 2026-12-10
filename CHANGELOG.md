# Changelog

## 3.1.x

See the [Upgrade Guide](doc/upgrade.md#upgrading-to-31x) before upgrading from 3.0.x: a coordinated
stop is required across the 3.0 -> 3.1 boundary, the default cache starts cold, and old 3.0 keys
must be cleared with the 3.0 `memento.redis/nuke!!` helper before cutover (the 3.1 `nuke!!` only
sees the new key format).

### Breaking Changes

- Requires Memento `3.1.104` or later.
- **Canonical binary key and digest format:** Default Redis keys (`default-keys-generator`) and
  `memento.redis/sha1` / `memento.redis/sha256` now use a self-delimiting canonical encoding
  matching Clojure `=`, with automatic LZ4 compression on argument and secondary-ID tails over 8 KB.
  Existing 3.0 keys and digest-based keys will not match 3.1 lookups or invalidations.
- `memento.redis.load_marker_fade` must now be at least `5` seconds (default `5`), and
  `memento.redis.daemon_interval` is validated against one third of both
  `memento.redis.load_marker_fade` and `memento.redis.active_invalidation_fade`.

### Improvements & Fixes

- Equal argument sequences, nested collections, numbers, metadata-bearing values, and secondary IDs
  now produce identical Redis keys and digests across direct calls, `apply`, `if-cached`,
  `memo-add!`, `memo-clear!`, `memo-clear-sec-id!`, and `with-invalidation`.
- Segment and cache clears now apply the `KeysGenerator` ownership predicate before deleting
  scanned keys, and local load invalidation uses Clojure truthiness; default ownership predicates
  hoist prefix encoding per scan.
- Secondary-ID epoch history is bounded (default 16,384 fields per domain with a safe pruning cutoff),
  and Lua scripts batch large index/invalidation operations for improved performance and stability.
- `memento.redis/remove-load-markers!` now cancels in-flight local loads cleanly without stranding
  waiting callers and attempts cleanup across all connections before reporting failures.
- Dynamic `mr/conn` pool replacement updates invalidation and cleanup domains automatically by
  normalized Redis target, `nil` dynamic connections bypass caching cleanly, and
  `memento.redis/retire-conn!` unregisters permanently shut-down Redis connections.
- `memento.redis/nuke!!` and `memento.redis/retire-conn!` now traverse composed caches (`tiered`,
  `consulting`, `daisy`) and act on every Redis tier found.
- `if-cached` now applies `mr/hit-detect?` metadata on hits and restores external thread
  interruption if a Redis/pool borrow is interrupted.
- External thread interruption is preserved across load-marker abandonment so cleanup can delete
  the Redis marker cleanly without consuming the caller's interrupt flag.
- `complete-load` only registers a secondary-index namespace for periodic cleanup when Redis
  actually stores the entry.
- Java compilation now uses `--release 11` and a default basis without pulling in test dependencies.

## 3.0.40

- Upgraded Carmine to `3.8.0`.
- Declared Timbre `6.8.0` directly because the upgraded Carmine no longer includes it transitively.
- Upgraded to Memento `3.1.103`, including support for Redis settings at the root of `defmemo` metadata.
- Redis passes secondary IDs and `do-not-cache` annotations through composed caches. Old indexed
  values without IDs in their envelope remain readable and invalidatable in Redis, but are not copied
  to another cache tier.
- Cache-level `mc/ret-fn` and `mr/ttl-fn` now receive the unwrapped value. Return transformations
  preserve result annotations.
- A `nil` return from `mc/ret-ex-fn` keeps the original exception.

## 3.0.35

### Breaking Changes

- Requires Memento `3.0.89` or later and its arbitrary secondary-ID API. Memento 2.x tag-based
  invalidation is not compatible with this release.
- Replace Memento 2.x tag usage with secondary IDs: use `with-sec-id` instead of tag wrappers and
  `memo-clear-sec-id!` instead of tag invalidation helpers.
- **Redis secondary-index metadata has changed:** secondary indexes are now shared by Redis
  connection/key-generator domain instead of scoped by cache name, and entries use reverse-index
  records. Clear all Memento Redis entries and metadata before upgrading from 2.x; do not run 2.x
  and 3.0 writers against the same keyspace concurrently.
- If the keyspace is not cleared immediately, ordinary non-indexed entries remain readable. The
  affected entries are those written with 2.x tag/secondary metadata: they can remain readable after
  a 3.0 secondary-ID invalidation because they have no 3.0 reverse-index record. They are eventually
  replaced or removed by normal cache writes, explicit clears, or expiry.
- To clear a keyspace before upgrading, run `(memento.redis/nuke!! #'your.memoized/function)` from
  an application configured with the same Redis connection and key generator. Repeat for each
  distinct Redis database/connection/key-generator combination.
- **Custom `KeysGenerator` implementations must be updated:** `epoch-key` and `sec-index-id-key`
  changed arity and semantics; `sec-id-epochs-key`, `active-invalidation-records-key`,
  `active-invalidation-key`, and `entry-sec-index-key` are now required.

### Secondary Invalidation

- Secondary-index invalidation now uses Memento's backend lifecycle hooks and
  Redis-native epochs exclusively; mount tags and JVM epoch listeners are no longer required.
- Active secondary-ID invalidations use leased Redis records, preventing loads in any JVM
  from publishing matching entries or fetching them as hits during `with-invalidation` write intervals.
- Secondary-ID indexes now span cache names within a Redis connection/key-generator domain.
- Entry reverse indexes remove obsolete secondary-ID memberships atomically on replacement.

### Load Coordination

- Owner waits on `Load` use `MaintenanceWait.ForeignLoad`,
  `MaintenanceWait.InvalidationRecord`, and `MaintenanceWait.SecondaryIds`. After maintenance
  notification, the same local owner retries full `fetch.lua`; joiners continue awaiting its final
  `RedisPromise` result.
- Maintenance polling is status-only: it never transfers cached values, removes loads, or
  completes/rejects result promises. Notifications check both load and wait identity.
- Every owner fetch attempt uses a fresh claim token. Marker refresh includes only non-null
  candidate/owned markers and is protected by Redis token equality, never refreshing foreign markers.
- Invalidation waits retain their configurable 60-second default timeout. Foreign-load waits
  remain interruptible without an added timeout. Invalidation is centralized per domain, with
  no Pub/Sub listener or invalidation count maps; the old JVM Pub/Sub invalidation mechanism was removed.
- Successful results are linearized at the Redis fetch or successful load completion. Already-attached
  callers share the result even if Redis invalidation occurs before delivery; they do not all reread
  after successful loading or polling. Fresh calls after local load removal reread Redis.

## 2.0.x

- **Redis wire format has changed.** Entries written by 1.x are not
  compatible with 2.0.x. You do not have to wipe Redis before upgrading: on
  first access to a 1.x key, 2.0.x treats it as stale, drops it, and
  recomputes the value into the new format. Old entries self-heal lazily as
  they are read. If you prefer to clear all old entries up front, run
  `(memento.redis/nuke!! #'your.memoized/function)` from an application
  process configured with the same Redis connection and key generator as
  the cache (once per distinct connection / `:memento.redis/keygen`). Do
  not run 1.x and 2.0.x writers against the same Redis keyspace
  concurrently. See the [Upgrade Guide](doc/upgrade.md) for details.
- Requires Memento 2.1.74 or later.
- Cached `nil` values now round-trip correctly and remain visible in `as-map`.
- `if-cached` no longer blocks on in-flight loads and no longer rethrows
  loader exceptions; it returns the absent sentinel when no completed entry
  is available.
- Same-JVM callers arriving while a load is in flight now reliably coalesce
  onto the in-flight load instead of starting a redundant one.
- Improved cleanup of load markers and tag-invalidation metadata on
  invalidation and on stale-tag rejection.

## 1.1.30

- Update for Memento 2.1.x invalidation epoch APIs.
- Add Redis cache epoch key helpers for upcoming Redis-authoritative tag invalidation.
- Tag-aware invalidation is now Redis-authoritative: a per-cache epoch counter and
  per-tag-id epoch hash are kept in Redis, and loaders consult them in the
  finish-load Lua script. A load whose tags were invalidated mid-flight is
  rejected and joiners re-loop instead of caching a stale value.
- Pub/Sub invalidation channel bumped to `mem-redis-inval-v2` to accommodate the
  new payload shape. Rolling restarts across this version boundary will see
  invalidations propagate only within each cohort until the cutover completes;
  on-disk entry format is unchanged.

## 1.0.24

- moved to Java 11

## 0.5.23

- bump Carmine dep to latest
- added more tests
- added Redis Pub/Sub listener that will listen for sec index invalidations from foreign JVMs
- fix for secondary index maintenance

## 0.4.22

- complete rewrite of loader in Java
- fixes issues with concurrent access to same keys triggering multiple Redis accesses, important concurrency fixes
- if an exception is thrown by the cached function, all threads awaiting the same key will get the same exception at once, before each thread would attempt to call the function serially
- specify per entry TTL with `:memento.redis/ttl-fn`
- specify expiry on function bind instead of cache
- invalidations during the load will cause value to be recalculated

## 0.3.21

- add compatibility with Memento 1.2.x

## 0.2.20

- added support for detecting cache hits and misses
