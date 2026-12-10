# Upgrade Guide

## Upgrading to 3.1.x

**Coordinated stop required (no rolling deployment across 3.0.x and 3.1.x):** Stop all 3.0.x
processes sharing a Redis database/invalidation domain before starting 3.1.x processes. The new key
format separates old and new invalidation keys (epoch, secondary-ID epochs, active invalidation
records, and index sets), and older readers do not check the bounded epoch-history cutoff. During a
rolling deployment, a write or invalidation handled by a 3.0 process updates only the old
invalidation keys and cannot invalidate or lock out 3.1 entries, leaving 3.1 entries stale even
after the last 3.0 process stops.

**Cold cache:** The default Redis cache starts cold after upgrading. Both the default key format
and the `memento.redis/sha1` / `memento.redis/sha256` digest helpers now use a canonical encoding
matching Clojure `=`, so reads miss until the cache is repopulated, even if the old keys are still
in Redis.

**Cleaning up old 3.0 keys before cutover:** The upgraded 3.1 `memento.redis/nuke!!` only matches
the new key format and cannot find old 3.0 keys. To reclaim Redis memory before starting 3.1
processes—especially in a shared Redis database where flushing the whole database is not
appropriate—run the 3.0 `nuke!!` helper before cutover (after stopping 3.0 writers) from a 3.0
process configured with the same Redis connection and key generator:

```clojure
(require '[memento.redis :as mr])

;; Run from a 3.0 process once per distinct Redis database/connection and :memento.redis/keygen.
(mr/nuke!! #'your.memoized/function)
```

If the Redis database is dedicated to Memento Redis, you can alternatively flush the database after
stopping all 3.0 processes and before starting 3.1.

**Configuration validation:** `memento.redis.load_marker_fade` must now be at least `5` seconds
(default `5`), and `memento.redis.daemon_interval` is validated against one third of both
`memento.redis.load_marker_fade` and `memento.redis.active_invalidation_fade`.

<details>
<summary>Upgrade notes for older versions</summary>

## Bounded Secondary-ID Epoch History

Upgrade all Memento Redis processes sharing an invalidation domain together. Stop the old
processes before starting the new ones: old readers do not check the cutoff that makes pruning
safe. Existing cached entries and indexes can stay in Redis. The next secondary-ID invalidation
will trim the old epoch hash if it exceeds the new limit.

## 3.0.x Rebuilds Secondary Indexes

Memento Redis 3.0 changes secondary-index metadata from cache-name-scoped keys to one index per
Redis connection and key generator, and adds per-entry reverse-index records. Before upgrading,
clear existing Memento Redis entries with
`memento.redis/nuke!!`; otherwise entries indexed by 2.x metadata cannot be invalidated through the
new global secondary index. The affected data is limited to entries written with 2.x tag/secondary
metadata: ordinary non-indexed entries remain readable, but old indexed entries can remain readable
after a 3.0 secondary-ID invalidation because they have no 3.0 reverse-index record. They are
eventually replaced or removed through normal cache writes, explicit clears, or expiry. Do not run
2.x and 3.0 writers against the same keyspace concurrently.

## 2.0.x Changes the Redis Wire Format

`memento-redis 2.0.x` changes the Redis wire format used for cache entries,
load markers, and tag-invalidation metadata. Entries written by
`memento-redis 1.x` (or earlier) are not compatible with the new format.

You do not have to wipe Redis before upgrading. On first access to a key that
still holds a 1.x value, 2.0.x will treat it as stale, drop it, and recompute
the value into the new format. Old entries self-heal lazily as they are read.

If you want to clear all old entries up front instead of letting them
self-heal on access, use the built-in nuke helper from an application
process configured with the same Redis connection and key generator that
the cache uses:

```clojure
(require '[memento.redis :as mr])

;; Pass any memoized function that uses the Redis cache you want to clear.
(mr/nuke!! #'your.memoized/function)
```

If you use multiple Redis databases, multiple Carmine connections, or custom
`:memento.redis/keygen` values, run this once per Redis cache / key schema.

Do not run `memento-redis 1.x` and `2.0.x` writers against the same Redis
keyspace concurrently: 2.0.x will treat 1.x data as invalid and drop it.

</details>

## Memento Version Compatibility

| Memento | Memento Redis |
|---------|---------------|
| 3.1.104 | 3.1.x         |
| 3.1.103 | 3.0.40        |
| 3.0.x   | 3.0.x         |
| 2.1.x   | 2.0.x         |
| 2.0.x   | 1.0.x         |
| 1.4.x   | 0.5.x         |
| 1.3.x   | 0.4.x         |
| 1.2.x   | 0.3.x         |
| 1.1.x   | 0.2.x         |
| 1.0.x   | 0.1.x         |
