# Upgrade Guide

## Memento Version Compatibility

| Memento | Memento Redis |
| :--- | :--- |
| 3.1.104+ | 3.1.x |
| 3.1.103 | 3.0.40 |
| 3.0.x | 3.0.x |
| 2.1.x | 2.0.x |
| 2.0.x | 1.0.x |
| 1.4.x | 0.5.x |
| 1.3.x | 0.4.x |
| 1.2.x | 0.3.x |
| 1.1.x | 0.2.x |
| 1.0.x | 0.1.x |

## Upgrading to 3.1.x

1. **Coordinated stop required (no rolling deployment across 3.0.x and 3.1.x):** Stop all 3.0.x processes sharing a Redis database before starting 3.1.x processes. Version 3.1 uses a new binary key layout for both cache entries and secondary-ID invalidation metadata. During a mixed 3.0/3.1 deployment, invalidations performed by a 3.0 process do not clear or lock out 3.1 entries, which can leave 3.1 entries stale even after the last 3.0 process stops.
2. **Cold cache on startup and Equibytes equivalence:** Both the default key generator and `memento.redis/sha1` / `memento.redis/sha256` now use [Equibytes](https://github.com/RokLenarcic/equibytes) canonical encoding. Lookups start cold and repopulate on demand even if older 3.0 keys are still present in Redis. Redis caches default to `:clojure` numeric equality. The digest helpers use `:value` in their 1-arg forms; pass `{:numbers :clojure}` as the second argument to match the cache default.
3. **Cleaning up 3.0 keys before cutover:** Because `memento.redis/nuke!!` in 3.1 only matches the 3.1 key format, it will not delete 3.0 keys. To reclaim memory in a shared Redis database, run `nuke!!` from a **3.0** process after stopping 3.0 writers and before starting 3.1:
   ```clojure
   (require '[memento.redis :as mr])

   ;; Run once per distinct Redis database/connection and :memento.redis/keygen
   (mr/nuke!! #'your.memoized/function)
   ```
   If the Redis database is dedicated to Memento Redis, you can flush the database (`FLUSHDB`) instead after stopping 3.0 processes.
4. **System property validation:** `memento.redis.load_marker_fade` must now be at least `5` seconds (default `5`), and `memento.redis.daemon_interval` must not exceed one third of either `memento.redis.load_marker_fade` or `memento.redis.active_invalidation_fade`.
5. **Custom `KeysGenerator` implementations:** Ensure custom generators encode equal argument sequences consistently and satisfy ownership predicates (`cache-key?`, `segment-key?`, `entry-key?`) during scans; see [Custom `KeysGenerator` Contract](internals.md#custom-keysgenerator-contract).

### Upgrading from a 3.1.x release that defaulted to `:value`

Set `:memento.redis/numbers :value` explicitly to stay in the previous Redis keyspace and secondary-index domain. Pass `{:numbers :value}` explicitly when constructing a `default-keys-generator` directly. To switch to `:clojure`, coordinate the policy change across JVMs: each policy has a separate keyspace and writes to one policy do not maintain the other's indexes. The `:clojure` cache starts cold unless it was already populated.

Equibytes 0.1.21 corrects how regexes with inline flags are encoded. If you use those regexes in keys, digests, or secondary IDs, their encodings can change even when you keep the same numeric policy.

<details>
<summary>Upgrade notes for older versions (1.x -> 2.0.x -> 3.0.x)</summary>

### Upgrading from 2.x to 3.0.x

- Requires Memento `3.0.89+` and replaces 2.x tags with arbitrary secondary IDs (`memento.core/with-sec-id`, `memento.core/memo-clear-sec-id!`, `memento.core/with-invalidation`).
- Secondary indexes moved from per-cache-name keys to one shared domain per Redis database and key generator, backed by reverse-index records.
- Clear existing Memento Redis keys with `(mr/nuke!! #'your.memoized/function)` before starting 3.0.x processes, and do not run 2.x and 3.0.x writers against the same keyspace concurrently. Un-cleared 2.x plain entries remain readable, whereas 2.x tag-indexed entries cannot be invalidated by 3.0 secondary-ID invalidation until overwritten or expired.
- Custom `KeysGenerator` implementations must implement the 3.0 secondary-index and active-invalidation key methods.

### Upgrading from 1.x to 2.0.x

- `memento-redis 2.0.x` changed the Redis wire format for cache entries, load markers, and invalidation metadata.
- Do not run 1.x and 2.0.x writers concurrently against the same keyspace.
- On first read of a leftover 1.x key, 2.0.x drops it and recomputes the entry in the new format. To remove all 1.x keys up front instead, run `(mr/nuke!! #'your.memoized/function)` once per distinct Redis connection and `:memento.redis/keygen`.

</details>
