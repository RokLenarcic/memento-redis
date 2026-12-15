# Memento Redis

[![Clojars Project](https://img.shields.io/clojars/v/org.clojars.roklenarcic/memento-redis.svg)](https://clojars.org/org.clojars.roklenarcic/memento-redis)

Redis-backed cache implementation for [Memento](https://github.com/roklenarcic/memento), built on [Carmine](https://github.com/taoensso/carmine).

- Shared caching across multiple JVMs with cross-process stampede protection
- Distributed secondary-ID invalidation (`memo-clear-sec-id!` and `with-invalidation`)
- Canonical [Equibytes](https://github.com/RokLenarcic/equibytes) key encoding with automatic SHA-256 tail hashing and DEFLATE value compression

For Memento version compatibility and migration instructions, see the [Upgrade Guide](doc/upgrade.md). For wire formats, Lua scripts, and protocol details, see [Internals](doc/internals.md).

## Quick Start

All Redis-specific configuration keys and helpers live in `memento.redis`:

```clojure
(ns example
  (:require [memento.core :as m]
            [memento.config :as mc]
            [memento.redis :as mr]))

;; Define a memoized function backed by Redis on localhost with a 5-minute TTL
(m/defmemo fetch-user
  {mc/type mr/cache
   mr/conn {}
   mc/ttl [5 :m]}
  [user-id]
  (db/find-user user-id))

;; Or attach a cache to an existing Var
(defn slow-calc [x] (* 2 x))

(m/memo #'slow-calc {mc/type mr/cache mr/conn {}})
```

## What to Expect

### Coalesced Loads (Stampede Protection)

On a cache miss, the first caller installs a short-lived load marker in Redis and runs the function while concurrent callers—both in the same JVM and in other JVMs—wait and share that result instead of stampeding the backend.

This is **request coalescing, not a strict at-most-once execution guarantee**. A function can still be called more than once for the same arguments when:

- **An invalidation overlaps the load:** If a secondary ID attached to the result is invalidated while the function is running (or during an active `with-invalidation` block), the stale result is discarded and recomputed. Direct clears (`memo-clear!`, `memo-clear-cache!`) or explicit writes (`memo-add!`) also supersede an in-flight load, allowing new callers to compute concurrently while an already-running calculation finishes.
- **A load lease expires:** Load markers carry a 5-second lease refreshed every second by a background daemon thread. If a JVM pauses or loses Redis connectivity longer than the lease, another JVM can take over and compute the entry.
- **Secondary-index history overflows or cleans up lazily:** Very high invalidation volume (over 16,384 distinct secondary-ID transitions while a single load is in flight) or invalidating an expired entry before background index cleanup runs (~4 seconds) can conservatively force an in-flight load to retry.

Whenever a calculation is superseded or invalidated in flight, ownership and epoch checks prevent the stale load from overwriting newer data in Redis.

### Values, `nil`, `do-not-cache`, and Exceptions

- **`nil` values** are cached and returned like any other value, and appear in `as-map`.
- **`do-not-cache` results** (`m/do-not-cache`) are returned to callers already waiting on the same local load, without storing anything in Redis.
- **Thrown exceptions** are never cached in Redis. Callers sharing the failing local load receive the thrown exception; subsequent calls retry the function.
- **Non-blocking lookups (`m/if-cached`)** never wait on in-flight loads or active invalidations. If a completed entry is not immediately available, `if-cached` treats it as a miss right away.

### Consistency Under Invalidation

- **Direct clears** (`m/memo-clear!`, `m/memo-clear-cache!`) remove matching keys from Redis and cancel local in-flight waits so callers retry cleanly.
- **Secondary-ID invalidation** (`m/memo-clear-sec-id!`, `m/with-invalidation`) coordinates across all JVMs sharing the same Redis database:
  - `memo-clear-sec-id!` atomically removes stored entries tagged with the given IDs and causes overlapping in-flight loads for those IDs to discard their result and recompute.
  - `with-invalidation` keeps a leased lockout record in Redis for the duration of a write block. While active, cached entries with matching secondary IDs are withheld (callers wait instead of reading stale hits) and overlapping loads cannot publish until the block finishes and clears the index.
  - If the lease expires before finalization, `with-invalidation` still clears matching entries after a successful write, then reports the expired lease. The underlying write may already have committed, and reads during the gap may have seen stale data.
- **Already-completed reads:** Once a Redis fetch or load completion succeeds, callers already attached to that local load receive that value even if an invalidation arrives moments later. Subsequent calls read the post-invalidation state from Redis.

### Multi-Tier Caches (e.g. Caffeine + Redis)

Memento Redis preserves secondary IDs and `do-not-cache` annotations when composed with other caches (`m/tiered`, `m/consulting`, `m/daisy`).

Keep in mind that secondary-ID invalidation clears Redis (visible to all JVMs) and the **calling JVM's** local tier, **not** other JVMs' in-memory tiers (such as remote Caffeine caches). If you layer a local cache in front of Redis across multiple nodes, bound the local tier with a short TTL or fade if remote invalidations must become visible quickly.

## Connection Configuration

Every cache configuration must include `mr/conn` (`:memento.redis/conn`), which accepts:

- **A Carmine connection map** (e.g. `{}` for default localhost, or `{:pool ... :spec {:uri ...}}`)
- **An `IDeref`** (atom, var, delay, volatile) holding a Carmine connection map or `nil`
- **A 0-arg function** returning a Carmine connection map or `nil`

`IDeref` and 0-arg function connections are dereferenced/invoked on each cache operation:

- **Bypassing the cache with `nil`:** When an `IDeref` or 0-arg function returns `nil`, caching is bypassed—the underlying function runs directly and no Redis operations occur. This is handy for tests without Redis or deferred system startup (Component, Integrant, Mount).
- **Invalidation before the first cache read:** If a connection source returned `nil` at cache creation, secondary-ID invalidation resolves it again before starting. This lets a write-only process invalidate an initialized Redis connection without first reading from that cache.
- **Connection pool rotation:** Replacing a closed Carmine connection pool with a new pool pointing to the same Redis database (`host`/`port`/`db`) updates secondary-ID invalidation and background maintenance automatically.
- **Permanent shutdown:** When permanently closing a Redis connection (e.g. in Component/Integrant stop hooks or test teardown), call `(mr/retire-conn! conn)` (accepts a connection, cache, or memoized function) so Memento stops contacting the closed pool during invalidation and cleanup.

## Expiration (TTL and Fade)

Memento Redis supports standard expire-after-write (`mc/ttl`), sliding expire-after-access (`mc/fade`), and per-entry dynamic TTL (`mr/ttl-fn`):

```clojure
;; Fixed 10-minute TTL
(m/defmemo get-item
  {mc/type mr/cache mr/conn {} mc/ttl [10 :m]}
  [id]
  (db/get-item id))

;; Per-entry TTL: 10 minutes for odd results, 1 minute for even.
;; Returning nil falls back to mc/ttl (or no expiry if mc/ttl is unset).
(m/defmemo calc-score
  {mc/type mr/cache
   mr/conn {}
   mc/ttl [5 :m]
   mr/ttl-fn (fn [segment redis-key value]
               (when (integer? value)
                 (if (odd? value) [10 :m] [1 :m])))}
  [x]
  (compute-score x))
```

`mr/ttl-fn` receives `[segment redis-key value]`, where `value` is the unwrapped return value and `redis-key` is the encoded Redis key.

### Expiry Rules and Precedence

- **Do not combine `mc/fade` with `mc/ttl` or `mr/ttl-fn`** on the same configuration map. Redis only maintains one expiration timer per key, so sliding expiration and fixed/per-entry TTL cannot be active simultaneously.
- **Function settings override cache settings:** Expiry configured on a function bind replaces the backing cache's expiry configuration for that function:
  ```clojure
  ;; Entries for my-function expire after 1 minute; other functions sharing the cache use 10 minutes
  (m/memo #'my-function {mc/ttl [1 :m]} {mc/type mr/cache mr/conn {} mc/ttl [10 :m]})
  ```
- **`mr/ttl-fn` placement:** In a single-map `(m/memo f conf)` call or at the root of `defmemo` metadata, `mr/ttl-fn` applies to that function. To set a cache-wide `mr/ttl-fn` inside `defmemo` metadata, place it inside a nested `mc/cache` map.
- **Zero duration:** Effective expirations of `0` ms (including sub-millisecond durations, which round down to zero) skip caching the result. In `memo-add!`, a zero-duration entry is skipped without removing any existing cached value.
- **No size-based `mc/size<` setting:** Per-cache entry count limits are not supported; see [Redis Server Requirements](#redis-server-requirements) for managing Redis memory.

## Secondary-ID Invalidation

Attach arbitrary secondary IDs to cached return values with `m/with-sec-id`, then invalidate matching entries from any JVM connected to the same Redis database:

```clojure
(m/defmemo user-profile
  {mc/type mr/cache mr/conn {}}
  [user-id]
  (-> (db/load-profile user-id)
      (m/with-sec-id [:user user-id])))

;; One-shot clear of all entries associated with [:user user-id]
(m/memo-clear-sec-id! [:user user-id])

;; Guarded write: withholds matching cached hits and blocks overlapping loads
;; from publishing stale data until the database write finishes
(m/with-invalidation [[:user user-id]]
  (db/update-user! user-id changes))
```

- **Avoid reading what you are invalidating inside `with-invalidation`:** Because `with-invalidation` locks out reads and completions for those secondary IDs until the block exits, calling a memoized function inside `with-invalidation` that depends on one of the locked secondary IDs will block on its own lockout until `memento.redis.invalidation_wait_timeout` (default 60s) throws an `IllegalStateException`.
- **Shared across cache names:** Secondary indexes are shared across all cache names (`mr/name`) that use the same Redis database and key generator.
- **Adding entries during invalidation:** If `memo-add!` is called with an indexed entry while one of its secondary IDs is locked by `with-invalidation`, the write is skipped.

## Keys, Cache Names, and Function Identity

A single Redis database holds flat keys for potentially many caches and functions. Each entry key combines three parts:

1. **Cache name** (`mr/name`, default `""`)
2. **Function / segment ID** (`mc/id`, Var name, or anonymous function identity)
3. **Call arguments** (after any `mc/key-fn`)

### Canonical Key Equality, Tail Hashing, and Compression

By default, Memento Redis encodes keys and secondary IDs using [Equibytes](https://github.com/RokLenarcic/equibytes):

- Equivalent values produce identical Redis keys regardless of concrete collection type, map/set insertion order, or numeric representation within the configured policy. For example, `(f 1)` and `(apply f (list 1))` share a key, as do `(int 1)` and `(long 1)` under the default policy. Metadata on arguments is ignored for key identity.
- Entry argument and secondary-ID key tails over 128 bytes are streamed into SHA-256 (32 bytes) automatically, keeping Redis keys compact without breaking `as-map`, `memo-clear!`, `memo-clear-cache!`, or `mr/nuke!!`.
- Cached values (and trailing `as-map` key metadata) over 2 KB are automatically DEFLATE-compressed when compression shrinks them.

### Numeric Equivalence Policy (`mr/numbers`)

Set `mr/numbers` (`:memento.redis/numbers`) on a cache to control Equibytes' `:numbers` policy for cache names, segment IDs, arguments, and secondary IDs:

- **`:clojure` (default):** Clojure `=` numeric categories (`1`, `(int 1)`, and `1N` match; `1.0` and `(float 1.0)` match with `-0.0` = `0.0`; `1.0M`, `1.00M`, and `1M` match; integers, floats, decimals, and ratios stay distinct from one another). Use this policy with Caffeine tiers so numeric secondary IDs match the same way in both caches.
- **`:value`:** Transitive numeric `==` across all finite numeric types via reduced rationals (`1`, `(int 1)`, `1N`, `1.0`, `1M`, and `1.00M` all match; `0.1`, `0.1M`, and `1/10` all match; `-0.0`, `0.0`, and `0` all match).
- **`:strict`:** Concrete JVM numeric types and `BigDecimal` scale (`(int 1)` ≠ `1`, `1.0M` ≠ `1.00M`, `-0.0` ≠ `0.0`). Note that `as-map` returns a Clojure map keyed by Clojure `=`, so entries stored under distinct `:strict` keys that compare equal under Clojure `=` (such as `(int 1)` and `1`) share one map key in `as-map` even though they remain distinct in Redis.

Each `mr/numbers` policy uses an isolated Redis keyspace and secondary-index domain, so caches with different policies do not collide and each invalidates secondary IDs according to its own numeric policy. `mr/numbers` applies to the default `KeysGenerator` and is unused when a custom `mr/keygen` is provided.

### Cache Name (`mr/name`)

`mr/name` (`:memento.redis/name`) namespaces entry keys within Redis and defaults to `""`.

Specify a distinct `mr/name` whenever you use multiple caches for the same function (for example, scoped caches via `m/with-caches`), otherwise they will read and overwrite the same Redis keys. `m/memo-clear-cache!` clears all entries belonging to caches with that `mr/name`.

### Function Identity and Anonymous Functions

When `mc/id` is not specified, Memento derives a function's segment ID from:

- The **qualified Var name** when memoizing a Var (`defmemo` or `(m/memo #'my-fn ...)`) — stable across JVM restarts and REPL reloads.
- The **Java function object** when memoizing an anonymous or bare function value (`(m/memo (fn [x] ...) ...)`).

When memoizing non-Vars, **prefer setting `mc/id` explicitly**—especially for closures, where closed-over values must be part of `mc/id` to prevent collisions:

```clojure
(defn adder [x]
  (m/memo (fn [y] (+ x y))
          {mc/type mr/cache mr/conn {} mc/id [`adder x]}))
```

If you memoize bare function objects without `mc/id`, `mr/anon-key` (`:memento.redis/anon-key`) controls how the function object is represented in keys:

- **`:stringify` (default):** Uses `(str fn-obj)`. Prevents different anonymous functions from colliding, at the cost of starting cold after a JVM restart or namespace reload (since new function instances have a new `str` name, leaving old un-expired keys behind until TTL or `memo-clear-cache!` / `mr/nuke!!`).
- **`:empty`:** Replaces any function-object ID with `nil`. Preserves cached entries across restarts, but **multiple anonymous functions in the same cache name will collide** unless each has its own `mr/name`, `mc/id`, or non-overlapping argument shapes.

### Hashing Large Arguments (`mr/sha1`, `mr/sha256`)

Although Redis key tails over 128 bytes are SHA-256 hashed automatically (and `as-map` metadata over 2 KB is DEFLATE-compressed), functions taking very large arguments (such as full JSON payloads or documents) can avoid storing the full argument structure in entry metadata altogether by hashing arguments in `mc/key-fn`:

`mr/sha1` and `mr/sha256` hash the Equibytes canonical binary form of their input. The 1-arg form uses Equibytes' default `:value` numeric policy. Pass an Equibytes options map (or pre-compiled `equibytes.core/options`) to the 2-arg form to match the Redis cache's `mr/numbers` policy, including the default `:clojure`:

```clojure
(def hashed-cache
  {mc/type mr/cache
   mr/conn {}
   mc/key-fn #(mr/sha256 % {:numbers :clojure})}) ; or mr/sha1 with the same options

(m/memo #'render-document hashed-cache)
```

### Hit Detection and Return Transforms

- **Hit detection (`mr/hit-detect?`):** Setting `mr/hit-detect? true` on a cache adds `:memento.redis/cached? true` to the Clojure metadata of returned values (when they implement `clojure.lang.IObj`) whenever they came from Redis or a coalesced local load rather than running the function directly.
- **Return and exception transforms (`mc/ret-fn`, `mc/ret-ex-fn`):** A cache-level `mc/ret-fn` receives `[args unwrapped-value]` and preserves `with-sec-id` and `do-not-cache` annotations from both the original and transformed values. `mc/ret-ex-fn` receives `[args throwable]`; returning `nil` preserves the original exception.

### Custom Key Generation (`mr/keygen`)

If you need a custom Redis key layout (for example, human-readable string keys for external inspection), implement `memento.redis.keys/KeysGenerator` and pass it via `mr/keygen`. See the protocol docstrings in `memento.redis.keys` and [Internals](doc/internals.md#custom-keysgenerator-contract) for requirements.

## Operations, Shutdown, and Tuning

### Redis Server Requirements

- **Writable standalone or Sentinel-managed primary:** Read-only replicas are not supported (some read paths lazily clean up expired coordination metadata), and **Redis Cluster is not supported** (multi-key Lua scripts touch dynamic index keys across hash slots).
- **Use `maxmemory-policy noeviction`:** If you configure `maxmemory` on Redis, keep `maxmemory-policy` set to `noeviction` and manage cache size via `mc/ttl` or `mc/fade` (which still expire normally under `noeviction`), leaving headroom for index metadata. `allkeys-*` policies can evict secondary indexes while leaving stale entries behind, and `volatile-*` policies can evict leased `with-invalidation` records mid-write.

### Purging All Memento Keys (`mr/nuke!!`)

To delete every Memento Redis entry, index, and coordination key for a connection and key generator:

```clojure
(mr/nuke!! #'fetch-user)
```

`mr/nuke!!` accepts a memoized function (or Var) or a cache instance—traversing composed caches (`tiered`, `consulting`, `daisy`) to wipe every Redis tier—or `(mr/nuke!! conn keygen)` directly. Run it once per distinct Redis database and `mr/keygen` if your application uses several.

### Graceful Shutdown and Thread Pools

- **Releasing in-flight load markers:** On graceful shutdown, after your application stops accepting new requests, you can call `(mr/remove-load-markers!)`. This cancels any in-flight loads in the current JVM (pending local callers receive a `java.util.concurrent.CancellationException`) and deletes their Redis load markers immediately so remaining JVMs do not wait up to 5 seconds for leases to expire.
- **Retiring closed pools:** Call `(mr/retire-conn! conn)` when tearing down a connection pool permanently while the JVM stays up.
- **Clojure agent pools:** This library uses `future` for parallel multi-connection maintenance and off-thread index cleanup; call `(shutdown-agents)` during CLI/batch exit if you need prompt JVM termination.

### JVM System Properties

A single background daemon thread (`"Memento Daemon"`) refreshes owned leases, polls waiting loads in batches, and cleans up expired secondary-index entries. Defaults work well for most deployments, but can be tuned via JVM system properties at startup:

| System Property | Default | Unit | Constraints & Purpose |
| :--- | :--- | :--- | :--- |
| `memento.redis.daemon_interval` | `40` | ms | Wakeup interval for checking foreign loads and running due maintenance tasks. Must be positive and `<= 1/3` of both `load_marker_fade` and `active_invalidation_fade`. |
| `memento.redis.load_marker_fade` | `5` | s | Lease TTL for in-flight load markers (refreshed roughly every 1s). Must be `>= 5`. |
| `memento.redis.active_invalidation_fade` | `5` | s | Lease TTL for active `with-invalidation` lockout records (refreshed every `1/3` lease). Must be positive. |
| `memento.redis.invalidation_poll` | `40` | ms | Polling cadence for loads waiting on an active invalidation (bounded by `daemon_interval`). Must be positive. |
| `memento.redis.invalidation_wait_timeout` | `60000` | ms | Diagnostic timeout before a load waiting on a secondary-ID invalidation throws `IllegalStateException`. Must be positive. |
| `memento.redis.sec_index_interval` | `4071` | ms | Interval between background cleanup passes that prune secondary-index metadata for expired/deleted entries. Must be positive. |

## License

Copyright © 2021-2026 Rok Lenarčič

Licensed under the terms of the MIT License, see [LICENSE](LICENSE).
