# Memento Redis

Memento cache backed by Redis. The underlying library is Carmine (refer to their documentation if you're interested in implementation details).

Offers **guarantees that a cache entry is calculated only once even if using multiple JVMs**.

Memento Redis requires a writable Redis primary. Some read paths perform lazy cleanup of expired
coordination records, so read-only replicas are not supported as cache connections.

## Upgrade Note: 3.0.x Rebuilds Secondary Indexes

Memento Redis 3.0 changes secondary-index metadata from cache-name-scoped keys to one index per
Redis connection and key generator, and adds per-entry reverse-index records. Before upgrading,
clear existing Memento Redis entries with
`memento.redis/nuke!!`; otherwise entries indexed by 2.x metadata cannot be invalidated through the
new global secondary index. The affected data is limited to entries written with 2.x tag/secondary
metadata: ordinary non-indexed entries remain readable, but old indexed entries can remain readable
after a 3.0 secondary-ID invalidation because they have no 3.0 reverse-index record. They are
eventually replaced or removed through normal cache writes, explicit clears, or expiry. Do not run
2.x and 3.0 writers against the same keyspace concurrently.

## ⚠ Upgrade Note: 2.0.x Changes the Redis Wire Format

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

Memento version compatibility

| Memento | Memento Redis |
|---------|---------------|
| 3.1.103 | 3.0.40        |
| 3.0.x   | 3.0.x         |
| 2.1.x   | 2.0.x         |
| 2.0.x   | 1.0.x         |
| 1.4.x   | 0.5.x         |
| 1.3.x   | 0.4.x         |
| 1.2.x   | 0.3.x         |
| 1.1.x   | 0.2.x         |
| 1.0.x   | 0.1.x         |

Memento 3 uses arbitrary secondary IDs instead of tag pairs:

```clojure
;; Associate a cached result with a secondary ID.
(m/with-sec-id result [:user user-id])

;; Keep overlapping loads out of the interval around a write.
(m/with-invalidation [[:user user-id]]
  (db/update-user! user-id changes))
```

Redis stores active invalidation records with a short lease and refreshes them while the
originating process is alive. This coordinates the lockout across JVMs without another client
roundtrip on cache hits. Configure the lease with the
`memento.redis.active_invalidation_fade` system property (seconds, default `5`) and the polling
interval with `memento.redis.invalidation_poll` (milliseconds, default `40`). The maintenance daemon
batches invalidation checks across waiting loads by Redis connection and secondary-index namespace;
loader threads wait locally rather than polling Redis individually. Checks run on daemon ticks, so
their cadence is also limited by `memento.redis.daemon_interval`. Invalidation waits are interruptible
and retain their diagnostic timeout configured by `memento.redis.invalidation_wait_timeout`
(milliseconds, default `60000`, or 60 seconds). Foreign-load waits are also interruptible but have
no added timeout. Invalidation is centralized per domain, without Pub/Sub or invalidation count maps.

Each local `Load` uses a `MaintenanceWait` subclass: `MaintenanceWait.ForeignLoad` for another
Redis loader, `MaintenanceWait.InvalidationRecord` for an active invalidation found by a read, or
`MaintenanceWait.SecondaryIds` for invalidation blocking completion. Maintenance polls status
only, never transfers cached values, and only notifies the same waiting owner; it does not remove
loads or complete/reject their result promises. After a notification, that owner retries the full
`fetch.lua` path on the same `Load`, while local joiners continue awaiting its final `RedisPromise`
result. Every fetch attempt uses a fresh claim token.
Marker refresh includes only non-null candidate/owned markers and extends the lease only when the
Redis marker still equals that token; foreign markers are never refreshed by waiters.

A successful result is linearized at the Redis fetch that returns it or at successful load
completion. Callers already attached to the local load share that result, even if Redis invalidation
happens before they receive it; they do not all reread after successful loading or polling.
Fresh calls after the load is removed reread Redis. See
[Secondary-Index Invalidation](doc/secondary-index-invalidation.md) for the protocol details.

## Dependency

[![Clojars Project](https://img.shields.io/clojars/v/org.clojars.roklenarcic/memento-redis.svg)](https://clojars.org/org.clojars.roklenarcic/memento-redis)

## Usage

Use this library by invoking Memento functions with a new cache type and properties.

All the relevant code is in `memento.redis` namespace. See docstrings.

```clojure
(ns example
  (:require [memento.core :as m]
            [memento.config :as mc]
            [memento.redis :as mr]))

(defn my-function [x]
  (* 2 x))

(m/memo #'my-function {mc/type mr/cache mr/conn {}})
```

Creates an infinite cache for function `my-function` in Redis with Carmine connection `{}` (localhost).

With Memento 3.1.103, you can also put Redis settings directly in `defmemo` metadata:

```clojure
(m/defmemo my-function
  {mc/type mr/cache mr/conn {} mc/ttl [5 :m]}
  [x]
  (* 2 x))
```

Redis preserves secondary IDs and `do-not-cache` annotations when composed with other caches. A
cache-level `mc/ret-fn` receives the unwrapped value; annotations from the original and transformed
results are combined. Put `mc/ret-fn` inside the `mc/cache` map in `defmemo` metadata to configure it
at the cache level.

## Connection configuration

You must provide a Carmine connection in your cache configuration via `mr/conn` (`:memento.redis/conn`).

There are multiple forms that this cache parameter can take:
- a map
- an IDeref (atom, var, delay, volatile, ) that will return Carmine connection map
- a fn of 0 args that will return a Carmine connection map

The latter two will be queried for connection map each time connection is used.

## Time based eviction

Use normal Memento TTL and Fade settings. Do not define both settings on same cache, because
Redis EXPIRE mechanism cannot support both modes at once.

## Size based eviction

Redis itself does not support size based eviction except when defined over whole databases. They suggest that you create a redis
instance for each such scenario.

[**Using Redis as an LRU cache**](https://redis.io/topics/lru-cache)

## Per entry TTL eviction

If you specify `:memento.redis/ttl-fn` function it will get called for each entry. If the function returns nil,
then the ttl or fade setting value will be used for expiry instead. Note that you cannot specify
fade setting on per entry basis.

```clojure
;; 10 minute expire-after-write for odd values and 1 minute for even
(fn [segment k v] (if (odd? v) [10 :m] [1 :m]))
```

## Function bind expiry

You can specify the above 3 expiry settings either in the cache config or in function bind config map.

If they are specifies on function bind config, then expiry for entries from that function use that config.

If you specify combined config these settings go to cache config.

```clojure
;; entries from this function will be cached 1 minute 
;; but the cache that backs this will cache for 10 minutes in general
(m/memo #'my-function {mc/ttl [1 :m]} {mc/type mr/cache mr/conn {} mc/ttl [10 :m]})
```

## Cache name

Cache can have a name, specified by `:memento.redis/name` cache conf property. It defaults to `""`, which might can be
ok for most caches.

If use multiple Caches to cache the same function (e.g. by swapping cache using 
`memento.core/with-caches` or similar mechanism), you need to give a different name to at least one of them, otherwise
they will both see same entries. So any sort of scoped cache should provide a name.

All caches having same name (`""`) also affects Memento core function `m/memo-clear-cache!`, it will clear entries for
all caches with same name.

## Redis key strategy

**The most important setting when using this cache.** A single Memento Redis cache can contain entries for
multiple functions, but when stored in Redis, this structure is represented by flat string keys. **It is important how these keys are kept from colliding.**

Keys are derived from triplets:
- Memento Redis cache name (set by :memento.redis/name cache configuration property)
- Memento Segment (the cached function MountPoint)
- argument list of the function call

You can configure how Memento segment part of this triplet is handled. 

By default, the segment ID is used as part of the Redis key to disambiguate entries from different MountPoints (cached functions).

You can provide ID for the function's Cache Segment when you bind a function cache using `:memento.core/id` setting:

```clojure
(m/memo #'my-function {mc/type mr/cache mr/conn {} mc/id `my-function})
```

**It is incredibly important if you're memoizing anonymous functions that close over values in scope, to make those
values part of the ID.**

```clojure
(defn adder [x]
  (m/memo (fn [y] (+ x y)) {mc/type mr/cache mr/conn {} mc/id [`adder x]}))
```

Now the memoized function will correctly separate the entries generated by `((adder 3) 4)` and `((adder 4) 4)`,
because `[my-namespace/adder 3]` is now part of the cache key.

The ID can be of any type. If the ID is not specified, then it defaults:
- String qualified name of Var if `memo` is called on a Var
- Java function object if you call `memo` directly on a function 

It is this second scenario that is problematic, and Memento Redis has a couple of options for dealing with anonymous functions' Segments.

### 1. Provide ID when memoizing non-vars

Avoid the problem by always providing the ID via `:memento.core/id` option when memoizing
functions.

### 2. The :stringify option

If you don't configure anything, Memento Redis will make parts of Redis keys that derive from Segment ID be 
`str`ed when it is a function object (as if you specified `:memento.redis/anon-key` `:stringify` in your cache config).

This will solve any sort of problems with entries from different anonymous functions colliding with each other, but 
there is a huge downside: when you restart the JVM (or even reload the function's namespace in REPL),
you will get a new Function object from same code with a different `str` representation. This will effectively cause
the cache to start over as empty for this function, and any entries from previous session will stay in Redis until
their expiry (or you can invalidate them manually).

You can try manually invalidating the cache to prevent accumulation of dead entries:
```clojure
(m/memo-clear-cache! (m/active-cache my-function))
```
Or use the nuke option at the bottom of README.

### 3. The :empty option

Alternatively you can specify `:memento.redis/anon-key` cache setting as `:empty` and Memento Redis will make 
parts of Redis keys that derive from Segment ID be always `nil` when it is a function object.

This will prevent problems described above where anonymous functions lose their cache on JVM restarts and namespace
reloads, but there's a downside: multiple anonymous functions can now collide keys in Redis.

This is fine if:
- you're caching one function per Cache, and you are specifying Cache name on each of them

or
- you're memoizing Vars and/or providing `:memento.core/id` setting

or
- you are caching just a few functions, and their argument lists are different enough to not collide
  Redis keys (different count or types of arguments)

or some combination of the above.

### 4. Write your own KeysGenerator

You can write an entirely custom strategy for naming Redis keys for your cache entries. You need to implement
`memento.redis.keys/KeysGenerator` protocol and provide such object to your cache via setting `:memento.redis/keygen`.

Memento Redis 3 adds `active-invalidation-records-key`, `active-invalidation-key`, and
`entry-sec-index-key` to this protocol for distributed invalidation lockout and reverse-index cleanup.
Secondary indexes and active records are shared across cache names for one connection and key
generator; cache names isolate entry keys and cache-level clearing only. Custom generators must
provide collision-free implementations, and metadata keys must not satisfy `entry-key?`.

If you do so, everything described above doesn't apply, but I still suggest you take a look at the existing implementation
of the default KeysGenerator.

## Compression

Carmine already does LZ4 compression automatically for keys and values over 8KB.

## Compressing your keys further with hashing

If your functions' arguments are really large, you might want to use hashed keys. For example, you might have a function
where the parameter is a big JSON, and the output is an HTML render.

You can achieve that by using the normal Memento `key-fn` cache option (or `comp` on existing one) with one of the convenience functions:
- memento.redis/sha1
- memento.redis/sha256

```clojure
(def inf-cache {mc/type mr/cache mr/conn {} mc/key-fn mr/sha1})

(m/memo #'my-function inf-cache)
```

## Removing all Memento Redis related keys from Redis

When, for one reason or another, you've got cache related keys stuck in Redis, and you
just want to purge everything.

```clojure
(mr/nuke!! my-function)
```

Call it on a memoized function, and it will delete all Memento Redis keys on the connection
that memoized function is using (and the key generator). If you are using multiple
connections and/or key generators, you need multiple call with the correct functions.

## Futures and thread-pools

This library uses `future` and you might need to call `shutdown-agents` to
make JVM shutdown promptly.

## Customizing Daemon thread intervals

Memento has a thread that maintains JVM local state by polling Redis. It notifies owners waiting on
foreign loads or invalidation, refreshes owned leases, and maintains secondary indexes. Only loader
owners finalize local result promises.

1. Every 40ms Redis is checked for any foreign loads that this instance is waiting on. This can be adjusted by
system property `memento.redis.daemon_interval`.

2. Every 1000ms Memento refreshes load locks for loads ongoing, if the lock is not maintained 
for 5 seconds (or as specified by system property `memento.redis.load_marker_fade` in seconds), then lock is dropped

3. Every 4000ms Memento will perform cleanup of secondary indexes, removing entries from indexes that point to
keys that no longer exist. This interval can be adjusted by system property `memento.redis.sec_index_interval`.

## License

Copyright © 2021-2023 Rok Lenarčič

Licensed under the term of the MIT License, see LICENSE.
