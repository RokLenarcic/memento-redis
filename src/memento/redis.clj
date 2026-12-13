(ns memento.redis
  "Configuration keys and operational helpers for Memento's Redis cache backend.

  In addition to the settings in this namespace, Redis caches support standard
  Memento options from `memento.config`:
  - `key-fn`
  - `ret-fn`
  - `ret-ex-fn`
  - `evt-fn`
  - `ttl`
  - `fade`
  - `id`"
  (:require [memento.core :as core]
            [memento.mount :as mount]
            [memento.multi :as multi]
            [memento.redis.cache :as cache]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.util :as util]
            [memento.redis.keys :as keys])
  (:refer-clojure :exclude [type name])
  (:import (memento.multi MultiCache)
           (memento.redis.cache RedisCache)))

(def cache
  "Cache type value for `:memento.core/type` to create a Redis-backed cache."
  ::cache)

(def name
  "Cache name included in entry keys (defaults to `\"\"`).

  Set a distinct name when multiple caches back the same function (for example
  via `memento.core/with-caches`) so their entries and `memo-clear-cache!` calls
  do not collide. Secondary-ID indexes remain shared across cache names on the
  same Redis database and key generator."
  ::name)

(def conn
  "Redis connection setting (required). Accepts:
  - a Carmine connection map
  - an `IDeref` (Var, Atom, Delay, Volatile) holding a Carmine connection map or `nil`,
    dereferenced on each operation
  - a 0-arg fn returning a Carmine connection map or `nil`, called on each operation

  When an `IDeref` or 0-arg fn returns `nil`, caching is bypassed for that call
  (the underlying function runs directly with no Redis I/O)."
  ::conn)

(defn sha256
  "Returns a `byte[]` SHA-256 digest of the Equibytes canonical binary encoding
  of `o`.

  The 1-arg form uses Equibytes' default `:value` numeric equivalence policy
  (transitive numeric `==`). The 2-arg form accepts an Equibytes options map
  (e.g. `{:numbers :clojure}` or `{:numbers :strict}`), a pre-compiled
  `equibytes.core/options` instance, or `nil`.

  Use with `:memento.core/key-fn` to hash very large arguments into compact
  fixed-size key tails (pass matching options such as
  `#(mr/sha256 % {:numbers :clojure})` when using a non-default `mr/numbers`
  policy). Note that default entry keys already SHA-256 hash tails over 128
  bytes automatically; hashing in `mc/key-fn` additionally avoids storing the
  full argument structure in trailing `as-map` value metadata."
  ([o]
   (keys/digest :sha-256 o))
  ([o opts]
   (keys/digest :sha-256 o opts)))

(defn sha1
  "Returns a `byte[]` SHA-1 digest of the Equibytes canonical binary encoding
  of `o`.

  The 1-arg form uses Equibytes' default `:value` numeric equivalence policy
  (transitive numeric `==`). The 2-arg form accepts an Equibytes options map
  (e.g. `{:numbers :clojure}` or `{:numbers :strict}`), a pre-compiled
  `equibytes.core/options` instance, or `nil`.

  Use with `:memento.core/key-fn` to hash very large arguments into compact
  fixed-size key tails (pass matching options such as
  `#(mr/sha1 % {:numbers :clojure})` when using a non-default `mr/numbers`
  policy). Note that default entry keys already SHA-256 hash tails over 128
  bytes automatically; hashing in `mc/key-fn` additionally avoids storing the
  full argument structure in trailing `as-map` value metadata."
  ([o]
   (keys/digest :sha1 o))
  ([o opts]
   (keys/digest :sha1 o opts)))

(def keygen
  "Custom `memento.redis.keys/KeysGenerator` instance controlling Redis key layout.
  Uses the default canonical binary keys generator when omitted."
  ::keygen)

(def anon-key
  "Controls how the default `KeysGenerator` encodes a Segment ID when a bare
  function object is memoized without `:memento.core/id`. Supported values:
  - `:stringify` (default) — encodes `(str fn-obj)`, avoiding collisions between
    distinct anonymous functions at the cost of starting cold after JVM restarts
    or namespace reloads
  - `:empty` — encodes `nil` instead of the function object, preserving entries
    across restarts at the risk of collisions if multiple anonymous functions
    share a cache name without `:memento.core/id`"
  ::anon-key)

(def numbers
  "Controls Equibytes' `:numbers` equivalence policy used by the default
  `KeysGenerator` for cache names, segment IDs, arguments, and secondary IDs.
  Supported values:
  - `:value` (default) — transitive numeric `==` across all finite numeric types
    via reduced rationals (`1`, `(int 1)`, `1N`, `1.0`, `1M`, `1.00M` all match;
    `0.1`, `0.1M`, `1/10` all match; `-0.0`, `0.0`, `0` all match)
  - `:clojure` — Clojure `=` numeric categories (`1`, `(int 1)`, `1N` match;
    `1.0` and `(float 1.0)` match with `-0.0` = `0.0`; `1.0M` = `1.00M` = `1M`;
    integers, floats, decimals, and ratios stay distinct from one another)
  - `:strict` — concrete JVM numeric types & `BigDecimal` scale (`(int 1)` ≠ `1`,
    `1.0M` ≠ `1.00M`, `-0.0` ≠ `0.0`)

  Each policy uses a distinct keyspace and secondary-index domain in Redis, so
  caches with different `mr/numbers` policies do not collide and invalidate
  secondary IDs according to their own numeric policy. Unused when a custom
  `mr/keygen` is supplied."
  ::numbers)

(defn- redis-caches [cache]
  (cond
    (instance? RedisCache cache) [cache]
    (instance? MultiCache cache) (into (redis-caches (multi/delegate cache))
                                       (redis-caches (multi/upstream cache)))
    :else []))

(defn nuke!!
  "Delete all Memento Redis entries, secondary indexes, and coordination keys.

  The 1-arg form accepts a memoized function (or Var) or a cache instance,
  including composed caches (`tiered`, `consulting`, `daisy`), and wipes every
  Redis tier found. The 2-arg form accepts a connection and `KeysGenerator`
  directly.

  If your application uses multiple Redis databases or `KeysGenerator`
  instances, call `nuke!!` once per distinct database and key generator."
  ([memoized-function]
   (let [cache (or (core/active-cache memoized-function) memoized-function)
         targets (distinct
                   (keep (fn [rc]
                           (when-let [c ((cache/conf-conn (:conf rc)))]
                             [c (-> rc :fns :keygen)]))
                         (redis-caches cache)))]
     (doseq [[c keygen] targets]
       (util/nuke-keyspace c keygen))))
  ([conn keys-generator]
   (when-let [c ((cache/conf-conn {::conn conn}))]
     (util/nuke-keyspace c keys-generator))))

(defn retire-conn!
  "Unregister a Redis connection from secondary-ID invalidation and background
  cleanup across all key generators.

  Accepts a Carmine connection value (map, IDeref, or 0-arg fn as used by
  `mr/conn`), a RedisCache or composed cache instance, or a memoized function
  backed by one. Returns true if any registration was removed, or false if the
  connection was not registered (or resolved to nil).

  Call this when permanently shutting down a Redis connection (for example,
  in Component/Integrant stop or test teardown before/after closing a pool)
  so closed pools are no longer contacted during `memo-clear-sec-id!`,
  `with-invalidation`, or background index cleanup. Replacing a pool for the
  same Redis database updates automatically and does not require retiring it."
  [target]
  (let [active (core/active-cache target)]
    (if (or (some? active) (instance? RedisCache target) (instance? MultiCache target))
      (let [caches (redis-caches (or active target))]
        (reduce (fn [retired? rc]
                  (or (sec-index/retire-conn! ((cache/conf-conn (:conf rc))))
                      retired?))
                false
                caches))
      (sec-index/retire-conn! ((cache/conf-conn {::conn target}))))))

(defn remove-load-markers!
  "Cancel in-flight cache loads in this JVM and immediately release their owned
  load markers in Redis so other JVMs do not wait for marker leases to expire.
  Pending local callers receive a `java.util.concurrent.CancellationException`.

  Intended for graceful JVM shutdown after the application stops accepting work."
  []
  (loader/remove-load-markers))

(def hit-detect?
  "Cache setting (boolean, default `false`). When `true`, cached hits whose
  value implements `clojure.lang.IObj` receive `:memento.redis/cached? true` in
  their Clojure metadata (including coalesced local waits and `if-cached` hits)."
  ::hit-detect?)

(def ttl-fn
  "Cache and function-bind setting for per-entry dynamic expiration.

  Takes `(fn [segment redis-key value])`, where `value` is the unwrapped return
  value and `redis-key` is the encoded Redis key, and returns a Memento duration
  (e.g. `[10 :m]` or milliseconds) or `nil` to fall back to `:memento.core/ttl`.
  Cannot be combined with `:memento.core/fade`."
  ::ttl-fn)

(derive ttl-fn mount/shared-conf)
