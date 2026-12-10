(ns memento.redis
  "Settings for Redis cache.

  Besides there, the cache also supports these settings from
  base Memento:
  - key-fn
  - ret-fn
  - evt-fn
  - ttl
  - fade
  - ret-ex-fn"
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
  "Value for :memento.core/type setting for redis cache"
  ::cache)

(def name
  "Cache name. It is a part of Redis keys' names.

  It is useful if you want to cache the same function in two different caches and
  have them not collide.

  It defaults to empty string."
  ::name)

(def conn
  "Redis connection setting. It can be:
  - a Carmine connection map
  - an IDeref object (Var, Atom) which will contain a Carmine connection map (or nil),
    derefed at each use
  - a 0-arg fn that will return a Carmine connection map (or nil), evaluated at each use

  If an IDeref or 0-arg fn returns nil, caching is bypassed for that operation
  (the underlying function is called directly and no Redis operations occur)."
  ::conn)

(defn sha256
  "Function that returns a byte array with SHA-256 hash of the canonical
  serialized form of the object (matching Clojure `=`). Used in conjunction
  with key-fn to shorten long keys.

  Since serialized function arguments are part of the Redis keys,
  this can lead to functions with large arguments using up a lot of
  RAM in Redis just due to keys.

  You can write a key-fn that returns a hash of the actual function arguments (or a particular long argument).

  This is a convenience function to achieve that.

  Note that default entry keys already apply LZ4 compression on tails over 8KB."
  [o]
  (keys/digest :sha-256 o))

(defn sha1
  "Function that returns a byte array with SHA-1 hash of the canonical
  serialized form of the object (matching Clojure `=`). Used in conjunction
  with key-fn to shorten long keys.

  Since serialized function arguments are part of the Redis keys,
  this can lead to functions with large arguments using up a lot of
  RAM in Redis just due to keys.

  You can write a key-fn that returns a hash of the actual function arguments (or a particular long argument).

  This is a convenience function to achieve that.

  Note that default entry keys already apply LZ4 compression on tails over 8KB."
  [o]
  (keys/digest :sha1 o))

(def keygen
  "Specify the way the keys are generated. Value is an instance of KeysGenerator protocol.

  If not specified, the default keys generator will be used."
  ::keygen)

(def anon-key
  "Specifies how Memento Segment ID is processed by default KeysGenerator, when ID is a function object.
  Available settings: :empty, :stringify, defaults to :stringify.

  If :empty, then any function object ID is replaced by empty string.
  If :stringify, then any function object ID is replaced by (str function)"
  ::anon-key)

(defn- redis-caches [cache]
  (cond
    (instance? RedisCache cache) [cache]
    (instance? MultiCache cache) (into (redis-caches (multi/delegate cache))
                                       (redis-caches (multi/upstream cache)))
    :else []))

(defn nuke!!
  "Remove all entries created by Memento.

  The 1-arg form accepts a memoized function (or Var) or a cache instance,
  including composed caches (`tiered`, `consulting`, `daisy`), and wipes every
  Redis tier found.

  The actual database being nuked (connection and database) and key naming schema (KeysGenerator)
  is determined based on the settings on the Redis cache(s). For most applications pointing this
  at any memoized function will have the same result, but if you're using multiple different
  databases or KeysGenerator instances, then only the corresponding database/keys schema is wiped."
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
  "Cancel in-flight cache loads in this JVM and remove their Redis markers if the
  tokens still match. Pending callers receive a CancellationException. Report
  ordinary Redis failures after attempting cleanup on all connections.

  Intended for graceful JVM shutdown after the application stops accepting work."
  []
  (loader/remove-load-markers))

(def hit-detect?
  "Cache setting, if set to true, any returned IObj that was cached in Redis will have
  meta key :memento.redis/cached? with value true"
  ::hit-detect?)

(def ttl-fn
  "Cache and function bind setting. The function (fn [segment key value]) receives the
   unwrapped value and returns a duration. If it returns nil, the ttl setting is used.
   Cannot be combined with fade."
  ::ttl-fn)

(derive ttl-fn mount/shared-conf)
