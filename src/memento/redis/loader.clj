(ns memento.redis.loader
  (:require [clojure.java.io :as io]
            [memento.base :as b]
            [memento.config :as mc]
            [memento.redis.keys :as keys]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.util :as util]
            [taoensso.carmine :as car])
  (:import (memento.base EntryMeta)
           (memento.redis EntryEnvelope)
           (java.util.concurrent ConcurrentHashMap)
           (java.util.function BiConsumer)
           (java.util ArrayList List)
           (java.nio ByteBuffer)
            (memento.redis.poll MaintenanceWait MaintenanceWait$ForeignLoad MaintenanceWait$InvalidationRecord MaintenanceWait$SecondaryIds Load Loader LoaderSupport)))

(def ^ConcurrentHashMap maint
  "Map of conn to map of key to promise.

  For each connection the submap contains Redis keys to a Load object. In Load object:
  - If marker is present, then it's our load, and we must deliver to redis.
   - Maintenance waits signal the local owner to retry; only that owner delivers the result."
  (ConcurrentHashMap. 4 (float 0.75) 8))

(def load-marker-fade-sec
  "Load marker lifetime in seconds. The daemon refreshes the lease roughly once per second.
  The memento.redis.load_marker_fade system property defaults to 5 seconds and must be at least 5 seconds."
  Loader/LOAD_MARKER_FADE_SEC)

(def cached-entries-script (slurp (io/resource "memento/redis/poll/cached-entries.lua")))
(def refresh-load-markers-script (slurp (io/resource "memento/redis/poll/refresh-load-markers.lua")))
(def remove-load-markers-script (slurp (io/resource "memento/redis/poll/remove-load-markers.lua")))
(def marker-refresh-batch-size 1000)
(def invalidation-statuses-script (slurp (io/resource "memento/redis/poll/invalidation-statuses.lua")))

(defn invalidation-statuses
  "One atomic domain observation, with record flags followed by secondary-ID flags."
  [conn active-records-key record-keys id-keys]
  (car/wcar conn
    (car/lua invalidation-statuses-script
             (into [active-records-key] (concat (map car/raw record-keys) id-keys))
             [(count record-keys)])))

(defn- signal-wait! [^ConcurrentHashMap loads-map [k ^Load load ^MaintenanceWait wait] failure]
  (when (and (identical? load (.get loads-map k))
             (identical? wait (.getMaintenanceWait load)))
    (.complete wait failure)))

(defn- wait-targets [^MaintenanceWait wait]
  (if (instance? MaintenanceWait$InvalidationRecord wait)
    [[:record (ByteBuffer/wrap (.getKey ^MaintenanceWait$InvalidationRecord wait))]]
    (mapv #(vector :id %) (subvec (.getKeys ^MaintenanceWait$SecondaryIds wait) 6))))

(defn- collect-invalidation-waits [^ConcurrentHashMap loads-map]
  (let [waits (ArrayList.)]
    (.forEach loads-map
              (reify BiConsumer
                (accept [_ k load]
                  (let [wait (.getMaintenanceWait ^Load load)]
                    (when (and wait (not (instance? MaintenanceWait$ForeignLoad wait)))
                      (.add waits [k load wait]))))))
    (when-not (.isEmpty waits)
      (group-by (fn [[_ ^Load load _]]
                  (keys/active-invalidation-records-key (.getKeysGenerator load)))
                waits))))

(defn- query-invalidation-statuses [conn active-key requests]
  (let [watched (vec (distinct (mapcat #(nth % 3) requests)))
        records (filterv #(= :record (first %)) watched)
        ids (filterv #(= :id (first %)) watched)
        ordered (into records ids)
        flags (invalidation-statuses conn active-key
                                     (mapv #(.array ^ByteBuffer (second %)) records)
                                     (mapv second ids))]
    (when-not (= (count ordered) (count flags))
      (throw (ex-info "Incomplete invalidation status response" {})))
    (zipmap ordered flags)))

(defn- fail-waits! [loads-map requests failure]
  (doseq [request requests]
    (signal-wait! loads-map request failure))
  (when (util/fatal-error? failure)
    (throw failure)))

(defn- signal-clear-waits! [loads-map requests statuses]
  (doseq [[_ _ _ watched :as request] requests]
    (when (every? #(zero? (get statuses %)) watched)
      (signal-wait! loads-map request nil))))

(defn- maintain-domain-invalidation-waits [conn loads-map active-key entries]
  (let [requests (mapv (fn [[k load wait]] [k load wait (wait-targets wait)]) entries)]
    (try
      ;; One snapshot per domain: merging separate snapshots can miss an
      ;; overlapping invalidation that starts between batches.
      (signal-clear-waits! loads-map requests (query-invalidation-statuses conn active-key requests))
      (catch Throwable failure
        (fail-waits! loads-map requests failure)))))

(defn maintain-invalidation-waits
  "Deduplicate watched records and IDs per domain. Only signal the observed wait;
   the owner remains responsible for marker cleanup and result-promise release."
  [conn ^ConcurrentHashMap loads-map]
  (when-let [by-domain (collect-invalidation-waits loads-map)]
    (doseq [[active-key entries] by-domain]
      (maintain-domain-invalidation-waits conn loads-map active-key entries))))

(defn- active-conn-loads
  "Returns [conn loads] pairs with non-empty load maps, pruning empty entries
   whose Carmine pool is already closed."
  [^ConcurrentHashMap maint]
  (let [active (ArrayList.)]
    (doseq [[conn ^ConcurrentHashMap loads] maint]
      (if (.isEmpty loads)
        (when (sec-index/closed-pool? conn)
          (.remove maint conn loads))
        (.add active [conn loads])))
    active))

(defn invalidation-maintenance-step [^ConcurrentHashMap maint]
  (util/run-parallel! (fn [[conn loads]]
                        (maintain-invalidation-waits conn loads))
                      (active-conn-loads maint))
  nil)

(defn cached-entries
  "Polls foreign-load status without returning cached values.

   Returns the original request tuples for completed or abandoned foreign loads."
  [conn k-loads]
  (when (seq k-loads)
    (let [k-loads-vec (vec k-loads)
          ready-indices (car/wcar conn
                          (car/lua cached-entries-script (mapv first k-loads-vec) []))]
      (mapv #(nth k-loads-vec (dec (long %))) ready-indices))))

(defn refresh-load-marker-batch [conn keys markers marker-fade]
  (let [argv (ArrayList.)]
    (doseq [marker markers]
      (.add argv (car/raw marker)))
    (.add argv marker-fade)
    (car/wcar conn
      (car/lua refresh-load-markers-script keys argv))))

(defn refresh-load-markers
  "Refresh expire of load markers under keys ks, if they are still the same as we
  expect. markers must contain raw [0x03][16B UUID] byte arrays."
  [conn ^List ks ^List markers marker-fade]
  (when (seq ks)
    (doseq [offset (range 0 (count ks) marker-refresh-batch-size)]
      (let [end (min (count ks) (+ offset marker-refresh-batch-size))
            batch-keys (.subList ks offset end)
            batch-markers (.subList markers offset end)]
        (refresh-load-marker-batch conn batch-keys batch-markers marker-fade)))))

(defn- collect-conn-load-work [^ConcurrentHashMap loads-map refresh-load-markers?]
  (let [load-marker-keys (when refresh-load-markers? (ArrayList.))
        load-markers (when refresh-load-markers? (ArrayList.))
        upstream-keys (ArrayList.)]
    (.forEach loads-map
              (reify BiConsumer
                (accept [_ k load]
                  (when refresh-load-markers?
                    (when-let [marker (.loadMarkerBytes ^Load load)]
                      (.add ^ArrayList load-marker-keys k)
                      (.add ^ArrayList load-markers marker)))
                  (let [wait (.getMaintenanceWait ^Load load)]
                    (when (instance? MaintenanceWait$ForeignLoad wait)
                      (.add upstream-keys [k load wait]))))))
    [load-marker-keys load-markers upstream-keys]))

(defn- try-refresh-load-markers [conn keys markers]
  (try
    (refresh-load-markers conn keys markers load-marker-fade-sec)
    nil
    (catch Throwable failure
      (when (util/fatal-error? failure)
        (throw failure))
      failure)))

(defn- signal-ready-foreign-loads! [conn loads-map upstream-keys]
  (try
    (doseq [request (cached-entries conn upstream-keys)]
      (signal-wait! loads-map request nil))
    (catch Throwable failure
      (fail-waits! loads-map upstream-keys failure))))

(defn maintain-conn-loads
  "Signals owners waiting for foreign loads and optionally refreshes our load markers.
   Status observations never complete result promises or remove loads.

  This should be only called from one thread."
  [conn ^ConcurrentHashMap loads-map refresh-load-markers?]
  (let [[load-marker-keys load-markers upstream-keys]
        (collect-conn-load-work loads-map refresh-load-markers?)
        refresh-failure (when refresh-load-markers?
                          (try-refresh-load-markers conn load-marker-keys load-markers))]
    (signal-ready-foreign-loads! conn loads-map upstream-keys)
    (when refresh-failure
      (throw refresh-failure))))

(defn maintenance-step
  "Perform maintenance multithreaded, one future per each connection after the first."
  [^ConcurrentHashMap maint refresh-load-markers?]
  (util/run-parallel! (fn [[conn loads]]
                        (maintain-conn-loads conn loads refresh-load-markers?))
                      (active-conn-loads maint))
  nil)

(defn remove-load-marker-batch [conn keys markers]
  (let [argv (ArrayList.)]
    (doseq [marker markers]
      (.add argv (car/raw marker)))
    (car/wcar conn
      (car/lua remove-load-markers-script keys argv))))

(defn- abort-conn-loads [[conn ^ConcurrentHashMap loads]]
  (let [ks (ArrayList.)
        markers (ArrayList.)]
    (doseq [[k ^Load load] loads]
      (when-let [marker (.abort load)]
        (.add ks k)
        (.add markers marker))
      (.remove loads k load))
    (when-not (.isEmpty ks)
      [conn ks markers])))

(defn- remove-conn-load-markers! [conn ^List ks ^List markers]
  (doseq [offset (range 0 (count ks) marker-refresh-batch-size)]
    (let [end (min (count ks) (+ offset marker-refresh-batch-size))]
      (remove-load-marker-batch conn
                                (.subList ks offset end)
                                (.subList markers offset end)))))

(defn remove-load-markers
  "Cancel tracked local loads and remove their Redis markers if the tokens still match.
  Attempt every Redis connection before reporting ordinary Redis failures."
  ([]
   (remove-load-markers maint))
  ([maint-map]
   ;; Cancel all observed loads before Redis I/O so they cannot retry after marker
   ;; deletion and a slow connection does not delay cancellation on other connections.
   (let [pending (into [] (keep abort-conn-loads) maint-map)
         failures (ArrayList.)]
     (doseq [[conn ks markers] pending]
       (try
         (remove-conn-load-markers! conn ks markers)
         (catch Throwable failure
           (.add failures failure)
           (when (util/fatal-error? failure)
             (util/throw-failures! failures)))))
     (util/throw-failures! failures))))

;;;; END maintenance utilities

(def fetch-script (slurp (io/resource "memento/redis/fetch.lua")))

(defn fetch
  "Fetch a value. See doc/internals.md for response shapes.

  Under the wire protocol, `val` comes back as raw bytes (envelope
  bytes for cached values, 17-byte load-marker bytes for foreign / our load
  markers, nil for missing keys when load-ms is non-positive).

  load-marker is a UUID; it is serialized to its 17-byte wire
  shape via (car/raw (Load/loadMarkerBytes load-marker)) at the Lua call boundary
  so byte-equality inside abandon-load.lua / refresh-load-markers.lua /
  finish-load*.lua works.

  load-ms is load marker liveness in ms; if 0 or negative, no load marker is
  inserted (used by Loader.ifCached).

  fade-ms is fade setting for entries in ms if any."
  [conn k epoch-key active-invalidation-records-key entry-indexes-key load-marker load-ms fade-ms]
  (car/wcar conn
    (car/parse-raw
      (car/lua fetch-script
               {:k k
                :epoch-key epoch-key
                 :active-invalidation-records-key active-invalidation-records-key
                :entry-indexes-key entry-indexes-key}
               {:fade-ms (if fade-ms fade-ms -1)
                :load (if (and load-ms (pos-int? load-ms)) 1 0)
                :load-marker (car/raw (Load/loadMarkerBytes load-marker))
                :load-ms load-ms}))))

(def ^:private clear-old-indexes-script (slurp (io/resource "memento/redis/poll/clear-old-indexes.lua")))
(def ^:private delete-entry-if-unchanged-script (slurp (io/resource "memento/redis/poll/delete-entry-if-unchanged.lua")))
(def abandon-load-script (slurp (io/resource "memento/redis/poll/abandon-load.lua")))
(def abandon-load-w-sec-script
  (str sec-index/sec-index-common-script "\n" (slurp (io/resource "memento/redis/poll/abandon-load-w-sec.lua"))))
(def finish-load-script
  (str clear-old-indexes-script "\n" (slurp (io/resource "memento/redis/poll/finish-load.lua"))))
(def put-value-script
  (str clear-old-indexes-script "\n" (slurp (io/resource "memento/redis/poll/put-value.lua"))))
(def put-value-w-sec-script
  (str sec-index/sec-index-common-script "\n" (slurp (io/resource "memento/redis/poll/put-value-w-sec.lua"))))
(def bulk-set (slurp (io/resource "memento/redis/poll/bulk-set.lua")))

(defn complete-load
  "Finalize a claimed load in Redis. Kept separate from LoaderSupport so race tests can
   gate the interval between Redis publication and local waiter release."
  [conn key-list values]
  (if (= 3 (count key-list))
    (car/wcar conn
      (car/lua finish-load-script
               {:k (first key-list)
                :indexes-key (second key-list)
                :entry-indexes-key (nth key-list 2)}
               (dissoc values :validation-epoch)))
    (let [ret (car/wcar conn (car/lua sec-index/finish-load-script key-list values))]
      (when (= 1 ret)
        (sec-index/register-index! conn (second key-list)))
      ret)))

(defn- entry-sec-ids [value]
  (when (instance? EntryMeta value)
    (let [entry ^EntryMeta value]
      (when (.isNoCache entry)
        (throw (IllegalArgumentException. "Cannot store a no-cache EntryMeta")))
      (.getSecIds entry))))

(defn- write-entry-envelope
  ([value]
   (EntryEnvelope/writeEnvelope value))
  ([kg value segment args-key]
   (EntryEnvelope/writeEnvelope value (keys/segment-id kg segment) args-key)))

(defn put-value
  ([conn kg k value expire]
   (put-value conn kg k value expire nil nil false))
  ([conn kg k value expire segment args-key]
   (put-value conn kg k value expire segment args-key true))
  ([conn kg k value expire segment args-key include-key-meta?]
   (let [sec-ids (entry-sec-ids value)
         envelope (if include-key-meta?
                    (write-entry-envelope kg value segment args-key)
                    (write-entry-envelope value))
         values {:v (car/raw envelope)
                 :ttl-ms (or expire -1)}]
     (if-let [sec-ids (seq sec-ids)]
       (let [key-list (sec-index/keys-param-for-sec-idx kg k sec-ids)
             ret (car/wcar conn (car/lua put-value-w-sec-script key-list values))]
         (when (= 1 ret)
           (sec-index/register-index! conn (second key-list))))
       (car/wcar conn
         (car/lua put-value-script
                  {:k k
                   :entry-indexes-key (keys/entry-sec-index-key kg k)
                   :indexes-key (keys/sec-indexes-key kg)}
                  values))))))

(defn- fetch-cached-entry [conn kg k fade-ms]
  (car/wcar conn
    (car/parse-raw
      (car/lua fetch-script
               {:k k
                :epoch-key (keys/epoch-key kg)
                :active-invalidation-records-key (keys/active-invalidation-records-key kg)
                :entry-indexes-key (keys/entry-sec-index-key kg k)}
               {:fade-ms (if fade-ms fade-ms -1)
                :load 0
                :load-marker (car/raw (byte-array 0))
                :load-ms 0}))))

(defn- complete-load-entry [conn key-list ^Load load {:keys [value expire segment args-key]}]
  ;; Serialize the loader result at the Redis boundary. completeLoad is only
  ;; used by claimed loader paths, so the marker is always a real UUID.
  (let [envelope (if segment
                   (write-entry-envelope (.getKeysGenerator load) value segment args-key)
                   (write-entry-envelope value))
        values {:load-marker (car/raw (.loadMarkerBytes load))
                :v (car/raw envelope)
                :ttl-ms (or expire -1)
                :validation-epoch (or (.getValidationEpoch load) -1)}]
    (complete-load conn key-list values)))

(defn- put-values [conn kg {:keys [keys values expire segment args-keys]}]
  (let [seg-id (when segment (keys/segment-id kg segment))
        envelopes (if (and segment args-keys)
                    (mapv #(car/raw (EntryEnvelope/writeEnvelope %1 seg-id %2)) values args-keys)
                    (mapv #(car/raw (EntryEnvelope/writeEnvelope %)) values))]
    (car/wcar conn
      (car/lua bulk-set
               (into [(keys/sec-indexes-key kg)]
                     (mapcat #(vector % (keys/entry-sec-index-key kg %)))
                     keys)
               (conj envelopes (or expire -1))))))

(defn- abandon-load [conn key ^Load load]
  (long
    (car/wcar conn
      (car/lua abandon-load-script {:k key}
               {:load-marker (car/raw (.loadMarkerBytes load))}))))

(defn- abandon-indexed-load [conn key-list ^Load load]
  (car/wcar conn
    (car/lua abandon-load-w-sec-script key-list
             {:load-marker (car/raw (.loadMarkerBytes load))
              :validation-epoch (or (.getValidationEpoch load) -1)})))

(def support
  (reify LoaderSupport
    (fetchEntry [_ conn k load load-ms fade-ms]
      (let [kg (.getKeysGenerator ^Load load)]
        (fetch conn k (keys/epoch-key kg) (keys/active-invalidation-records-key kg)
               (keys/entry-sec-index-key kg k) (.getLoadMarker ^Load load) load-ms fade-ms)))
    (fetchCachedEntry [_ conn kg k fade-ms]
      (fetch-cached-entry conn kg k fade-ms))
    (completeLoad [_ conn key-list value load expire segment args-key]
      (complete-load-entry conn key-list load {:value value :expire expire :segment segment :args-key args-key}))
    (putValue [_ conn kg k value expire segment args-key]
      (put-value conn kg k value expire segment args-key (some? segment)))
    (putValues [_ conn kg ks values expire segment args-keys]
      (put-values conn kg {:keys ks :values values :expire expire :segment segment :args-keys args-keys}))
    (abandonLoad [_ conn key load]
      (abandon-load conn key load))
    (abandonIndexedLoad [_ conn key-list load]
      (abandon-indexed-load conn key-list load))
    (completeLoadKeys [_ kg k sec-ids]
      (if (seq sec-ids)
        (sec-index/keys-param-for-sec-idx kg k sec-ids)
        [k (keys/sec-indexes-key kg) (keys/entry-sec-index-key kg k)]))
    (delEntryIfUnchanged [_ conn key raw]
      (car/wcar conn
        (car/lua delete-entry-if-unchanged-script [key] [(car/raw raw)])))))

(defn for-conf [conf keygen]
  (Loader. keygen
           (mc/ret-fn conf)
           (mc/ret-ex-fn conf)
           (mc/ttl conf)
           (mc/fade conf)
           (:memento.redis/ttl-fn conf)
           (:memento.redis/hit-detect? conf false)
           maint
           support))
