(ns memento.redis.loader
  (:require [clojure.java.io :as io]
            [memento.base :as b]
            [memento.config :as mc]
            [memento.redis.keys :as keys]
            [memento.redis.sec-index :as sec-index]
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
  "How long before a load marker fades. This is to prevent JVM exiting or dying from leaving LoadMarkers
  in Redis indefinitely, causing everyone to block on that key forever. This time is refreshed every
  second by a daemon thread, however a long GC will cause LoadMarkers to fade when they shouldn't.

  Adjust this setting appropriately via memento.redis.load_marker_fade system property."
  (parse-long (System/getProperty "memento.redis.load_marker_fade" "5")))

(def cached-entries-script (slurp (io/resource "memento/redis/poll/cached-entries.lua")))
(def refresh-load-markers-script (slurp (io/resource "memento/redis/poll/refresh-load-markers.lua")))
(def marker-refresh-batch-size 1000)
(def invalidation-statuses-script (slurp (io/resource "memento/redis/poll/invalidation-statuses.lua")))

(defn invalidation-statuses
  "One atomic domain observation, with record flags followed by secondary-ID flags."
  [conn active-records-key record-keys id-keys]
  (car/wcar conn
    (car/lua invalidation-statuses-script
             (into [active-records-key] (concat (map car/raw record-keys) id-keys))
             [(count record-keys)])))

(defn maintain-invalidation-waits
  "Deduplicate watched records and IDs per domain. Only signal the observed wait;
   the owner remains responsible for marker cleanup and result-promise release."
  [conn ^ConcurrentHashMap loads-map]
  (let [waits (for [[k ^Load load] loads-map
                    :let [wait (.getMaintenanceWait load)]
                    :when (and wait (not (instance? MaintenanceWait$ForeignLoad wait)))]
                [k load wait])]
    (doseq [[active-key entries]
            (group-by (fn [[_ ^Load load _]]
                        (keys/active-invalidation-records-key (.getKeysGenerator load)))
                      waits)]
      (let [requests (mapv (fn [[k load ^MaintenanceWait wait]]
                             [k load wait
                               (if (instance? MaintenanceWait$InvalidationRecord wait)
                                 [[:record (ByteBuffer/wrap (.getKey ^MaintenanceWait$InvalidationRecord wait))]]
                                 (mapv #(vector :id %) (subvec (.getKeys ^MaintenanceWait$SecondaryIds wait) 6)))])
                           entries)
            signal! (fn [[k ^Load load ^MaintenanceWait wait] failure]
                      (when (and (identical? load (.get loads-map k))
                                 (identical? wait (.getMaintenanceWait load)))
                        (.complete wait failure)))]
        (try
          ;; One snapshot per domain: merging separate snapshots can miss an
          ;; overlapping invalidation that starts between batches.
          (let [watched (vec (distinct (mapcat #(nth % 3) requests)))
                records (filterv #(= :record (first %)) watched)
                ids (filterv #(= :id (first %)) watched)
                ordered (into records ids)
                flags (invalidation-statuses conn active-key
                                             (mapv #(.array ^ByteBuffer (second %)) records)
                                             (mapv second ids))
                _ (when-not (= (count ordered) (count flags))
                    (throw (ex-info "Incomplete invalidation status response" {})))
                statuses (zipmap ordered flags)]
            (doseq [[_ _ _ watched :as request] requests]
              (when (every? #(zero? (get statuses %)) watched)
                (signal! request nil))))
          (catch Throwable failure
            (doseq [request requests] (signal! request failure))))))))

(defn invalidation-maintenance-step [^ConcurrentHashMap maint]
  (let [[[conn loads :as first-conn] & more] (seq maint)
        jobs (mapv (fn [[conn loads]]
                     (future (maintain-invalidation-waits conn loads))) more)]
    (when first-conn (maintain-invalidation-waits conn loads))
    (doseq [job jobs] @job)))

(defn cached-entries
  "Polls foreign-load status without returning cached values.

   Returns the original request tuples for completed or abandoned foreign loads."
  [conn k-loads]
  (when (seq k-loads)
    (let [k-loads-vec (vec k-loads)
          raw-results (car/wcar conn
                        (car/parse-raw
                          (car/lua cached-entries-script (mapv first k-loads-vec) [])))]
      (keep (fn [[i status]]
              (let [request (nth k-loads-vec (dec (long i)))]
                (case (long status)
                  0 nil
                  1 request
                  2 request)))
            raw-results))))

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

(defn maintain-conn-loads
  "Signals owners waiting for foreign loads and optionally refreshes our load markers.
   Status observations never complete result promises or remove loads.

  This should be only called from one thread."
  [conn ^ConcurrentHashMap loads-map refresh-load-markers?]
  (let [load-marker-keys (ArrayList.)
        load-markers (ArrayList.)
        upstream-keys (ArrayList.)
        extractor (reify BiConsumer
                      (accept [this k load]
                        (if-let [marker (.loadMarkerBytes ^Load load)]
                          (when refresh-load-markers?
                            (.add load-marker-keys k)
                            (.add load-markers marker)))
                        (when-let [wait (.getMaintenanceWait ^Load load)]
                          (when (instance? MaintenanceWait$ForeignLoad wait)
                            (.add upstream-keys [k load wait])))))]
    (.forEach loads-map extractor)
    (when refresh-load-markers?
      (refresh-load-markers conn load-marker-keys load-markers load-marker-fade-sec))
    (let [signal! (fn [[k ^Load load ^MaintenanceWait wait] failure]
                    (when (and (identical? load (.get loads-map k))
                               (identical? wait (.getMaintenanceWait load)))
                      (.complete wait failure)))]
      (try
        (doseq [request (cached-entries conn upstream-keys)]
          (signal! request nil))
        (catch Throwable failure
          (doseq [request upstream-keys] (signal! request failure)))))))

(defn maintenance-step
  "Perform maintenance multithreaded, one future per each connection after the first."
  [^ConcurrentHashMap maint refresh-load-markers?]
  ;; do maintenance of one conn in this thread, the rest in futures
  (let [[conn+map & more] (seq (.entrySet maint))
        futures (map #(future (maintain-conn-loads (key %) (val %) refresh-load-markers?)) more)]
    ;; process first conn in this thread and await others
    (when conn+map
      (do (maintain-conn-loads (key conn+map) (val conn+map) refresh-load-markers?)
          (doseq [f futures] (deref f))))))

(defn remove-load-markers
  "Remove all load markers owned by us from Redis. Useful when JVM is shutting down
  and we want any foreign JVMs on same cache to stop waiting for values that ain't happening."
  [^ConcurrentHashMap maint-map]
  (.forEach maint-map
            (reify BiConsumer
              (accept [this conn m]
                (car/wcar conn
                  (apply car/del
                         (reduce-kv (fn [l k ^Load v] (if (.getLoadMarker v) (conj l k) l)) '() m))))))
  (.clear maint-map))

;;;; END maintenance utilities

(def fetch-script (slurp (io/resource "memento/redis/fetch.lua")))

(defn fetch
  "Fetch a value. See doc/secondary-index-invalidation.md for response shapes.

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

(def abandon-load-script (slurp (io/resource "memento/redis/poll/abandon-load.lua")))
(def abandon-load-w-sec-script (slurp (io/resource "memento/redis/poll/abandon-load-w-sec.lua")))
(def finish-load-script (slurp (io/resource "memento/redis/poll/finish-load.lua")))
(def put-value-script (slurp (io/resource "memento/redis/poll/put-value.lua")))
(def put-value-w-sec-script (slurp (io/resource "memento/redis/poll/put-value-w-sec.lua")))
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
               values))
    (let [ret (car/wcar conn (car/lua sec-index/finish-load-script key-list values))]
      (.put sec-index/all-indexes [conn (second key-list)] true)
      ret)))

(defn put-value [conn kg k value expire]
  (let [sec-ids (when (instance? EntryMeta value)
                  (let [entry ^EntryMeta value]
                    (when (.isNoCache entry)
                      (throw (IllegalArgumentException. "Cannot store a no-cache EntryMeta")))
                    (.getSecIds entry)))
        values {:v (car/raw (EntryEnvelope/writeEnvelope value))
                :ttl-ms (or expire -1)}]
    (if-let [sec-ids (seq sec-ids)]
      (let [key-list (sec-index/keys-param-for-sec-idx kg k sec-ids)
            ret (car/wcar conn (car/lua put-value-w-sec-script key-list values))]
        (when (= 1 ret)
          (.put sec-index/all-indexes [conn (second key-list)] true)))
      (car/wcar conn
        (car/lua put-value-script
                 {:k k
                  :entry-indexes-key (keys/entry-sec-index-key kg k)
                  :indexes-key (keys/sec-indexes-key kg)}
                 (assoc values :entryfield "__memento_entry__"))))))

(def support
  (reify LoaderSupport
    (fetchEntry [this conn k load load-ms fade-ms]
      (fetch conn
             k
             (keys/epoch-key (.getKeysGenerator ^Load load))
             (keys/active-invalidation-records-key (.getKeysGenerator ^Load load))
             (keys/entry-sec-index-key (.getKeysGenerator ^Load load) k)
             (.getLoadMarker ^Load load)
             load-ms
             fade-ms))
    (fetchCachedEntry [this conn kg k fade-ms]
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
    (completeLoad [this conn key-list value load expire]
      ;; Serialize the loader result at the Redis boundary. completeLoad is only
      ;; used by claimed loader paths, so the marker is always a real UUID.
      (let [values {:load-marker (car/raw (.loadMarkerBytes ^Load load))
                    :v (car/raw (EntryEnvelope/writeEnvelope value))
                    :ttl-ms (or expire -1)
                    :validation-epoch (or (.getValidationEpoch ^Load load) -1)
                    :entryfield "__memento_entry__"}]
        (complete-load conn key-list values)))
    (putValue [this conn kg k value expire]
      (put-value conn kg k value expire))
    (putValues [this conn kg keys values expire]
      (car/wcar conn
        (car/lua bulk-set
                  (into [(keys/sec-indexes-key kg)]
                        (mapcat #(vector % (keys/entry-sec-index-key kg %)))
                        keys)
                  (conj (mapv #(car/raw (EntryEnvelope/writeEnvelope %)) values)
                        "__memento_entry__"
                        (or expire -1)))))
    (abandonLoad [this conn key load]
      (long
        (car/wcar conn
          (car/lua abandon-load-script {:k key}
                   {:load-marker (car/raw (.loadMarkerBytes ^Load load))}))))
    (abandonIndexedLoad [this conn key-list load]
      (car/wcar conn
        (car/lua abandon-load-w-sec-script key-list
                 {:load-marker (car/raw (.loadMarkerBytes ^Load load))
                  :validation-epoch (or (.getValidationEpoch ^Load load) -1)})))
    (completeLoadKeys [this kg k sec-ids]
      (if (seq sec-ids)
        (sec-index/keys-param-for-sec-idx kg k sec-ids)
        [k (keys/sec-indexes-key kg) (keys/entry-sec-index-key kg k)]))
    (delEntry [this conn key]
      (car/wcar conn (car/del key)))))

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
