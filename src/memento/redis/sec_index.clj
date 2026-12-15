(ns memento.redis.sec-index
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [memento.redis.keys :as keys]
            [memento.redis.util :as util]
            [taoensso.carmine :as car]
            [taoensso.carmine.connections :as car-conns])
  (:import (clojure.lang IDeref)
           (java.lang.ref WeakReference)
           (java.util ArrayList Map$Entry WeakHashMap)
           (java.util.concurrent ConcurrentHashMap)
           (java.util.concurrent.atomic AtomicLong)
           (java.util.function BiFunction)
           (memento.redis.poll MaintenanceWait)
           (org.apache.commons.pool2.impl GenericKeyedObjectPool)
           (taoensso.carmine.connections ConnectionPool)))

(def ^:private record-sec-id-epochs-script (slurp (io/resource "memento/redis/record-sec-id-epochs.lua")))
(def start-invalidation-script
  (str record-sec-id-epochs-script "\n" (slurp (io/resource "memento/redis/sec-index-start.lua"))))
(def finalize-invalidation-script
  (str record-sec-id-epochs-script "\n" (slurp (io/resource "memento/redis/sec-index-finalize.lua"))))
(def sec-index-common-script (slurp (io/resource "memento/redis/poll/sec-index-common.lua")))
(def finish-load-script
  (str sec-index-common-script "\n" (slurp (io/resource "memento/redis/poll/finish-load-w-sec.lua"))))

(def sec-id-epoch-limit
  "Maximum secondary-ID fields in each domain's epoch history, excluding the cutoff."
  16384)

(def active-invalidation-fade-ms
  "How long an active invalidation survives without a refresh after its process dies."
  (Math/multiplyExact 1000
                      (MaintenanceWait/positiveLongProperty "memento.redis.active_invalidation_fade" 5)))

(def active-invalidation-refresh-ms
  (max 1 (quot active-invalidation-fade-ms 3)))

(def ^:private non-target-spec-keys
  [:uri :username :password :timeout :timeout-ms
   :conn-timeout-ms :read-timeout-ms :ssl-fn :conn-setup-fn :instrument])

(defn- conn-map-with-valid-spec? [conn]
  (when (map? conn)
    (let [spec (:spec conn)]
      (or (nil? spec) (map? spec)))))

(defn conn-target
  "Derives a stable Redis database identity from a Carmine connection map,
   ignoring pool instances/options, credentials, timeouts, and instrumentation."
  [conn]
  (if (conn-map-with-valid-spec? conn)
    (let [spec (car-conns/conn-spec (:spec conn))
          host (:host spec)
          port (:port spec)
          db (:db spec)]
      (cond-> (apply dissoc spec non-target-spec-keys)
        (string? host) (assoc :host (str/lower-case host))
        (integer? port) (assoc :port (long port))
        (or (nil? db) (integer? db)) (assoc :db (long (or db 0)))))
    conn))

(defn domain-key [conn keygen]
  [(conn-target conn) (keys/sec-indexes-key keygen)])

(defn closed-pool? [conn]
  (let [pool (when (map? conn) (:pool conn))]
    (and (instance? ConnectionPool pool)
         (.isClosed ^GenericKeyedObjectPool (:pool ^ConnectionPool pool)))))

(def ^ConcurrentHashMap all-indexes
  "Stores secondary-index cleanup targets keyed by [conn-target indexes-key] -> conn."
  (ConcurrentHashMap. (int 4) (float 0.75) (int 8)))

(def ^ConcurrentHashMap all-domains
  "Redis invalidation domains keyed by [conn-target indexes-key] -> {:conn :keygen :sources}.
   Domains are retained so off-heap entries remain invalidatable after cache objects are collected."
  (ConcurrentHashMap. (int 4) (float 0.75) (int 8)))

(def ^:private ^WeakHashMap deferred-conns
  ;; A resolver only needs to be tracked until its first domain is registered.
  ;; Weak keys let unused caches and their connection sources be collected.
  (WeakHashMap.))

(defn register-deferred-conn! [resolver]
  (locking deferred-conns
    (.put deferred-conns resolver true))
  nil)

(defn unregister-deferred-conn! [resolver]
  (locking deferred-conns
    (.remove deferred-conns resolver))
  nil)

(defn- resolve-deferred-conns! []
  (let [resolvers (locking deferred-conns
                    (vec (.keySet deferred-conns)))]
    ;; Resolve outside the registry lock: user code and registration can do I/O.
    (run! (fn [resolve-conn] (resolve-conn)) resolvers)))

(def ^AtomicLong retirement-epoch
  "Monotonically incremented whenever a connection is retired so cached
   connection resolvers re-register if a live cache is subsequently used."
  (AtomicLong. 0))

(def active-invalidations (atom {}))

(declare start-domain-invalidation! finalize-domain-invalidation!)

(defn- record-failure! [^ArrayList failures ^Throwable failure]
  (.add failures failure))

(defn- throw-failures! [^ArrayList failures]
  (when-let [^Throwable failure (first failures)]
    (run! (fn [^Throwable other]
            (when-not (identical? failure other)
              (.addSuppressed failure other)))
          (rest failures))
    (throw failure)))

(defn- close-domain! [failures [token ids domain]]
  (try
    (finalize-domain-invalidation! domain ids token false)
    (catch Throwable cleanup
      (record-failure! failures cleanup))))

(defn- finalize-domain! [failures domain {:keys [ids token invalidate? require-lease?]}]
  (try
    (finalize-domain-invalidation! domain ids token invalidate? require-lease?)
    (catch Throwable failure
      (record-failure! failures failure))))

(defn- throw-first-failure! [failures]
  (throw-failures! failures))

(defn- lifecycle-keys [[_ keygen] ids token]
  (into [(keys/epoch-key keygen)
         (keys/sec-id-epochs-key keygen)
         (keys/active-invalidation-records-key keygen)
         (keys/active-invalidation-key keygen token)]
        (map #(keys/sec-index-id-key keygen %))
        ids))

(defn- finalize-keys [[_ keygen] ids token]
  (into [(keys/epoch-key keygen)
         (keys/sec-id-epochs-key keygen)
         (keys/active-invalidation-records-key keygen)
         (keys/active-invalidation-key keygen token)
         (keys/sec-indexes-key keygen)]
        (map #(keys/sec-index-id-key keygen %))
        ids))

(defn start-domain-invalidation! [[conn :as domain] ids token]
  (car/wcar conn
    (car/lua start-invalidation-script
             (lifecycle-keys domain ids token)
             {:active-fade-ms active-invalidation-fade-ms
              :sec-id-epoch-limit sec-id-epoch-limit})))

(defn- expired-invalidation-lease [token dk]
  (ex-info "Redis invalidation lease expired" {:token token :domain dk}))

(defn finalize-domain-invalidation!
  ([domain ids token invalidate?]
   (finalize-domain-invalidation! domain ids token invalidate? false))
  ([[conn keygen :as domain] ids token invalidate? require-lease?]
   (let [[epoch lease-present]
         (car/wcar conn
           (car/lua finalize-invalidation-script
                    (finalize-keys domain ids token)
                    {:invalidate (if invalidate? 1 0)
                     :require-lease (if require-lease? 1 0)
                     :sec-id-epoch-limit sec-id-epoch-limit}))]
     (when (zero? lease-present)
       (throw (expired-invalidation-lease token (domain-key conn keygen))))
     epoch)))

(defn- refresh-domain-invalidation! [[conn keygen] token]
  (when-not (= 1 (car/wcar conn
                   (car/pexpire (keys/active-invalidation-key keygen token)
                                active-invalidation-fade-ms)))
    (throw (IllegalStateException. "Redis invalidation lease expired while starting"))))

(defn- close-started-domains! [started]
  (let [failures (ArrayList.)]
    (run! #(close-domain! failures %) started)
    (throw-failures! failures)))

(defn- same-source? [a b]
  (or (identical? a b)
      (and (map? a) (map? b) (= a b))))

(defn- has-source? [sources source]
  (boolean
    (some (fn [^WeakReference ref]
            (when-let [s (.get ref)]
              (same-source? s source)))
          sources)))

(defn- add-source [sources source]
  (let [live (into []
                   (keep (fn [^WeakReference ref]
                           (when-let [s (.get ref)]
                             (when-not (and (some? source) (same-source? s source))
                               ref))))
                   sources)]
    (if (some? source)
      (into [(WeakReference. source)] live)
      live)))

(defn- resolve-source [source]
  (cond
    (instance? IDeref source) (deref source)
    (map? source) source
    (ifn? source) (source)
    :else nil))

(defn- matching-open-conn? [target candidate]
  (and (some? candidate)
       (not (closed-pool? candidate))
       (= target (conn-target candidate))))

(defn- try-resolve-source [source]
  (try
    (resolve-source source)
    (catch Throwable t
      (when (util/fatal-error? t)
        (throw t))
      nil)))

(defn- resolve-replacement-ref [target ^WeakReference ref]
  (when-let [source (.get ref)]
    (let [candidate (try-resolve-source source)]
      (when (matching-open-conn? target candidate)
        candidate))))

(defn- find-replacement-conn [target sources]
  (some #(resolve-replacement-ref target %) sources))

(defn- resolve-domain-conn! [dk {:keys [conn sources]}]
  (if-not (closed-pool? conn)
    conn
    (if-let [replacement (find-replacement-conn (first dk) sources)]
      (do
        (.computeIfPresent all-domains dk
          (reify BiFunction
            (apply [_ _ current]
              (if (closed-pool? (:conn current))
                (assoc current :conn replacement)
                current))))
        (.computeIfPresent all-indexes dk
          (reify BiFunction
            (apply [_ _ current-conn]
              (if (closed-pool? current-conn)
                replacement
                current-conn))))
        replacement)
      conn)))

(defn- current-domain [dk fallback]
  (if-let [{:keys [keygen] :as entry} (.get all-domains dk)]
    [(resolve-domain-conn! dk entry) keygen]
    fallback))

(defn- register-domain-during-invalidations! [dk domain]
  (let [started (atom [])]
    (try
      (doseq [[token {:keys [ids]}] @active-invalidations]
        (start-domain-invalidation! domain ids token)
        (swap! started conj [token ids domain])
        (swap! active-invalidations assoc-in [token :domains dk] domain)
        (refresh-domain-invalidation! domain token))
      (catch Throwable failure
        (swap! active-invalidations
               (fn [invalidations]
                 (reduce (fn [active [token _ _]]
                           (update-in active [token :domains] dissoc dk))
                         invalidations @started)))
        (try
          (close-started-domains! @started)
          (catch Throwable cleanup
            (when-not (identical? failure cleanup)
              (.addSuppressed failure cleanup))))
        (throw failure)))))

(defn- prefer-open-conn [existing candidate]
  (if (and existing (closed-pool? candidate) (not (closed-pool? existing)))
    existing
    candidate))

(defn- domain-up-to-date? [existing conn conn-source]
  (and existing
       (= (:conn existing) conn)
       (or (nil? conn-source)
           (has-source? (:sources existing) conn-source))))

(defn- update-registered-domain! [dk current {:keys [conn keygen conn-source]}]
  (let [new-conn (prefer-open-conn (:conn current) conn)
        updated {:conn new-conn
                 :keygen keygen
                 :sources (add-source (:sources current) conn-source)}]
    (.put all-domains dk updated)
    (when (and (not= new-conn (:conn current))
               (.containsKey all-indexes dk))
      (.put all-indexes dk new-conn))))

(defn- register-domain-locked! [dk conn keygen conn-source]
  (if-let [current (.get all-domains dk)]
    (update-registered-domain! dk current {:conn conn :keygen keygen :conn-source conn-source})
    (let [domain [conn keygen]]
      (register-domain-during-invalidations! dk domain)
      (.put all-domains dk {:conn conn
                            :keygen keygen
                            :sources (add-source nil conn-source)}))))

(defn register-domain!
  ([conn keygen]
   (register-domain! conn keygen nil))
  ([conn keygen conn-source]
   (when (some? conn)
     (let [dk (domain-key conn keygen)]
       (when-not (domain-up-to-date? (.get all-domains dk) conn conn-source)
         (locking all-domains
           (register-domain-locked! dk conn keygen conn-source)))))
   nil))

(defn register-index! [conn indexes-key]
  (when (some? conn)
    (let [dk [(conn-target conn) indexes-key]]
      (.compute all-indexes dk
        (reify BiFunction
          (apply [_ _ existing]
            (prefer-open-conn existing conn))))))
  nil)

(defn- remove-target-keys! [^ConcurrentHashMap m target]
  (let [matching (into [] (filter #(= target (first %))) (enumeration-seq (.keys m)))]
    (reduce (fn [acc dk] (or (some? (.remove m dk)) acc)) false matching)))

(defn- remove-target-from-active-entry [target entry]
  (update entry :domains
          (fn [domains]
            (reduce-kv (fn [m dk dom]
                         (if (= target (first dk)) m (assoc m dk dom)))
                       {} domains))))

(defn- prune-active-invalidations! [target]
  (let [active-removed? (boolean
                          (some (fn [[_ {:keys [domains]}]]
                                  (some #(= target (first %)) (keys domains)))
                                @active-invalidations))]
    (when active-removed?
      (swap! active-invalidations
             (fn [active]
               (reduce-kv (fn [acc token entry]
                            (assoc acc token (remove-target-from-active-entry target entry)))
                          {} active))))
    active-removed?))

(defn retire-conn!
  "Removes all registered secondary-index invalidation and cleanup entries
   for the Redis target database identified by conn, regardless of key
   generator. Returns true if any entry was removed, false otherwise."
  [conn]
  (if (nil? conn)
    false
    (let [target (conn-target conn)]
      (locking all-domains
        (let [domains-removed? (remove-target-keys! all-domains target)
              indexes-removed? (remove-target-keys! all-indexes target)
              active-removed? (prune-active-invalidations! target)
              removed? (or domains-removed? indexes-removed? active-removed?)]
          (when removed?
            (.incrementAndGet retirement-epoch))
          removed?)))))

(defn- start-domain-entry! [token ids started map-entry]
  (let [^Map$Entry e map-entry
        dk (.getKey e)
        entry (.getValue e)
        domain [(resolve-domain-conn! dk entry) (:keygen entry)]]
    (start-domain-invalidation! domain ids token)
    (swap! started conj [dk domain])
    (swap! active-invalidations assoc-in [token :domains dk] domain)
    (refresh-domain-invalidation! domain token)))

(defn- rollback-started-invalidation! [token ids started t]
  (let [failures (doto (ArrayList.) (.add t))
        spec {:ids ids :token token :invalidate? false}]
    (doseq [[dk domain] started]
      (finalize-domain! failures (current-domain dk domain) spec))
    ;; Finalization advances the epoch conservatively so any load overlapping
    ;; this partially-started invalidation retries instead of publishing stale data.
    (swap! active-invalidations dissoc token)
    (throw-failures! failures)))

(defn start-invalidation! [ids]
  (when-let [ids (seq ids)]
    (resolve-deferred-conns!)
    (let [token (str (java.util.UUID/randomUUID))]
      (locking all-domains
        (let [entries (vec (.entrySet all-domains))
              started (atom [])]
          (swap! active-invalidations assoc token {:ids ids :domains {}})
          (try
            (doseq [e entries]
              (start-domain-entry! token ids started e))
            {:token token}
            (catch Throwable t
              (rollback-started-invalidation! token ids @started t))))))))

(defn finalize-invalidation! [{:keys [token]} invalidate?]
  (locking all-domains
    (when-let [{:keys [ids domains]} (get @active-invalidations token)]
      (let [failures (ArrayList.)
            spec {:ids ids :token token :invalidate? invalidate? :require-lease? true}]
        (try
          (doseq [[dk fallback] domains]
            (finalize-domain! failures (current-domain dk fallback) spec))
          (throw-first-failure! failures)
          (finally
            ;; Failed cleanup records are no longer refreshed and expire by lease.
            (swap! active-invalidations dissoc token))))))
  nil)

(defn refresh-active-invalidations! []
  (let [failures (ArrayList.)]
    (doseq [[token {:keys [domains]}] @active-invalidations
            [dk fallback] domains]
      (try
        (let [[conn keygen] (current-domain dk fallback)
              refreshed (car/wcar conn
                          (car/pexpire (keys/active-invalidation-key keygen token)
                                       active-invalidation-fade-ms))]
          (when (and (zero? refreshed)
                     ;; Finalization can remove the lease while a refresh is in flight.
                     (locking all-domains
                       (identical? fallback (get-in @active-invalidations [token :domains dk]))))
            (throw (expired-invalidation-lease token dk))))
        (catch Throwable failure
          (record-failure! failures failure))))
    (throw-first-failure! failures)))

(defn keys-param-for-sec-idx
   "Script to insert an entry with secondary indexes has special KEYS structure of
    [k, indexes-key, epoch-key, sec-id-epochs-key, active-invalidation-records-key,
    entry-sec-index-key, id-key1, id-key2, ....]."
  [kg k sec-ids]
  (apply vector
         k
         (keys/sec-indexes-key kg)
         (keys/epoch-key kg)
         (keys/sec-id-epochs-key kg)
         (keys/active-invalidation-records-key kg)
         (keys/entry-sec-index-key kg k)
         (map #(keys/sec-index-id-key kg %) sec-ids)))

;; SECONDARY INDEX MAINTENANCE
(def clean-up-script (slurp (io/resource "memento/redis/clean-up-expired.lua")))

(defn removed-expired-keys
  "Looks at 20 keys in master index then look at up to 20 of their entries. If more than 20%
  were expired, repeat the process."
  [conn set-key]
  (let [[total expired]
        (car/wcar conn
          (car/lua clean-up-script
                   {:indexes set-key}
                   {:sampleindexes 20 :sampleentries 20}))]
    (when (and (pos-int? expired) (< (/ total expired) 5))
      (recur conn set-key))))

(defn maintenance-step
  "Perform maintenance multithreaded, one future per each index after the first."
  [^ConcurrentHashMap all-indexes]
  (util/run-parallel! (fn [[dk fallback-conn]]
                        (let [conn (if-let [entry (.get all-domains dk)]
                                     (resolve-domain-conn! dk entry)
                                     fallback-conn)]
                          (removed-expired-keys conn (second dk))))
                      (seq all-indexes))
  nil)
