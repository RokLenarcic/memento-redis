(ns memento.redis.sec-index
  (:require [clojure.java.io :as io]
            [memento.redis.keys :as keys]
            [taoensso.carmine :as car])
  (:import (java.util ArrayList)
           (java.util.concurrent ConcurrentHashMap)))

(def start-invalidation-script (slurp (io/resource "memento/redis/sec-index-start.lua")))
(def finalize-invalidation-script (slurp (io/resource "memento/redis/sec-index-finalize.lua")))
(def finish-load-script (slurp (io/resource "memento/redis/poll/finish-load-w-sec.lua")))

(def active-invalidation-fade-ms
  "How long an active invalidation survives without a refresh after its process dies."
  (let [fade-ms (* 1000 (parse-long (System/getProperty "memento.redis.active_invalidation_fade" "5")))]
    (when-not (pos? fade-ms)
      (throw (IllegalArgumentException. "memento.redis.active_invalidation_fade must be positive")))
    fade-ms))

(def active-invalidation-refresh-ms
  (max 1 (quot active-invalidation-fade-ms 3)))

(def ^ConcurrentHashMap all-indexes
  "Stores pairs of connection + indexes key seen"
  (ConcurrentHashMap. (int 4) (float 0.75) (int 8)))

(def ^ConcurrentHashMap all-domains
  "Redis domains keyed by connection and secondary-index namespace. Domains are retained
   so off-heap entries remain invalidatable after cache objects are collected."
  (ConcurrentHashMap. (int 4) (float 0.75) (int 8)))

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

(defn- finalize-domain! [failures ids token invalidate? domain]
  (try
    (finalize-domain-invalidation! domain ids token invalidate?)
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
             {:active-fade-ms active-invalidation-fade-ms})))

(defn finalize-domain-invalidation! [[conn :as domain] ids token invalidate?]
  (car/wcar conn
    (car/lua finalize-invalidation-script
             (finalize-keys domain ids token)
             {:invalidate (if invalidate? 1 0)})))

(defn- refresh-domain-invalidation! [[conn keygen] token]
  (when-not (= 1 (car/wcar conn
                   (car/pexpire (keys/active-invalidation-key keygen token)
                                active-invalidation-fade-ms)))
    (throw (IllegalStateException. "Redis invalidation lease expired while starting"))))

(defn- close-started-domains! [started]
  (let [failures (ArrayList.)]
    (run! #(close-domain! failures %) started)
    (throw-failures! failures)))

(defn- register-domain-during-invalidations! [domain]
  (let [started (atom [])]
    (try
      (doseq [[token {:keys [ids]}] @active-invalidations]
        (start-domain-invalidation! domain ids token)
        (swap! started conj [token ids domain])
        (swap! active-invalidations update-in [token :domains] conj domain)
        (refresh-domain-invalidation! domain token))
      (catch Throwable failure
        (try
          (close-started-domains! @started)
          (catch Throwable cleanup
            (when-not (identical? failure cleanup)
              (.addSuppressed failure cleanup))))
        (throw failure)))))

(defn register-domain! [conn keygen]
  (let [domain-key [conn (keys/sec-indexes-key keygen)]
        domain [conn keygen]]
    (when-not (.containsKey all-domains domain-key)
      (locking all-domains
        (when-not (.containsKey all-domains domain-key)
          (register-domain-during-invalidations! domain)
          (.put all-domains domain-key domain)))))
  nil)

(defn start-invalidation! [ids]
  (let [token (str (java.util.UUID/randomUUID))]
    (locking all-domains
      (let [domains (into #{} (enumeration-seq (.elements all-domains)))
            started (atom [])]
        (swap! active-invalidations assoc token {:ids ids :domains #{}})
        (try
          (doseq [domain domains]
            (start-domain-invalidation! domain ids token)
            (swap! started conj domain)
            (swap! active-invalidations update-in [token :domains] conj domain)
            (refresh-domain-invalidation! domain token))
          {:token token}
          (catch Throwable t
            (let [failures (doto (ArrayList.) (.add t))]
              (doseq [domain @started]
                (try
                  (finalize-domain-invalidation! domain ids token false)
                  (catch Throwable cleanup
                    (record-failure! failures cleanup))))
              ;; Finalization advances the epoch conservatively so any load overlapping
              ;; this partially-started invalidation retries instead of publishing stale data.
              (swap! active-invalidations dissoc token)
              (throw-failures! failures))))))))

(defn finalize-invalidation! [{:keys [token]} invalidate?]
  (locking all-domains
    (when-let [{:keys [ids domains]} (get @active-invalidations token)]
      (let [failures (ArrayList.)]
        (try
          (run! #(finalize-domain! failures ids token invalidate? %) domains)
          (throw-first-failure! failures)
          (finally
            ;; Failed cleanup records are no longer refreshed and expire by lease.
            (swap! active-invalidations dissoc token))))))
  nil)

(defn refresh-active-invalidations! []
  (let [failures (ArrayList.)
        records (into #{}
                      (mapcat (fn [[token {:keys [domains]}]]
                                (map (fn [[conn keygen]] [conn keygen token]) domains)))
                      @active-invalidations)]
    (doseq [[conn keygen token] records]
      (try
        (car/wcar conn
          (car/pexpire (keys/active-invalidation-key keygen token)
                       active-invalidation-fade-ms))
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
  "Perform maintenance multithreaded, one future per each connection after the first."
  [^ConcurrentHashMap all-indexes]
  ;; do maintenance of one conn in this thread, the rest in futures
  (loop [[[conn indexes-key] & more] (into [] (enumeration-seq (.keys all-indexes)))
         futures (list)]
    (if more
      (recur more (conj futures (future (removed-expired-keys conn indexes-key))))
      ;; process last conn in this thread and await others
      (when conn
        (removed-expired-keys conn indexes-key)
        (doseq [f futures] (deref f))))))
