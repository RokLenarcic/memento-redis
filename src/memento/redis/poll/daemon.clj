(ns memento.redis.poll.daemon
  "Daemon thread namespace.

  On every thread wakeup we try to fetch results that are being awaited from redis.

  There are longer, rarer jobs to do:
  - maintain expiry of load markers (generally about each second)
  - secondary indexes cleanup (generally every 4 seconds, run off the polling loop)"
  (:require [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.util :as util])
  (:import (java.lang System$Logger System$Logger$Level)
           (java.util.concurrent ExecutionException Future)
           (memento.redis.poll Loader MaintenanceWait)))

(def ^:private ^System$Logger logger
  (System/getLogger "memento.redis.poll.daemon"))

(def sleep-interval
  "Time in ms between thread wakeups."
  (MaintenanceWait/positiveLongProperty "memento.redis.daemon_interval" 40))

(defn- validate-sleep-interval! [interval-ms invalidation-refresh-ms load-marker-fade-sec]
  (when (> interval-ms invalidation-refresh-ms)
    (throw (IllegalArgumentException.
             "memento.redis.daemon_interval must not exceed one third of memento.redis.active_invalidation_fade")))
  (when (> interval-ms (quot (* 1000 load-marker-fade-sec) 3))
    (throw (IllegalArgumentException.
             "memento.redis.daemon_interval must not exceed one third of memento.redis.load_marker_fade"))))

(validate-sleep-interval! sleep-interval sec-index/active-invalidation-refresh-ms loader/load-marker-fade-sec)

(def big-maint-interval 1000)
(def sec-index-interval
  "Time in ms to perform secondary index cleanups (removes entries pointing to
  non-existent keys)"
  (MaintenanceWait/positiveLongProperty "memento.redis.sec_index_interval" 4071))

(defn now-ns
  "Monotonic clock reading in nanoseconds."
  []
  (System/nanoTime))

(defn- elapsed-ms ^long [^long now ^long then]
  (quot (unchecked-subtract now then) 1000000))

(defn- due? [action-timestamps k ^long now ^long interval-ms]
  (if-let [last-run (get action-timestamps k)]
    (<= interval-ms (elapsed-ms now (long last-run)))
    true))

(defn warn-maintenance [^String message ^Throwable exception]
  (.log logger System$Logger$Level/WARNING message exception))

(defn- run-maintenance! [warn-fn message f]
  (try
    (f)
    (catch Throwable t
      (when (util/fatal-error? t)
        (throw t))
      (warn-fn message t)
      nil)))

(defn- poll-sec-index-task [state ^long current warn-fn]
  (if-let [^Future task (:sec-index-task state)]
    (if (.isDone task)
      (do
        (try
          (.get task)
          (catch ExecutionException e
            (let [cause (or (.getCause e) e)]
              (when (util/fatal-error? cause)
                (throw cause))
              (warn-fn "Error cleaning secondary indexes" cause)))
          (catch Throwable t
            (when (util/fatal-error? t)
              (throw t))
            (warn-fn "Error cleaning secondary indexes" t)))
        (-> state
            (dissoc :sec-index-task)
            (assoc :sec-index current)))
      state)
    state))

(defn- resolve-step-opts [opts]
  {:now-ns-fn (or (:now-ns-fn opts) now-ns)
   :big-maint-interval-ms (long (if (some? (:big-maint-interval-ms opts))
                                  (:big-maint-interval-ms opts)
                                  big-maint-interval))
   :active-invalidation-refresh-interval-ms
   (long (if (some? (:active-invalidation-refresh-interval-ms opts))
           (:active-invalidation-refresh-interval-ms opts)
           sec-index/active-invalidation-refresh-ms))
   :invalidation-poll-interval-ms (long (if (some? (:invalidation-poll-interval-ms opts))
                                          (:invalidation-poll-interval-ms opts)
                                          Loader/INVALIDATION_POLL_MS))
   :sec-index-interval-ms (long (if (some? (:sec-index-interval-ms opts))
                                  (:sec-index-interval-ms opts)
                                  sec-index-interval))
   :warn-fn (or (:warn-fn opts) warn-maintenance)
   :refresh-active-invalidations-fn (or (:refresh-active-invalidations-fn opts)
                                        sec-index/refresh-active-invalidations!)
   :maintain-loads-fn (or (:maintain-loads-fn opts)
                          #(loader/maintenance-step loader/maint %))
   :maintain-invalidations-fn (or (:maintain-invalidations-fn opts)
                                  #(loader/invalidation-maintenance-step loader/maint))
   :maintain-sec-indexes-fn (or (:maintain-sec-indexes-fn opts)
                                #(sec-index/maintenance-step sec-index/all-indexes))})

(defn perform-step
  "Perform maintenance steps, given a map of monotonic last-run timestamps and
   any in-flight background cleanup state."
  ([action-timestamps]
   (perform-step action-timestamps nil))
  ([action-timestamps opts]
   (let [{:keys [now-ns-fn
                 big-maint-interval-ms
                 active-invalidation-refresh-interval-ms
                 invalidation-poll-interval-ms
                 sec-index-interval-ms
                 warn-fn
                 refresh-active-invalidations-fn
                 maintain-loads-fn
                 maintain-invalidations-fn
                 maintain-sec-indexes-fn]} (resolve-step-opts opts)
         current (long (now-ns-fn))
         state (poll-sec-index-task action-timestamps current warn-fn)
         big-maint? (due? state :big-maint current big-maint-interval-ms)
         active-invalidation-maint? (due? state :active-invalidation-maint current active-invalidation-refresh-interval-ms)
         invalidation-poll? (due? state :invalidation-poll current invalidation-poll-interval-ms)
         sec-index? (and (nil? (:sec-index-task state))
                         (due? state :sec-index current sec-index-interval-ms))]
     (when active-invalidation-maint?
       (run-maintenance! warn-fn "Error refreshing active invalidations"
                         refresh-active-invalidations-fn))
     (run-maintenance! warn-fn "Error maintaining Redis loads"
                       #(maintain-loads-fn big-maint?))
     (when invalidation-poll?
       (run-maintenance! warn-fn "Error checking active invalidations"
                         maintain-invalidations-fn))
     (let [sec-index-task (when sec-index?
                            (future
                              (run-maintenance! warn-fn "Error cleaning secondary indexes"
                                                maintain-sec-indexes-fn)))]
       (cond-> state
         big-maint? (assoc :big-maint current)
         active-invalidation-maint? (assoc :active-invalidation-maint current)
         invalidation-poll? (assoc :invalidation-poll current)
         sec-index? (assoc :sec-index current
                           :sec-index-task sec-index-task))))))

(defn- sleep-step! [^long ms warn-fn]
  (try
    (Thread/sleep ms)
    (catch InterruptedException e
      (warn-fn "Memento Daemon sleep interrupted" e))))

(defn- safe-perform-step [action-timestamps step-fn warn-fn]
  (try
    (step-fn action-timestamps)
    (catch Throwable t
      (when (util/fatal-error? t)
        (throw t))
      (warn-fn "Unexpected error in daemon maintenance step" t)
      action-timestamps)))

(defn- daemon-loop!
  ([] (daemon-loop! (constantly true) nil))
  ([continue? {:keys [sleep-interval-ms step-fn warn-fn]}]
   (let [step-fn (or step-fn perform-step)
         warn-fn (or warn-fn warn-maintenance)]
     (loop [action-timestamps {}]
       (when (continue?)
         (sleep-step! (long (if (some? sleep-interval-ms) sleep-interval-ms sleep-interval))
                      warn-fn)
         (when (continue?)
           (recur (safe-perform-step action-timestamps step-fn warn-fn))))))))

(defonce daemon-thread
  (delay
    (doto (Thread. ^Runnable daemon-loop! "Memento Daemon")
      (.setDaemon true)
      (.start))))
