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

(defn- require-interval-within! [interval-ms limit-ms property]
  (when (> interval-ms limit-ms)
    (throw (IllegalArgumentException.
             (str "memento.redis.daemon_interval must not exceed one third of " property)))))

(defn- validate-sleep-interval! [interval-ms invalidation-refresh-ms load-marker-fade-sec]
  (require-interval-within! interval-ms invalidation-refresh-ms "memento.redis.active_invalidation_fade")
  (require-interval-within! interval-ms (quot (* 1000 load-marker-fade-sec) 3) "memento.redis.load_marker_fade"))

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

(defn- handle-sec-index-failure! [warn-fn ^Throwable t]
  (when (util/fatal-error? t)
    (throw t))
  (warn-fn "Error cleaning secondary indexes" t))

(defn- await-finished-sec-index-task! [^Future task warn-fn]
  (try
    (.get task)
    (catch ExecutionException e
      (handle-sec-index-failure! warn-fn (or (.getCause e) e)))
    (catch Throwable t
      (handle-sec-index-failure! warn-fn t))))

(defn- poll-sec-index-task [state ^long current warn-fn]
  (let [^Future task (:sec-index-task state)]
    (if (and task (.isDone task))
      (do
        (await-finished-sec-index-task! task warn-fn)
        (-> state
            (dissoc :sec-index-task)
            (assoc :sec-index current)))
      state)))

(defn- opt-long ^long [opts k ^long default]
  (let [v (get opts k)]
    (long (if (some? v) v default))))

(defn- opt-fn [opts k default]
  (or (get opts k) default))

(defn- default-maintain-loads [big-maint?]
  (loader/maintenance-step loader/maint big-maint?))

(defn- default-maintain-invalidations []
  (loader/invalidation-maintenance-step loader/maint))

(defn- default-maintain-sec-indexes []
  (sec-index/maintenance-step sec-index/all-indexes))

(defn- default-refresh-active-invalidations []
  (sec-index/refresh-active-invalidations!))

(defn- resolve-step-opts [opts]
  {:now-ns-fn (opt-fn opts :now-ns-fn now-ns)
   :big-maint-interval-ms (opt-long opts :big-maint-interval-ms big-maint-interval)
   :active-invalidation-refresh-interval-ms
   (opt-long opts :active-invalidation-refresh-interval-ms sec-index/active-invalidation-refresh-ms)
   :invalidation-poll-interval-ms (opt-long opts :invalidation-poll-interval-ms Loader/INVALIDATION_POLL_MS)
   :sec-index-interval-ms (opt-long opts :sec-index-interval-ms sec-index-interval)
   :warn-fn (opt-fn opts :warn-fn warn-maintenance)
   :refresh-active-invalidations-fn (opt-fn opts :refresh-active-invalidations-fn default-refresh-active-invalidations)
   :maintain-loads-fn (opt-fn opts :maintain-loads-fn default-maintain-loads)
   :maintain-invalidations-fn (opt-fn opts :maintain-invalidations-fn default-maintain-invalidations)
   :maintain-sec-indexes-fn (opt-fn opts :maintain-sec-indexes-fn default-maintain-sec-indexes)})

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

(defn- sleep-and-continue? [continue? ^long sleep-ms warn-fn]
  (when (continue?)
    (sleep-step! sleep-ms warn-fn)
    (continue?)))

(defn- run-daemon-loop! [continue? ^long sleep-ms step-fn warn-fn]
  (loop [action-timestamps {}]
    (when (sleep-and-continue? continue? sleep-ms warn-fn)
      (recur (safe-perform-step action-timestamps step-fn warn-fn)))))

(defn- daemon-loop!
  ([] (daemon-loop! (constantly true) nil))
  ([continue? opts]
   (run-daemon-loop! continue?
                     (opt-long opts :sleep-interval-ms sleep-interval)
                     (opt-fn opts :step-fn perform-step)
                     (opt-fn opts :warn-fn warn-maintenance))))

(defonce daemon-thread
  (delay
    (doto (Thread. ^Runnable daemon-loop! "Memento Daemon")
      (.setDaemon true)
      (.start))))
