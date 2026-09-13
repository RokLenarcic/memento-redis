(ns memento.redis.poll.daemon
  "Daemon thread namespace.

  On every thread wakeup we try to fetch results that are being awaited from redis.

  There are longer, rarer jobs to do:
  - maintain expiry of load markers (generally about each second)
  - secondary indexes cleanup (generally every 4 seconds)"
  (:require [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [taoensso.timbre :as log])
  (:import (memento.redis.poll Loader)))

(def sleep-interval
  "Time in ms between thread wakeups."
  (parse-long (System/getProperty "memento.redis.daemon_interval" "40")))

(when (> sleep-interval sec-index/active-invalidation-refresh-ms)
  (throw (IllegalArgumentException.
           "memento.redis.daemon_interval must not exceed one third of memento.redis.active_invalidation_fade")))

(def big-maint-interval 1000)
(def sec-index-interval
  "Time in ms to perform secondary index cleanups (removes entries pointing to
  non-existent keys)"
  (parse-long (System/getProperty "memento.redis.sec_index_interval" "4071")))

(defn warn-maintenance [message exception]
  (log/warn exception message))

(defn- run-maintenance! [message f]
  (try
    (f)
    (catch Exception e
      (warn-maintenance message e))))

(defn perform-step
  "Perform maintenance steps, given a map of last time each type was done."
  [action-timestamps]
  (let [current (System/currentTimeMillis)
        big-maint? (< big-maint-interval (- current (:big-maint action-timestamps 0)))
         active-invalidation-maint? (< sec-index/active-invalidation-refresh-ms
                                         (- current (:active-invalidation-maint action-timestamps 0)))
         invalidation-poll? (<= Loader/INVALIDATION_POLL_MS
                                (- current (:invalidation-poll action-timestamps 0)))
        sec-index? (< sec-index-interval (- current (:sec-index action-timestamps 0)))
        new-timestamps (cond-> action-timestamps
                          ;; mark the time if steps will be run
                          big-maint? (assoc :big-maint current)
                           active-invalidation-maint? (assoc :active-invalidation-maint current)
                           invalidation-poll? (assoc :invalidation-poll current)
                          sec-index? (assoc :sec-index current))]
    (when active-invalidation-maint?
      (run-maintenance! "Error refreshing active invalidations"
                        sec-index/refresh-active-invalidations!))
    (run-maintenance! "Error maintaining Redis loads"
                       #(loader/maintenance-step loader/maint big-maint?))
    (when invalidation-poll?
      (run-maintenance! "Error checking active invalidations"
                        #(loader/invalidation-maintenance-step loader/maint)))
    (when sec-index?
      (run-maintenance! "Error cleaning secondary indexes"
                        #(sec-index/maintenance-step sec-index/all-indexes)))
    new-timestamps))

(defonce daemon-thread
  (delay
    (doto (Thread. ^Runnable (fn []
                               (loop [action-timestamps {}]
                                 (Thread/sleep ^long sleep-interval)
                                 (recur (perform-step action-timestamps))))
                   "Memento Daemon")
      (.setDaemon true)
      (.start))))
