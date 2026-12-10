(ns memento.redis.daemon-test
  (:require [clojure.test :refer :all]
            [memento.redis.loader :as loader]
            [memento.redis.poll.daemon :as daemon]
            [memento.redis.test-util :as util]
            [memento.redis.util :as redis-util]
            [taoensso.carmine :as car])
  (:import (java.util.concurrent ConcurrentHashMap CountDownLatch ExecutionException TimeUnit)
           (memento.redis.poll Load MaintenanceWait$ForeignLoad)))

(use-fixtures :each util/fixture-wipe)

(defn- ms->ns ^long [^long ms]
  (* ms 1000000))

(deftest daemon-interval-is-limited-by-both-leases-test
  (are [interval-ms invalidation-refresh-ms load-marker-fade-sec]
    (nil? (#'daemon/validate-sleep-interval! interval-ms invalidation-refresh-ms load-marker-fade-sec))
    1666 10000 5
    1666 1666 30)
  (are [interval-ms invalidation-refresh-ms load-marker-fade-sec property]
    (thrown-with-msg? IllegalArgumentException property
                      (#'daemon/validate-sleep-interval! interval-ms invalidation-refresh-ms load-marker-fade-sec))
    1667 10000 5 #"memento\.redis\.load_marker_fade"
    6000 10000 5 #"memento\.redis\.load_marker_fade"
    1667 1666 30 #"memento\.redis\.active_invalidation_fade"))

(deftest monotonic-scheduling-handles-negative-and-wraparound-nanotime-test
  (let [clock (atom (unchecked-subtract Long/MAX_VALUE (ms->ns 500)))
        events (atom [])
        opts {:now-ns-fn (fn [] @clock)
              :big-maint-interval-ms 1000
              :active-invalidation-refresh-interval-ms 1500
              :invalidation-poll-interval-ms 40
              :sec-index-interval-ms 4000
              :refresh-active-invalidations-fn #(swap! events conj :refresh)
              :maintain-loads-fn (fn [big?] (swap! events conj [:loads big?]))
              :maintain-invalidations-fn #(swap! events conj :inv-poll)
              :maintain-sec-indexes-fn #(swap! events conj :indexes)}
        run-tick! (fn [state]
                    (let [next-state (daemon/perform-step state opts)]
                      (when-let [task (:sec-index-task next-state)]
                        (deref task 3000 ::timeout))
                      next-state))
        s1 (run-tick! {})
        _ (swap! clock #(unchecked-add (long %) (ms->ns 40)))
        s2 (run-tick! s1)
        ;; Advance across Long/MAX_VALUE -> Long/MIN_VALUE wraparound (+1000ms from s1).
        _ (swap! clock #(unchecked-add (long %) (ms->ns 960)))
        s3 (run-tick! s2)
        ;; Advance another 500ms (+1500ms from s1).
        _ (swap! clock #(unchecked-add (long %) (ms->ns 500)))
        s4 (run-tick! s3)
        ;; Advance another 2540ms (+4000ms after s2 observed cleanup completion).
        _ (swap! clock #(unchecked-add (long %) (ms->ns 2540)))
        _ (run-tick! s4)]
    (is (= {:wrapped-negative? true
            :events [:refresh [:loads true] :inv-poll :indexes
                     [:loads false] :inv-poll
                     [:loads true] :inv-poll
                     :refresh [:loads false] :inv-poll
                     :refresh [:loads true] :inv-poll :indexes]}
           {:wrapped-negative? (neg? @clock)
            :events @events}))))

(deftest cleanup-runs-off-polling-loop-without-overlapping-test
  (let [clock (atom 0)
        events (atom [])
        first-started (promise)
        release-first (promise)
        cleanup-calls (atom 0)
        opts {:now-ns-fn (fn [] @clock)
              :big-maint-interval-ms 100
              :active-invalidation-refresh-interval-ms 100
              :invalidation-poll-interval-ms 40
              :sec-index-interval-ms 4000
              :refresh-active-invalidations-fn #(swap! events conj :refresh)
              :maintain-loads-fn (fn [big?] (swap! events conj [:loads big?]))
              :maintain-invalidations-fn #(swap! events conj :inv-poll)
              :maintain-sec-indexes-fn
              (fn []
                (let [n (swap! cleanup-calls inc)]
                  (swap! events conj [:cleanup n])
                  (when (= 1 n)
                    (deliver first-started true)
                    (deref release-first 5000 ::timeout))))}]
    (try
      (let [s1 (daemon/perform-step {} opts)]
        (is (= true (deref first-started 3000 ::timeout)))
        ;; While pass 1 is blocked (even past sec-index-interval), subsequent ticks
        ;; still refresh leases and poll loads without launching an overlapping cleanup.
        (swap! clock + (ms->ns 5000))
        (let [s2 (daemon/perform-step s1 opts)]
          (is (= {:same-task? true
                  :cleanup-calls 1
                  :refreshes 2}
                 {:same-task? (identical? (:sec-index-task s1) (:sec-index-task s2))
                  :cleanup-calls @cleanup-calls
                  :refreshes (count (filter #{:refresh} @events))}))
          ;; Once pass 1 finishes, next tick clears the task and waits sec-index-interval
          ;; from completion before launching pass 2.
          (deliver release-first true)
          (is (not= ::timeout (deref (:sec-index-task s2) 3000 ::timeout)))
          (swap! clock + (ms->ns 40))
          (let [s3 (daemon/perform-step s2 opts)]
            (is (= {:cleanup-calls 1
                    :task-after-completion nil}
                   {:cleanup-calls @cleanup-calls
                    :task-after-completion (:sec-index-task s3)}))
            (swap! clock + (ms->ns 4000))
            (let [s4 (daemon/perform-step s3 opts)]
              (is (not= ::timeout (deref (:sec-index-task s4) 3000 ::timeout)))
              (is (= 2 @cleanup-calls))))))
      (finally
        (deliver release-first true)))))

(deftest daemon-catches-recoverable-errors-and-propagates-fatal-errors-test
  (let [warnings (atom [])
        ran (atom [])
        opts {:big-maint-interval-ms 0
              :active-invalidation-refresh-interval-ms 0
              :invalidation-poll-interval-ms 0
              :sec-index-interval-ms 0
              :warn-fn (fn [msg ex] (swap! warnings conj [msg (type ex)]))
              :refresh-active-invalidations-fn #(throw (AssertionError. "recoverable"))
              :maintain-loads-fn (fn [_] (swap! ran conj :loads) (throw (StackOverflowError.)))
              :maintain-invalidations-fn #(swap! ran conj :inv-poll)
              :maintain-sec-indexes-fn (fn [] (swap! ran conj :indexes) (throw (AssertionError. "cleanup")))}]
    (when-let [task (:sec-index-task (daemon/perform-step {} opts))]
      (is (not= ::timeout (deref task 3000 ::timeout))))
    (is (= {:ran [:loads :inv-poll :indexes]
            :warnings [["Error refreshing active invalidations" AssertionError]
                       ["Error maintaining Redis loads" StackOverflowError]
                       ["Error cleaning secondary indexes" AssertionError]]}
           {:ran @ran :warnings @warnings})))
  ;; Fatal errors propagate from both synchronous jobs and background cleanup tasks.
  (let [base-opts {:warn-fn (fn [& _])
                   :refresh-active-invalidations-fn (fn [])
                   :maintain-loads-fn (fn [_])
                   :maintain-invalidations-fn (fn [])
                   :maintain-sec-indexes-fn (fn [])}]
    (is (thrown? OutOfMemoryError
                 (daemon/perform-step {} (assoc base-opts
                                                :refresh-active-invalidations-fn
                                                #(throw (OutOfMemoryError. "boom"))))))
    (let [s1 (daemon/perform-step {} (assoc base-opts
                                            :maintain-sec-indexes-fn
                                            #(throw (LinkageError. "fatal"))))]
      (is (thrown? ExecutionException (deref (:sec-index-task s1) 3000 ::timeout)))
      (is (thrown? LinkageError (daemon/perform-step s1 base-opts))))))

(deftest daemon-loop-survives-sleep-interruption-test
  (let [running? (atom true)
        steps (atom 0)
        warnings (atom [])
        second-step (promise)
        t (Thread. ^Runnable
                   #(#'daemon/daemon-loop!
                     (fn [] @running?)
                     {:sleep-interval-ms 5000
                      :warn-fn (fn [msg ex] (swap! warnings conj [msg (type ex)]))
                      :step-fn (fn [state]
                                 (let [n (swap! steps inc)]
                                   (when (>= n 2)
                                     (reset! running? false)
                                     (deliver second-step true))
                                   state))}))]
    (.start t)
    (try
      (loop [attempts 0]
        (when (and (< attempts 300) (not= Thread$State/TIMED_WAITING (.getState t)))
          (Thread/sleep 5)
          (recur (inc attempts))))
      (.interrupt t)
      (loop [attempts 0]
        (when (and (< attempts 300) (< @steps 1))
          (Thread/sleep 5)
          (recur (inc attempts))))
      (loop [attempts 0]
        (when (and (< attempts 300) (not= Thread$State/TIMED_WAITING (.getState t)))
          (Thread/sleep 5)
          (recur (inc attempts))))
      (.interrupt t)
      (is (= true (deref second-step 3000 ::timeout)))
      (.join t 3000)
      (is (= {:alive? false
              :steps 2
              :warnings [["Memento Daemon sleep interrupted" InterruptedException]
                         ["Memento Daemon sleep interrupted" InterruptedException]]}
             {:alive? (.isAlive t)
              :steps @steps
              :warnings @warnings}))
      (finally
        (reset! running? false)
        (.interrupt t)
        (.join t 3000)))))

(deftest parallel-maintenance-starts-eagerly-and-awaits-all-jobs-on-failure-test
  (testing "all active connections start concurrently before first connection finishes"
    (let [maint (doto (ConcurrentHashMap.)
                  (.put :c1 (doto (ConcurrentHashMap.) (.put :k1 (Load.))))
                  (.put :c2 (doto (ConcurrentHashMap.) (.put :k2 (Load.))))
                  (.put :c3 (doto (ConcurrentHashMap.) (.put :k3 (Load.)))))
          started (CountDownLatch. 3)
          all-started? (atom false)]
      (with-redefs [loader/maintain-conn-loads
                    (fn [_ _ _]
                      (.countDown started)
                      (when (.await started 3 TimeUnit/SECONDS)
                        (reset! all-started? true)))]
        (loader/maintenance-step maint false)
        (is (= true @all-started?)))))
  (testing "failure on one connection still awaits every other connection and suppresses secondary failures"
    (let [c2-finished (atom false)
          ex1 (ex-info "c1 failed" {:conn :c1})
          ex3 (ex-info "c3 failed" {:conn :c3})
          thrown (try
                   (redis-util/run-parallel!
                     (fn [c]
                       (case c
                         :c1 (throw ex1)
                         :c2 (do (Thread/sleep 40) (reset! c2-finished true) :ok)
                         :c3 (do (Thread/sleep 20) (throw ex3))))
                     [:c1 :c2 :c3])
                   nil
                   (catch Throwable t t))]
      (is (= {:c2-finished true
              :thrown ex1
              :suppressed [ex3]}
             {:c2-finished @c2-finished
              :thrown thrown
              :suppressed (vec (.getSuppressed ^Throwable thrown))})))))

(deftest maintain-conn-loads-isolates-marker-refresh-from-foreign-polling-test
  (let [loads (ConcurrentHashMap.)
        owned-load (doto (Load. util/test-keygen) (.prepareFetch))
        foreign-load (doto (Load. util/test-keygen) (.clearLoadMarker))
        wait (MaintenanceWait$ForeignLoad.)
        refresh-ex (ex-info "marker refresh failed" {})
        polled (atom [])]
    (.put loads :owned owned-load)
    (.put loads :foreign foreign-load)
    (let [waiter (future (.awaitMaintenance foreign-load wait :foreign))]
      (loop [attempts 0]
        (when (and (< attempts 300) (not (identical? wait (.getMaintenanceWait foreign-load))))
          (Thread/sleep 5)
          (recur (inc attempts))))
      (try
        (with-redefs [loader/refresh-load-markers (fn [& _] (throw refresh-ex))
                      loader/cached-entries (fn [_ requests]
                                              (reset! polled (mapv first requests))
                                              requests)]
          (let [thrown (try
                         (loader/maintain-conn-loads {} loads true)
                         nil
                         (catch Throwable t t))]
            (is (= {:thrown refresh-ex
                    :polled [:foreign]
                    :waiter-result nil}
                   {:thrown thrown
                    :polled @polled
                    :waiter-result (deref waiter 3000 ::timeout)}))))
        (finally
          (.complete wait nil)
          (deref waiter 1000 nil))))))

(deftest maintenance-skips-empty-load-maps-and-prunes-closed-pools-test
  (let [open-pool (car/connection-pool {})
        closed-pool (car/connection-pool {})
        active-conn {:pool open-pool :spec {:db 0}}
        idle-open-conn {:pool open-pool :spec {:db 1}}
        idle-closed-conn {:pool closed-pool :spec {:db 2}}
        maint (doto (ConcurrentHashMap.)
                (.put active-conn (doto (ConcurrentHashMap.) (.put :k (Load.))))
                (.put idle-open-conn (ConcurrentHashMap.))
                (.put idle-closed-conn (ConcurrentHashMap.)))
        load-calls (atom [])
        inv-calls (atom [])]
    (try
      (.close closed-pool)
      (with-redefs [loader/maintain-conn-loads (fn [conn _ _] (swap! load-calls conj conn))
                    loader/maintain-invalidation-waits (fn [conn _] (swap! inv-calls conj conn))]
        (loader/maintenance-step maint false)
        (loader/invalidation-maintenance-step maint)
        (is (= {:load-calls [active-conn]
                :inv-calls [active-conn]
                :retained-conns #{active-conn idle-open-conn}}
               {:load-calls @load-calls
                :inv-calls @inv-calls
                :retained-conns (set (keys maint))})))
      (finally
        (.close open-pool)
        (.close closed-pool)))))
