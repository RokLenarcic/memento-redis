(ns memento.redis.foreign-wait-test
  (:require [clojure.test :refer :all]
            [memento.base :as b]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car]
            [taoensso.carmine.protocol :as protocol])
  (:import (java.lang Thread$State)
           (java.util.concurrent ConcurrentHashMap)
           (memento.base Segment)
            (memento.redis.poll Load Loader MaintenanceWait MaintenanceWait$ForeignLoad MaintenanceWait$InvalidationRecord)))

(use-fixtures :each util/fixture-wipe)

(defn- eventually! [pred]
  (let [start (System/nanoTime)]
    (loop []
      (or (pred)
          (if (< (unchecked-subtract (System/nanoTime) start) 3000000000)
            (do (Thread/sleep 1) (recur))
            (throw (ex-info "Timed out waiting for worker state" {})))))))

(defn- start-worker! [workers f]
  (let [result (promise)
        thread (Thread. ^Runnable #(deliver result (try (f) (catch Throwable t t))))
        worker {:thread thread :result result}]
    (swap! workers conj worker)
    (.start thread)
    worker))

(defn- stop-workers! [workers]
  (doseq [{:keys [^Thread thread]} @workers]
    (when (.isAlive thread) (.interrupt thread)))
  (doseq [{:keys [^Thread thread]} @workers]
    (.join thread 3000)
    (is (not (.isAlive thread)) "worker joined")))

(defn- waiting! [{:keys [^Thread thread]}]
  (eventually! #(= Thread$State/WAITING (.getState thread))))

(defn- wait-kind! [^ConcurrentHashMap loads k wait-class]
  (eventually! #(when-let [load (.get loads k)]
                 (when-let [wait (.getMaintenanceWait ^Load load)]
                    (when (instance? wait-class wait) load)))))

(deftest predicate-invalidation-retains-replacement-owner-test
  (let [l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) loader/support)
        loads (.connMap l {})
        k (util/test-key :predicate-replacement)
        observed (Load. util/test-keygen)
        marker (Load/newLoadMarker)
        predicate-entered (promise)
        release-predicate (promise)
        workers (atom [])
        computes (atom 0)
        segment (Segment. #(swap! computes inc) nil "" {})]
    (.put loads k observed)
    (util/add-entry :predicate-replacement marker)
    (try
      (let [invalidator (start-worker!
                         workers
                         #(.invalidateByPred
                            l {}
                            (fn [key]
                              (deliver predicate-entered key)
                              (when (= ::timeout (deref release-predicate 5000 ::timeout))
                                (throw (ex-info "Predicate gate timed out" {})))
                              true)))]
        (is (= k (deref predicate-entered 3000 ::timeout)))
        (is (.remove loads k observed))
        (let [owner (start-worker! workers #(.get l {} segment nil k))
               replacement (wait-kind! loads k MaintenanceWait$ForeignLoad)
              wait (.getMaintenanceWait ^Load replacement)
              joiner (start-worker! workers #(.get l {} segment nil k))]
          (waiting! owner)
          (waiting! joiner)
          (deliver release-predicate true)
          (is (nil? (deref (:result invalidator) 3000 ::timeout)))
          (is (not (identical? observed replacement)))
          (is (identical? replacement (.get loads k)))
          (is (identical? wait (.getMaintenanceWait ^Load replacement)))
          (is (not (.isInvalid (.getPromise ^Load replacement))))
          (is (not (.isInvalid (.getPromise observed))) "a stale observation is not invalidated either")
          (is (not (realized? (:result owner))))
          (is (not (realized? (:result joiner))))
          (is (= marker (util/get-entry :predicate-replacement)))
          (util/add-entry :predicate-replacement :stored)
          (loader/maintenance-step (.getMaint l) false)
          (is (= :stored (deref (:result owner) 3000 ::timeout)))
          (is (= :stored (deref (:result joiner) 3000 ::timeout)))
          (is (zero? @computes))
          (is (.isEmpty loads))))
      (finally
        (deliver release-predicate true)
        (stop-workers! workers)))))

(deftest non-owner-release-preserves-interrupt-and-owner-cleanup-test
  (let [load (Load. util/test-keygen)
        p (.getPromise load)
         wait (MaintenanceWait$ForeignLoad.)
        interrupted (promise)
        release-owner (promise)
        workers (atom [])]
    (try
      (let [owner (start-worker!
                    workers
                    (fn []
                      (.ourLoad load)
                      (try
                        (deliver interrupted
                                 (try
                                    (.awaitMaintenance load wait :owner)
                                   :not-interrupted
                                   (catch InterruptedException _ :interrupted)))
                        (when (= ::timeout (deref release-owner 5000 ::timeout))
                          (throw (ex-info "Owner cleanup gate timed out" {})))
                        ;; The latch consumed the interrupt. Restore it after the gate
                        ;; to verify releaseResult performs the owner's final cleanup.
                        (.interrupt (Thread/currentThread))
                        (let [before (.isInterrupted (Thread/currentThread))
                              still-owner (try
                                            (.await p :recursive-owner)
                                            false
                                            (catch StackOverflowError _ true))]
                          (.releaseResult p)
                          {:before before
                           :still-owner still-owner
                           :after (.isInterrupted (Thread/currentThread))
                           :after-release (.await p :owner-released)})
                        (finally (.releaseResult p)))))]
        (eventually! #(identical? wait (.getMaintenanceWait load)))
        (waiting! owner)
        (let [invalidator (start-worker!
                            workers
                            (fn []
                              (try
                                (.interrupt (Thread/currentThread))
                                (.invalidate p)
                                (.releaseResult p)
                                (.isInterrupted (Thread/currentThread))
                                (finally (Thread/interrupted)))))]
          (is (= true (deref (:result invalidator) 3000 ::timeout))
              "non-owner release must preserve the invalidator's interrupt flag")
          (is (= :interrupted (deref interrupted 3000 ::timeout)))
          (is (not (realized? (:result owner))) "owner cleanup is still gated")
          (deliver release-owner true)
          (is (= {:before true :still-owner true :after false :after-release b/absent}
                 (deref (:result owner) 3000 ::timeout))
              "only the owner's release clears its interrupt and recursive-owner guard")
          (is (nil? (.getMaintenanceWait load)))))
      (finally
        (deliver release-owner true)
        (.complete wait nil)
        (stop-workers! workers)))))

(deftest foreign-owner-keeps-load-and-shares-final-result-test
  (doseq [mode [:value :deleted :invalidation :failure :interruption]]
    (testing (name mode)
      (util/wipe)
      (let [l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) loader/support)
            loads (.connMap l {})
            k (util/test-key :foreign)
            marker (Load/newLoadMarker)
            workers (atom [])
            calls (atom [])
            computes (atom [])
            rereading (promise)
            release (promise)
            failure (ex-info "Foreign status failed" {})
            record (keys/active-invalidation-key util/test-keygen :after-status)
            active-key (keys/active-invalidation-records-key util/test-keygen)
            id-key (keys/sec-index-id-key util/test-keygen :tag)
            fetch loader/fetch
            statuses loader/cached-entries
            segment (Segment. (fn []
                                (swap! computes conj [(Thread/currentThread) (.get loads k)])
                                :computed)
                              nil "" {})]
        (util/add-entry :foreign marker)
        (with-redefs [loader/fetch
                      (fn [& args]
                        (let [n (count (swap! calls conj [(Thread/currentThread) (.get loads k) (nth args 5)]))]
                          (when (= 2 n)
                            (deliver rereading true)
                            (when (= ::timeout (deref release 5000 ::timeout))
                              (throw (ex-info "Owner reread gate timed out" {}))))
                          (apply fetch args)))
                      loader/cached-entries
                      (fn [conn requests]
                        (if (= :failure mode)
                          (throw failure)
                          (let [observed (vec (statuses conn requests))]
                            ;; Change Redis after the status snapshot, before the owner wakes.
                            (case mode
                              :deleted (car/wcar {} (car/del k))
                              :invalidation (car/wcar {}
                                              (car/sadd active-key record)
                                              (car/hset record id-key 1)
                                              (car/sadd id-key (keys/entry-sec-index-key util/test-keygen k)))
                              nil)
                            observed)))]
          (try
            (let [owner (start-worker! workers #(.get l {} segment nil k))
                   load (wait-kind! loads k MaintenanceWait$ForeignLoad)
                  joiners (mapv (fn [_] (start-worker! workers #(.get l {} segment nil k))) (range 4))]
              (waiting! owner)
              (doseq [joiner joiners] (waiting! joiner))
              (is (= 1 (count @calls)))
              (is (nil? (.getLoadMarker ^Load load)))
              (is (identical? load (.get loads k)))
              (if (= :interruption mode)
                (.interrupt ^Thread (:thread owner))
                (do
                  (when-not (= :failure mode) (util/add-entry :foreign :snapshot))
                  (loader/maintenance-step (.getMaint l) false)))
              (when (#{:value :deleted :invalidation} mode)
                (is (= true (deref rereading 3000 ::timeout)))
                (is (identical? load (.get loads k)) "maintenance retains the local load")
                (is (not (.isInvalid (.getPromise ^Load load))))
                (doseq [{:keys [result]} @workers]
                  (is (not (realized? result)) "status never releases a result promise"))
                (deliver release true)
                (when (= :invalidation mode)
                   (is (identical? load (wait-kind! loads k MaintenanceWait$InvalidationRecord)))
                   (is (= (vec (protocol/byte-str record))
                          (vec (.getKey ^MaintenanceWait$InvalidationRecord
                                        (.getMaintenanceWait ^Load load)))))
                  (doseq [{:keys [result]} @workers]
                    (is (not (realized? result)) "the observed snapshot must not escape invalidation"))
                  (is (empty? @computes))
                  (car/wcar {} (car/del k record))
                  (loader/invalidation-maintenance-step (.getMaint l))))
              (let [results (mapv #(deref (:result %) 3000 ::timeout) @workers)]
                (case mode
                  :failure (is (every? #(identical? failure %) results))
                  :interruption (do
                                  (is (instance? InterruptedException (first results)))
                                  (is (every? #(identical? (first results) %) results)))
                  (is (= (vec (repeat 5 (if (= :value mode) :snapshot :computed))) results))))
              (is (= (case mode :value 2 :deleted 2 :invalidation 3 1) (count @calls)))
              (is (= (if (#{:deleted :invalidation} mode) 1 0) (count @computes)))
              (is (every? #(identical? (:thread owner) (first %)) (concat @calls @computes)))
              (is (every? #(identical? load (second %)) (concat @calls @computes)))
              (is (= (count @calls) (count (set (map #(nth % 2) @calls)))) "each claim uses a fresh token")
              (is (nil? (.getMaintenanceWait ^Load load)))
              (is (.isEmpty loads))
              (is (= (case mode :value :snapshot :deleted :computed :invalidation :computed marker)
                     (util/get-entry :foreign))))
            (finally
              (deliver release true)
              (stop-workers! workers))))))))

(deftest stale-foreign-status-does-not-signal-replacement-test
  (doseq [replacement-kind [:load :wait]]
    (testing (name replacement-kind)
      (let [loads (ConcurrentHashMap.)
            workers (atom [])
            k (util/test-key :stale)
            load (doto (Load. util/test-keygen) (.clearLoadMarker))
            replacement-load (if (= :load replacement-kind)
                                (doto (Load. util/test-keygen) (.clearLoadMarker))
                               load)
             wait (MaintenanceWait$ForeignLoad.)
             replacement (MaintenanceWait$ForeignLoad.)
            statuses loader/cached-entries
            replacement-worker (atom nil)]
        (.put loads k load)
        ;; Staging a result exposes an accidental release without completing a wait.
        (.deliver (.getPromise load) :not-released)
        (when-not (identical? load replacement-load)
          (.deliver (.getPromise replacement-load) :not-released))
        (util/add-entry :stale :stored)
        (try
           (let [old-worker (start-worker! workers #(.awaitMaintenance load wait k))]
            (eventually! #(identical? wait (.getMaintenanceWait load)))
            (waiting! old-worker)
            (with-redefs [loader/cached-entries
                          (fn [conn requests]
                            (let [observed (vec (statuses conn requests))]
                              (is (= [[k load wait]] observed))
                              (when (= :wait replacement-kind)
                                (.complete wait nil)
                                (is (nil? (deref (:result old-worker) 3000 ::timeout))))
                              (.put loads k replacement-load)
                              (reset! replacement-worker
                                       (start-worker! workers #(.awaitMaintenance replacement-load replacement k)))
                              (eventually! #(identical? replacement (.getMaintenanceWait replacement-load)))
                              (waiting! @replacement-worker)
                              observed))]
              (loader/maintain-conn-loads {} loads false))
            (is (identical? replacement-load (.get loads k)))
            (is (identical? replacement (.getMaintenanceWait replacement-load)))
            (is (not (realized? (:result @replacement-worker))))
            (when (= :load replacement-kind)
              (is (not (realized? (:result old-worker)))))
            (doseq [l [load replacement-load]]
              (is (identical? b/absent (.getNow (.getPromise ^Load l))))
              (is (not (.isInvalid (.getPromise ^Load l)))))
            (loader/maintain-conn-loads {} loads false)
            (is (nil? (deref (:result @replacement-worker) 3000 ::timeout)))
            (is (identical? replacement-load (.get loads k)))
            (is (identical? b/absent (.getNow (.getPromise replacement-load)))))
          (finally
            (.complete wait nil)
            (.complete replacement nil)
            (stop-workers! workers)))))))
