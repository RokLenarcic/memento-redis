(ns memento.redis.loader-cancellation-test
  (:require [memento.redis.worker-test-support :refer [eventually! start-worker! stop-workers! waiting! wait-kind!]]
            [clojure.test :refer :all]
            [memento.base :as b]
            [memento.config :as mc]
            [memento.core :as c]
            [memento.redis :as mr]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car])
  (:import (java.util.concurrent CancellationException CompletableFuture ConcurrentHashMap)
           (memento.base Segment)
           (memento.mount IMountPoint)
           (memento.redis.poll Load Loader LoaderSupport MaintenanceWait$ForeignLoad MaintenanceWait$SecondaryIds)))

(use-fixtures :each util/fixture-wipe)

(defn- shutdown-load-snapshot [prepare await-owner]
  (let [workers (atom [])
        computes (atom 0)
        started (promise)
        finish-compute (CompletableFuture.)
        f (c/memo (fn []
                    (swap! computes inc)
                    (deliver started true)
                    (.join finish-compute)
                    (c/with-sec-id :discarded :shutdown))
                  {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen})
        cache (c/active-cache f)
        k ((-> cache :fns :key-fn) (.segment ^IMountPoint f) nil)
        loads (.connMap ^Loader (:lookup cache) {})]
    (try
      (prepare k finish-compute)
      (let [owner (start-worker! workers f)]
        (await-owner loads k started)
        (let [joiner (start-worker! workers f)]
          (waiting! joiner)
          (mr/remove-load-markers!)
          (let [failure (deref (:result joiner) 3000 ::timeout)
                before-cleanup (util/get-entry* f nil)]
            (.complete finish-compute true)
            {:joiner-cancelled? (instance? CancellationException failure)
             :owner-shares-failure? (identical? failure (deref (:result owner) 3000 ::timeout))
             :computes @computes :redis-before-cleanup before-cleanup
             :redis-after-cleanup (util/get-entry* f nil) :tracked-load (.get loads k)})))
      (finally
        (.complete finish-compute true)
        (stop-workers! workers)))))

(deftest shutdown-cancels-owner-and-joiner-during-foreign-wait-test
  (let [marker (Load/newLoadMarker)]
    (is (= {:joiner-cancelled? true :owner-shares-failure? true :computes 0
            :redis-before-cleanup marker :redis-after-cleanup marker :tracked-load nil}
           (shutdown-load-snapshot
             (fn [k _] (car/wcar {} (car/set k (car/raw (Load/loadMarkerBytes marker)))))
             (fn [loads k _] (wait-kind! loads k MaintenanceWait$ForeignLoad)))))))

(deftest shutdown-cancels-owner-and-joiner-during-computation-test
  (is (= {:joiner-cancelled? true :owner-shares-failure? true :computes 1
          :redis-before-cleanup nil :redis-after-cleanup nil :tracked-load nil}
         (shutdown-load-snapshot (fn [_ _])
                                 (fn [_ _ started] (is (= true (deref started 3000 ::timeout))))))))

(deftest shutdown-cancels-owner-and-joiner-during-secondary-id-wait-test
  (is (= {:joiner-cancelled? true :owner-shares-failure? true :computes 1
          :redis-before-cleanup nil :redis-after-cleanup nil :tracked-load nil}
         (shutdown-load-snapshot
           (fn [_ ^CompletableFuture finish-compute]
             (sec-index/start-domain-invalidation! [{} util/test-keygen] [:shutdown] "shutdown-test")
             (.complete finish-compute true))
           (fn [loads k _] (wait-kind! loads k MaintenanceWait$SecondaryIds))))))

(defn- observe-owner-release [^Load load wait interrupted release-owner]
  (let [p (.getPromise load)]
    (.ourLoad load)
    (try
      (deliver interrupted
               (try
                 (.awaitMaintenance load wait :owner)
                 :not-interrupted
                 (catch InterruptedException _ :interrupted)))
      (when (= ::timeout (deref release-owner 5000 ::timeout))
        (throw (ex-info "Owner cleanup gate timed out" {})))
      ;; The latch consumed the interrupt. Restore it to check owner cleanup.
      (.interrupt (Thread/currentThread))
      (let [before (.isInterrupted (Thread/currentThread))
            still-owner? (try (.await p :recursive-owner) false (catch StackOverflowError _ true))]
        (.releaseResult p)
        {:before before :still-owner still-owner? :after (.isInterrupted (Thread/currentThread))
         :after-release (.await p :owner-released)})
      (finally (.releaseResult p)))))

(deftest non-owner-release-preserves-interrupt-and-owner-cleanup-test
  (let [load (Load. util/test-keygen)
        p (.getPromise load)
        wait (MaintenanceWait$ForeignLoad.)
        interrupted (promise)
        release-owner (promise)
        workers (atom [])]
    (try
      (let [owner (start-worker! workers #(observe-owner-release load wait interrupted release-owner))]
        (eventually! #(identical? wait (.getMaintenanceWait load)))
        (waiting! owner)
        (let [invalidator (start-worker! workers
                            (fn []
                              (try
                                (.interrupt (Thread/currentThread))
                                (.invalidate p)
                                (.releaseResult p)
                                (.isInterrupted (Thread/currentThread))
                                (finally (Thread/interrupted)))))]
          (is (= [true :interrupted false]
                 [(deref (:result invalidator) 3000 ::timeout)
                  (deref interrupted 3000 ::timeout)
                  (realized? (:result owner))]))
          (deliver release-owner true)
          (is (= [{:before true :still-owner true :after false :after-release b/absent} nil]
                 [(deref (:result owner) 3000 ::timeout) (.getMaintenanceWait load)]))))
      (finally
        (deliver release-owner true)
        (.complete wait nil)
        (stop-workers! workers)))))

(defn- with-abandon-observer [observe]
  (let [delegate ^LoaderSupport loader/support]
    (reify LoaderSupport
      (fetchEntry [_ conn key load load-ms fade-ms]
        (.fetchEntry delegate conn key load load-ms fade-ms))
      (completeLoadKeys [_ kg key ids]
        (.completeLoadKeys delegate kg key ids))
      (abandonLoad [_ conn key load]
        (observe (.isInterrupted (Thread/currentThread)))
        (.abandonLoad delegate conn key load)))))

(deftest cancelled-owner-abandons-marker-without-interrupt-test
  (let [cleanup-interrupted? (atom nil)
        l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.)
                   (with-abandon-observer #(reset! cleanup-interrupted? %)))
        k (util/test-key :cancelled-owner)
        started (promise)
        resume (CompletableFuture.)
        workers (atom [])
        segment (Segment. (fn []
                            (deliver started true)
                            ;; join preserves interruption while waiting for the gate.
                            (.join resume)
                            :discarded)
                          nil "" {})]
    (try
      (let [owner (start-worker! workers #(.get l {} segment nil k))]
        (is (= true (deref started 3000 ::timeout)))
        ;; Local invalidation leaves marker removal to the owner.
        (.invalidate l {} k)
        (.complete resume true)
        (is (= [b/absent false nil]
               [(deref (:result owner) 3000 ::timeout)
                @cleanup-interrupted?
                (util/get-entry :cancelled-owner)])))
      (finally
        (.complete resume true)
        (stop-workers! workers)))))


(defn- interrupted-segment [started failure]
  (Segment. (fn []
              (deliver started true)
              (try
                (Thread/sleep 10000)
                (catch InterruptedException _
                  (.interrupt (Thread/currentThread))
                  (throw failure))))
            nil "" {}))

(defn- record-worker-interruption [f interrupted?]
  (try
    (f)
    (finally
      (reset! interrupted? (Thread/interrupted)))))

(deftest external-interruption-preserves-flag-and-cleans-marker-test
  (with-open [pool (car/connection-pool {:max-total-per-key 2})]
    (let [cleanup-interrupted? (atom :not-called)
          support (with-abandon-observer #(reset! cleanup-interrupted? %))
          l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) support)
          conn {:pool pool}
          k (util/test-key :external-interrupt)
          started (promise)
          failure (ex-info "interrupted computation" {})
          interrupted-after? (atom nil)
          workers (atom [])
          segment (interrupted-segment started failure)
          load-entry #(.get l conn segment nil k)]
      (try
        (let [owner (start-worker! workers #(record-worker-interruption load-entry interrupted-after?))
              _ (is (= true (deref started 3000 ::timeout)))
              joiner (start-worker! workers load-entry)]
          (waiting! joiner)
          (.interrupt ^Thread (:thread owner))
          (let [owner-result (deref (:result owner) 3000 ::timeout)]
            (is (= {:cleanup-interrupted? false :owner-failure failure :owner-suppressed []
                    :owner-interrupted-after? true :joiner-failure failure :redis-after nil :loads-empty? true}
                   {:cleanup-interrupted? @cleanup-interrupted? :owner-failure owner-result
                    :owner-suppressed (when (instance? Throwable owner-result)
                                        (vec (.getSuppressed ^Throwable owner-result)))
                    :owner-interrupted-after? @interrupted-after?
                    :joiner-failure (deref (:result joiner) 3000 ::timeout)
                    :redis-after (util/get-entry :external-interrupt) :loads-empty? (.isEmpty (.connMap l conn))}))))
        (finally (stop-workers! workers))))))

(deftest if-cached-preserves-pool-borrow-interruption-test
  (let [pool (car/connection-pool {:max-total-per-key 1})
        conn {:pool pool}
        l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) loader/support)
        k (util/test-key :if-cached-interrupt)
        blocker-key (util/test-key :pool-blocker)
        segment (Segment. identity nil "" {})
        workers (atom [])
        holder-started (promise)]
    (util/add-entry :if-cached-interrupt :cached-val)
    (try
      ;; Hold the single pooled connection with BLPOP so the caller blocks in borrowObject.
      (let [holder (start-worker! workers
                                  (fn []
                                    (deliver holder-started true)
                                    (car/wcar conn (car/blpop blocker-key 5))))
            _ (is (= true (deref holder-started 3000 ::timeout)))
            ;; Give holder time to borrow the single pooled connection.
            _ (Thread/sleep 50)
            caller (start-worker! workers
                                  (fn []
                                    (try
                                      (let [res (.ifCached l conn segment k)]
                                        {:result res
                                         :interrupted? (.isInterrupted (Thread/currentThread))})
                                      (finally
                                        (Thread/interrupted)))))]
        (waiting! caller)
        (.interrupt ^Thread (:thread caller))
        (is (= {:result b/absent :interrupted? true}
               (deref (:result caller) 3000 ::timeout)))
        ;; Release the blocker connection promptly.
        (car/wcar {} (car/rpush blocker-key "go"))
        (deref (:result holder) 3000 ::timeout))
      (finally
        (car/wcar {} (car/rpush blocker-key "go"))
        (stop-workers! workers)
        (.close pool)))))

(deftest if-cached-distinguishes-interruption-from-ordinary-errors-test
  (let [segment (Segment. identity nil "" {})
        k (util/test-key :if-cached-cause)
        run-with-ex (fn [ex]
                      (let [support (reify memento.redis.poll.LoaderSupport
                                      (fetchCachedEntry [_ _ _ _ _] (throw ex)))
                            l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) support)]
                        (try
                          (let [res (.ifCached l {} segment k)]
                            {:result res
                             :interrupted? (.isInterrupted (Thread/currentThread))})
                          (finally
                            (Thread/interrupted)))))]
    (are [ex expected-interrupted?]
      (= {:result b/absent :interrupted? expected-interrupted?}
         (run-with-ex ex))
      (ex-info "Carmine connection error" {} (InterruptedException. "borrow")) true
      (RuntimeException. "outer" (ex-info "middle" {} (InterruptedException. "deep"))) true
      (ex-info "ordinary failure" {}) false)))

