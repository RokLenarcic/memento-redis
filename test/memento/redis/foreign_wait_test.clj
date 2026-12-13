(ns memento.redis.foreign-wait-test
  (:require [memento.redis.worker-test-support :refer [eventually! start-worker! stop-workers! waiting! wait-kind!]]
            [clojure.test :refer :all]
            [memento.base :as b]
            [memento.core :as c]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car]
            [taoensso.carmine.protocol :as protocol])
  (:import (java.util.concurrent ConcurrentHashMap)
           (memento.base Segment)
           (memento.redis.poll Load Loader MaintenanceWait$ForeignLoad MaintenanceWait$InvalidationRecord)))

(use-fixtures :each util/fixture-wipe)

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
          (is (= {:invalidator-result nil :replacement-tracked? true :same-wait? true
                  :invalidated [false false] :results-ready [false false] :redis-value marker}
                 {:invalidator-result (deref (:result invalidator) 3000 ::timeout)
                  :replacement-tracked? (and (not (identical? observed replacement))
                                             (identical? replacement (.get loads k)))
                  :same-wait? (identical? wait (.getMaintenanceWait ^Load replacement))
                  :invalidated (mapv #(.isInvalid (.getPromise ^Load %)) [observed replacement])
                  :results-ready (mapv #(realized? (:result %)) [owner joiner])
                  :redis-value (util/get-entry :predicate-replacement)}))
          (util/add-entry :predicate-replacement :stored)
          (loader/maintenance-step (.getMaint l) false)
          (is (= [[:stored :stored] 0 0]
                 [(mapv #(deref (:result %) 3000 ::timeout) [owner joiner]) @computes (.size loads)]))))
      (finally
        (deliver release-predicate true)
        (stop-workers! workers)))))

(deftest fresh-caller-retries-during-failed-owner-cleanup-test
  (let [failure (ex-info "First computation failed" {})
        transformed (ex-info "Transformed failure" {})
        l (Loader. util/test-keygen nil (fn [_ _] transformed) nil nil nil false
                   (ConcurrentHashMap.) loader/support)
        loads (.connMap l {})
        k (util/test-key :failed-owner)
        workers (atom [])
        attempts (atom 0)
        started (promise)
        fail-owner (promise)
        cleanup-started (promise)
        finish-cleanup (promise)
        segment (Segment. (fn []
                            (if (= 1 (swap! attempts inc))
                              (do (deliver started true)
                                  @fail-owner
                                  (throw failure))
                              :fresh))
                          nil "" {})
        call #(.get l {} segment nil k)
        lua car/lua]
    (with-redefs [car/lua (fn [script keys args]
                           (when (= script loader/abandon-load-script)
                             (deliver cleanup-started true)
                             @finish-cleanup)
                           (lua script keys args))]
      (try
        (let [owner (start-worker! workers call)]
          (is (= true (deref started 3000 ::timeout)))
          (let [joiner (start-worker! workers call)]
            (waiting! joiner)
            (deliver fail-owner true)
            (is (= true (deref cleanup-started 3000 ::timeout)))
            (let [fresh (start-worker! workers call)]
              ;; The fresh caller should wait on the Redis marker, not inherit the failure.
              (eventually! #(or (realized? (:result fresh))
                                (when-let [^Load load (.get loads k)]
                                  (.getMaintenanceWait load))))
              (deliver finish-cleanup true)
              (is (= [transformed transformed]
                     (mapv #(deref (:result %) 3000 ::timeout) [owner joiner])))
              (loader/maintenance-step (.getMaint l) false)
              (is (= [:fresh :fresh]
                     [(deref (:result fresh) 3000 ::timeout)
                      (util/get-entry :failed-owner)])))))
        (finally
          (deliver fail-owner true)
          (deliver finish-cleanup true)
          (stop-workers! workers))))))

(defn- with-foreign-load [observe run-scenario]
  (let [l (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) loader/support)
        loads (.connMap l {})
        k (util/test-key :foreign)
        marker (Load/newLoadMarker)
        workers (atom [])
        calls (atom [])
        computes (atom [])
        rereading (promise)
        release (promise)
        fetch loader/fetch
        segment (Segment. (fn []
                            (swap! computes conj [(Thread/currentThread) (.get loads k)])
                            :computed)
                          nil "" {})]
    (util/add-entry :foreign marker)
    ;; These gates put Redis changes after the status snapshot but before the owner refetches.
    (with-redefs [loader/cached-entries observe
                  loader/fetch (fn [conn key epochs records reverse token load-ms fade-ms]
                                 (when (= 2 (count (swap! calls conj [(Thread/currentThread) (.get loads k) token])))
                                   (deliver rereading true)
                                   (when (= ::timeout (deref release 5000 ::timeout))
                                     (throw (ex-info "Owner reread gate timed out" {}))))
                                 (fetch conn key epochs records reverse token load-ms fade-ms))]
      (try
        (let [load-entry #(.get l {} segment nil k)
              owner (start-worker! workers load-entry)
              load (wait-kind! loads k MaintenanceWait$ForeignLoad)
              joiners (repeatedly 4 #(start-worker! workers load-entry))]
          (waiting! owner)
          (run! waiting! joiners)
          (run-scenario {:loader l :load load :loads loads :key k :marker marker
                         :owner (:thread owner) :workers @workers :calls calls :computes computes
                         :rereading rereading :release release}))
        (finally
          (deliver release true)
          (stop-workers! workers))))))

(defn- pending-results [{:keys [workers]}]
  (mapv #(realized? (:result %)) workers))

(defn- worker-results [{:keys [workers]}]
  (mapv #(deref (:result %) 3000 ::timeout) workers))

(defn- foreign-wait-state [{:keys [calls loads key ^Load load] :as fixture}]
  {:fetches (count @calls) :marker (.getLoadMarker load)
   :same-load? (identical? load (.get ^ConcurrentHashMap loads key))
   :results-ready (pending-results fixture)})

(defn- reread-state [{:keys [calls loads key ^Load load rereading] :as fixture}]
  {:refetching (deref rereading 3000 ::timeout)
   :fetches (count @calls)
   :same-load? (identical? load (.get ^ConcurrentHashMap loads key))
   :invalid? (.isInvalid (.getPromise load))
   :results-ready (pending-results fixture)})

(defn- completed-load-state [{:keys [owner ^Load load ^ConcurrentHashMap loads calls computes]}]
  (let [events (concat @calls @computes)]
    {:fetches (count @calls)
     :computes (count @computes)
     :only-owner? (every? #(identical? owner (first %)) events)
     :same-load? (every? #(identical? load (second %)) events)
     :distinct-tokens (count (set (map #(nth % 2) @calls)))
     :maintenance-wait (.getMaintenanceWait load)
     :remaining-loads (.size loads)
     :redis-value (util/get-entry :foreign)}))

(defn- poll-foreign-load! [{:keys [^Loader loader]}]
  (loader/maintenance-step (.getMaint loader) false))

(deftest foreign-owner-reads-the-published-value-test
  (with-foreign-load loader/cached-entries
    (fn [{:keys [release] :as fixture}]
      (is (= {:fetches 1 :marker nil :same-load? true :results-ready [false false false false false]}
             (foreign-wait-state fixture)))
      (util/add-entry :foreign :snapshot)
      (poll-foreign-load! fixture)
      (is (= {:refetching true :fetches 2 :same-load? true :invalid? false
              :results-ready [false false false false false]}
             (reread-state fixture)))
      (deliver release true)
      (is (= [:snapshot :snapshot :snapshot :snapshot :snapshot] (worker-results fixture)))
      (is (= {:fetches 2 :computes 0 :only-owner? true :same-load? true :distinct-tokens 2
              :maintenance-wait nil :remaining-loads 0 :redis-value :snapshot}
             (completed-load-state fixture))))))

(deftest foreign-owner-recomputes-if-the-observed-value-is-deleted-test
  (let [observe loader/cached-entries]
    (with-foreign-load (fn [conn requests]
                         (let [snapshot (vec (observe conn requests))]
                           (car/wcar {} (car/del (util/test-key :foreign)))
                           snapshot))
      (fn [{:keys [release] :as fixture}]
        (util/add-entry :foreign :snapshot)
        (poll-foreign-load! fixture)
        (is (= {:refetching true :fetches 2 :same-load? true :invalid? false
                :results-ready [false false false false false]}
               (reread-state fixture)))
        (deliver release true)
        (is (= [:computed :computed :computed :computed :computed] (worker-results fixture)))
        (is (= {:fetches 2 :computes 1 :only-owner? true :same-load? true :distinct-tokens 2
                :maintenance-wait nil :remaining-loads 0 :redis-value :computed}
               (completed-load-state fixture)))))))

(deftest foreign-owner-honors-invalidation-started-after-observation-test
  (let [kg util/test-keygen
        record (keys/active-invalidation-key kg :after-status)
        active-key (keys/active-invalidation-records-key kg)
        id-key (keys/sec-index-id-key kg :tag)
        observe loader/cached-entries]
    (with-foreign-load (fn [conn requests]
                         (let [snapshot (vec (observe conn requests))]
                           (car/wcar {} (car/sadd active-key record) (car/hset record id-key 1))
                           snapshot))
      (fn [{:keys [^Loader loader key ^Load load loads release computes] :as fixture}]
        (loader/put-value {} kg key (c/with-sec-id :snapshot :tag) nil)
        (poll-foreign-load! fixture)
        (is (= {:refetching true :fetches 2 :same-load? true :invalid? false
                :results-ready [false false false false false]}
               (reread-state fixture)))
        (deliver release true)
        (is (identical? load (wait-kind! loads key MaintenanceWait$InvalidationRecord)))
        (is (= {:record (vec (protocol/byte-str record))
                :results-ready [false false false false false] :computes []}
               {:record (vec (.getKey ^MaintenanceWait$InvalidationRecord (.getMaintenanceWait load)))
                :results-ready (pending-results fixture) :computes @computes}))
        (car/wcar {} (car/del key record))
        (loader/invalidation-maintenance-step (.getMaint loader))
        (is (= [:computed :computed :computed :computed :computed] (worker-results fixture)))
        (is (= {:fetches 3 :computes 1 :only-owner? true :same-load? true :distinct-tokens 3
                :maintenance-wait nil :remaining-loads 0 :redis-value :computed}
               (completed-load-state fixture)))))))

(deftest foreign-status-failure-reaches-all-callers-test
  (let [failure (ex-info "Foreign status failed" {})]
    (with-foreign-load (fn [_ _] (throw failure))
      (fn [{:keys [marker] :as fixture}]
        (poll-foreign-load! fixture)
        (is (every? #(identical? failure %) (worker-results fixture)))
        (is (= {:fetches 1 :computes 0 :only-owner? true :same-load? true :distinct-tokens 1
                :maintenance-wait nil :remaining-loads 0 :redis-value marker}
               (completed-load-state fixture)))))))

(deftest foreign-owner-interruption-reaches-all-callers-test
  (with-foreign-load loader/cached-entries
    (fn [{:keys [^Thread owner marker] :as fixture}]
      (.interrupt owner)
      (let [[result & joiner-results] (worker-results fixture)]
        (is (instance? InterruptedException result))
        (is (every? #(identical? result %) joiner-results)))
      (is (= {:fetches 1 :computes 0 :only-owner? true :same-load? true :distinct-tokens 1
              :maintenance-wait nil :remaining-loads 0 :redis-value marker}
             (completed-load-state fixture))))))

(defn- start-foreign-wait! [workers ^Load load wait key]
  (let [worker (start-worker! workers #(.awaitMaintenance load wait key))]
    (eventually! #(identical? wait (.getMaintenanceWait load)))
    (waiting! worker)
    worker))

(deftest stale-foreign-status-does-not-signal-replacement-test
  (doseq [[replacement-kind old-ready?] [[:load false] [:wait true]]]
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
        (doseq [^Load pending (distinct [load replacement-load])]
          (.deliver (.getPromise pending) :not-released))
        (util/add-entry :stale :stored)
        (try
          (let [old-worker (start-foreign-wait! workers load wait k)]
            (with-redefs [loader/cached-entries
                          (fn [conn requests]
                            (let [observed (vec (statuses conn requests))]
                              (is (= [[k load wait]] observed))
                              (when (= :wait replacement-kind)
                                (.complete wait nil)
                                (is (nil? (deref (:result old-worker) 3000 ::timeout))))
                              (.put loads k replacement-load)
                              (reset! replacement-worker (start-foreign-wait! workers replacement-load replacement k))
                              observed))]
              (loader/maintain-conn-loads {} loads false))
            (is (= {:tracked? true :same-wait? true :replacement-ready? false
                    :old-ready? old-ready? :results [b/absent b/absent]
                    :invalidated [false false]}
                   {:tracked? (identical? replacement-load (.get loads k))
                    :same-wait? (identical? replacement (.getMaintenanceWait replacement-load))
                    :replacement-ready? (realized? (:result @replacement-worker))
                    :old-ready? (realized? (:result old-worker))
                    :results (mapv #(.getNow (.getPromise ^Load %)) [load replacement-load])
                    :invalidated (mapv #(.isInvalid (.getPromise ^Load %)) [load replacement-load])}))
            (loader/maintain-conn-loads {} loads false)
            (is (= [nil true b/absent]
                   [(deref (:result @replacement-worker) 3000 ::timeout)
                    (identical? replacement-load (.get loads k))
                    (.getNow (.getPromise replacement-load))])))
          (finally
            (.complete wait nil)
            (.complete replacement nil)
            (stop-workers! workers)))))))
