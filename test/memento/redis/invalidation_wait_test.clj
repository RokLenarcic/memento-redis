(ns memento.redis.invalidation-wait-test
  (:require [clojure.test :refer :all]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car]
            [taoensso.carmine.protocol :as protocol])
  (:import (java.util.concurrent ConcurrentHashMap)
            (memento.redis.poll MaintenanceWait MaintenanceWait$InvalidationRecord MaintenanceWait$SecondaryIds Load)))

(use-fixtures :each util/fixture-wipe)

(defn- await-registration! [^Load load wait]
  (let [start (System/nanoTime)]
    (loop []
      (when-not (identical? wait (.getMaintenanceWait load))
        (when (>= (unchecked-subtract (System/nanoTime) start) 3000000000)
          (throw (ex-info "Invalidation wait was not registered" {})))
        (Thread/sleep 1)
        (recur)))))

(defn- start-wait!
  ([loads workers k record ids]
   (start-wait! loads workers k record ids util/test-keygen))
  ([^ConcurrentHashMap loads workers k record ids keygen]
   (let [load (Load. keygen)
          wait (if record
                 (MaintenanceWait$InvalidationRecord. record)
                 (MaintenanceWait$SecondaryIds.
                  (sec-index/keys-param-for-sec-idx keygen k ids)))
         worker (future
                  (try
                     (.awaitMaintenance load wait k)
                    :ready
                    (catch Throwable failure failure)))
         entry {:load load :wait wait :worker worker}]
     (swap! workers conj entry)
     (.put loads k load)
     (await-registration! load wait)
     entry)))

(defn- join-waits! [workers]
   (doseq [{:keys [^MaintenanceWait wait]} @workers]
    (.complete wait nil))
  (doseq [{:keys [worker]} @workers]
    (is (not= ::timeout (deref worker 3000 ::timeout)) "wait worker joined")))

(deftest deduplicates-record-bytes-and-ids-per-domain-test
  (let [loads (ConcurrentHashMap.)
        workers (atom [])
        calls (atom [])
        same-domain (keys/default-keys-generator "MMR-TEST-other-cache" "MMRS-TEST" :stringify)
        other-domain (keys/default-keys-generator "MMR-TEST-other" "MMRS-TEST-other" :stringify)
        record (protocol/byte-str (keys/active-invalidation-key util/test-keygen :shared))
        active-key (keys/active-invalidation-records-key util/test-keygen)
        other-active-key (keys/active-invalidation-records-key other-domain)]
    (try
      (start-wait! loads workers :record-1 record [])
      (start-wait! loads workers :record-2 (aclone ^bytes record) [] same-domain)
      (start-wait! loads workers :ids-1 nil [:a :b :a])
      (start-wait! loads workers :ids-2 nil [:b :c] same-domain)
      (start-wait! loads workers :other-record (aclone ^bytes record) [] other-domain)
      (start-wait! loads workers :other-ids nil [:a] other-domain)
      (.put loads :not-waiting (Load. util/test-keygen))
      (with-redefs [loader/invalidation-statuses
                    (fn [conn domain records ids]
                      (is (= {} conn))
                      (swap! calls conj [domain (mapv vec records) ids])
                      (repeat (+ (count records) (count ids)) 0))]
        (loader/maintain-invalidation-waits {} loads))
      (is (= {active-key 1 other-active-key 1} (frequencies (map first @calls))))
      (doseq [[domain records ids] @calls]
        (is (= [(vec record)] records) "distinct arrays with equal bytes are one record")
        (is (= (if (= domain active-key)
                 (set (map #(keys/sec-index-id-key util/test-keygen %) [:a :b :c]))
                 #{(keys/sec-index-id-key other-domain :a)})
               (set ids)))
        (is (= (count ids) (count (set ids)))))
      (doseq [{:keys [^Load load worker]} @workers]
        (is (= :ready (deref worker 3000 ::timeout)))
         (is (nil? (.getMaintenanceWait load))))
      (is (= 7 (.size loads)) "maintenance does not remove loads")
      (finally (join-waits! workers)))))

(deftest redis-selective-wakeup-overlap-and-expiry-test
  (let [loads (ConcurrentHashMap.)
        workers (atom [])
        active-key (keys/active-invalidation-records-key util/test-keygen)
        record-1 (keys/active-invalidation-key util/test-keygen :wait-1)
        record-2 (keys/active-invalidation-key util/test-keygen :wait-2)
        id-a (keys/sec-index-id-key util/test-keygen :a)
        id-b (keys/sec-index-id-key util/test-keygen :b)]
    (try
      (car/wcar {}
        (car/sadd active-key record-1 record-2)
        (car/hset record-1 id-a 1 id-b 1)
        (car/hset record-2 id-a 1))
      (let [record-wait-1 (start-wait! loads workers :record-1 (protocol/byte-str record-1) [])
            record-wait-2 (start-wait! loads workers :record-2 (protocol/byte-str record-2) [])
            overlap (start-wait! loads workers :overlap nil [:a :b])
            only-b (start-wait! loads workers :only-b nil [:b])
            unrelated (start-wait! loads workers :unrelated nil [:c])]
        (doseq [[k ^Load load] loads]
          (util/add-entry k (.getLoadMarker load))
          ;; A staged result makes an accidental release observable through getNow.
          (.deliver (.getPromise load) :not-released))
        (loader/maintain-invalidation-waits {} loads)
        (is (= :ready (deref (:worker unrelated) 3000 ::timeout)))
         (doseq [{:keys [worker]} [record-wait-1 record-wait-2 overlap only-b]]
            (is (not (realized? worker)) "wait remains active"))

        (car/wcar {} (car/del record-1))
        (loader/maintain-invalidation-waits {} loads)
        (doseq [entry [record-wait-1 only-b]]
          (is (= :ready (deref (:worker entry) 3000 ::timeout))))
         (doseq [{:keys [worker]} [record-wait-2 overlap]]
            (is (not (realized? worker)) "overlap remains active"))
        (is (= #{record-2} (set (car/wcar {} (car/smembers active-key)))))

        ;; Expire at a past timestamp, rather than racing a short wall-clock lease.
        (is (= 1 (car/wcar {} (car/pexpireat record-2 1))))
        (is (= 0 (car/wcar {} (car/exists record-2))))
        (is (= 1 (car/wcar {} (car/sismember active-key record-2))))
        (loader/maintain-invalidation-waits {} loads)
        (doseq [{:keys [^Load load worker]} @workers]
          (is (= :ready (deref worker 3000 ::timeout)))
           (is (nil? (.getMaintenanceWait load)))
          (is (not= :not-released (.getNow (.getPromise load)))))
        (is (empty? (car/wcar {} (car/smembers active-key))))
        (is (= 5 (.size loads)))
        (doseq [[k ^Load load] loads]
          (is (= (.getLoadMarker load) (util/get-entry k)) "Redis marker is untouched")))
      (finally (join-waits! workers)))))

(deftest large-inputs-use-one-deduplicated-domain-observation-test
  (doseq [n [501 1001]]
    (testing (str n " IDs in one atomic observation")
      (let [loads (ConcurrentHashMap.)
            workers (atom [])
            calls (atom [])
            blocked? (atom true)
            blocked-id (keys/sec-index-id-key util/test-keygen (dec n))]
        (try
          (start-wait! loads workers :first nil (conj (vec (range n)) 0))
          (start-wait! loads workers :second nil (vec (range n)))
          (with-redefs [loader/invalidation-statuses
                        (fn [_ domain records ids]
                          (is (= (keys/active-invalidation-records-key util/test-keygen) domain))
                          (is (empty? records))
                          (swap! calls conj ids)
                          (mapv #(if (and @blocked? (= blocked-id %)) 1 0) ids))]
            (loader/maintain-invalidation-waits {} loads)
            (is (= [n] (mapv count @calls)) "do not merge observations from separate calls")
            (is (= (frequencies (map #(keys/sec-index-id-key util/test-keygen %) (range n)))
                   (frequencies (mapcat identity @calls))))
             (doseq [{:keys [worker]} @workers]
                (is (not (realized? worker)) "wait remains active"))
            (reset! blocked? false)
            (reset! calls [])
            (loader/maintain-invalidation-waits {} loads)
            (is (= [n] (mapv count @calls)))
            (doseq [{:keys [worker]} @workers]
              (is (= :ready (deref worker 3000 ::timeout)))))
          (finally (join-waits! workers)))))))

(deftest stale-observation-does-not-signal-replaced-load-test
  (let [loads (ConcurrentHashMap.)
        workers (atom [])
        observed (promise)
        release (promise)
        maintenance (atom nil)]
    (try
      (let [old (start-wait! loads workers :same-key nil [:a])]
        (with-redefs [loader/invalidation-statuses
                      (fn [& _]
                        (deliver observed true)
                        (when (= ::timeout (deref release 5000 ::timeout))
                          (throw (ex-info "Maintenance gate timed out" {})))
                        [0])]
          (reset! maintenance (future (loader/maintain-invalidation-waits {} loads)))
          (is (= true (deref observed 3000 ::timeout)))
          (let [replacement (start-wait! loads workers :same-key nil [:a])]
            (deliver release true)
            (is (nil? (deref @maintenance 3000 ::timeout)))
            (is (identical? (:load replacement) (.get loads :same-key)))
             (doseq [{:keys [worker]} [old replacement]]
                (is (not (realized? worker)) "stale observation signals neither wait"))
            (loader/maintain-invalidation-waits {} loads)
            (is (= :ready (deref (:worker replacement) 3000 ::timeout)))
            (is (not (realized? (:worker old))) "detached wait remains unsignaled"))))
      (finally
        (deliver release true)
        (try
          (when-let [job @maintenance]
            (is (not= ::timeout (deref job 3000 ::timeout))))
          (finally (join-waits! workers)))))))

(deftest polling-failure-fans-out-without-poisoning-other-domains-test
  (doseq [mode [:exception :incomplete-response]]
    (testing (name mode)
      (let [loads (ConcurrentHashMap.)
            workers (atom [])
            failure (ex-info "Redis polling failed" {})
            calls (atom [])
            other-domain (keys/default-keys-generator "MMR-TEST-other" "MMRS-TEST-other" :stringify)
            active-key (keys/active-invalidation-records-key util/test-keygen)]
        (try
          (let [record (protocol/byte-str (keys/active-invalidation-key util/test-keygen :failure))
                bad-record (start-wait! loads workers :bad-record record [])
                bad-ids (start-wait! loads workers :bad-ids nil [:a])
                good (start-wait! loads workers :good nil [:a] other-domain)]
            (with-redefs [loader/invalidation-statuses
                          (fn [_ domain _ _]
                            (swap! calls conj domain)
                            (if (= domain active-key)
                              (case mode
                                :exception (throw failure)
                                :incomplete-response [])
                              [0]))]
              (loader/maintain-invalidation-waits {} loads))
            (is (= {active-key 1 (keys/active-invalidation-records-key other-domain) 1}
                   (frequencies @calls)))
            (let [record-result (deref (:worker bad-record) 3000 ::timeout)
                  ids-result (deref (:worker bad-ids) 3000 ::timeout)]
              (is (instance? Throwable record-result))
              (is (identical? record-result ids-result) "all waits in the failed domain get the same failure")
              (case mode
                :exception (is (identical? failure record-result))
                :incomplete-response
                (is (= "Incomplete invalidation status response"
                       (when (instance? Throwable record-result) (ex-message record-result))))))
            (is (= :ready (deref (:worker good) 3000 ::timeout)))
            (is (= 3 (.size loads))))
          (finally (join-waits! workers)))))))

(deftest invalidated-load-skips-wait-and-clears-registration-test
  (let [load (Load. util/test-keygen)
         wait (MaintenanceWait$SecondaryIds. [])]
    (.invalidate (.getPromise load))
      (is (nil? (.awaitMaintenance load wait :already-invalid)))
     (is (nil? (.getMaintenanceWait load)))
     (is (thrown? IllegalStateException (.await wait :not-completed)))))

(deftest timeout-without-maintenance-clears-registration-test
  (let [load (Load. util/test-keygen)
         wait (MaintenanceWait$SecondaryIds. [])
         timeout MaintenanceWait/INVALIDATION_TIMEOUT_MS]
     (try
       (set! MaintenanceWait/INVALIDATION_TIMEOUT_MS 10)
       (is (thrown-with-msg? IllegalStateException
                             #"did not complete within 10 milliseconds.*no-maintenance"
                             (.awaitMaintenance load wait :no-maintenance)))
       (finally
         (set! MaintenanceWait/INVALIDATION_TIMEOUT_MS timeout)))
     (is (nil? (.getMaintenanceWait load)))))

(deftest invalidating-owner-interrupts-registered-wait-test
  (let [load (Load. util/test-keygen)
         wait (MaintenanceWait$SecondaryIds. [])
        result (promise)
        thread (Thread.
                 ^Runnable
                 (fn []
                   (.ourLoad load)
                   (deliver result
                            (try
                               (.awaitMaintenance load wait :owned-wait)
                              :ready
                              (catch Throwable failure failure)
                              (finally (.releaseResult (.getPromise load)))))))]
    (try
      (.start thread)
      (await-registration! load wait)
      (.invalidate (.getPromise load))
      ;; Cancellation can win just before the owner enters its latch wait.
      (let [outcome (deref result 3000 ::timeout)]
        (is (or (= :ready outcome) (instance? InterruptedException outcome))))
       (is (nil? (.getMaintenanceWait load)))
      (finally
        (.complete wait nil)
        (.join thread 3000)
        (is (not (.isAlive thread)) "owner thread joined")))))

(deftest stale-observation-does-not-signal-new-wait-on-same-load-test
  (let [loads (ConcurrentHashMap.)
        workers (atom [])
        observed (promise)
        release (promise)
        maintenance (atom nil)]
    (try
       (let [{:keys [^Load load ^MaintenanceWait wait worker]}
            (start-wait! loads workers :same-key nil [:a])]
        (with-redefs [loader/invalidation-statuses
                      (fn [& _]
                        (deliver observed true)
                        (when (= ::timeout (deref release 5000 ::timeout))
                          (throw (ex-info "Maintenance gate timed out" {})))
                        [0])]
          (reset! maintenance (future (loader/maintain-invalidation-waits {} loads)))
          (is (= true (deref observed 3000 ::timeout)))
          (.complete wait nil)
          (is (= :ready (deref worker 3000 ::timeout)))
          ;; Finish the first await before the same owner starts another one.
            (let [replacement (MaintenanceWait$SecondaryIds. (.getKeys ^MaintenanceWait$SecondaryIds wait))
                replacement-worker (future
                                     (try
                                         (.awaitMaintenance load replacement :same-key)
                                       :ready
                                       (catch Throwable failure failure)))]
            (swap! workers conj {:load load :wait replacement :worker replacement-worker})
            (await-registration! load replacement)
            (deliver release true)
            (is (nil? (deref @maintenance 3000 ::timeout)))
            (is (identical? load (.get loads :same-key)))
             (is (identical? replacement (.getMaintenanceWait load)))
             (is (not (realized? replacement-worker)) "stale observation leaves replacement waiting")
            (loader/maintain-invalidation-waits {} loads)
            (is (= :ready (deref replacement-worker 3000 ::timeout)))
             (is (nil? (.getMaintenanceWait load))))))
      (finally
        (deliver release true)
        (try
          (when-let [job @maintenance]
            (is (not= ::timeout (deref job 3000 ::timeout))))
          (finally (join-waits! workers)))))))

(deftest first-completion-wins-test
  (let [failure (ex-info "first failure" {})
        later-failure (ex-info "later failure" {})]
    (doseq [first-result [nil failure]
            later-result [nil later-failure]]
       (let [wait (MaintenanceWait$SecondaryIds. [])]
        (.complete wait first-result)
        (.complete wait later-result)
        (is (identical? first-result
                        (try
                           (.await wait :completed)
                          (catch Throwable result result))))))))
