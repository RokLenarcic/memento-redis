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
        (is (= #{record-2} (util/key-set (car/wcar {} (car/smembers active-key)))))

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

(deftest invalidation-statuses-adaptive-and-batching-test
  (let [kg util/test-keygen
        active-key (keys/active-invalidation-records-key kg)
        id-key #(keys/sec-index-id-key kg %)
        rec-key #(keys/active-invalidation-key kg %)]
    (testing "record batching: all-active, all-cleared, and mixed binary split"
      (let [records (mapv #(rec-key (str "r-" %)) (range 10))
            raw-records (mapv protocol/byte-str records)]
        ;; All cleared
        (is (= (vec (repeat 10 0))
               (loader/invalidation-statuses {} active-key raw-records [])))
        ;; All active
        (car/wcar {}
          (doseq [r records]
            (car/hset r (id-key :x) 1)))
        (is (= (vec (repeat 10 1))
               (loader/invalidation-statuses {} active-key raw-records [])))
        ;; Mixed (even active, odd deleted)
        (car/wcar {}
          (doseq [i (range 1 10 2)]
            (car/del (nth records i))))
        (is (= [1 0 1 0 1 0 1 0 1 0]
               (loader/invalidation-statuses {} active-key raw-records [])))))
    (testing "adaptive HKEYS vs HEXISTS/batched HMGET, listpack threshold, duplicates, and expired pruning"
      (util/wipe)
      (let [big-rec (rec-key "big")
            listpack-rec (rec-key "listpack")
            small-rec (rec-key "small")
            expired-rec (rec-key "expired")
            big-ids (mapv #(id-key [:big %]) (range 550))
            listpack-ids (mapv #(id-key [:lp %]) (range 200))
            small-id (id-key :small)]
        ;; Empty active records fast path
        (is (= [0 0] (loader/invalidation-statuses {} active-key [] [(first big-ids) small-id])))
        (car/wcar {}
          (car/sadd active-key big-rec listpack-rec small-rec expired-rec)
          (doseq [chunk (partition-all 500 big-ids)]
            (apply car/hset big-rec (interleave chunk (repeat 1))))
          (apply car/hset listpack-rec (interleave listpack-ids (repeat 1)))
          (car/hset small-rec small-id 1))
        ;; Single watched ID miss prunes expired record via remaining_count == 1 path
        (is (= {:flags [0]
                :active-records #{big-rec listpack-rec small-rec}}
               {:flags (loader/invalidation-statuses {} active-key [] [(id-key :missing)])
                :active-records (util/key-set (car/wcar {} (car/smembers active-key)))}))
        (car/wcar {} (car/sadd active-key expired-rec))
        ;; Single watched ID hit, duplicate watched IDs, and 2-ID HMGET
        (are [watched expected] (= expected (loader/invalidation-statuses {} active-key [] watched))
          [(peek big-ids)] [1]
          [(first big-ids) (id-key :missing)] [1 0]
          [(first big-ids) small-id (first big-ids) (id-key :missing)] [1 1 1 0])
        ;; 25 watched IDs (>16 listpack probe limit): HKEYS on listpack-rec (200) and small-rec (1),
        ;; HMGET on big-rec (550), plus duplicate watched ID and expired-rec pruning
        (let [watched (into [(id-key :missing) small-id (peek listpack-ids) (peek big-ids) small-id]
                            (map #(id-key [:miss %]) (range 20)))
              flags (loader/invalidation-statuses {} active-key [] watched)]
          (is (= {:prefix [0 1 1 1 1]
                  :rest-all-zero? true
                  :active-records #{big-rec listpack-rec small-rec}}
                 {:prefix (subvec flags 0 5)
                  :rest-all-zero? (every? zero? (subvec flags 5))
                  :active-records (util/key-set (car/wcar {} (car/smembers active-key)))})))
        ;; 600 watched IDs vs 550-ID + 200-ID + 1-ID records -> HKEYS path for all
        (let [watched (into [(id-key :missing) small-id] (map #(id-key [:big %]) (range 598)))
              flags (loader/invalidation-statuses {} active-key [] watched)]
          (is (= {:missing 0
                  :small 1
                  :first-big 1
                  :last-big 1
                  :past-big 0}
                 {:missing (nth flags 0)
                  :small (nth flags 1)
                  :first-big (nth flags 2)
                  :last-big (nth flags 551)
                  :past-big (nth flags 552)})))))))

(deftest invalidation-statuses-preserves-order-across-record-and-id-batches-test
  (let [kg util/test-keygen
        active-key (keys/active-invalidation-records-key kg)
        positions (range 505)
        records (mapv #(keys/active-invalidation-key kg (str "record-" %)) positions)
        ids (mapv #(keys/sec-index-id-key kg [:watched %]) positions)
        present-records (take-nth 2 records)
        missing-id-positions #{1 499 500 503}
        active-ids (keep-indexed #(when-not (missing-id-positions %1) %2) ids)
        ;; Force a second HMGET. More than 500 matches guarantee some in the
        ;; second batch regardless of how Lua orders the distinct watched IDs.
        record-fields (into (vec active-ids)
                            (map #(keys/sec-index-id-key kg [:unwatched %]))
                            (range 300))
        watched (conj ids (first ids) (peek ids))]
    (car/wcar {}
      (doseq [record present-records]
        (car/hset record (first ids) 1))
      (car/sadd active-key (peek records))
      (doseq [batch (partition-all 500 record-fields)]
        (apply car/hset (peek records) (interleave batch (repeat 1)))))
    (is (= (into (mapv #(if (even? %) 1 0) positions)
                 (map #(if (missing-id-positions %) 0 1))
                 (concat positions [0 504]))
           (loader/invalidation-statuses {} active-key (mapv protocol/byte-str records) watched)))))
