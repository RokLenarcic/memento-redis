(ns memento.redis.cache-tiering-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :refer :all]
            [memento.redis :as mr]
            [memento.redis.test-util :as util]
            [memento.redis.loader :as loader]))

(use-fixtures :each util/fixture-wipe)

(deftest redis-upstream-preserves-secondary-ids-test
  (let [calls (atom 0)
        upstream (create util/cache-conf)
        f (fn [x] (with-sec-id (swap! calls inc) [::upstream x]))
        mount {mc/id ::upstream}
        load-through (memo f mount (tiered {mc/type mc/caffeine} upstream))
        hit-through (memo f mount (tiered {mc/type mc/caffeine} upstream))
        consult (memo f mount (consulting {mc/type mc/caffeine} upstream))
        funcs [load-through hit-through consult]]
    (is (= [[1 1 1] [{[1] 1} {[1] 1} {[1] 1}] 1]
           [(mapv #(% 1) funcs) (mapv as-map funcs) @calls]))
    (memo-clear-sec-id! [::upstream 1])
    (is (= [[{} {} {}] 2] [(mapv as-map funcs) (load-through 1)]))))

(deftest redis-upstream-does-not-promote-legacy-indexed-values-test
  (let [upstream (create util/cache-conf)
        mount {mc/id ""}
        f (bind (constantly :fresh) mount upstream)
        tier (memo (constantly :fresh) mount (tiered {mc/type mc/caffeine} upstream))
        consult (memo (constantly :fresh) mount (consulting {mc/type mc/caffeine} upstream))]
    (memo-add! f {[1] (with-sec-id :legacy ::legacy)})
    ;; Older writers published 0x01 envelopes even when they created index records.
    (util/add-entry (seq [1]) :legacy)
    (is (= [:legacy :legacy {} {}] [(tier 1) (consult 1) (as-map tier) (as-map consult)]))
    (memo-clear-sec-id! ::legacy)
    (is (= :fresh (tier 1)))))

(deftest tiered-do-not-cache-test
  (let [local {mc/type mc/caffeine}
        redis (assoc util/cache-conf mc/ret-fn (fn [_ v] (:result v)))]
    (are [cache-conf]
      (let [calls (atom 0)
            f (memo #(do-not-cache {:result (swap! calls inc)}) cache-conf)]
        (= [1 2 {}] [(f) (f) (as-map f)]))
      (tiered local redis)
      (tiered redis local))))

(deftest redis-return-transform-merges-secondary-ids-test
  (let [local (assoc util/cache-conf
                     mc/ret-fn (fn [[id] v] (with-sec-id (:status v) [::local id]))
                     mr/ttl-fn (fn [_ _ status] [(inc status) :s]))
        f (memo (fn [id] (with-sec-id {:status 200} [::source id]))
                (tiered local {mc/type mc/caffeine}))]
    (is (= 200 (f 1)))
    (memo-clear-sec-id! [::local 1])
    (is (= [{} 200] [(as-map f) (f 1)]))
    (memo-clear-sec-id! [::source 1])
    (is (= {} (as-map f)))))

(deftest attached-joiner-shares-completed-read-test
  (let [stored (promise)
        release (promise)
        complete-load loader/complete-load
        cnt (atom 0)
        f (memo (fn [_]
                  (with-sec-id (swap! cnt inc) [:late 1]))
                util/cache-conf)]
    (with-redefs [loader/complete-load
                  (fn [conn key-list values]
                    (let [ret (complete-load conn key-list values)]
                      (deliver stored true)
                      @release
                      ret))]
      (let [first-load (future (f 0))]
        @stored
        (memo-clear-sec-id! [:late 1])
        (let [result (promise)
              joiner (Thread. ^Runnable #(deliver result (try (f 0) (catch Throwable t t))))]
          (try
            (.start joiner)
            (let [start (System/nanoTime)]
              (loop []
                (when (and (not= java.lang.Thread$State/WAITING (.getState joiner))
                           (< (unchecked-subtract (System/nanoTime) start) 3000000000))
                  (Thread/sleep 1)
                  (recur))))
            (is (= java.lang.Thread$State/WAITING (.getState joiner)))
            (deliver release true)
            (is (= 1 (deref first-load 3000 ::timeout)))
            (is (= 1 (deref result 3000 ::timeout)))
            (is (= 1 @cnt))
            ;; A caller after the shared load is removed sees the invalidation.
            (is (= 2 (f 0)))
            (is (= 2 @cnt))
            (finally
              (deliver release true)
              (.join joiner 3000))))))))

(deftest indexed-no-cache-load-rejects-native-invalidation-test
  (let [started (promise)
        release (promise)
        cnt (atom 0)
        f (memo (fn [x]
                  (let [n (swap! cnt inc)]
                    (when (= n 1)
                      (deliver started true)
                      @release)
                    (-> n
                        (with-sec-id [:no-cache x])
                        do-not-cache)))
                util/cache-conf)
        load (future (f 1))]
    @started
    (memo-clear-sec-id! [:no-cache 1])
    (deliver release true)
    (is (= 2 @load))
    (is (= 2 @cnt))))
