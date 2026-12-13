(ns memento.redis.load-marker-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.loader :as loader]
            [taoensso.carmine :as car])
  (:import (java.util ArrayList)
           (java.util.concurrent ConcurrentHashMap)
           (memento.redis.poll Load MaintenanceWait$ForeignLoad)))

(use-fixtures :each util/fixture-wipe)

(deftest cached-entries-test
  (util/add-entry "A" "X")
  (util/add-entry "B" "Y")
  (util/add-entry "C" (Load/newLoadMarker))
  (let [ks (mapv #(vector (util/test-key %) (Load.)
                          (MaintenanceWait$ForeignLoad.))
                 ["A" "B" "C" "D"])
        results (loader/cached-entries {} ks)]
    (is (= #{(util/test-key "A")
             (util/test-key "B")
             (util/test-key "D")}
           (set (map first results))))
    (is (= [(nth ks 0) (nth ks 1) (nth ks 3)] (vec results)))
    (doseq [request results]
      (is (identical? (get (into {} (map (juxt first identity) ks)) (first request)) request))))
  (is (= nil (loader/cached-entries {} [])))
  (is (= nil (loader/cached-entries {} nil))))

(deftest refresh-load-markers-test
  (testing "Refreshes a load marker"
    (let [m (Load/newLoadMarker)]
      (util/add-entry "A" m)
        (loader/refresh-load-markers
          {}
          [(util/test-key "A")]
        (doto (ArrayList.) (.add (Load/loadMarkerBytes m)))
        1)
      (Thread/sleep 2000)
      (is (= nil (util/get-entry "A")))))
  (testing "Leaves markers that aren't ours alone"
    (let [our (Load/newLoadMarker)
          their (Load/newLoadMarker)]
      (util/add-entry "A" their)
        (loader/refresh-load-markers
          {}
          [(util/test-key "A")]
        (doto (ArrayList.) (.add (Load/loadMarkerBytes our)))
        1)
      (Thread/sleep 2000)
      (is (= their (util/get-entry "A"))))))

(deftest refresh-load-markers-batches-large-input-test
  (let [calls (atom [])
        n (inc (* 2 loader/marker-refresh-batch-size))
        keys (ArrayList. (mapv str (range n)))
        markers (ArrayList. (repeatedly n #(Load/loadMarkerBytes (Load/newLoadMarker))))]
    (with-redefs [loader/refresh-load-markers-script "script"
                  loader/refresh-load-marker-batch
                  (fn [_ batch-keys batch-markers _]
                    (swap! calls conj [(count batch-keys) (count batch-markers)]))]
      (loader/refresh-load-markers {} keys markers 5))
    (is (= [[1000 1000] [1000 1000] [1 1]] @calls))))

(deftest remove-load-markers-preserves-other-owners-test
  (let [l (ConcurrentHashMap.)
        submap (ConcurrentHashMap.)
        empty-submap (ConcurrentHashMap.)
        foreign-only-submap (ConcurrentHashMap.)
        our-load (Load.)
        stale-load (Load.)
        value-load (Load.)
        foreign-load (doto (Load.) (.clearLoadMarker))
        foreign-marker (Load/newLoadMarker)
        other-marker (Load/newLoadMarker)]
    (util/add-entry "A" (.getLoadMarker our-load))
    (util/add-entry "B" foreign-marker)
    (util/add-entry "C" other-marker)
    (util/add-entry "D" :cached-val)
    (.put submap (util/test-key "A") our-load)
    (.put submap (util/test-key "B") foreign-load)
    (.put submap (util/test-key "C") stale-load)
    (.put submap (util/test-key "D") value-load)
    (.put foreign-only-submap (util/test-key "B") foreign-load)
    (.put l {} submap)
    (.put l {:spec {:host "unused-empty"}} empty-submap)
    (.put l {:spec {:host "unused-foreign-only"}} foreign-only-submap)
    (loader/remove-load-markers l)
    (is (= {:same-connections? true
            :empty-load-maps? true
            :a nil
            :b foreign-marker
            :c other-marker
            :d :cached-val}
           {:same-connections? (and (identical? submap (.get l {}))
                                    (identical? empty-submap (.get l {:spec {:host "unused-empty"}}))
                                    (identical? foreign-only-submap (.get l {:spec {:host "unused-foreign-only"}})))
            :empty-load-maps? (every? empty? (vals l))
            :a (util/get-entry "A")
            :b (util/get-entry "B")
            :c (util/get-entry "C")
            :d (util/get-entry "D")}))))

(deftest remove-load-markers-batches-large-input-test
  (let [l (ConcurrentHashMap.)
        submap (ConcurrentHashMap.)
        calls (atom [])
        n (inc (* 2 loader/marker-refresh-batch-size))]
    (dotimes [i n]
      (.put submap (str "k-" i) (Load.)))
    (.put l {} submap)
    (with-redefs [loader/remove-load-marker-batch
                  (fn [_ batch-keys batch-markers]
                    (swap! calls conj [(count batch-keys) (count batch-markers)]))]
      (loader/remove-load-markers l))
    (is (= {:empty-loads? true :batches [[1000 1000] [1000 1000] [1 1]]}
           {:empty-loads? (.isEmpty submap) :batches @calls}))))

(deftest remove-load-markers-reports-failures-after-other-connections-test
  (let [maint (ConcurrentHashMap.)
        calls (atom [])
        first-failure (ex-info "First connection failed" {})
        second-failure (ex-info "Second connection failed" {})]
    (doseq [conn [:a :b :c]]
      (.put maint conn (doto (ConcurrentHashMap.) (.put "load" (Load.)))))
    (with-redefs [loader/remove-load-marker-batch
                  (fn [conn _ _]
                    (case (count (swap! calls conj conn))
                      1 (throw first-failure)
                      2 (throw second-failure)
                      nil))]
      (let [failure (try (loader/remove-load-markers maint)
                         (catch Exception e e))]
        (is (= {:connections {:a 1 :b 1 :c 1}
                :failure first-failure
                :suppressed [second-failure]
                :loads [[] [] []]}
               {:connections (frequencies @calls)
                :failure failure
                :suppressed (some-> failure .getSuppressed vec)
                :loads (mapv (comp vec keys) (vals maint))}))))))

(deftest marker-scripts-empty-and-large-batch-test
  (testing "empty KEYS is safe for refresh and remove scripts"
    (is (= [nil 0]
           [(car/wcar {} (car/lua loader/refresh-load-markers-script [] [5]))
            (car/wcar {} (car/lua loader/remove-load-markers-script [] []))])))
  (testing "batching preserves ownership checks across the 500-key boundary"
    (let [n 505
          ks (mapv #(util/test-key [:m %]) (range n))
          markers (mapv (fn [_] (Load/newLoadMarker)) (range n))
          raw-markers (mapv #(car/raw (Load/loadMarkerBytes %)) markers)
          foreign-marker (Load/newLoadMarker)]
      (car/wcar {}
        (doseq [[i k rm] (map vector (range n) ks raw-markers)
                :when (not= i 499)]
          (car/set k rm "PX" 60000)))
      (util/add-entry [:m 500] foreign-marker)
      (util/add-entry [:m 501] :cached)
      (car/wcar {}
        (car/lua loader/refresh-load-markers-script ks (conj raw-markers 10)))
      (is (= {:owned-leases-shortened? true
              :other-ttls [-2 -1 -1]
              :deleted (- n 3)
              :survivors [nil foreign-marker :cached nil]
              :remaining 2}
             {:owned-leases-shortened? (every? #(<= 1 % 10)
                                               (car/wcar {} (car/ttl (first ks)) (car/ttl (peek ks))))
              :other-ttls (car/wcar {} (doseq [i [499 500 501]] (car/ttl (nth ks i))))
              :deleted (car/wcar {} (car/lua loader/remove-load-markers-script ks raw-markers))
              :survivors (mapv #(util/get-entry [:m %]) [499 500 501 504])
              :remaining (car/wcar {} (apply car/exists ks))})))))
