(ns memento.redis.loader-fetch-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.core :as c]
            [taoensso.carmine :as car]
            [taoensso.carmine.protocol :as protocol])
  (:import (java.util UUID)
           (memento.base EntryMeta)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Load)))

(use-fixtures :each util/fixture-wipe)

(defn other-load-marker?
  "Returns true if v is a load marker that is not this exact load marker."
  [v load-marker]
  (and (instance? UUID v)
       (not= load-marker v)))

(defn fetch [k load-marker load-ms fade-ms]
  (loader/fetch {} (util/test-key k)
                 (keys/epoch-key util/test-keygen)
                  (keys/active-invalidation-records-key util/test-keygen)
                (keys/entry-sec-index-key util/test-keygen (util/test-key k))
                 load-marker load-ms fade-ms))

(deftest fetch-response-shapes-test
  (let [marker (Load/newLoadMarker)
        entry-key (util/test-key :shapes)
        record-key (keys/active-invalidation-key util/test-keygen "shapes")
        byte-values #(mapv (fn [v] (if (bytes? v) (vec v) v)) %)]
    (is (= [nil] (fetch :shapes marker 0 nil)))
    (is (= [nil (vec (Load/loadMarkerBytes marker)) 0]
           (byte-values (fetch :shapes marker 5000 nil))))
    (is (= [1 (vec (Load/loadMarkerBytes marker)) 0]
           (byte-values (fetch :shapes (Load/newLoadMarker) 5000 nil))))
    (util/add-entry :shapes :value)
    (is (= [1 (vec (EntryEnvelope/writeEnvelope :value)) 0]
           (byte-values (fetch :shapes marker 5000 nil))))
    (loader/put-value {} util/test-keygen entry-key (c/with-sec-id :value :shapes) nil)
    (sec-index/start-domain-invalidation! [{} util/test-keygen] [:shapes] "shapes")
    (let [record-bytes (car/wcar {} (car/parse-raw
                                    (car/smembers (keys/active-invalidation-records-key util/test-keygen))))]
      (doseq [load-ms [0 5000]]
        (is (= [nil (vec (first record-bytes))]
               (byte-values (fetch :shapes marker load-ms nil))))))
    (is (= 1 (car/wcar {} (car/exists record-key))))))

(defn- fetch-wire-reply [entry]
  (mapv #(if (bytes? %) (vec %) %) (fetch entry (Load/newLoadMarker) 5000 nil)))

(deftest fetch-plain-hit-skips-active-invalidations-test
  (let [active-key (keys/active-invalidation-records-key util/test-keygen)
        expired (keys/active-invalidation-key util/test-keygen "expired")
        live (keys/active-invalidation-key util/test-keygen "live")
        id-key (keys/sec-index-id-key util/test-keygen :unrelated)]
    (util/add-entry :plain :plain-val)
    (car/wcar {}
      (car/sadd active-key expired live)
      (car/hset live id-key 1))
    (is (= {:reply [1 (vec (EntryEnvelope/writeEnvelope :plain-val)) 0]
            :active #{expired live}}
           {:reply (fetch-wire-reply :plain)
            :active (util/key-set (car/wcar {} (car/smembers active-key)))}))))

(deftest fetch-indexed-hit-batches-active-invalidation-checks-test
  (doseq [n [1 501 1001]]
    (util/wipe)
    (let [active-key (keys/active-invalidation-records-key util/test-keygen)
          entry-key (util/test-key :indexed)
          sec-ids (vec (range n))
          value (util/with-sec-ids :indexed-val sec-ids)
          expired (keys/active-invalidation-key util/test-keygen "expired")
          unrelated (keys/active-invalidation-key util/test-keygen "unrelated")
          matching (keys/active-invalidation-key util/test-keygen "matching")
          last-id-key (keys/sec-index-id-key util/test-keygen (peek sec-ids))]
      (loader/put-value {} util/test-keygen entry-key value nil)
      (car/wcar {}
        (car/sadd active-key expired unrelated)
        (car/hset unrelated (keys/sec-index-id-key util/test-keygen :other) 1))
      (is (= {:reply [1 (vec (EntryEnvelope/writeEnvelope value)) 0]
              :active #{unrelated}}
             {:reply (fetch-wire-reply :indexed)
              :active (util/key-set (car/wcar {} (car/smembers active-key)))}))
      (car/wcar {}
        (car/sadd active-key matching)
        (car/hset matching last-id-key 1))
      (is (= [nil (vec (protocol/byte-str matching))]
              (fetch-wire-reply :indexed))))))

(deftest fetch-legacy-indexed-hit-checks-final-batch-test
  (let [active-key (keys/active-invalidation-records-key util/test-keygen)
        entry-key (util/test-key :legacy)
        reverse-key (keys/entry-sec-index-key util/test-keygen entry-key)
        id-keys (mapv #(keys/sec-index-id-key util/test-keygen %) (range 501))
        matching (keys/active-invalidation-key util/test-keygen "legacy-match")]
    (util/add-entry :legacy :legacy-val)
    (car/wcar {}
      (car/hset reverse-key "__memento_entry__" entry-key)
      (doseq [id-key id-keys]
        (car/hset reverse-key id-key 1)))
    (is (= [1 (vec (EntryEnvelope/writeEnvelope :legacy-val)) 1]
           (fetch-wire-reply :legacy)))
    (car/wcar {}
      (car/sadd active-key matching)
      (car/hset matching (peek id-keys) 1))
    (is (= [nil (vec (protocol/byte-str matching))]
           (fetch-wire-reply :legacy)))))

(defn- decode-fetch-v
  "Decode the raw v returned by `loader/fetch` into a test-friendly value
  using the same envelope rules as test-util/get-entry."
  [v]
  (cond
    (nil? v) nil
    (and (bytes? v) (Load/isLoadMarker v)) (Load/loadMarker v)
    (and (bytes? v) (pos? (alength ^bytes v))
         (or (= EntryEnvelope/TYPE_PLAIN (aget ^bytes v 0))
             (= EntryEnvelope/TYPE_INDEXED (aget ^bytes v 0))))
    (EntryMeta/unwrap (EntryEnvelope/readEnvelope v))
    :else v))

(deftest fetch-claims-missing-entry-test
  (let [load-marker (Load/newLoadMarker)
        [present? v validation-epoch] (fetch "A" load-marker 1000000 10000)]
    (is (not present?))
    (is (= load-marker (decode-fetch-v v)))
    (is (= 0 validation-epoch))
    (is (= load-marker (util/get-entry "A")))))

(deftest fetch-captures-current-epoch-test
  (car/wcar {} (car/set (keys/epoch-key util/test-keygen) 4))
  (let [load-marker (Load/newLoadMarker)
        [present? v validation-epoch] (fetch "epoch" load-marker 1000000 10000)]
    (is (not present?))
    (is (= load-marker (decode-fetch-v v)))
    (is (= 4 validation-epoch))))

(deftest fetch-returns-existing-value-test
  (let [_ (util/add-entry "B" (EntryEnvelope/writeEnvelope 1))
        load-marker (Load/newLoadMarker)
        [present? v] (fetch "B" load-marker 1000000 10000)]
    (is present?)
    (is (= 1 (decode-fetch-v v)))
    (is (= 1 (util/get-entry "B")))))

(deftest fetch-load-marker-expires-test
  (let [load-marker (Load/newLoadMarker)
        [present? v] (fetch "C" load-marker 1 10000)]
    (is (not present?))
    (is (= load-marker (decode-fetch-v v)))
    (Thread/sleep 10)
    (is (= nil (util/get-entry "C")))))

(deftest fetch-does-not-renew-load-marker-test
  (let [_ (fetch "D" (Load/newLoadMarker) 1000 10000)
        load-marker (Load/newLoadMarker)
        [present? v] (fetch "D" load-marker 1000 10000)]
    (is present?)
    (is (other-load-marker? (decode-fetch-v v) load-marker))
    (is (other-load-marker? (util/get-entry "D") load-marker))
    (Thread/sleep 500)
    (fetch "D" load-marker 1000 10000)
    (Thread/sleep 750)
    (is (= nil (util/get-entry "D")))))

(deftest fetch-renews-value-fade-test
  (let [_ (util/add-entry "E" "ABC")
        _ (car/wcar {} (car/pexpire (util/test-key "E") 1000))
        load-marker (Load/newLoadMarker)
        [present? v] (fetch "E" load-marker 1000 1000)]
    (is present?)
    (is (= "ABC" (decode-fetch-v v)))
    (Thread/sleep 500)
    (fetch "E" load-marker 1000 1000)
    (Thread/sleep 750)
    (is (= "ABC" (util/get-entry "E")))))

(deftest fetch-without-loading-leaves-miss-test
  (let [load-marker (Load/newLoadMarker)
        [present? v] (fetch "missing" load-marker -1 nil)]
    (is (not present?))
    (is (= v nil))
    (is (= nil (util/get-entry "missing")))))

(deftest fetch-adaptive-invalidation-directions-test
  (let [active-key (keys/active-invalidation-records-key util/test-keygen)]
    (are [entry-count inv-count match? expected-blocked?]
      (do
        (util/wipe)
        (let [entry-ids (mapv #(vector :e %) (range entry-count))
              entry-key (util/test-key :adaptive-fetch)
              invalidation (keys/active-invalidation-key util/test-keygen "inv")
              stale (keys/active-invalidation-key util/test-keygen "stale")
              inv-ids (if match?
                        (conj (mapv #(vector :other %) (range (dec inv-count))) (peek entry-ids))
                        (mapv #(vector :other %) (range inv-count)))
              inv-id-keys (mapv #(keys/sec-index-id-key util/test-keygen %) inv-ids)]
          (loader/put-value {} util/test-keygen entry-key (util/with-sec-ids :val entry-ids) nil)
          (car/wcar {}
            (car/sadd active-key stale invalidation)
            (doseq [chunk (partition-all 500 inv-id-keys)]
              (apply car/hset invalidation (interleave chunk (repeat 1)))))
          (let [reply (fetch :adaptive-fetch (Load/newLoadMarker) 5000 nil)]
            (= {:blocked? expected-blocked?
                :val (when-not expected-blocked? :val)
                :stale-pruned? true}
               {:blocked? (= 2 (count reply))
                :val (when (= 3 (count reply)) (decode-fetch-v (second reply)))
                :stale-pruned? (if expected-blocked?
                                 true
                                 (= #{invalidation} (util/key-set (car/wcar {} (car/smembers active-key)))))}))))
      ;; inv_len < entry_id_count with 1-ID HEXISTS
      10 1 true true
      10 1 false false
       ;; inv_len < entry_id_count with multi-ID HMGET
       10 3 true true
       10 3 false false
      ;; inv_len >= entry_id_count with 1-ID HEXISTS (including 1==1 tie) and multi-ID HMGET
      1 1 true true
      1 1 false false
      1 10 true true
      1 10 false false
       2 505 true true
       2 505 false false)))

(deftest fetch-finds-match-in-final-batch-in-either-direction-test
  (let [kg util/test-keygen
        k (util/test-key :adaptive-fetch)
        reverse-key (keys/entry-sec-index-key kg k)
        active-key (keys/active-invalidation-records-key kg)
        record (keys/active-invalidation-key kg "tail-match")
        ids (vec (range 501))
        id-keys (mapv #(keys/sec-index-id-key kg %) ids)
        id-by-key (zipmap id-keys ids)
        unrelated-ids (mapv #(vector :unrelated %) (range 550))]
    (doseq [smaller-side [:entry :invalidation]]
      (testing (str "a single match in the last batch from the " (name smaller-side))
        (util/wipe)
        (case smaller-side
          :entry
          (do
            (loader/put-value {} kg k (util/with-sec-ids :value ids) nil)
            (let [fields (util/key-vec (car/wcar {} (car/hkeys reverse-key)))
                  match (last (remove #{"__memento_entry__"} fields))]
              (sec-index/start-domain-invalidation! [{} kg] (conj unrelated-ids (id-by-key match)) "tail-match")))
          :invalidation
          (do
            (sec-index/start-domain-invalidation! [{} kg] ids "tail-match")
            ;; Publish the entry before making this record visible to the write guard.
            (car/wcar {} (car/srem active-key record))
            (let [match (util/normalize-key (last (car/wcar {} (car/hkeys record))))]
              (loader/put-value {} kg k (util/with-sec-ids :value (conj unrelated-ids (id-by-key match))) nil))
            (car/wcar {} (car/sadd active-key record))))
        ;; HKEYS order is independent of insertion order. The hash we sampled
        ;; above was left unchanged, so only the second HMGET can find the match.
        (is (= [nil (vec (protocol/byte-str record))]
               (update (fetch :adaptive-fetch (Load/newLoadMarker) 0 nil) 1 vec)))))))
