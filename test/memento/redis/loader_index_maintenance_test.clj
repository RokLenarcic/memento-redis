(ns memento.redis.loader-index-maintenance-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.core :as c]
            [taoensso.carmine :as car])
  (:import (memento.redis EntryEnvelope)
           (memento.redis.poll Load)))

(use-fixtures :each util/fixture-wipe)

(defn- write-indexed-entry! [mode k sec-ids value]
  (let [key-list (sec-index/keys-param-for-sec-idx util/test-keygen k sec-ids)
        args {:v (car/raw (EntryEnvelope/writeEnvelope (util/with-sec-ids value sec-ids))) :ttl-ms -1}]
    (case mode
      :put (car/wcar {} (car/lua loader/put-value-w-sec-script key-list args))
      :finish (let [marker (car/raw (Load/loadMarkerBytes (Load/newLoadMarker)))]
                (car/wcar {} (car/set k marker))
                (car/wcar {}
                  (car/lua sec-index/finish-load-script key-list
                           (assoc args :load-marker marker :validation-epoch 0)))))))

(deftest indexed-write-set-diff-update-test
  (let [kg util/test-keygen
        indexes-key (keys/sec-indexes-key kg)
        id-key #(keys/sec-index-id-key kg %)]
    (doseq [mode [:put :finish]]
      (testing (str (name mode) " exact match, partial overlap, duplicates, and missing entry field")
        (util/wipe)
        (let [k (util/test-key :diff)
              other-k (util/test-key :other)
              rev (keys/entry-sec-index-key kg k)
              other-rev (keys/entry-sec-index-key kg other-k)]
          (loader/put-value {} kg other-k (util/with-sec-ids :other [:shared-removed]) nil)
          (is (= 1 (write-indexed-entry! mode k [:keep :removed-only :shared-removed :keep] :v1)))
          ;; Exact same IDs (including duplicate in input)
          (is (= 1 (write-indexed-entry! mode k [:keep :removed-only :shared-removed] :v2)))
          (is (= {:val :v2
                  :reverse-fields #{"__memento_entry__" (id-key :keep) (id-key :removed-only) (id-key :shared-removed)}
                  :reverse-entry k}
                 {:val (util/get-entry :diff)
                  :reverse-fields (util/key-set (car/wcar {} (car/hkeys rev)))
                  :reverse-entry (util/normalize-key (car/wcar {} (car/hget rev "__memento_entry__")))}))
          ;; Partial overlap: keep :keep, remove :removed-only (now empty) & :shared-removed (still has other-rev), add :added
          (is (= 1 (write-indexed-entry! mode k [:keep :added :added] :v3)))
          (is (= {:val :v3
                  :reverse-fields #{"__memento_entry__" (id-key :keep) (id-key :added)}
                  :indexes #{(id-key :keep) (id-key :added) (id-key :shared-removed)}
                  :removed-only-exists 0
                  :shared-members #{other-rev}
                  :keep-members #{rev}
                  :added-members #{rev}}
                 {:val (util/get-entry :diff)
                  :reverse-fields (util/key-set (car/wcar {} (car/hkeys rev)))
                  :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
                  :removed-only-exists (car/wcar {} (car/exists (id-key :removed-only)))
                  :shared-members (util/key-set (car/wcar {} (car/smembers (id-key :shared-removed))))
                  :keep-members (util/key-set (car/wcar {} (car/smembers (id-key :keep))))
                  :added-members (util/key-set (car/wcar {} (car/smembers (id-key :added))))}))
          ;; Self-heal missing __memento_entry__ field when IDs are unchanged
          (car/wcar {} (car/hdel rev "__memento_entry__"))
          (is (= 1 (write-indexed-entry! mode k [:keep :added] :v4)))
          (is (= {:val :v4 :reverse-entry k}
                 {:val (util/get-entry :diff)
                  :reverse-entry (util/normalize-key (car/wcar {} (car/hget rev "__memento_entry__")))})))))))

(deftest bulk-set-without-entries-is-a-no-op-test
  (let [indexes-key (keys/sec-indexes-key util/test-keygen)]
    (is (nil? (car/wcar {} (car/lua loader/bulk-set [indexes-key] [-1]))))))

(defn- put-entries! [ks values ttl]
  (.putValues loader/support {} util/test-keygen ks values ttl nil nil))

(deftest bulk-set-replaces-plain-and-indexed-entries-test
  (let [kg util/test-keygen
        indexes-key (keys/sec-indexes-key kg)
        id-key #(keys/sec-index-id-key kg %)]
    (doseq [ttl [nil 60000]]
      (testing (str "ttl=" ttl " with plain fast path and mixed indexed cleanup")
        (util/wipe)
        (let [k1 (util/test-key :b1)
              k2 (util/test-key :b2)
              k3 (util/test-key :b3)
              other-k (util/test-key :b-other)]
          ;; Pure plain-to-plain fast path (both ttl <= 0 and ttl > 0)
          (put-entries! [k1 k2 k3] [:p1 :p2 :p3] ttl)
          (is (= {:vals [:p1 :p2 :p3]
                  :ttls-positive? true}
                 {:vals [(util/get-entry :b1) (util/get-entry :b2) (util/get-entry :b3)]
                  :ttls-positive? (every? #(if ttl (pos? %) (= -1 %))
                                          (car/wcar {} (car/pttl k1) (car/pttl k2) (car/pttl k3)))}))
          ;; Now index k1 and k3 (sharing :shared, plus :surviving shared with other-k), leave k2 plain
          (loader/put-value {} kg other-k (util/with-sec-ids :other [:surviving]) nil)
          (loader/put-value {} kg k1 (util/with-sec-ids :i1 [:shared :only-1 :surviving]) nil)
          (loader/put-value {} kg k3 (util/with-sec-ids :i3 [:shared]) nil)
          (put-entries! [k1 k2 k3] [:n1 :n2 :n3] ttl)
          (is (= {:vals [:n1 :n2 :n3]
                  :revs [0 0 0]
                  :indexes #{(id-key :surviving)}
                  :shared-exists 0
                  :only-1-exists 0
                  :surviving-members #{(keys/entry-sec-index-key kg other-k)}}
                 {:vals [(util/get-entry :b1) (util/get-entry :b2) (util/get-entry :b3)]
                  :revs (car/wcar {}
                          (car/exists (keys/entry-sec-index-key kg k1))
                          (car/exists (keys/entry-sec-index-key kg k2))
                          (car/exists (keys/entry-sec-index-key kg k3)))
                  :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
                  :shared-exists (car/wcar {} (car/exists (id-key :shared)))
                  :only-1-exists (car/wcar {} (car/exists (id-key :only-1)))
                  :surviving-members (util/key-set (car/wcar {} (car/smembers (id-key :surviving))))})))))))

(deftest bulk-set-cleans-up-indexes-in-the-last-batch-test
  (let [kg util/test-keygen
        ks (mapv #(util/test-key [:bulk %]) (range 505))
        vals (vec (range 505))
        reverse-key (keys/entry-sec-index-key kg (peek ks))]
    (loader/put-value {} kg (peek ks) (c/with-sec-id :old :last-entry) nil)
    (put-entries! ks vals nil)
    (is (= {:values [0 499 500 504] :metadata [0 0 0]}
           {:values (mapv #(util/get-entry [:bulk %]) [0 499 500 504])
            :metadata (car/wcar {}
                        (car/exists reverse-key)
                        (car/exists (keys/sec-index-id-key kg :last-entry))
                        (car/scard (keys/sec-indexes-key kg)))}))))
