(ns memento.redis.loader-indexed-write-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.core :as c]
            [taoensso.carmine :as car])
  (:import (java.util.concurrent ConcurrentHashMap)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Load)))

(use-fixtures :each util/fixture-wipe)

(defn- indexed-entry [n]
  (let [entry :indexed-write
        key (util/test-key entry)
        ids (vec (range n))
        key-list (sec-index/keys-param-for-sec-idx util/test-keygen key ids)
        [_ indexes _ epochs active reverse & id-keys] key-list]
    {:entry entry :key key :ids ids :key-list key-list :indexes indexes
     :epochs epochs :active active :reverse reverse :first-id (first id-keys)
     :last-id (last id-keys) :record (util/test-key :invalidation)}))

(defn- seed-invalidation! [{:keys [active epochs last-id record]} {:keys [invalidation epoch cutoff]}]
  (car/wcar {}
    (case invalidation
      :matching (do (car/sadd active record) (car/hset record last-id 1))
      :unrelated (do (car/sadd active record) (car/hset record "unrelated" 1))
      :expired (car/sadd active record)
      nil)
    (when epoch (car/hset epochs last-id epoch))
    (when cutoff (car/hset epochs epochs cutoff))))

(defn- seed-marker! [entry marker-state ours foreign]
  (case marker-state
    :ours (util/add-entry entry ours)
    :foreign (util/add-entry entry foreign)
    nil))

(defn- indexed-state [{:keys [entry active indexes reverse first-id last-id]} reply]
  (let [[records index-count reverse-count reverse-entry first-forward last-forward]
        (car/wcar {}
          (car/smembers active)
          (car/scard indexes)
          (car/hlen reverse)
          (car/hget reverse "__memento_entry__")
          (car/sismember first-id reverse)
          (car/sismember last-id reverse))]
    {:reply reply :entry (util/get-entry entry) :active (util/key-set records)
     :index-count index-count :reverse-count reverse-count
     :reverse-entry (util/normalize-key reverse-entry)
     :forward-memberships [first-forward last-forward]}))

(deftest abandon-indexed-load-test
  (doseq [n [1 501 1001]]
    (let [{:keys [entry active record key-list] :as fixture} (indexed-entry n)
          ours (Load/newLoadMarker)
          foreign (Load/newLoadMarker)]
      (are [setup expected]
        (= expected
           (do (util/wipe)
               (seed-marker! entry (:marker setup) ours foreign)
               (seed-invalidation! fixture setup)
               (let [reply (car/wcar {}
                             (car/lua loader/abandon-load-w-sec-script key-list
                                      {:load-marker (car/raw (Load/loadMarkerBytes ours))
                                       :validation-epoch 5}))]
                 {:reply reply :entry (util/get-entry entry)
                  :active (util/key-set (car/wcar {} (car/smembers active)))})))
        {:invalidation :matching :epoch 6}                       {:reply 0 :entry nil :active #{record}}
        {:marker :foreign :invalidation :matching :epoch 6}      {:reply 0 :entry foreign :active #{record}}
        {:marker :ours :invalidation :matching :epoch 6}         {:reply -2 :entry ours :active #{record}}
        {:marker :ours :invalidation :unrelated}                 {:reply 1 :entry nil :active #{record}}
        {:marker :ours :invalidation :expired}                   {:reply 1 :entry nil :active #{}}
        {:marker :ours}                                          {:reply 1 :entry nil :active #{}}
        {:marker :ours :epoch 4}                                 {:reply 1 :entry nil :active #{}}
        {:marker :ours :epoch 5}                                 {:reply 1 :entry nil :active #{}}
        {:marker :ours :epoch 6}                                 {:reply -1 :entry nil :active #{}}))))

(deftest finish-load-w-sec-batching-test
  (doseq [n [1 501 1001]]
    (let [{:keys [entry key ids record key-list] :as fixture} (indexed-entry n)
          ours (Load/newLoadMarker)
          foreign (Load/newLoadMarker)
          args {:load-marker (car/raw (Load/loadMarkerBytes ours))
                :v (car/raw (EntryEnvelope/writeEnvelope (util/with-sec-ids :loaded ids)))
                :ttl-ms -1 :validation-epoch 5}
          no-index {:index-count 0 :reverse-count 0 :reverse-entry nil :forward-memberships [0 0]}
          indexed {:index-count n :reverse-count (inc n) :reverse-entry key :forward-memberships [1 1]}]
      (are [setup expected memberships]
        (= (merge expected memberships)
           (do (util/wipe)
               (seed-marker! entry (:marker setup) ours foreign)
               (seed-invalidation! fixture setup)
               (indexed-state fixture (car/wcar {} (car/lua sec-index/finish-load-script key-list args)))))
        {:invalidation :matching :epoch 6}                   {:reply 0 :entry nil :active #{record}}      no-index
        {:marker :foreign :invalidation :matching :epoch 6}  {:reply 0 :entry foreign :active #{record}}  no-index
        {:marker :ours :invalidation :matching :epoch 6}     {:reply -2 :entry ours :active #{record}}    no-index
        {:marker :ours :invalidation :unrelated}             {:reply 1 :entry :loaded :active #{record}}  indexed
        {:marker :ours :invalidation :expired}               {:reply 1 :entry :loaded :active #{}}        indexed
        {:marker :ours :cutoff 6}                            {:reply -1 :entry nil :active #{}}           no-index
        {:marker :ours :epoch 6}                             {:reply -1 :entry nil :active #{}}           no-index
        {:marker :ours :epoch 5}                             {:reply 1 :entry :loaded :active #{}}        indexed))))

(deftest put-value-w-sec-batching-test
  (doseq [n [1 501 1001]]
    (let [{:keys [key ids record key-list] :as fixture} (indexed-entry n)
          args {:v (car/raw (EntryEnvelope/writeEnvelope (util/with-sec-ids :stored ids))) :ttl-ms -1}
          no-index {:index-count 0 :reverse-count 0 :reverse-entry nil :forward-memberships [0 0]}
          indexed {:index-count n :reverse-count (inc n) :reverse-entry key :forward-memberships [1 1]}]
      (are [invalidation expected memberships]
        (= (merge expected memberships)
           (do (util/wipe)
               (seed-invalidation! fixture {:invalidation invalidation})
               (indexed-state fixture (car/wcar {} (car/lua loader/put-value-w-sec-script key-list args)))))
        :matching    {:reply -2 :entry nil :active #{record}}     no-index
        :unrelated   {:reply 1 :entry :stored :active #{record}}  indexed
        :expired     {:reply 1 :entry :stored :active #{}}        indexed))))

(deftest finish-load-replaces-large-secondary-index-test
  (let [key (util/test-key :finish-replace)
        old-ids (mapv #(vector :old %) (range 501))
        new-ids (mapv #(vector :new %) (range 501))
        key-list (sec-index/keys-param-for-sec-idx util/test-keygen key new-ids)
        indexes-key (nth key-list 1)
        reverse-key (nth key-list 5)
        new-id-keys (subvec key-list 6)
        marker (Load/newLoadMarker)]
    (loader/put-value {} util/test-keygen key (util/with-sec-ids :old old-ids) nil)
    (util/add-entry :finish-replace marker)
    (is (= 1 (car/wcar {}
               (car/lua sec-index/finish-load-script key-list
                        {:load-marker (car/raw (Load/loadMarkerBytes marker))
                         :v (car/raw (EntryEnvelope/writeEnvelope (util/with-sec-ids :new new-ids)))
                         :ttl-ms -1
                         :validation-epoch 0}))))
    (is (= {:entry :new
            :indexes (set new-id-keys)
            :reverse-count 502
            :old-last-exists 0}
           {:entry (util/get-entry :finish-replace)
            :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
            :reverse-count (car/wcar {} (car/hlen reverse-key))
            :old-last-exists (car/wcar {} (car/exists (keys/sec-index-id-key util/test-keygen (peek old-ids))))}))))

(deftest put-value-replaces-large-secondary-index-test
  (let [key (util/test-key :put-replace)
        old-ids (mapv #(vector :old %) (range 501))
        new-ids (mapv #(vector :new %) (range 501))
        indexes-key (keys/sec-indexes-key util/test-keygen)
        reverse-key (keys/entry-sec-index-key util/test-keygen key)
        new-id-keys (mapv #(keys/sec-index-id-key util/test-keygen %) new-ids)]
    (loader/put-value {} util/test-keygen key (util/with-sec-ids :old old-ids) nil)
    (loader/put-value {} util/test-keygen key (util/with-sec-ids :new new-ids) nil)
    (is (= {:entry :new
            :indexes (set new-id-keys)
            :reverse-count 502
            :old-last-exists 0}
           {:entry (util/get-entry :put-replace)
            :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
            :reverse-count (car/wcar {} (car/hlen reverse-key))
            :old-last-exists (car/wcar {} (car/exists (keys/sec-index-id-key util/test-keygen (peek old-ids))))}))))

(deftest indexed-writes-find-active-match-in-final-batch-test
  (let [kg util/test-keygen
        k (util/test-key :inv-dir)
        marker (Load/newLoadMarker)
        marker-args {:load-marker (car/raw (Load/loadMarkerBytes marker)) :validation-epoch 5}]
    (doseq [id-count [1 501]]
      (testing (str "only the last of " id-count " candidate IDs matches")
        (util/wipe)
        (let [ids (vec (range id-count))
              key-list (sec-index/keys-param-for-sec-idx kg k ids)
              write-args {:v (car/raw (EntryEnvelope/writeEnvelope (util/with-sec-ids :new ids))) :ttl-ms -1}]
          ;; A larger active record makes the scripts probe the candidate IDs.
          (sec-index/start-domain-invalidation! [{} kg]
                                                (conj (mapv #(vector :other %) (range 550)) (peek ids))
                                                "large")
          (util/add-entry :inv-dir marker)
          (is (= [-2 marker]
                 [(car/wcar {} (car/lua sec-index/finish-load-script key-list (merge marker-args write-args)))
                  (util/get-entry :inv-dir)]))
          (is (= [-2 marker]
                 [(car/wcar {} (car/lua loader/abandon-load-w-sec-script key-list marker-args))
                  (util/get-entry :inv-dir)]))
          (loader/put-value {} kg k (c/with-sec-id :existing :unrelated) nil)
          (is (= [-2 :existing #{"__memento_entry__" (keys/sec-index-id-key kg :unrelated)}]
                 [(car/wcar {} (car/lua loader/put-value-w-sec-script key-list write-args))
                  (util/get-entry :inv-dir)
                  (util/key-set (car/wcar {} (car/hkeys (keys/entry-sec-index-key kg k))))])))))))

(deftest complete-load-registers-index-only-when-stored-test
  (let [kg util/test-keygen
        k (util/test-key :reg-check)
        key-list (sec-index/keys-param-for-sec-idx kg k [:tag])
        epochs-key (nth key-list 3)
        active-key (nth key-list 4)
        id-key (nth key-list 6)
        invalidation (keys/active-invalidation-key kg "reg-check")
        marker (Load/newLoadMarker)
        base-values {:load-marker (car/raw (Load/loadMarkerBytes marker))
                     :v (car/raw (EntryEnvelope/writeEnvelope (c/with-sec-id :val :tag)))
                     :ttl-ms -1
                     :validation-epoch 5}]
    (are [setup expected-ret expected-indexes]
      (let [indexes (ConcurrentHashMap.)]
        (util/wipe)
        (setup)
        (with-redefs [sec-index/all-indexes indexes]
          (= [expected-ret expected-indexes]
             [(loader/complete-load {} key-list base-values)
              (.size indexes)])))
      ;; 0: marker mismatch
      (fn []) 0 0
      ;; -1: stale secondary-ID epoch
      (fn []
        (util/add-entry :reg-check marker)
        (car/wcar {} (car/hset epochs-key id-key 6)))
      -1 0
      ;; -2: active invalidation
      (fn []
        (util/add-entry :reg-check marker)
        (car/wcar {}
          (car/sadd active-key invalidation)
          (car/hset invalidation id-key 1)))
      -2 0
      ;; 1: stored
      (fn []
        (util/add-entry :reg-check marker))
      1 1)))
