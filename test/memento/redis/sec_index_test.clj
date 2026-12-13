(ns memento.redis.sec-index-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :as m]
            [memento.redis.keys :as keys]
            [memento.redis.sec-index :as sec-idx]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car]
            [memento.redis.loader :as loader]
            [memento.redis.poll.daemon :as daemon])
  (:import (java.util.concurrent ConcurrentHashMap)))

(use-fixtures :each util/fixture-wipe)

(deftest secondary-invalidation-lifecycle-test
  (let [domain [{} util/test-keygen]
        sec-id [:user 1]
        id-key (keys/sec-index-id-key util/test-keygen sec-id)
        epoch-key (keys/epoch-key util/test-keygen)
        sec-id-epochs-key (keys/sec-id-epochs-key util/test-keygen)
         active-key (keys/active-invalidation-records-key util/test-keygen)
        token-a "A"
        token-b "B"
        invalidation-a (keys/active-invalidation-key util/test-keygen token-a)
        invalidation-b (keys/active-invalidation-key util/test-keygen token-b)]
    (sec-idx/start-domain-invalidation! domain [sec-id] token-a)
    (let [[ep id-ep active inv-flag]
          (car/wcar {}
            (car/get epoch-key)
            (car/hget sec-id-epochs-key id-key)
            (car/smembers active-key)
            (car/hget invalidation-a id-key))]
      (is (= ["1" "1" [invalidation-a] "1"]
             [ep id-ep (util/key-vec active) inv-flag])))
    (sec-idx/start-domain-invalidation! domain [sec-id] token-b)
    (is (= #{invalidation-a invalidation-b}
           (util/key-set (car/wcar {} (car/smembers active-key)))))
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token-a false)
    (is (= [invalidation-b] (util/key-vec (car/wcar {} (car/smembers active-key)))))
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token-b false)
    (is (= ["4" "4" []]
           (car/wcar {}
             (car/get epoch-key)
             (car/hget sec-id-epochs-key id-key)
             (car/smembers active-key))))))

(deftest secondary-invalidation-epoch-history-is-bounded-test
  (let [kg util/test-keygen
        domain [{} kg]
        epochs-key (keys/sec-id-epochs-key kg)
        id-a (keys/sec-index-id-key kg :a)
        id-b (keys/sec-index-id-key kg :b)
        id-c (keys/sec-index-id-key kg :c)
        id-d (keys/sec-index-id-key kg :d)
        history #(util/key-map (car/wcar {} (car/hgetall epochs-key)))]
    (with-redefs [sec-idx/sec-id-epoch-limit 2]
      (sec-idx/start-domain-invalidation! domain [:a :b] "a")
      (sec-idx/start-domain-invalidation! domain [:c] "c")
      (sec-idx/start-domain-invalidation! domain [:d] "d")
      (is (= {epochs-key "1", id-c "2", id-d "3"} (history)))
      (sec-idx/finalize-domain-invalidation! domain [:a :b] "a" false)
      (is (= {epochs-key "3", id-a "4", id-b "4"} (history)))
      (sec-idx/start-domain-invalidation! domain [:a :b :c] "oversized")
      (is (= [{epochs-key "5"} #{id-a id-b id-c}]
             [(history)
              (util/key-set (car/wcar {} (car/hkeys (keys/active-invalidation-key kg "oversized"))))]))
      (sec-idx/finalize-domain-invalidation! domain [:a :b :c] "oversized" true)
      (is (= {epochs-key "6"} (history))))))

(deftest finalize-invalidation-deletes-indexed-entry-test
  (let [domain [{} util/test-keygen]
        sec-id [:user 1]
        token "delete"
        entry-key (util/test-key :delete)
        reverse-key (keys/entry-sec-index-key util/test-keygen entry-key)
        id-key (keys/sec-index-id-key util/test-keygen sec-id)
        indexes-key (keys/sec-indexes-key util/test-keygen)
         active-key (keys/active-invalidation-records-key util/test-keygen)]
    (car/wcar {}
      (car/set entry-key "value")
      (car/hset reverse-key "__memento_entry__" entry-key)
      (car/hset reverse-key id-key 1)
      (car/sadd id-key reverse-key)
      (car/sadd indexes-key id-key))
    (sec-idx/start-domain-invalidation! domain [sec-id] token)
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token true)
    (is (= [0 0 0 0 0]
           (car/wcar {}
             (car/exists entry-key)
             (car/exists reverse-key)
             (car/exists id-key)
              (car/exists indexes-key)
              (car/exists active-key))))))

(deftest finalize-invalidation-batches-overlapping-index-cleanup-test
  (let [domain [{} util/test-keygen]
        invalidated-ids [:invalid-a :invalid-b]
        invalidated-keys (mapv #(keys/sec-index-id-key util/test-keygen %) invalidated-ids)
        surviving-key (keys/sec-index-id-key util/test-keygen :surviving)
        replacement-key (keys/sec-index-id-key util/test-keygen :replacement)
        deleted-entry (util/test-key :deleted)
        surviving-entry (util/test-key :surviving)
        replacement-entry (util/test-key :replacement)
        deleted-reverse (keys/entry-sec-index-key util/test-keygen deleted-entry)
        surviving-reverse (keys/entry-sec-index-key util/test-keygen surviving-entry)
        replacement-reverse (keys/entry-sec-index-key util/test-keygen replacement-entry)
        indexes-key (keys/sec-indexes-key util/test-keygen)
        token "batch"]
    (car/wcar {}
      (car/set deleted-entry "deleted")
      (car/set surviving-entry "surviving")
      (car/set replacement-entry "replacement")
      (car/hset deleted-reverse "__memento_entry__" deleted-entry)
      (car/hset surviving-reverse "__memento_entry__" surviving-entry)
      (car/hset replacement-reverse "__memento_entry__" replacement-entry)
      (doseq [index-key (conj invalidated-keys surviving-key)]
        (car/hset deleted-reverse index-key 1)
        (car/sadd index-key deleted-reverse)
        (car/sadd indexes-key index-key))
      (car/hset surviving-reverse surviving-key 1)
      (car/sadd surviving-key surviving-reverse)
      (car/hset replacement-reverse replacement-key 1)
      (car/sadd replacement-key replacement-reverse)
      ;; Simulate an obsolete membership left by an older writer.
      (car/sadd (first invalidated-keys) replacement-reverse)
      (car/sadd indexes-key replacement-key))
    (sec-idx/start-domain-invalidation! domain invalidated-ids token)
    (sec-idx/finalize-domain-invalidation! domain invalidated-ids token true)
    (is (= {:entries [nil "surviving" "replacement"]
            :reverse-keys [0 1 1]
            :surviving-members #{surviving-reverse}
            :remaining-indexes #{surviving-key replacement-key}
            :invalidated-indexes [0 0]}
           {:entries (car/wcar {} (car/mget deleted-entry surviving-entry replacement-entry))
            :reverse-keys (car/wcar {}
                            (doseq [key [deleted-reverse surviving-reverse replacement-reverse]]
                              (car/exists key)))
            :surviving-members (util/key-set (car/wcar {} (car/smembers surviving-key)))
            :remaining-indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
            :invalidated-indexes (car/wcar {}
                                   (doseq [key invalidated-keys] (car/exists key)))}))))

(deftest daemon-maintenance-jobs-are-isolated-test
  (let [events (atom [])]
    (with-redefs [sec-idx/active-invalidation-refresh-ms 0
                  daemon/big-maint-interval 0
                  daemon/sec-index-interval 0
                  daemon/warn-maintenance (fn [& _])
                  sec-idx/refresh-active-invalidations!
                  (fn [] (swap! events conj :refresh) (throw (ex-info "down" {})))
                  loader/maintenance-step
                  (fn [_ _] (swap! events conj :loads))
                  sec-idx/maintenance-step
                  (fn [_] (swap! events conj :indexes))]
      (when-let [task (:sec-index-task (daemon/perform-step {}))]
        (is (not= ::timeout (deref task 3000 ::timeout)))))
    (let [events @events
          refresh-index (.indexOf events :refresh)
          loads-index (.indexOf events :loads)
          indexes-index (.indexOf events :indexes)]
      (is (<= 0 refresh-index))
      (is (< refresh-index loads-index))
      (is (< refresh-index indexes-index)))))

(deftest empty-ids-invalidation-is-noop-test
  (let [kg util/test-keygen
        domain [{} kg]
        domains (doto (ConcurrentHashMap.)
                  (.put (sec-idx/domain-key {} kg) {:conn {} :keygen kg :sources []}))
        active (atom {})]
    (with-redefs [sec-idx/all-domains domains
                  sec-idx/active-invalidations active]
      (let [state-vec (sec-idx/start-invalidation! [])
            state-nil (sec-idx/start-invalidation! nil)
            domain-epoch (sec-idx/start-domain-invalidation! domain [] "empty-token")]
        (sec-idx/finalize-invalidation! state-vec true)
        (sec-idx/finalize-invalidation! state-nil false)
        (is (= {:state-vec nil
                :state-nil nil
                :domain-epoch 0
                :active {}
                :redis [0 0 0]}
               {:state-vec state-vec
                :state-nil state-nil
                :domain-epoch domain-epoch
                :active @active
                :redis (car/wcar {}
                         (car/exists (keys/epoch-key kg))
                         (car/scard (keys/active-invalidation-records-key kg))
                         (car/exists (keys/active-invalidation-key kg "empty-token")))}))))))

(deftest put-test
  (let [f (m/memo inc util/cache-conf)
        id-key (keys/sec-index-id-key util/test-keygen [:test-tag 55])
        indexes-key (keys/sec-indexes-key util/test-keygen)]
    (with-redefs [daemon/sec-index-interval 100000000000000]
      (m/memo-add! f {[1] (m/with-sec-id 100 [:test-tag 55])})
      (is (= {[1] 100} (m/as-map f)))
      (is (= 100 (util/get-entry* f [1])))
      (is (= [id-key] (util/key-vec (car/wcar {} (car/smembers indexes-key)))))
      (is (= 1 (car/wcar {} (car/exists id-key)))))))

(deftest large-and-duplicate-invalidation-batching-test
  (let [kg util/test-keygen
        domain [{} kg]
        epochs-key (keys/sec-id-epochs-key kg)
        active-key (keys/active-invalidation-records-key kg)
        indexes-key (keys/sec-indexes-key kg)
        ids (vec (range 505))
        dup-ids (into ids (take 10 ids))
        id-keys (mapv #(keys/sec-index-id-key kg %) ids)
        token "large-batch"
        invalidation-key (keys/active-invalidation-key kg token)
        entry-key (util/test-key :large-inv)
        reverse-key (keys/entry-sec-index-key kg entry-key)]
    (loader/put-value {} kg entry-key (m/with-sec-id :v 504) nil)
    (testing "batched HSET on start, batched overflow rewrite, and batched HDEL on finalize"
      (with-redefs [sec-idx/sec-id-epoch-limit 600]
        ;; Pre-populate 150 unrelated fields so adding 505 IDs triggers overflow rewrite with cutoff
        (car/wcar {}
          (apply car/hset epochs-key
                 (interleave (map #(keys/sec-index-id-key kg [:old %]) (range 150)) (repeat 0))))
        (sec-idx/start-domain-invalidation! domain dup-ids token)
        (is (= {:inv-len 505
                :epochs-len 506
                :cutoff "0"
                :last-epoch "1"
                :active #{invalidation-key}}
               {:inv-len (car/wcar {} (car/hlen invalidation-key))
                :epochs-len (car/wcar {} (car/hlen epochs-key))
                :cutoff (car/wcar {} (car/hget epochs-key epochs-key))
                :last-epoch (car/wcar {} (car/hget epochs-key (peek id-keys)))
                :active (util/key-set (car/wcar {} (car/smembers active-key)))}))
        (sec-idx/finalize-domain-invalidation! domain dup-ids token true)
        (is (= {:entry 0
                :reverse 0
                :indexes 0
                :inv-exists 0
                :active #{}
                :last-epoch "2"}
               {:entry (car/wcar {} (car/exists entry-key))
                :reverse (car/wcar {} (car/exists reverse-key))
                :indexes (car/wcar {} (car/scard indexes-key))
                :inv-exists (car/wcar {} (car/exists invalidation-key))
                :active (util/key-set (car/wcar {} (car/smembers active-key)))
                 :last-epoch (car/wcar {} (car/hget epochs-key (peek id-keys)))}))))))

(deftest partial-finalize-keeps-invalidation-active-until-last-id-test
  (let [kg util/test-keygen
        domain [{} kg]
        active-key (keys/active-invalidation-records-key kg)
        record (keys/active-invalidation-key kg "partial")]
    (sec-idx/start-domain-invalidation! domain [:p1 :p2] "partial")
    (sec-idx/finalize-domain-invalidation! domain [:p1] "partial" true)
    (is (= {:remaining-fields [(keys/sec-index-id-key kg :p2)] :active #{record}}
           {:remaining-fields (util/key-vec (car/wcar {} (car/hkeys record)))
            :active (util/key-set (car/wcar {} (car/smembers active-key)))}))
    (sec-idx/finalize-domain-invalidation! domain [:p2] "partial" true)
    (is (= [0 #{}]
           [(car/wcar {} (car/exists record))
            (util/key-set (car/wcar {} (car/smembers active-key)))]))))

(deftest large-index-replacement-and-invalidation-lifecycle-test
  (let [kg util/test-keygen
        domain [{} kg]
        k (util/test-key :replacement)
        other-k (util/test-key :other)
        reverse-key (keys/entry-sec-index-key kg k)
        other-reverse-key (keys/entry-sec-index-key kg other-k)
        indexes-key (keys/sec-indexes-key kg)
        removed (mapv #(vector :removed %) (range 501))
        added (mapv #(vector :added %) (range 501))
        new-ids (conj added :kept)
        id-keys (mapv #(keys/sec-index-id-key kg %) (concat removed new-ids))
        removed-key (keys/sec-index-id-key kg (peek removed))
        kept-key (keys/sec-index-id-key kg :kept)
        new-id-keys (set (drop (count removed) id-keys))]
    (loader/put-value {} kg other-k (m/with-sec-id :other (peek removed)) nil)
    (loader/put-value {} kg k (reduce m/with-sec-id :old (conj removed :kept)) nil)
    (loader/put-value {} kg k (reduce m/with-sec-id :new new-ids) nil)
    (is (= {:reverse (assoc (zipmap new-id-keys (repeat "1")) "__memento_entry__" k)
            :indexes (conj new-id-keys removed-key)
            :memberships (mapv #(cond
                                 (= removed-key %) #{other-reverse-key}
                                 (new-id-keys %) #{reverse-key}
                                 :else #{})
                               id-keys)}
           {:reverse (util/key-map (car/wcar {} (car/hgetall reverse-key)))
            :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
            :memberships (mapv util/key-set (car/wcar {} (doseq [id-key id-keys] (car/smembers id-key))))}))
    (sec-idx/start-domain-invalidation! domain removed "removed")
    (sec-idx/finalize-domain-invalidation! domain removed "removed" true)
    (is (= [:new nil] [(util/get-entry :replacement) (util/get-entry :other)]))
    (sec-idx/start-domain-invalidation! domain [(peek added)] "added")
    (sec-idx/finalize-domain-invalidation! domain [(peek added)] "added" true)
    (is (= [nil [0 0 0]]
           [(util/get-entry :replacement)
            (car/wcar {}
              (car/exists reverse-key)
              (car/exists kept-key)
              (car/scard indexes-key))]))))

(deftest canonical-secondary-id-clear-test
  (let [source (atom :v1)
        f (m/memo (fn [_]
                    (m/with-sec-id @source
                                   (with-meta
                                     (array-map :a (int 1)
                                                :b (sorted-set :y :x)
                                                :c (list 1.0M -0.0))
                                     {:m 1})))
                  {mc/id ::canonical-clear}
                  util/cache-conf)]
    (is (= :v1 (f :k)))
    (reset! source :v2)
    (m/memo-clear-sec-id! (hash-map :c [1M 0.0] :b #{:x :y} :a (long 1)))
    (is (= :v2 (f :k)))))

(deftest canonical-secondary-id-lockout-test
  (let [source (atom :before)
        f (m/memo (fn [_]
                    (m/with-sec-id @source (array-map :a 1 :b 2)))
                  {mc/id ::canonical-lockout}
                  util/cache-conf)
        entered (promise)
        release (promise)]
    (is (= :before (f :k)))
    (let [inv-fut (future
                    (m/with-invalidation [(array-map :b 2 :a 1)]
                      (deliver entered true)
                      @release
                      (reset! source :after)))
          _ (is (true? (deref entered 2000 :timeout)))
          read-fut (future (f :k))]
      (is (= :still-blocked (deref read-fut 150 :still-blocked)))
      (deliver release true)
      (is (= [:after :after]
             [(deref inv-fut 2000 :timeout)
              (deref read-fut 2000 :timeout)])))))

(deftest canonical-secondary-id-epoch-test
  (let [calls (atom 0)
        started (promise)
        release (promise)
        f (m/memo (fn [_]
                    (let [n (swap! calls inc)]
                      (when (= 1 n)
                        (deliver started true)
                        @release)
                      (m/with-sec-id n (array-map :a 1 :b 2))))
                  {mc/id ::canonical-epoch}
                  util/cache-conf)
        load-fut (future (f :k))]
    (is (true? (deref started 2000 :timeout)))
    (m/memo-clear-sec-id! (array-map :b 2 :a 1))
    (deliver release true)
    (is (= [2 2] [(deref load-fut 3000 :timeout) @calls]))))
