(ns memento.redis.sec-index-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :as m]
            [memento.redis :as mr]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.poll.daemon :as daemon]
            [memento.redis.sec-index :as sec-idx]
            [memento.redis.test-util :as util]
            [memento.redis.cache-test :as cache-test]
            [taoensso.carmine :as car])
  (:import (java.util.concurrent ConcurrentHashMap)
           (memento.base Segment)
           (memento.redis.poll Loader)))

(use-fixtures :each util/fixture-wipe)

(def add-to-index-script
  "redis.call('hset', _:reverse, '__memento_entry__', _:k)\nredis.call('hset', _:reverse, _:id-key, 1)\nredis.call('sadd', _:id-key, _:reverse)\nredis.call('sadd', _:indexes, _:id-key)")

(defn add-to-index
  "Add a key to sec index. indexes-key is the main key that keeps all the
  secondary index keys, id-key is secondary index set. It assumes that it's done inside carw"
  [indexes-key id-key k]
  (car/lua add-to-index-script
           {:k k
            :reverse (keys/entry-sec-index-key util/test-keygen k)
            :id-key id-key
            :indexes indexes-key}
           {}))

(deftest add-to-index-test
  (let [k "MY_KEY"
        id-key (keys/sec-index-id-key util/test-keygen "B")
        indexes-key (keys/sec-indexes-key util/test-keygen)]
    (with-redefs [daemon/sec-index-interval 100000000000000]
      (car/wcar {} (add-to-index indexes-key id-key k))
      (is (= nil (car/wcar {} (car/get k))))
      (is (= [id-key] (util/key-vec (car/wcar {} (car/smembers indexes-key)))))
      (is (= [(keys/entry-sec-index-key util/test-keygen k)]
             (util/key-vec (car/wcar {} (car/smembers id-key))))))))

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

(deftest slow-multi-domain-start-does-not-return-expired-leases-test
  (let [kg-a (keys/default-keys-generator "LEASE-A" "LEASE-SA" :stringify)
        kg-b (keys/default-keys-generator "LEASE-B" "LEASE-SB" :stringify)
        domains (doto (ConcurrentHashMap.)
                  (.put (sec-idx/domain-key {} kg-a) {:conn {} :keygen kg-a :sources []})
                  (.put (sec-idx/domain-key {} kg-b) {:conn {} :keygen kg-b :sources []}))
        started (atom [])
        original-start sec-idx/start-domain-invalidation!]
    (with-redefs [sec-idx/all-domains domains
                  sec-idx/active-invalidations (atom {})
                  sec-idx/active-invalidation-fade-ms 50
                  sec-idx/start-domain-invalidation!
                  (fn [domain ids token]
                    (original-start domain ids token)
                    (swap! started conj [domain token])
                    (when (= 2 (count @started))
                      (Thread/sleep 100)))]
      (is (thrown-with-msg? IllegalStateException
                            #"lease expired while starting"
                            (sec-idx/start-invalidation! [:lease 1]))))))

(deftest failed-domain-registration-rolls-back-active-invalidations-test
  (let [kg util/test-keygen
        existing-kg (keys/default-keys-generator "EXISTING" "EXISTING-SEC" :stringify)
        existing-domain [{} existing-kg]
        existing-key (sec-idx/domain-key {} existing-kg)
        existing-entry {:conn {} :keygen existing-kg :sources []}
        initial (array-map "first" {:ids [:a] :domains {existing-key existing-domain}}
                           "second" {:ids [:b] :domains {existing-key existing-domain}})
        domains (doto (ConcurrentHashMap.) (.put existing-key existing-entry))
        active (atom initial)
        refresh @#'sec-idx/refresh-domain-invalidation!]
    (with-redefs-fn {#'sec-idx/all-domains domains
                     #'sec-idx/active-invalidations active
                     #'sec-idx/refresh-domain-invalidation!
                     (fn [domain token]
                       (if (= "second" token)
                         (throw (ex-info "refresh failed" {}))
                         (refresh domain token)))}
      (fn []
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"refresh failed"
                              (sec-idx/register-domain! {} kg)))
        (is (= [initial {existing-key existing-entry} [0 0]]
               [@active (into {} domains)
                (car/wcar {}
                  (car/scard (keys/active-invalidation-records-key kg))
                  (car/exists (keys/active-invalidation-key kg "first")
                              (keys/active-invalidation-key kg "second")))]))))))

(deftest invalidation-domain-is-shared-across-cache-names-test
  (let [domain [{} util/test-keygen]
        sec-id [:user 1]
        id-key (keys/sec-index-id-key util/test-keygen sec-id)
         active-key (keys/active-invalidation-records-key util/test-keygen)
        token "shared"
        invalidation-key (keys/active-invalidation-key util/test-keygen token)]
    (sec-idx/start-domain-invalidation! domain [sec-id] token)
    (is (= [id-key] (util/key-vec (car/wcar {} (car/hkeys invalidation-key)))))
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token false)
    (is (= [0 0]
           (car/wcar {}
             (car/exists active-key)
             (car/exists invalidation-key))))))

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
    (is (= [nil "surviving" "replacement"]
           (car/wcar {}
             (car/get deleted-entry)
             (car/get surviving-entry)
             (car/get replacement-entry))))
    (is (= [0 1 1]
           (car/wcar {}
             (car/exists deleted-reverse)
             (car/exists surviving-reverse)
             (car/exists replacement-reverse))))
    (is (= #{surviving-reverse}
           (util/key-set (car/wcar {} (car/smembers surviving-key)))))
    (is (= #{surviving-key replacement-key}
           (util/key-set (car/wcar {} (car/smembers indexes-key)))))
    (is (every? zero?
                (car/wcar {}
                  (doseq [index-key invalidated-keys]
                    (car/exists index-key)))))))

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

(deftest removed-expired-keys-test
  (let [n 1000
        l (ConcurrentHashMap.)
        ;; Use a generous TTL so the populate step doesn't race with expiry;
        ;; we'll simulate expiry deterministically by DEL'ing the value keys.
        loader (Loader. util/test-keygen nil nil [60 :s] nil nil false l loader/support)
        segment (Segment. #(-> %
                                (m/with-sec-id [:y %])
                                (m/with-sec-id [:t (str "W" %)]))
                          #(str "T" %)
                          "IDDD"
                          {})
        entry-key #(util/test-key (str "T" %))
        reverse-key #(keys/entry-sec-index-key util/test-keygen (entry-key %))
        index-key1 #(keys/sec-index-id-key util/test-keygen [:y %])
        index-key2 #(keys/sec-index-id-key util/test-keygen [:t (str "W" %)])
        indexes-key (keys/sec-indexes-key util/test-keygen)]
    (with-redefs [daemon/sec-index-interval 100000000000000]
      (doseq [x (range n)]
        (.get loader {} segment (list x) (entry-key x)))
      (is (= {:indexes (into #{} (concat (map index-key1 (range n))
                                          (map index-key2 (range n))))
              :index-key1-members (set (map reverse-key (range n)))
              :index-key2-members (set (map reverse-key (range n)))}
             {:indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
              :index-key1-members (util/key-set (mapcat #(car/wcar {} (car/smembers (index-key1 %))) (range n)))
              :index-key2-members (util/key-set (mapcat #(car/wcar {} (car/smembers (index-key2 %))) (range n)))}))
      ;; Simulate expiry of all value keys; sec-index sets still hold the
      ;; (now-dangling) references. removed-expired-keys samples 20 per call
      ;; and recurses only when >20% expired, so loop until the master is empty.
      (doseq [x (range n)]
        (car/wcar {} (car/del (entry-key x))))
      (loop [guard 1000]
        (when (and (pos? guard)
                   (pos? (car/wcar {} (car/scard indexes-key))))
           (sec-idx/removed-expired-keys {} indexes-key)
           (recur (dec guard))))
      (is (= #{} (into #{} (car/wcar {} (car/smembers indexes-key))))))))

(deftest expired-entry-cleanup-removes-all-memberships-test
  (let [indexes-key (keys/sec-indexes-key util/test-keygen)
        index-a (keys/sec-index-id-key util/test-keygen :a)
        index-b (keys/sec-index-id-key util/test-keygen :b)
        missing-index (keys/sec-index-id-key util/test-keygen :missing)
        expired-entry (util/test-key :expired)
        live-entry (util/test-key :live)
        expired-reverse (keys/entry-sec-index-key util/test-keygen expired-entry)
        live-reverse (keys/entry-sec-index-key util/test-keygen live-entry)
        missing-reverse (keys/entry-sec-index-key util/test-keygen :missing)]
    (car/wcar {}
      (car/set live-entry "live")
      (car/hset expired-reverse "__memento_entry__" expired-entry)
      (car/hset expired-reverse index-a 1)
      (car/hset expired-reverse index-b 1)
      (car/hset live-reverse "__memento_entry__" live-entry)
      (car/hset live-reverse index-b 1)
      (car/sadd index-a expired-reverse missing-reverse)
      (car/sadd index-b expired-reverse live-reverse)
      (car/sadd indexes-key index-a index-b missing-index))
    (sec-idx/removed-expired-keys {} indexes-key)
    (is (= ["live" 0 1]
           (car/wcar {}
             (car/get live-entry)
             (car/exists expired-reverse)
             (car/exists live-reverse))))
    (is (= #{live-reverse}
           (util/key-set (car/wcar {} (car/smembers index-b)))))
    (is (= #{index-b}
           (util/key-set (car/wcar {} (car/smembers indexes-key)))))))

(deftest expired-entry-cleanup-batches-test
  (doseq [expired-count [0 1 1001]]
    (testing (str expired-count " expired entries")
      (util/wipe)
      (let [indexes-key (keys/sec-indexes-key util/test-keygen)
            index-a (keys/sec-index-id-key util/test-keygen :a)
            index-b (keys/sec-index-id-key util/test-keygen :b)
            unsampled-index (keys/sec-index-id-key util/test-keygen :unsampled)
            entries (mapv #(util/test-key [expired-count %]) (range 1001))
            reverses (mapv #(keys/entry-sec-index-key util/test-keygen %) entries)
            alias-reverse (keys/entry-sec-index-key util/test-keygen :alias)]
        (car/wcar {}
          (doseq [[i entry reverse] (map vector (range) entries reverses)]
            (when (>= i expired-count)
              (car/set entry "live"))
            (car/hset reverse "__memento_entry__" entry
                      index-a 1 index-b 1 unsampled-index 1)
            (car/sadd index-a reverse)
            (car/sadd index-b reverse)
            (car/sadd unsampled-index reverse))
          ;; A second reverse for the same entry must share its existence check.
          (car/hset alias-reverse "__memento_entry__" (first entries) index-a 1)
          (car/sadd index-a alias-reverse)
          ;; The third index is deliberately outside the sampled master set.
          (car/sadd indexes-key index-a index-b))
        (is (= [2003 (+ (* 2 expired-count) (if (pos? expired-count) 1 0))]
               (car/wcar {}
                 (car/lua sec-idx/clean-up-script {:indexes indexes-key}
                          {:sampleindexes 2 :sampleentries 2000}))))
        (let [live-reverses (set (drop expired-count reverses))]
          (is (= (cond-> live-reverses (zero? expired-count) (conj alias-reverse))
                 (util/key-set (car/wcar {} (car/smembers index-a)))))
          (is (= live-reverses (util/key-set (car/wcar {} (car/smembers index-b)))))
          (is (= live-reverses (util/key-set (car/wcar {} (car/smembers unsampled-index)))))
          (is (= (if (= expired-count 1001) #{} #{index-a index-b})
                 (util/key-set (car/wcar {} (car/smembers indexes-key))))))
        (is (= (- 1001 expired-count)
               (car/wcar {} (apply car/exists reverses))))
        (is (= (if (zero? expired-count) 1 0)
               (car/wcar {} (car/exists alias-reverse))))))))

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
  (let [f (m/memo inc cache-test/inf)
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
                :last-epoch (car/wcar {} (car/hget epochs-key (peek id-keys)))}))))
    (testing "partial finalize keeps invalidation active until last field is removed"
      (sec-idx/start-domain-invalidation! domain [:p1 :p2] "partial")
      (sec-idx/finalize-domain-invalidation! domain [:p1] "partial" true)
      (is (= {:remaining-fields [(keys/sec-index-id-key kg :p2)]
              :active #{(keys/active-invalidation-key kg "partial")}}
             {:remaining-fields (util/key-vec (car/wcar {} (car/hkeys (keys/active-invalidation-key kg "partial"))))
              :active (util/key-set (car/wcar {} (car/smembers active-key)))}))
      (sec-idx/finalize-domain-invalidation! domain [:p2] "partial" true)
      (is (= [0 #{}]
             [(car/wcar {} (car/exists (keys/active-invalidation-key kg "partial")))
              (util/key-set (car/wcar {} (car/smembers active-key)))])))))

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

(deftest expired-entry-cleanup-binary-split-patterns-test
  (let [kg util/test-keygen
        indexes-key (keys/sec-indexes-key kg)
        index-a (keys/sec-index-id-key kg :split)]
    (are [n expired-pred]
      (do
        (util/wipe)
        (let [entries (mapv #(util/test-key [:split %]) (range n))
              reverses (mapv #(keys/entry-sec-index-key kg %) entries)
              expected-expired (count (filter expired-pred (range n)))]
          (car/wcar {}
            (doseq [[i entry rev] (map vector (range) entries reverses)]
              (when-not (expired-pred i)
                (car/set entry "live"))
              (car/hset rev "__memento_entry__" entry index-a 1)
              (car/sadd index-a rev))
            (car/sadd indexes-key index-a))
          (let [res (car/wcar {} (car/lua sec-idx/clean-up-script
                                          {:indexes indexes-key}
                                          {:sampleindexes 1 :sampleentries n}))
                expected-live (set (keep-indexed #(when-not (expired-pred %1) %2) reverses))]
            (= {:counts [n expected-expired]
                :live-members expected-live
                :live-reverses (- n expected-expired)}
               {:counts res
                :live-members (util/key-set (car/wcar {} (car/smembers index-a)))
                :live-reverses (car/wcar {} (apply car/exists reverses))}))))
      30 (constantly false)
      30 #(= % 0)
      30 #(= % 29)
      30 even?
      30 (constantly true)
      505 #(zero? (mod % 100)))))

(deftest canonical-secondary-id-invalidation-lockout-and-epoch-test
  (testing "memo-clear-sec-id! matches Clojure-equal secondary IDs"
    (let [source (atom :v1)
          f (m/memo (fn [_]
                      (m/with-sec-id @source
                                     (with-meta
                                       (array-map :a (int 1)
                                                  :b (sorted-set :y :x)
                                                  :c (list 1.0M -0.0))
                                       {:m 1})))
                    {mc/id ::canonical-clear}
                    cache-test/inf)]
      (is (= :v1 (f :k)))
      (reset! source :v2)
      (m/memo-clear-sec-id! (hash-map :c [1M 0.0] :b #{:x :y} :a (long 1)))
      (is (= :v2 (f :k)))))

  (testing "with-invalidation lockout matches Clojure-equal secondary IDs"
    (let [source (atom :before)
          f (m/memo (fn [_]
                      (m/with-sec-id @source (array-map :a 1 :b 2)))
                    {mc/id ::canonical-lockout}
                    cache-test/inf)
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

  (testing "in-flight epoch rejection matches Clojure-equal secondary IDs"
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
                    cache-test/inf)
          load-fut (future (f :k))]
      (is (true? (deref started 2000 :timeout)))
      (m/memo-clear-sec-id! (array-map :b 2 :a 1))
      (deliver release true)
      (is (= [2 2] [(deref load-fut 3000 :timeout) @calls])))))

(deftest conn-target-normalization-test
  (let [pool-a (car/connection-pool {})
        pool-b (car/connection-pool {})
        sentinel (Object.)]
    (try
      (are [expected conn]
        (= expected (sec-idx/conn-target conn))
        {:host "127.0.0.1" :port 6379 :db 0} {}
        {:host "127.0.0.1" :port 6379 :db 0} {:pool pool-a}
        {:host "127.0.0.1" :port 6379 :db 0} {:pool pool-b :spec {:host "127.0.0.1" :port 6379 :db 0}}
        {:host "127.0.0.1" :port 6379 :db 0} {:pool :none :spec {:uri "redis://user:pw@127.0.0.1:6379/0"
                                                                  :read-timeout-ms 1000
                                                                  :conn-timeout-ms 2000
                                                                  :instrument {:on-conn-open identity}}}
        {:host "redis.example.com" :port 6380 :db 3} {:pool pool-a :spec {:uri "rediss://u:p1@REDIS.EXAMPLE.COM:6380/3"}}
        {:host "redis.example.com" :port 6380 :db 3} {:pool pool-b :spec {:host "redis.example.com" :port 6380 :db 3 :password "p2"}}
        {:host "127.0.0.1" :port 6379 :db 1 :master "alpha"} {:pool pool-a :spec {:master "alpha" :db 1}}
        sentinel sentinel)
      (is (not= (sec-idx/conn-target {:spec {:db 0}})
                (sec-idx/conn-target {:spec {:db 1}})))
      (is (not= (sec-idx/conn-target {:spec {:master "alpha"}})
                (sec-idx/conn-target {:spec {:master "beta"}})))
      (finally
        (.close pool-a)
        (.close pool-b)))))

(deftest replacing-closed-pool-updates-invalidation-and-cleanup-test
  (let [domains (ConcurrentHashMap.)
        indexes (ConcurrentHashMap.)
        active (atom {})
        pool-1 (car/connection-pool {})
        pool-2 (car/connection-pool {})
        pool-3 (car/connection-pool {})
        pool-4 (car/connection-pool {})
        conn-atom (atom {:pool pool-1})
        source (atom :v1)]
    (with-redefs [sec-idx/all-domains domains
                  sec-idx/all-indexes indexes
                  sec-idx/active-invalidations active]
      (try
        (let [f (m/memo (fn [_] (m/with-sec-id @source [:pool-swap 1]))
                        {mc/id ::pool-swap}
                        (assoc cache-test/inf mr/conn conn-atom))]
          (testing "initial load registers one domain and one index"
            (is (= {:val :v1 :domains 1 :indexes 1}
                   {:val (f :k)
                    :domains (.size domains)
                    :indexes (.size indexes)})))

          (testing "replacing and closing a pool works even before the next cache call"
            (reset! conn-atom {:pool pool-2})
            (.close pool-1)
            (reset! source :v2)
            (m/memo-clear-sec-id! [:pool-swap 1])
            (is (= {:val :v2 :domains 1 :indexes 1}
                   {:val (f :k)
                    :domains (.size domains)
                    :indexes (.size indexes)})))

          (testing "replacing and closing a pool mid-invalidation updates refresh and finalize"
            (let [entered (promise)
                  swapped (promise)
                  inv-fut (future
                            (m/with-invalidation [[:pool-swap 1]]
                              (deliver entered true)
                              @swapped
                              (sec-idx/refresh-active-invalidations!)
                              (reset! source :v3)))]
              (is (true? (deref entered 2000 :timeout)))
              (reset! conn-atom {:pool pool-3})
              (.close pool-2)
              (deliver swapped true)
              (is (= :v3 (deref inv-fut 2000 :timeout)))
              (is (= :v3 (f :k)))))

          (testing "secondary-index maintenance uses the replacement pool cleanly"
            (reset! conn-atom {:pool pool-4})
            (.close pool-3)
            (is (nil? (sec-idx/maintenance-step indexes)))
            (is (= {:domains 1 :indexes 1}
                   {:domains (.size domains)
                    :indexes (.size indexes)}))))
        (finally
          (.close pool-1)
          (.close pool-2)
          (.close pool-3)
          (.close pool-4))))))

(deftest retire-conn-test
  (let [domains (ConcurrentHashMap.)
        indexes (ConcurrentHashMap.)
        active (atom {})
        live-pool (car/connection-pool {})
        retired-pool (car/connection-pool {})
        kg-alt (keys/default-keys-generator "ALT-RET" "ALTS-RET" :stringify)
        live-conn {:pool live-pool :spec {:db 0}}
        retired-conn {:pool retired-pool :spec {:db 1}}]
    (with-redefs [sec-idx/all-domains domains
                  sec-idx/all-indexes indexes
                  sec-idx/active-invalidations active]
      (try
        (let [live-source (atom :live-1)
              live-f (m/memo (fn [_] (m/with-sec-id @live-source [:ret 1]))
                             {mc/id ::retire-live}
                             (assoc cache-test/inf mr/conn live-conn))
              retired-f-1 (m/memo (fn [_] (m/with-sec-id :r1 [:ret 1]))
                                  {mc/id ::retire-1}
                                  (assoc cache-test/inf mr/conn retired-conn))
              retired-f-2 (m/memo (fn [_] (m/with-sec-id :r2 [:ret 1]))
                                  {mc/id ::retire-2}
                                  (assoc cache-test/inf mr/conn retired-conn mr/keygen kg-alt))]
          (is (= [:live-1 :r1 :r2 3 3]
                 [(live-f :k) (retired-f-1 :k) (retired-f-2 :k)
                  (.size domains) (.size indexes)]))

          (testing "unretired closed pool on another DB still fails invalidation"
            (.close retired-pool)
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Carmine connection error"
                                  (m/memo-clear-sec-id! [:ret 1]))))

          (testing "retire-conn! removes all keygens for that connection and unblocks other invalidations"
            (reset! live-source :live-2)
            (is (= {:retired? true
                    :second-retire? false
                    :domains 1
                    :indexes 1}
                   {:retired? (mr/retire-conn! retired-conn)
                    :second-retire? (mr/retire-conn! retired-conn)
                    :domains (.size domains)
                    :indexes (.size indexes)}))
            (m/memo-clear-sec-id! [:ret 1])
            (is (= :live-2 (live-f :k)))
            (is (nil? (sec-idx/maintenance-step indexes))))

          (testing "retire-conn! works with memoized fn, RedisCache, IDeref, and 0-arg fn, and re-registers on reuse"
            (are [retire-target]
              (do
                (live-f :k)
                (let [before (.size domains)
                      retired? (mr/retire-conn! retire-target)
                      after (.size domains)]
                  (live-f :k)
                  (= [1 true 0 1] [before retired? after (.size domains)])))
              live-f
              (m/active-cache live-f)
              (atom live-conn)
              (constantly live-conn)))

          (testing "retiring a connection during an active invalidation lets remaining domains finalize cleanly"
            (let [extra-pool (car/connection-pool {})
                  extra-conn {:pool extra-pool :spec {:db 2}}]
              (try
                (sec-idx/register-domain! extra-conn util/test-keygen)
                (let [finish! (m/start-invalidation! [:ret 1])]
                  (.close extra-pool)
                  (is (true? (mr/retire-conn! extra-conn)))
                  (is (nil? (sec-idx/refresh-active-invalidations!)))
                  (reset! live-source :live-3)
                  (finish! true)
                  (is (= :live-3 (live-f :k))))
                (finally
                  (.close extra-pool))))))
        (finally
          (.close live-pool)
          (.close retired-pool)
          (mr/nuke!! {:spec {:db 1}} util/test-keygen)
          (mr/nuke!! {:spec {:db 1}} kg-alt)
          (mr/nuke!! {:spec {:db 2}} util/test-keygen))))))
