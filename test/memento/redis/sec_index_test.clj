(ns memento.redis.sec-index-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :as m]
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
      (is (= [id-key] (car/wcar {} (car/smembers indexes-key))))
      (is (= [(keys/entry-sec-index-key util/test-keygen k)]
             (car/wcar {} (car/smembers id-key)))))))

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
    (is (= ["1" "1" [invalidation-a] "1"]
           (car/wcar {}
             (car/get epoch-key)
             (car/hget sec-id-epochs-key id-key)
             (car/smembers active-key)
             (car/hget invalidation-a id-key))))
    (sec-idx/start-domain-invalidation! domain [sec-id] token-b)
    (is (= #{invalidation-a invalidation-b}
           (set (car/wcar {} (car/smembers active-key)))))
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token-a false)
    (is (= [invalidation-b] (car/wcar {} (car/smembers active-key))))
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token-b false)
    (is (= ["4" "4" []]
           (car/wcar {}
             (car/get epoch-key)
             (car/hget sec-id-epochs-key id-key)
             (car/smembers active-key))))))

(deftest slow-multi-domain-start-does-not-return-expired-leases-test
  (let [domain-a [{} (keys/default-keys-generator "LEASE-A" "LEASE-SA" :stringify)]
        domain-b [{} (keys/default-keys-generator "LEASE-B" "LEASE-SB" :stringify)]
        domains (doto (ConcurrentHashMap.)
                  (.put :a domain-a)
                  (.put :b domain-b))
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

(deftest invalidation-domain-is-shared-across-cache-names-test
  (let [domain [{} util/test-keygen]
        sec-id [:user 1]
        id-key (keys/sec-index-id-key util/test-keygen sec-id)
         active-key (keys/active-invalidation-records-key util/test-keygen)
        token "shared"
        invalidation-key (keys/active-invalidation-key util/test-keygen token)]
    (sec-idx/start-domain-invalidation! domain [sec-id] token)
    (is (= [id-key] (car/wcar {} (car/hkeys invalidation-key))))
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
           (set (car/wcar {} (car/smembers surviving-key)))))
    (is (= #{surviving-key replacement-key}
           (set (car/wcar {} (car/smembers indexes-key)))))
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
      (daemon/perform-step {}))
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
        loader (Loader. util/test-keygen nil nil [60 :s] [60 :s] nil false l loader/support)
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
              :index-key1-members (set (mapcat #(car/wcar {} (car/smembers (index-key1 %))) (range n)))
              :index-key2-members (set (mapcat #(car/wcar {} (car/smembers (index-key2 %))) (range n)))}
              {:indexes (into #{} (car/wcar {} (car/smembers indexes-key)))
               :index-key1-members (set (map reverse-key (range n)))
               :index-key2-members (set (map reverse-key (range n)))}))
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
           (set (car/wcar {} (car/smembers index-b)))))
    (is (= #{index-b}
           (set (car/wcar {} (car/smembers indexes-key)))))))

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
                 (set (car/wcar {} (car/smembers index-a)))))
          (is (= live-reverses (set (car/wcar {} (car/smembers index-b)))))
          (is (= live-reverses (set (car/wcar {} (car/smembers unsampled-index)))))
          (is (= (if (= expired-count 1001) #{} #{index-a index-b})
                 (set (car/wcar {} (car/smembers indexes-key))))))
        (is (= (- 1001 expired-count)
               (car/wcar {} (apply car/exists reverses))))
        (is (= (if (zero? expired-count) 1 0)
               (car/wcar {} (car/exists alias-reverse))))))))

(defn test-fn [x] x)

(m/memo test-fn cache-test/inf)

(deftest put-test
  (let [f (m/memo inc cache-test/inf)
        id-key (keys/sec-index-id-key util/test-keygen [:test-tag 55])
        indexes-key (keys/sec-indexes-key util/test-keygen)]
    (with-redefs [daemon/sec-index-interval 100000000000000]
      (m/memo-add! f {[1] (m/with-sec-id 100 [:test-tag 55])})
      (is (= {[1] 100} (util/unwrap-as-map (m/as-map f))))
      (is (= 100 (util/get-entry* f [1])))
      (is (= ['("MMRS-TEST" "i" [:test-tag 55])] (car/wcar {} (car/smembers indexes-key))))
      (is (= 1 (car/wcar {} (car/exists id-key)))))))
