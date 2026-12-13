(ns memento.redis.sec-index-cleanup-test
  (:require [clojure.test :refer :all]
            [memento.core :as m]
            [memento.redis.keys :as keys]
            [memento.redis.sec-index :as sec-idx]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car]
            [memento.redis.loader :as loader]
            [memento.redis.poll.daemon :as daemon])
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
