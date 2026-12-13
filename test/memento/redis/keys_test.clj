(ns memento.redis.keys-test
  (:require [clojure.string :as str]
            [clojure.test :refer :all]
            [equibytes.core :as eb]
            [memento.config :as mc]
            [memento.core :as m]
            [memento.redis :as mr]
            [memento.redis.keys :as keys]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car]
            [taoensso.carmine.protocol :as p])
  (:import (io.airlift.compress.lz4 Lz4Decompressor)
           (java.io ByteArrayOutputStream)
           (java.nio ByteBuffer)
           (java.util Arrays Random)
           (memento.base Segment)
           (memento.redis.keys ByteKey)))

(use-fixtures :each util/fixture-wipe)

(deftest byte-key-equality-and-roundtrip-test
  (let [kg util/test-keygen
        seg (Segment. identity identity "my.ns/fn" {})
        k1 (keys/entry-key kg "c" seg [1 2])
        k2 (keys/entry-key kg "c" seg [1 2])
        k3 (keys/entry-key kg "c" seg [1 3])]
    (is (= {:is-byte-key? true
            :equal? true
            :same-hash? true
            :distinct? true
            :payload-roundtrip? true
            :wire-starts-with-bs-bin? true}
           {:is-byte-key? (instance? ByteKey k1)
            :equal? (= k1 k2)
            :same-hash? (= (.hashCode k1) (.hashCode k2))
            :distinct? (not= k1 k3)
            :payload-roundtrip? (= k1 (keys/payload->byte-key
                                        (Arrays/copyOfRange ^bytes (p/byte-str k1) 2 (alength ^bytes (p/byte-str k1)))))
            :wire-starts-with-bs-bin? (= [0 60 1] (vec (take 3 (p/byte-str k1))))}))))

(deftest keyscan-test
  (testing "Scanning function works"
    (util/with-kv "TEST:"
      (zipmap (range 1500) (range 1500))
      (car/wcar {}
        (let [ks (into [] (keys/by-pattern "TEST:*"))]
          (is (= [2 1000 500 true true]
                 [(count ks)
                  (count (first ks))
                  (count (second ks))
                  (every? #(str/starts-with? % "TEST:") (first ks))
                  (every? #(str/starts-with? % "TEST:") (second ks))])))))))

(deftest epoch-and-metadata-isolation-test
  (let [kg util/test-keygen
        cache-name ""
        segment (Segment. identity identity "e" {})
        entry-key (keys/entry-key kg cache-name segment [1])
        epoch-key (keys/epoch-key kg)
        sec-id-epochs-key (keys/sec-id-epochs-key kg)
        active-invalidation-records-key (keys/active-invalidation-records-key kg)
        active-invalidation-key (keys/active-invalidation-key kg "token")
        entry-sec-index-key (keys/entry-sec-index-key kg entry-key)
        meta-keys [epoch-key sec-id-epochs-key active-invalidation-records-key
                   active-invalidation-key entry-sec-index-key]]
    (is (= {:all-distinct? true
            :entry-key? true
            :meta-entry-keys (mapv (constantly false) meta-keys)}
           {:all-distinct? (= (inc (count meta-keys)) (count (set (conj meta-keys entry-key))))
            :entry-key? (keys/entry-key? kg cache-name entry-key)
            :meta-entry-keys (mapv #(keys/entry-key? kg cache-name %) meta-keys)}))
    (car/wcar {}
      (car/set epoch-key 1)
      (car/set sec-id-epochs-key 1)
      (car/set active-invalidation-key 1)
      (car/set entry-sec-index-key 1)
      (car/set entry-key 1))
    (is (= #{entry-key}
           (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg cache-name))))))))

(deftest active-invalidation-keys-do-not-collide-with-sec-index-test
  (let [kg util/test-keygen]
    (are [a b] (not= a b)
      (keys/active-invalidation-records-key kg) (keys/sec-index-id-key kg "a")
      (keys/active-invalidation-key kg "token") (keys/sec-index-id-key kg ["a" "token"])
      (keys/sec-indexes-key kg) (keys/sec-index-id-key kg nil)
      (keys/entry-sec-index-key kg [:entry]) (keys/sec-index-id-key kg [:entry]))))

(deftest prefix-and-glob-metachar-isolation-test
  (let [kg util/test-keygen
        seg-a (Segment. identity identity "a" {})
        seg-ab (Segment. identity identity "ab" {})
        seg-nil (Segment. identity identity nil {})
        seg-empty (Segment. identity identity "" {})
        seg-glob (Segment. identity identity "A*?\\[\\]B" {})
        seg-vec (Segment. identity identity [:adder 3] {})
        seg-kw (Segment. identity identity ::my-seg {})
        ;; Lengths 42, 63, 91, 92 exercise length bytes that equal * ? [ \
        seg-42 (Segment. identity identity (apply str (repeat 42 "x")) {})
        seg-63 (Segment. identity identity (apply str (repeat 63 "y")) {})
        seg-91 (Segment. identity identity (apply str (repeat 91 "z")) {})
        seg-92 (Segment. identity identity (apply str (repeat 92 "w")) {})
        entries [["c" seg-a [1]]
                 ["c" seg-ab [1]]
                 ["cb" seg-a [1]]
                 ["c*?[\\]" seg-glob [1]]
                 ["c" seg-nil [1]]
                 ["c" seg-empty [1]]
                 ["c" seg-vec [4]]
                 ["c" seg-kw [5]]
                 ["c" seg-42 [42]]
                 ["c" seg-63 [63]]
                 ["c" seg-91 [91]]
                 ["c" seg-92 [92]]
                 [::kw-cache seg-vec [9]]]]
    (car/wcar {}
      (doseq [[cname seg args] entries]
        (car/set (keys/entry-key kg cname seg args) 1)))
    (testing "each segment wildcard matches only its exact (cache-name, segment-id) entry"
      (doseq [[cname seg args] entries
              :let [k (keys/entry-key kg cname seg args)
                    matched (car/wcar {} (car/keys (keys/segment-wildcard-key kg cname seg)))]]
        (is (= {:matched #{k}
                :seg-pred true}
               {:matched (util/key-set matched)
                :seg-pred (every? #(keys/segment-key? kg cname seg %) matched)}))))
    (testing "cache wildcard isolates cache names 'c' vs 'cb' vs 'c*?[\\]' vs ::kw-cache"
      (is (= {:c (into #{} (for [[cname seg args] entries :when (= cname "c")]
                             (keys/entry-key kg cname seg args)))
              :cb #{(keys/entry-key kg "cb" seg-a [1])}
              :glob #{(keys/entry-key kg "c*?[\\]" seg-glob [1])}
              :kw #{(keys/entry-key kg ::kw-cache seg-vec [9])}}
             {:c (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg "c"))))
              :cb (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg "cb"))))
              :glob (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg "c*?[\\]"))))
              :kw (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg ::kw-cache))))})))))

(deftest lz4-tail-compression-test
  (let [prefix (byte-array [1 2 3 4])
        big-compressible (apply str (repeat 12000 "a"))
        out1 (doto (ByteArrayOutputStream.) (.write prefix 0 (alength prefix)))
        res1 (keys/finish-with-tail! out1 big-compressible)
        out1b (doto (ByteArrayOutputStream.) (.write prefix 0 (alength prefix)))
        res1b (keys/finish-with-tail! out1b big-compressible)
        uncompressed-len (.getInt (ByteBuffer/wrap res1 5 4))
        decompressed (byte-array uncompressed-len)
        _ (.decompress (Lz4Decompressor.) res1 9 (- (alength res1) 9) decompressed 0 uncompressed-len)
        rng (Random. 42)
        incompressible (byte-array 10000)
        _ (.nextBytes rng incompressible)
        out2 (doto (ByteArrayOutputStream.) (.write prefix 0 (alength prefix)))
        res2 (keys/finish-with-tail! out2 incompressible)
        out3 (doto (ByteArrayOutputStream.) (.write prefix 0 (alength prefix)))
        res3 (keys/finish-with-tail! out3 :small)]
    (is (= {:prefix-preserved-1? true
            :compressed-tag? true
            :deterministic? true
            :shrunk? true
            :decompressed-matches-equibytes? true
            :prefix-preserved-2? true
            :incompressible-raw-tag? true
            :incompressible-matches-equibytes? true
            :small-raw-tag? true
            :small-matches-equibytes? true}
           {:prefix-preserved-1? (Arrays/equals prefix (Arrays/copyOf res1 4))
            :compressed-tag? (= 1 (aget res1 4))
            :deterministic? (Arrays/equals res1 res1b)
            :shrunk? (< (alength res1) 1000)
            :decompressed-matches-equibytes? (Arrays/equals (eb/serialize big-compressible) decompressed)
            :prefix-preserved-2? (Arrays/equals prefix (Arrays/copyOf res2 4))
            :incompressible-raw-tag? (= 0 (aget res2 4))
            :incompressible-matches-equibytes? (Arrays/equals (eb/serialize incompressible)
                                                              (Arrays/copyOfRange res2 5 (alength res2)))
            :small-raw-tag? (= 0 (aget res3 4))
            :small-matches-equibytes? (Arrays/equals (eb/serialize :small)
                                                     (Arrays/copyOfRange res3 5 (alength res3)))}))))

(deftest compressed-large-args-still-match-wildcards-test
  ;; Arguments exceeding the 8KB LZ4 threshold compress only the args tail;
  ;; cache/segment/base wildcards, as-map, memo-clear!, and nuke!! still find them.
  (let [big-arg (apply str (repeat 12000 "a"))
        f (m/memo (fn [s] (count s))
                  {mc/id ::big-args}
                  {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen mc/ttl [60 :s]})]
    (is (= 12000 (f big-arg)))
    (is (= {[big-arg] 12000} (m/as-map f)))
    (is (= {[::big-args [big-arg]] 12000} (memento.base/as-map (m/active-cache f))))
    (m/memo-clear! f)
    (is (= {} (m/as-map f)))))

(deftest npy-prefix-and-shared-space-sec-prefix-test
  ;; Format version byte 0x01 prevents Carmine's issue-83 "NPY" heuristic from
  ;; misinterpreting payloads, and distinct kind bytes keep space/sec keys disjoint
  ;; even when both prefixes are identical.
  (let [kg (keys/default-keys-generator "NPY" "NPY" :stringify)
        seg (Segment. identity identity "e" {})
        entry-k (keys/entry-key kg "" seg [1])
        epoch-k (keys/epoch-key kg)]
    (try
      (car/wcar {}
        (car/set entry-k 1)
        (car/set epoch-k 1))
      (is (= {:cache-matched #{entry-k}
              :seg-matched #{entry-k}
              :base-count 1
              :base-matched #{entry-k epoch-k}
              :entry-is-entry? true
              :epoch-is-entry? false}
             {:cache-matched (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg ""))))
              :seg-matched (util/key-set (car/wcar {} (car/keys (keys/segment-wildcard-key kg "" seg))))
              :base-count (count (keys/base-wildcard-keys kg))
              :base-matched (util/key-set (car/wcar {} (car/keys (first (keys/base-wildcard-keys kg)))))
              :entry-is-entry? (keys/entry-key? kg "" entry-k)
              :epoch-is-entry? (keys/entry-key? kg "" epoch-k)}))
      (finally
        (mr/nuke!! {} kg)))))

(deftest segment-wildcard-no-epoch-collision-test
  (testing "segment-wildcard-key with segment id \"e\" does not match epoch-key"
    (let [kg util/test-keygen
          cname "C"
          seg-e (Segment. identity identity "e" {})
          seg-t (Segment. identity identity "t" {})
          epoch-k (keys/epoch-key kg)
          sec-id-epochs-k (keys/sec-id-epochs-key kg)
          entry-k-e (keys/entry-key kg cname seg-e [1])
          entry-k-t (keys/entry-key kg cname seg-t [2])]
      (car/wcar {}
        (car/set epoch-k 1)
        (car/set sec-id-epochs-k 1)
        (car/set entry-k-e 1)
        (car/set entry-k-t 1))
      (is (= {:e-matched [entry-k-e]
              :t-matched [entry-k-t]
              :predicates [false false true true]}
             {:e-matched (util/key-vec (car/wcar {} (car/keys (keys/segment-wildcard-key kg cname seg-e))))
              :t-matched (util/key-vec (car/wcar {} (car/keys (keys/segment-wildcard-key kg cname seg-t))))
              :predicates [(keys/segment-key? kg cname seg-e epoch-k)
                           (keys/segment-key? kg cname seg-t sec-id-epochs-k)
                           (keys/segment-key? kg cname seg-e entry-k-e)
                           (keys/segment-key? kg cname seg-t entry-k-t)]})))))

(deftest canonical-key-equality-test
  (let [kg util/test-keygen
        seg1 (Segment. identity identity (with-meta [:adder (int 3) (array-map :a 1 :b 2)] {:m 1}) {})
        seg2 (Segment. identity identity (list :adder 3.0 (array-map :b 2M :a 1N)) {})
        cname1 (array-map :tenant (int 1) :env :prod)
        cname2 (hash-map :env :prod :tenant 1.0)
        k1 (keys/entry-key kg cname1 seg1 (seq [(array-map :a 1 :b 2) (sorted-set :y :x) 0.1M]))
        k2 (keys/entry-key kg cname2 seg2 (list (hash-map :b 2 :a 1) #{:x :y} 1/10))]
    (testing "entry-key, wildcards, and predicates follow Equibytes canonical equivalence"
      (car/wcar {} (car/set k1 1))
      (is (= {:keys-equal? true
              :same-hash? true
              :cache-match #{k1}
              :seg-match #{k1}
              :cache-pred true
              :seg-pred true}
             {:keys-equal? (= k1 k2)
              :same-hash? (= (.hashCode k1) (.hashCode k2))
              :cache-match (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg cname2))))
              :seg-match (util/key-set (car/wcar {} (car/keys (keys/segment-wildcard-key kg cname2 seg2))))
              :cache-pred (keys/cache-key? kg cname2 k1)
              :seg-pred (keys/segment-key? kg cname2 seg2 k1)})))
    (testing "sec-index-id-key follows Equibytes equivalence across nested structures and numbers"
      (are [a b] (= (keys/sec-index-id-key kg a) (keys/sec-index-id-key kg b))
        (array-map :a 1 :b 2) (array-map :b 2 :a 1)
        (int 1) (long 1)
        1 1.0
        1 1M
        1.0M 1.00M
        0.1 1/10
        0.1M 1/10
        -0.0 0.0
        #{:a :b} (sorted-set :b :a)
        [1 2] '(1 2)
        (with-meta [:user {:id (int 1) :roles #{:a :b}}] {:m 1})
        (list :user (array-map :roles (sorted-set :b :a) :id 1N))))
    (testing "exact rationals remain distinct from truncated floating-point approximations"
      (is (not= (keys/sec-index-id-key kg 1/3)
                (keys/sec-index-id-key kg 0.3333333333333333))))))

(deftest hoisted-key-predicates-test
  (let [kg util/test-keygen
        seg-a (Segment. identity identity "a" {})
        seg-b (Segment. identity identity "b" {})
        k-a (keys/entry-key kg "c1" seg-a [1])
        k-b (keys/entry-key kg "c1" seg-b [1])
        k-other-cache (keys/entry-key kg "c2" seg-a [1])
        epoch-k (keys/epoch-key kg)
        payload-of (fn [bk]
                     (let [^bytes wire (p/byte-str bk)]
                       (Arrays/copyOfRange wire 2 (alength wire))))
        candidates [k-a k-b k-other-cache epoch-k (payload-of k-a) (payload-of k-b) "unrelated"]
        cache-pred (keys/cache-key-pred kg "c1")
        seg-pred (keys/segment-key-pred kg "c1" seg-a)
        entry-pred (keys/entry-key-pred kg "c1")]
    (testing "default KeysGenerator hoisted predicates match per-key methods on ByteKey and byte[] payloads"
      (is (= {:cache (mapv #(keys/cache-key? kg "c1" %) candidates)
              :segment (mapv #(keys/segment-key? kg "c1" seg-a %) candidates)
              :entry (mapv #(keys/entry-key? kg "c1" %) candidates)}
             {:cache (mapv cache-pred candidates)
              :segment (mapv seg-pred candidates)
              :entry (mapv entry-pred candidates)})))
    (testing "custom KeysGenerator falls back to protocol predicates"
      (let [custom-kg (reify keys/KeysGenerator
                        (cache-key? [_ cname k] (when (str/starts-with? k (str cname ":")) cname))
                        (segment-key? [_ cname seg k]
                          (when (str/starts-with? k (str cname ":" (.getId ^Segment seg) ":")) :hit))
                        (entry-key? [_ cname k] (str/starts-with? k (str cname ":"))))]
        (is (= {:cache ["c1" nil]
                :segment [:hit nil]
                :entry [true false]}
               {:cache (mapv (keys/cache-key-pred custom-kg "c1") ["c1:a:1" "c2:a:1"])
                :segment (mapv (keys/segment-key-pred custom-kg "c1" seg-a) ["c1:a:1" "c1:b:1"])
                :entry (mapv (keys/entry-key-pred custom-kg "c1") ["c1:a:1" "c2:a:1"])}))))))

(deftest numbers-policy-key-generation-and-isolation-test
  (let [kg-val (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify {:numbers :value})
        kg-clj (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify {:numbers :clojure})
        kg-str (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify {:numbers :strict})
        seg-1 (Segment. identity identity [:seg 1] {})
        seg-1-int (Segment. identity identity [:seg (int 1)] {})
        seg-1-dbl (Segment. identity identity [:seg 1.0] {})]
    (try
      (testing "default-keys-generator validates opts map and :numbers values"
        (are [bad-opts]
          (thrown-with-msg? clojure.lang.ExceptionInfo #"Wrong configuration key"
                            (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify bad-opts))
          :clojure
          {:unknown true}
          {:numbers :unknown}
          {:numbers nil}))
      (testing "wire headers distinguish policies and keep :value compatible with 3-arg default"
        (let [kg-default (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify)
              k-def (keys/entry-key kg-default "c" seg-1 [1])
              k-val (keys/entry-key kg-val "c" seg-1 [1])
              k-clj (keys/entry-key kg-clj "c" seg-1 [1])
              k-str (keys/entry-key kg-str "c" seg-1 [1])]
          (is (= {:default-equals-value? true
                  :headers [[0 60 0x01] [0 60 0x11] [0 60 0x21]]
                  :distinct-entries 3
                  :distinct-sec-indexes 3
                  :distinct-epochs 3}
                 {:default-equals-value? (= k-def k-val)
                  :headers (mapv #(vec (take 3 (p/byte-str %))) [k-val k-clj k-str])
                  :distinct-entries (count (set [k-val k-clj k-str]))
                  :distinct-sec-indexes (count (set (map keys/sec-indexes-key [kg-val kg-clj kg-str])))
                  :distinct-epochs (count (set (map keys/epoch-key [kg-val kg-clj kg-str])))}))))
      (testing ":clojure groups integer, float, decimal, and ratio categories separately"
        (are [a b] (= (keys/entry-key kg-clj [:c 1] seg-1 [a])
                      (keys/entry-key kg-clj [:c (int 1)] seg-1-int [b]))
          1 (int 1)
          1 1N
          1.0 (float 1.0)
          -0.0 0.0
          1.0M 1.00M
          1M 1.00M)
        (are [a b] (not= (keys/entry-key kg-clj "c" seg-1 [a])
                         (keys/entry-key kg-clj "c" seg-1 [b]))
          1 1.0
          1 1M
          1.0 1M
          0.1 0.1M
          0.1 1/10
          0.1M 1/10)
        (is (= {:seg-int-matches? true
                :seg-dbl-distinct? true
                :sec-id-int-matches? true
                :sec-id-dbl-distinct? true}
               {:seg-int-matches? (= (keys/entry-key kg-clj "c" seg-1 [1])
                                     (keys/entry-key kg-clj "c" seg-1-int [1]))
                :seg-dbl-distinct? (not= (keys/entry-key kg-clj "c" seg-1 [1])
                                         (keys/entry-key kg-clj "c" seg-1-dbl [1]))
                :sec-id-int-matches? (= (keys/sec-index-id-key kg-clj [:u 1])
                                        (keys/sec-index-id-key kg-clj [:u (int 1)]))
                :sec-id-dbl-distinct? (not= (keys/sec-index-id-key kg-clj [:u 1])
                                            (keys/sec-index-id-key kg-clj [:u 1.0]))})))
      (testing ":strict separates concrete JVM numeric types, BigDecimal scales, and -0.0"
        (are [a b] (not= (keys/entry-key kg-str "c" seg-1 [a])
                         (keys/entry-key kg-str "c" seg-1 [b]))
          (int 1) (long 1)
          1 1N
          1 1.0
          1.0 (float 1.0)
          1.0M 1.00M
          -0.0 0.0)
        (is (= {:seg-int-distinct? true
                :sec-id-int-distinct? true
                :sec-id-scale-distinct? true}
               {:seg-int-distinct? (not= (keys/entry-key kg-str "c" seg-1 [1])
                                         (keys/entry-key kg-str "c" seg-1-int [1]))
                :sec-id-int-distinct? (not= (keys/sec-index-id-key kg-str [:u 1])
                                            (keys/sec-index-id-key kg-str [:u (int 1)]))
                :sec-id-scale-distinct? (not= (keys/sec-index-id-key kg-str [:u 1.0M])
                                              (keys/sec-index-id-key kg-str [:u 1.00M]))})))
      (testing "Redis wildcards and predicates stay completely isolated across policies"
        (let [k-val (keys/entry-key kg-val "c" seg-1 [1])
              k-clj (keys/entry-key kg-clj "c" seg-1 [1])
              k-str (keys/entry-key kg-str "c" seg-1 [1])]
          (car/wcar {}
            (car/set k-val 1)
            (car/set k-clj 1)
            (car/set k-str 1))
          (is (= {:scan-val #{k-val}
                  :scan-clj #{k-clj}
                  :scan-str #{k-str}
                  :preds [[true false false]
                          [false true false]
                          [false false true]]}
                 {:scan-val (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg-val "c"))))
                  :scan-clj (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg-clj "c"))))
                  :scan-str (util/key-set (car/wcar {} (car/keys (keys/cache-wildcard-key kg-str "c"))))
                  :preds (mapv (fn [kg] (mapv #(keys/cache-key? kg "c" %) [k-val k-clj k-str]))
                               [kg-val kg-clj kg-str])}))))
      (testing "LZ4 tail compression uses the configured :numbers policy"
        (let [big-int (vec (repeat 4000 1))
              big-dbl (vec (repeat 4000 1.0))
              opts-clj (eb/options {:numbers :clojure})
              out-int (ByteArrayOutputStream.)
              out-dbl (ByteArrayOutputStream.)
              res-int (keys/finish-with-tail! out-int big-int opts-clj)
              res-dbl (keys/finish-with-tail! out-dbl big-dbl opts-clj)
              len-dbl (.getInt (ByteBuffer/wrap res-dbl 1 4))
              decompressed (byte-array len-dbl)
              _ (.decompress (Lz4Decompressor.) res-dbl 5 (- (alength res-dbl) 5) decompressed 0 len-dbl)]
          (is (= {:compressed? [true true]
                  :distinct-under-clojure? true
                  :decompressed-matches-clojure? true}
                 {:compressed? [(= 1 (aget res-int 0)) (= 1 (aget res-dbl 0))]
                  :distinct-under-clojure? (not (Arrays/equals res-int res-dbl))
                  :decompressed-matches-clojure? (Arrays/equals (eb/serialize big-dbl opts-clj) decompressed)}))))
      (finally
        (mr/nuke!! {} kg-val)
        (mr/nuke!! {} kg-clj)
        (mr/nuke!! {} kg-str)))))
