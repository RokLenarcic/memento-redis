(ns memento.redis.canonical-test
  (:require [clojure.test :refer [are deftest is testing]]
            [memento.redis.canonical :as canonical])
  (:import (clojure.lang PersistentQueue)
           (java.io ByteArrayInputStream ByteArrayOutputStream)
           (java.math BigInteger)
           (java.net URI)
           (java.time Instant LocalDate LocalDateTime ZoneId ZonedDateTime)
           (java.util ArrayList Arrays Date HashMap HashSet Random UUID)))

(defrecord RecA [a b])
(defrecord RecB [a b])

(defn- same-bytes? [a b]
  (Arrays/equals (canonical/encode a) (canonical/encode b)))

(deftest canonical-equality-and-roundtrip-test
  (testing "Clojure-equal values encode identically and decode to equal values"
    (are [a b] (let [ba (canonical/encode a)
                     bb (canonical/encode b)
                     da (canonical/decode ba)]
                 (and (Arrays/equals ba bb)
                      (= a da)
                      (= b da)))
      nil nil
      true true
      false false
      (byte 1) (long 1)
      (short 1) (int 1)
      (int 1) 1N
      (long 1) (BigInteger/valueOf 1)
      (byte 0) 0N
      (short -1) (BigInteger/valueOf -1)
      Long/MIN_VALUE (BigInteger/valueOf Long/MIN_VALUE)
      Long/MAX_VALUE (BigInteger/valueOf Long/MAX_VALUE)
      (+ 1N Long/MAX_VALUE) (.add (BigInteger/valueOf Long/MAX_VALUE) BigInteger/ONE)
      (- Long/MIN_VALUE 1N) (.subtract (BigInteger/valueOf Long/MIN_VALUE) BigInteger/ONE)
      (float 1.5) (double 1.5)
      -0.0 0.0
      (float -0.0) 0.0
      ##Inf Float/POSITIVE_INFINITY
      ##-Inf Float/NEGATIVE_INFINITY
      1M 1.0M
      1.0M 1.00M
      0M 0.00M
      0M 0E+5M
      10M 1E+1M
      1/2 1/2
      -3/7 -3/7
      \a \a
      "hello" "hello"
      "\u0000abc" "\u0000abc"
      :a :a
      :ns/a :ns/a
      (with-meta 'sym {:tag 'String}) 'sym
      (with-meta 'ns/sym {:m 1}) 'ns/sym
      (UUID/fromString "00000000-0000-0000-0000-000000000001")
      (UUID/fromString "00000000-0000-0000-0000-000000000001")
      [] '()
      [] (ArrayList.)
      [1 2] '(1 2)
      [1 2] (seq [1 2])
      [1 2] (lazy-seq [1 2])
      [1 2] (range 1 3)
      [1 2] (vector-of :int 1 2)
      [1 2] (conj PersistentQueue/EMPTY 1 2)
      [1 2] (first {1 2})
      [1 2] (ArrayList. [(int 1) (long 2)])
      #{} (sorted-set)
      #{:a} (sorted-set :a)
      #{:a :b} (sorted-set :b :a)
      #{:a :b} (sorted-set-by #(compare %2 %1) :a :b)
      #{:a :b} (HashSet. [:b :a])
      #{1 "a" :k [2 3]} (HashSet. [[2 3] :k "a" (int 1)])
      {} (sorted-map)
      (array-map :a 1) (sorted-map :a (int 1))
      (array-map :a 1 :b 2) (array-map :b 2 :a 1)
      (array-map :a 1 :b 2) (hash-map :b 2 :a 1)
      (array-map :a 1 :b 2) (sorted-map :a 1 :b 2)
      (array-map :a 1 :b 2) (sorted-map-by #(compare %2 %1) :a 1 :b 2)
      (array-map :a 1 :b 2) (HashMap. {:b (int 2) :a 1N})
      (array-map :a 1 "b" 2 3 :c) (array-map (int 3) :c "b" 2N :a 1)
      (assoc (->RecA (int 1) 2) :x 3 :y 4)
      (with-meta (assoc (->RecA (long 1) 2) :y 4 :x 3) {:m 1})
      (with-meta [1 {:a (with-meta [2] {:memento.redis/cached? true})}] {:m 1})
      [1 {:a [2]}]
      {:users #{(array-map :id (int 1) :tags (sorted-set :b :a))
                (with-meta {:id 2N :tags #{:c}} {:m 1})}
       :path (list "a" (float 1.5) 1.0M -0.0)
       :rec (assoc (->RecA 1 2) :z 9 :w 8)}
      (with-meta
        (array-map
          :rec (assoc (->RecA (int 1) 2N) :w 8 :z 9)
          :path ["a" 1.5 1.00M 0.0]
          :users #{(hash-map :tags #{:a :b} :id 1) {:tags (sorted-set :c) :id 2}})
        {:meta true})
      (Date. 1700000000000) (Date. 1700000000000)
      (Instant/ofEpochMilli 1700000000000) (Instant/ofEpochMilli 1700000000000)
      (LocalDate/of 2026 12 9) (LocalDate/of 2026 12 9)
      (LocalDateTime/of 2026 12 9 12 30) (LocalDateTime/of 2026 12 9 12 30)
      (ZonedDateTime/of 2026 12 9 12 30 0 0 (ZoneId/of "UTC"))
      (ZonedDateTime/of 2026 12 9 12 30 0 0 (ZoneId/of "UTC"))
      (URI/create "https://example.com") (URI/create "https://example.com"))))

(deftest canonical-nan-and-bytes-test
  (let [b1 (byte-array [1 2 3])
        b2 (byte-array [1 2 3])
        nan-d (canonical/encode Double/NaN)
        nan-f (canonical/encode Float/NaN)]
    (is (= {:bytes-equal? true
            :bytes-roundtrip? true
            :nan-equal? true
            :nan-roundtrip? true}
           {:bytes-equal? (Arrays/equals (canonical/encode b1) (canonical/encode b2))
            :bytes-roundtrip? (Arrays/equals b1 ^bytes (canonical/decode (canonical/encode b1)))
            :nan-equal? (Arrays/equals nan-d nan-f)
            :nan-roundtrip? (Double/isNaN ^double (canonical/decode nan-d))}))))

(deftest canonical-distinctness-test
  (testing "Distinct values never produce the same canonical bytes"
    (are [a b] (not (same-bytes? a b))
      1 1.0
      1 1M
      1.0 1.0M
      1 "1"
      1 :1
      1 (symbol "1")
      1 true
      0 false
      0 nil
      false nil
      1/2 0.5
      1/2 0.5M
      :a 'a
      :a "a"
      'a "a"
      :a/b :b
      :a/b (keyword "" "b")
      (keyword "" "b") :b
      'a/b 'b
      (symbol "" "b") 'b
      [] #{}
      [] {}
      [] nil
      [] ""
      #{} {}
      [[:a 1]] {:a 1}
      [[:a 1]] #{[:a 1]}
      {:a 1} #{[:a 1]}
      (->RecA 1 2) {:a 1 :b 2}
      (->RecA 1 2) (->RecB 1 2)
      (byte-array [1 2]) [1 2]
      "\u0000abc" "abc"
      "\u0000" ""
      123 "123")))

(deftest canonical-lz4-tail-test
  (let [prefix (byte-array [1 2 3 4])
        big-compressible (apply str (repeat 12000 "a"))
        out1 (doto (ByteArrayOutputStream.) (.write prefix 0 (alength prefix)))
        res1 (canonical/finish-with-tail! out1 big-compressible)
        rng (Random. 42)
        incompressible (byte-array 10000)
        _ (.nextBytes rng incompressible)
        out2 (doto (ByteArrayOutputStream.) (.write prefix 0 (alength prefix)))
        res2 (canonical/finish-with-tail! out2 incompressible)]
    (is (= {:prefix-preserved-1? true
            :compressed-tag? true
            :shrunk? true
            :roundtrip-1 big-compressible
            :prefix-preserved-2? true
            :uncompressed-tag? true
            :roundtrip-2? true}
           {:prefix-preserved-1? (Arrays/equals prefix (Arrays/copyOf res1 4))
            :compressed-tag? (= 0x14 (aget res1 4))
            :shrunk? (< (alength res1) 1000)
            :roundtrip-1 (canonical/read-tail! (ByteArrayInputStream. res1 4 (- (alength res1) 4)))
            :prefix-preserved-2? (Arrays/equals prefix (Arrays/copyOf res2 4))
            :uncompressed-tag? (= 0x12 (aget res2 4))
            :roundtrip-2? (Arrays/equals incompressible
                                         ^bytes (canonical/read-tail!
                                                  (ByteArrayInputStream. res2 4 (- (alength res2) 4))))}))))
