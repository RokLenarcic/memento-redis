(ns memento.redis.digest-test
  (:require [clojure.test :refer [are deftest testing]]
            [equibytes.core :as eb]
            [memento.redis :as mr])
  (:import (java.security MessageDigest)
           (java.util Arrays)
           (java.util.concurrent CyclicBarrier)))

(deftest concurrent-digests-match-reference-test
  (are [algorithm digest]
    (let [payload (apply str (repeat 193 "x"))
          inputs (mapv #(vector % payload) (range 8))
          start (CyclicBarrier. (count inputs))
          workers (mapv (fn [input]
                          (let [expected (.digest (MessageDigest/getInstance algorithm) (eb/serialize input))]
                            (future
                              (.await start)
                              (every? (fn [_] (Arrays/equals ^bytes expected ^bytes (digest input)))
                                      (range 1000)))))
                        inputs)]
      (every? true? (mapv deref workers)))
    "SHA-1" mr/sha1
    "SHA-256" mr/sha256))

(deftest digest-type-safety-and-canonical-equality-test
  (testing "distinct values and NUL-leading strings do not collide or throw"
    (are [a b]
      (and (not (Arrays/equals ^bytes (mr/sha1 a) ^bytes (mr/sha1 b)))
           (not (Arrays/equals ^bytes (mr/sha256 a) ^bytes (mr/sha256 b))))
      123 "123"
      1/3 0.3333333333333333
      :a "a"
      :a 'a
      nil false
      0 false
      "\u0000abc" "abc"
      "\u0000" ""
      "\u0000<bin" "<bin"))
  (testing "Equibytes-equivalent values produce identical digests"
    (are [a b]
      (and (Arrays/equals ^bytes (mr/sha1 a) ^bytes (mr/sha1 b))
           (Arrays/equals ^bytes (mr/sha256 a) ^bytes (mr/sha256 b)))
      (array-map :a 1 :b 2) (array-map :b 2 :a 1)
      (int 1) (long 1)
      1 1.0
      1 1M
      1.0M 1.00M
      0.1 1/10
      0.1M 1/10
      -0.0 0.0
      [1 2] '(1 2)
      #{:a :b} (sorted-set :b :a)
      (with-meta [1 {:a 2}] {:memento.redis/cached? true}) [1 {:a 2}])))
