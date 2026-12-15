(ns memento.redis.key-tail-test
  (:require [clojure.test :refer :all]
            [equibytes.core :as eb]
            [memento.redis.keys :as keys])
  (:import (java.io ByteArrayOutputStream)
           (java.security MessageDigest)
           (java.util Random)
           (memento.redis TailOutputStream)))

(defn- sha256 [^bytes data]
  (.digest (MessageDigest/getInstance "SHA-256") data))

(defn- stream-with-prefix [prefix]
  (let [data (byte-array prefix)]
    (doto (ByteArrayOutputStream.)
      (.write data 0 (alength data)))))

(deftest large-key-tails-use-deterministic-sha256-digests-test
  (let [prefix [1 2 3 4]
        incompressible (byte-array 10000)]
    (.nextBytes (Random. 42) incompressible)
    (are [value]
      (let [expected (into (conj prefix 1) (sha256 (eb/serialize value)))]
        (= expected
           (vec (keys/finish-with-tail! (stream-with-prefix prefix) value))
           (vec (keys/finish-with-tail! (stream-with-prefix prefix) value))))
      (apply str (repeat 12000 "a"))
      incompressible)))

(deftest small-key-tail-keeps-raw-equibytes-test
  (let [prefix [1 2 3 4]]
    (is (= (into (conj prefix 0) (eb/serialize :small))
           (vec (keys/finish-with-tail! (stream-with-prefix prefix) :small))))))

(deftest nested-key-encoding-does-not-reset-the-outer-digest-test
  (let [prefix [1 2 3 4]
        large-arg (.repeat "a" 65536)
        tail (lazy-seq
               (keys/finish-with-tail! (stream-with-prefix prefix) (.repeat "b" 1024))
               (list :end))
        actual (keys/finish-with-tail! (stream-with-prefix prefix) [large-arg tail])]
    (is (= (into (conj prefix 1) (sha256 (eb/serialize [large-arg '(:end)])))
           (vec actual)))))

(deftest tail-stream-hashes-only-after-128-bytes-test
  (let [prefix [1 2 3 4]
        raw-tail (byte-array 128 (byte 7))
        raw-stream (doto (TailOutputStream. (stream-with-prefix prefix))
                     (.write raw-tail)
                     (.write (byte-array 0)))
        hashed-stream (doto (TailOutputStream. (stream-with-prefix prefix))
                        (.write raw-tail)
                        (.write 7))]
    (is (= {:at-limit (into (conj prefix 0) raw-tail)
            :over-limit (into (conj prefix 1) (sha256 (byte-array 129 (byte 7))))}
           {:at-limit (vec (.finish raw-stream))
            :over-limit (vec (.finish hashed-stream))}))))

(deftest hashed-key-tails-respect-numbers-policy-test
  (let [opts (eb/options {:numbers :clojure})
        ints (vec (repeat 400 1))
        doubles (vec (repeat 400 1.0))
        int-tail (vec (keys/finish-with-tail! (ByteArrayOutputStream.) ints opts))
        double-tail (vec (keys/finish-with-tail! (ByteArrayOutputStream.) doubles opts))]
    (is (= {:integer-tail (into [1] (sha256 (eb/serialize ints opts)))
            :double-tail (into [1] (sha256 (eb/serialize doubles opts)))
            :same-tail? false}
           {:integer-tail int-tail
            :double-tail double-tail
            :same-tail? (= int-tail double-tail)}))))
