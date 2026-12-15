(ns memento.redis.key-numbers-test
  (:require [clojure.test :refer :all]
            [memento.redis.keys :as keys]
            [taoensso.carmine.protocol :as p])
  (:import (memento.base Segment)))

(defn- keygen [opts]
  (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify opts))

(defn- segment [id]
  (Segment. identity identity id {}))

(deftest numbers-policy-options-test
  (are [opts message]
    (thrown-with-msg? clojure.lang.ExceptionInfo message (keygen opts))
    :clojure            #"Wrong configuration key: keygen options must be a map or nil"
    {:unknown true}     #"Wrong configuration key: unknown keygen option"
    {:numbers :unknown} #"Wrong configuration key: unknown numbers policy"
    {:numbers nil}      #"Wrong configuration key: unknown numbers policy"))

(deftest numbers-policies-use-distinct-wire-headers-and-metadata-keys-test
  (let [keygens (mapv #(keygen {:numbers %}) [:value :clojure :strict])
        seg (segment [:seg 1])
        entry-keys (mapv #(keys/entry-key % "c" seg [1]) keygens)
        default-keygen (keys/default-keys-generator "NUM-TEST" "NUMS-TEST" :stringify)]
    (is (= {:default-matches-clojure? true
            :headers [[0 60 0x01] [0 60 0x11] [0 60 0x21]]
            :distinct-entries 3
            :distinct-sec-indexes 3
            :distinct-epochs 3}
           {:default-matches-clojure? (= (keys/entry-key default-keygen "c" seg [1]) (second entry-keys))
            :headers (mapv #(vec (take 3 (p/byte-str %))) entry-keys)
            :distinct-entries (count (set entry-keys))
            :distinct-sec-indexes (count (into #{} (map keys/sec-indexes-key) keygens))
            :distinct-epochs (count (into #{} (map keys/epoch-key) keygens))}))))

(deftest clojure-numbers-policy-groups-by-numeric-category-test
  (let [kg (keygen {:numbers :clojure})
        seg (segment [:seg 1])
        int-seg (segment [:seg (int 1)])]
    (testing "equivalent numeric values in the cache name, segment, and arguments share a key"
      (are [a b] (= (keys/entry-key kg [:c 1] seg [a])
                    (keys/entry-key kg [:c (int 1)] int-seg [b]))
        1 (int 1)
        1 1N
        1.0 (float 1.0)
        -0.0 0.0
        1.0M 1.00M
        1M 1.00M))
    (testing "integers, floats, decimals, and ratios use different keys"
      (are [a b] (not= (keys/entry-key kg "c" seg [a])
                       (keys/entry-key kg "c" seg [b]))
        1 1.0
        1 1M
        1.0 1M
        0.1 0.1M
        0.1 1/10
        0.1M 1/10))
    (testing "segment and secondary IDs use the same numeric categories as arguments"
      (let [entry (keys/entry-key kg "c" seg [1])
            sec-id (keys/sec-index-id-key kg [:u 1])]
        (are [same-key? number other-seg]
          (= {:same-entry? same-key? :same-sec-id? same-key?}
             {:same-entry? (= entry (keys/entry-key kg "c" other-seg [1]))
              :same-sec-id? (= sec-id (keys/sec-index-id-key kg [:u number]))})
          true  (int 1) int-seg
          false 1.0     (segment [:seg 1.0]))))))

(deftest strict-numbers-policy-distinguishes-types-scales-and-signed-zero-test
  (let [kg (keygen {:numbers :strict})
        seg (segment [:seg 1])]
    (are [a b] (not= (keys/entry-key kg "c" seg [a])
                     (keys/entry-key kg "c" seg [b]))
      (int 1) (long 1)
      1 1N
      1 1.0
      1.0 (float 1.0)
      1.0M 1.00M
      -0.0 0.0)
    (is (not= (keys/entry-key kg "c" seg [1])
              (keys/entry-key kg "c" (segment [:seg (int 1)]) [1])))
    (are [a b] (not= (keys/sec-index-id-key kg [:u a])
                     (keys/sec-index-id-key kg [:u b]))
      1 (int 1)
      1.0M 1.00M)))
