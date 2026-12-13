(ns memento.redis.entry-envelope-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :as c]
            [memento.redis :as mr]
            [memento.redis.test-util :as util])
  (:import (java.util Arrays Random)
           (memento.base EntryMeta)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Load)))

(use-fixtures :each util/fixture-wipe)

(deftest read-envelope-ignores-non-entries-test
  (are [raw] (identical? EntryMeta/absent (EntryEnvelope/readEnvelope raw))
    nil
    (byte-array 0)
    (Load/loadMarkerBytes (Load/newLoadMarker))
    (byte-array [(byte 0x7f) (byte 1) (byte 2)])
    (byte-array [EntryEnvelope/TYPE_PLAIN_DEFLATE (byte 0) (byte 0)])
    (byte-array [EntryEnvelope/TYPE_INDEXED_DEFLATE (byte 0) (byte 0) (byte 0) (byte 10) (byte 1)])))

(deftest read-envelope-round-trips-values-test
  (let [plain (EntryEnvelope/readEnvelope (EntryEnvelope/writeEnvelope {:a 1}))
        nil-val (EntryEnvelope/readEnvelope (EntryEnvelope/writeEnvelope nil))
        indexed (EntryEnvelope/readEnvelope (EntryEnvelope/writeEnvelope (c/with-sec-id :v [:id 1])))]
    (is (= {:plain {:a 1}
            :nil-meta? true
            :nil-v nil
            :indexed-meta? true
            :indexed-v :v
            :indexed-sec-ids #{[:id 1]}}
           {:plain plain
            :nil-meta? (instance? EntryMeta nil-val)
            :nil-v (EntryMeta/unwrap nil-val)
            :indexed-meta? (instance? EntryMeta indexed)
            :indexed-v (EntryMeta/unwrap indexed)
            :indexed-sec-ids (when (instance? EntryMeta indexed) (.getSecIds ^EntryMeta indexed))}))))

(deftest compressed-value-envelope-round-trip-test
  (let [big-val (apply str (repeat 4000 "abcd"))
        rng (Random. 42)
        incomp-val (let [ba (byte-array 4000)] (.nextBytes rng ba) ba)
        big-plain-bytes (EntryEnvelope/writeEnvelope big-val)
        big-plain-meta-bytes (EntryEnvelope/writeEnvelope big-val ::seg '(:arg1))
        big-indexed-bytes (EntryEnvelope/writeEnvelope (-> big-val (c/with-sec-id [:s 1]) (c/with-sec-id [:s 2])) ::seg '(:arg2))
        big-both-bytes (EntryEnvelope/writeEnvelope (c/with-sec-id big-val [:s 9]) ::seg (list big-val))
        incomp-plain-bytes (EntryEnvelope/writeEnvelope incomp-val ::seg '(:raw))
        incomp-indexed-bytes (EntryEnvelope/writeEnvelope (c/with-sec-id incomp-val [:s 3]) ::seg (list incomp-val))
        big-indexed-hit (EntryEnvelope/readEnvelope big-indexed-bytes)
        big-both-hit (EntryEnvelope/readEnvelope big-both-bytes)
        incomp-indexed-hit (EntryEnvelope/readEnvelope incomp-indexed-bytes)
        [incomp-plain-meta incomp-plain-v] (EntryEnvelope/readAsMapEntry incomp-plain-bytes)
        [incomp-idx-meta incomp-idx-v] (EntryEnvelope/readAsMapEntry incomp-indexed-bytes)]
    (is (= {:tags [EntryEnvelope/TYPE_PLAIN_DEFLATE
                   EntryEnvelope/TYPE_PLAIN_DEFLATE
                   EntryEnvelope/TYPE_INDEXED_DEFLATE
                   EntryEnvelope/TYPE_INDEXED_DEFLATE
                   EntryEnvelope/TYPE_PLAIN
                   EntryEnvelope/TYPE_INDEXED]
            :plain-flags [true true false false true false]
            :compressed-shrunk? [true true true true]
            :big-plain-hit big-val
            :big-plain-no-meta-as-map [nil big-val]
            :big-plain-meta-hit big-val
            :big-plain-meta-as-map [[::seg '(:arg1)] big-val]
            :big-indexed-v big-val
            :big-indexed-sec-ids #{[:s 1] [:s 2]}
            :big-indexed-as-map [[::seg '(:arg2)] big-val]
            :big-both-v big-val
            :big-both-sec-ids #{[:s 9]}
            :big-both-as-map [[::seg (list big-val)] big-val]
            :incomp-plain-hit-eq? true
            :incomp-plain-as-map-meta [::seg '(:raw)]
            :incomp-plain-as-map-v-eq? true
            :incomp-indexed-v-eq? true
            :incomp-indexed-sec-ids #{[:s 3]}
            :incomp-indexed-as-map-seg ::seg
            :incomp-indexed-as-map-arg-eq? true
            :incomp-indexed-as-map-v-eq? true}
           {:tags [(aget big-plain-bytes 0)
                   (aget big-plain-meta-bytes 0)
                   (aget big-indexed-bytes 0)
                   (aget big-both-bytes 0)
                   (aget incomp-plain-bytes 0)
                   (aget incomp-indexed-bytes 0)]
            :plain-flags (mapv #(EntryEnvelope/isPlainEntry %)
                               [big-plain-bytes big-plain-meta-bytes big-indexed-bytes big-both-bytes
                                incomp-plain-bytes incomp-indexed-bytes])
            :compressed-shrunk? [(< (alength big-plain-bytes) 1000)
                                 (< (alength big-plain-meta-bytes) 1000)
                                 (< (alength big-indexed-bytes) 1000)
                                 (< (alength big-both-bytes) 1000)]
            :big-plain-hit (EntryEnvelope/readEnvelope big-plain-bytes)
            :big-plain-no-meta-as-map (EntryEnvelope/readAsMapEntry big-plain-bytes)
            :big-plain-meta-hit (EntryEnvelope/readEnvelope big-plain-meta-bytes)
            :big-plain-meta-as-map (EntryEnvelope/readAsMapEntry big-plain-meta-bytes)
            :big-indexed-v (EntryMeta/unwrap big-indexed-hit)
            :big-indexed-sec-ids (.getSecIds ^EntryMeta big-indexed-hit)
            :big-indexed-as-map (EntryEnvelope/readAsMapEntry big-indexed-bytes)
            :big-both-v (EntryMeta/unwrap big-both-hit)
            :big-both-sec-ids (.getSecIds ^EntryMeta big-both-hit)
            :big-both-as-map (EntryEnvelope/readAsMapEntry big-both-bytes)
            :incomp-plain-hit-eq? (Arrays/equals incomp-val ^bytes (EntryEnvelope/readEnvelope incomp-plain-bytes))
            :incomp-plain-as-map-meta incomp-plain-meta
            :incomp-plain-as-map-v-eq? (Arrays/equals incomp-val ^bytes incomp-plain-v)
            :incomp-indexed-v-eq? (Arrays/equals incomp-val ^bytes (EntryMeta/unwrap incomp-indexed-hit))
            :incomp-indexed-sec-ids (.getSecIds ^EntryMeta incomp-indexed-hit)
            :incomp-indexed-as-map-seg (first incomp-idx-meta)
            :incomp-indexed-as-map-arg-eq? (Arrays/equals incomp-val ^bytes (first (second incomp-idx-meta)))
            :incomp-indexed-as-map-v-eq? (Arrays/equals incomp-val ^bytes incomp-idx-v)}))))

(deftest as-map-envelope-round-trip-test
  (let [plain-bytes (EntryEnvelope/writeEnvelope {:a 1} ::seg '(1 2))
        nil-bytes (EntryEnvelope/writeEnvelope nil nil nil)
        indexed-bytes (EntryEnvelope/writeEnvelope (c/with-sec-id :v [:id 1]) ::seg '(3))
        big-arg (apply str (repeat 12000 "a"))
        big-bytes (EntryEnvelope/writeEnvelope :ok ::big (list big-arg))
        unfreezable-bytes (EntryEnvelope/writeEnvelope :ok ::seg (list (tagged-literal 'foo 1)))
        no-meta-bytes (EntryEnvelope/writeEnvelope :legacy)]
    (is (= {:non-entries [nil nil nil nil nil]
            :plain-hit {:a 1}
            :plain-as-map [[::seg '(1 2)] {:a 1}]
            :nil-hit-unwrap nil
            :nil-as-map [[nil nil] nil]
            :indexed-hit-v :v
            :indexed-hit-sec-ids #{[:id 1]}
            :indexed-as-map [[::seg '(3)] :v]
            :big-compressed? true
            :big-as-map [[::big (list big-arg)] :ok]
            :unfreezable-hit :ok
            :unfreezable-as-map [nil :ok]
            :no-meta-as-map [nil :legacy]}
           {:non-entries (mapv #(EntryEnvelope/readAsMapEntry %)
                               [nil
                                (byte-array 0)
                                (Load/loadMarkerBytes (Load/newLoadMarker))
                                (byte-array [(byte 0x7f)])
                                (byte-array [EntryEnvelope/TYPE_PLAIN_DEFLATE (byte 0)])])
            :plain-hit (EntryEnvelope/readEnvelope plain-bytes)
            :plain-as-map (EntryEnvelope/readAsMapEntry plain-bytes)
            :nil-hit-unwrap (EntryMeta/unwrap (EntryEnvelope/readEnvelope nil-bytes))
            :nil-as-map (EntryEnvelope/readAsMapEntry nil-bytes)
            :indexed-hit-v (EntryMeta/unwrap (EntryEnvelope/readEnvelope indexed-bytes))
            :indexed-hit-sec-ids (.getSecIds ^EntryMeta (EntryEnvelope/readEnvelope indexed-bytes))
            :indexed-as-map (EntryEnvelope/readAsMapEntry indexed-bytes)
            :big-compressed? (< (alength big-bytes) 1000)
            :big-as-map (EntryEnvelope/readAsMapEntry big-bytes)
            :unfreezable-hit (EntryEnvelope/readEnvelope unfreezable-bytes)
            :unfreezable-as-map (EntryEnvelope/readAsMapEntry unfreezable-bytes)
            :no-meta-as-map (EntryEnvelope/readAsMapEntry no-meta-bytes)}))))

(deftest compressed-values-redis-end-to-end-test
  (let [calls (atom 0)
        big-plain (apply str (repeat 4000 "plain-"))
        big-indexed (apply str (repeat 4000 "indexed-"))
        f (c/memo (fn [k]
                    (swap! calls inc)
                    (if (= k :indexed)
                      (c/with-sec-id big-indexed [:doc 1])
                      big-plain))
                  {mc/id ::compressed-e2e}
                  {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen mc/ttl [60 :s]})]
    (let [r1 (f :plain)
          r2 (f :plain)
          r3 (f :indexed)
          r4 (f :indexed)
          if-c (c/if-cached [v (f :indexed)] v :miss)
          as-m (c/as-map f)
          during-inv (c/with-invalidation [[:doc 1]]
                       {:plain (c/if-cached [v (f :plain)] v :miss)
                        :indexed (c/if-cached [v (f :indexed)] v :miss)})
          after-inv-plain (c/if-cached [v (f :plain)] v :miss)
          after-inv-idx (c/if-cached [v (f :indexed)] v :miss)]
      (is (= {:r1 big-plain
              :r2 big-plain
              :r3 big-indexed
              :r4 big-indexed
              :calls 2
              :if-cached big-indexed
              :as-map {[:plain] big-plain
                       [:indexed] big-indexed}
              :during-inv {:plain big-plain
                           :indexed :miss}
              :after-inv-plain big-plain
              :after-inv-idx :miss}
             {:r1 r1
              :r2 r2
              :r3 r3
              :r4 r4
              :calls @calls
              :if-cached if-c
              :as-map as-m
              :during-inv during-inv
              :after-inv-plain after-inv-plain
              :after-inv-idx after-inv-idx})))))
