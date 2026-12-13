(ns memento.redis.entry-envelope-test
  (:require [clojure.test :refer :all]
            [memento.core :as c])
  (:import (memento.base EntryMeta)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Load)))

(deftest read-envelope-ignores-non-entries-test
  (are [raw] (identical? EntryMeta/absent (EntryEnvelope/readEnvelope raw))
    nil
    (byte-array 0)
    (Load/loadMarkerBytes (Load/newLoadMarker))
    (byte-array [(byte 0x7f) (byte 1) (byte 2)])))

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

(deftest as-map-envelope-round-trip-test
  (let [plain-bytes (EntryEnvelope/writeEnvelope {:a 1} ::seg '(1 2))
        nil-bytes (EntryEnvelope/writeEnvelope nil nil nil)
        indexed-bytes (EntryEnvelope/writeEnvelope (c/with-sec-id :v [:id 1]) ::seg '(3))
        big-arg (apply str (repeat 12000 "a"))
        big-bytes (EntryEnvelope/writeEnvelope :ok ::big (list big-arg))
        unfreezable-bytes (EntryEnvelope/writeEnvelope :ok ::seg (list (tagged-literal 'foo 1)))
        no-meta-bytes (EntryEnvelope/writeEnvelope :legacy)]
    (is (= {:non-entries [nil nil nil nil]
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
                               [nil (byte-array 0) (Load/loadMarkerBytes (Load/newLoadMarker)) (byte-array [(byte 0x7f)])])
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

