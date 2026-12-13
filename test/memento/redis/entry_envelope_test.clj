(ns memento.redis.entry-envelope-test
  (:require [clojure.test :refer :all]
            [memento.core :as c])
  (:import (java.util Arrays Random)
           (memento.base EntryMeta)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Load)))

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

(deftest compressed-plain-envelopes-round-trip-with-or-without-metadata-test
  (let [value (apply str (repeat 4000 "abcd"))]
    (are [encoded metadata]
      (let [raw encoded]
        (= {:tag EntryEnvelope/TYPE_PLAIN_DEFLATE
            :plain? true
            :under-1000-bytes? true
            :value value
            :as-map-entry [metadata value]}
           {:tag (aget raw 0)
            :plain? (EntryEnvelope/isPlainEntry raw)
            :under-1000-bytes? (< (alength raw) 1000)
            :value (EntryEnvelope/readEnvelope raw)
            :as-map-entry (EntryEnvelope/readAsMapEntry raw)}))
      (EntryEnvelope/writeEnvelope value) nil
      (EntryEnvelope/writeEnvelope value ::seg '(:arg1)) [::seg '(:arg1)])))

(deftest compressed-indexed-envelopes-round-trip-secondary-ids-and-args-test
  (let [value (apply str (repeat 4000 "abcd"))]
    (are [indexed args sec-ids]
      (let [raw (EntryEnvelope/writeEnvelope indexed ::seg args)
            ^EntryMeta hit (EntryEnvelope/readEnvelope raw)]
        (= {:tag EntryEnvelope/TYPE_INDEXED_DEFLATE
            :plain? false
            :under-1000-bytes? true
            :value value
            :sec-ids sec-ids
            :as-map-entry [[::seg args] value]}
           {:tag (aget raw 0)
            :plain? (EntryEnvelope/isPlainEntry raw)
            :under-1000-bytes? (< (alength raw) 1000)
            :value (EntryMeta/unwrap hit)
            :sec-ids (.getSecIds hit)
            :as-map-entry (EntryEnvelope/readAsMapEntry raw)}))
      (-> value (c/with-sec-id [:s 1]) (c/with-sec-id [:s 2])) '(:arg2) #{[:s 1] [:s 2]}
      (c/with-sec-id value [:s 9]) (list value) #{[:s 9]})))

(defn- same-byte-array? [^bytes expected actual]
  (and (bytes? actual) (Arrays/equals expected ^bytes actual)))

(deftest incompressible-values-round-trip-in-uncompressed-envelopes-test
  (let [value (byte-array 4000)]
    (.nextBytes (Random. 42) value)
    (let [plain (EntryEnvelope/writeEnvelope value ::seg '(:raw))
          indexed (EntryEnvelope/writeEnvelope (c/with-sec-id value [:s 3]) ::seg (list value))
          ^EntryMeta hit (EntryEnvelope/readEnvelope indexed)
          [plain-key plain-value] (EntryEnvelope/readAsMapEntry plain)
          [[segment args] indexed-value] (EntryEnvelope/readAsMapEntry indexed)]
      (is (= {:plain {:tag EntryEnvelope/TYPE_PLAIN
                      :plain? true
                      :value-matches? true
                      :as-map-key [::seg '(:raw)]
                      :as-map-value-matches? true}
              :indexed {:tag EntryEnvelope/TYPE_INDEXED
                        :plain? false
                        :value-matches? true
                        :sec-ids #{[:s 3]}
                        :as-map-segment ::seg
                        :as-map-args-match? [true]
                        :as-map-value-matches? true}}
             {:plain {:tag (aget plain 0)
                      :plain? (EntryEnvelope/isPlainEntry plain)
                      :value-matches? (same-byte-array? value (EntryEnvelope/readEnvelope plain))
                      :as-map-key plain-key
                      :as-map-value-matches? (same-byte-array? value plain-value)}
              :indexed {:tag (aget indexed 0)
                        :plain? (EntryEnvelope/isPlainEntry indexed)
                        :value-matches? (same-byte-array? value (EntryMeta/unwrap hit))
                        :sec-ids (.getSecIds hit)
                        :as-map-segment segment
                        :as-map-args-match? (mapv (partial same-byte-array? value) args)
                        :as-map-value-matches? (same-byte-array? value indexed-value)}})))))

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
