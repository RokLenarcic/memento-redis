(ns memento.redis.canonical
  "Canonical, self-delimiting binary encoding for Redis keys and digests.

  Produces identical bytes for values that are equal under Clojure `=`
  (`clojure.lang.Util/equiv`), recursively through nested collections:

  - Integers (`Byte`, `Short`, `Integer`, `Long`, `BigInt`, `BigInteger`) share
    one numeric domain (64-bit zigzag varint when fitting in signed `long`,
    canonical two's-complement `BigInteger` bytes outside that range).
  - Floating-point numbers (`Float`, `Double`) normalize to IEEE-754 `double`
    with `-0.0` canonicalized to `+0.0` and NaNs canonicalized via
    `Double/doubleToLongBits`.
  - `BigDecimal` values normalize via `.stripTrailingZeros`, matching Clojure's
    `compareTo == 0` equality (`1M`, `1.0M`, `1.00M`, `0E+5M`).
  - `Ratio` values remain distinct from integers, floats, and decimals.
  - All `Sequential` and `java.util.List` values share one sequential tag
    (vectors, lists, seqs, lazy seqs, ranges, queues, map entries, ArrayLists)
    and decode back to vectors.
  - All `IPersistentSet` and `java.util.Set` values share one set tag, with
    elements canonically encoded and sorted by unsigned byte order.
  - All non-record `IPersistentMap` and `java.util.Map` values share one map
    tag, with `(k, v)` pairs canonically encoded and sorted by unsigned byte
    order on keys (tie-breaking on values).
  - `IRecord` instances carry their class name and canonically sorted entries,
    staying distinct from plain maps and other record types.
  - Metadata on `IObj` values is ignored everywhere.
  - `byte[]` values are encoded by content under their own tag.
  - Other leaf types (`Date`, `java.time.*`, `URI`, enums, `deftype`, custom
    `nippy/extend-freeze` types) fall back to length-prefixed
    `nippy/freeze-to-out!` (with metadata stripped if `IObj`).

  Top-level key tails (`finish-with-tail!` / `read-tail!`) apply Nippy's LZ4
  compression under tag `0x14` only when the encoded tail exceeds 8 KB and
  compression reduces its size, leaving any uncompressed key prefix intact."
  (:require [taoensso.nippy :as nippy]
            [taoensso.nippy.compression :as nippy-comp])
  (:import (clojure.lang BigInt Counted IObj IPersistentMap IPersistentSet IRecord
                         Keyword Ratio Reflector RT Sequential Symbol)
           (java.io ByteArrayInputStream ByteArrayOutputStream DataInputStream DataOutputStream)
           (java.math BigDecimal BigInteger)
           (java.nio.charset StandardCharsets)
           (java.util Arrays Collection Comparator Iterator Map Map$Entry Set UUID)))

(set! *warn-on-reflection* true)

(def ^:private ^:const tag-nil (int 0x01))
(def ^:private ^:const tag-false (int 0x02))
(def ^:private ^:const tag-true (int 0x03))
(def ^:private ^:const tag-long (int 0x04))
(def ^:private ^:const tag-bigint (int 0x05))
(def ^:private ^:const tag-double (int 0x06))
(def ^:private ^:const tag-bigdecimal (int 0x07))
(def ^:private ^:const tag-ratio (int 0x08))
(def ^:private ^:const tag-char (int 0x09))
(def ^:private ^:const tag-string (int 0x0A))
(def ^:private ^:const tag-keyword (int 0x0B))
(def ^:private ^:const tag-symbol (int 0x0C))
(def ^:private ^:const tag-uuid (int 0x0D))
(def ^:private ^:const tag-seq (int 0x0E))
(def ^:private ^:const tag-set (int 0x0F))
(def ^:private ^:const tag-map (int 0x10))
(def ^:private ^:const tag-record (int 0x11))
(def ^:private ^:const tag-bytes (int 0x12))
(def ^:private ^:const tag-nippy (int 0x13))
(def ^:private ^:const tag-lz4 (int 0x14))

(def ^:private ^:const lz4-threshold-bytes (int 8192))

(def ^:private ^Comparator unsigned-bytes-comparator
  (reify Comparator
    (compare [_ a b]
      (Arrays/compareUnsigned ^bytes a ^bytes b))))

(def ^:private ^Comparator map-entry-bytes-comparator
  (reify Comparator
    (compare [_ a b]
      (let [^objects ea a
            ^objects eb b
            kc (Arrays/compareUnsigned ^bytes (aget ea 0) ^bytes (aget eb 0))]
        (if (zero? kc)
          (Arrays/compareUnsigned ^bytes (aget ea 1) ^bytes (aget eb 1))
          kc)))))

(defn- write-uvarint! [^ByteArrayOutputStream out ^long n]
  (loop [v n]
    (if (zero? (unsigned-bit-shift-right v 7))
      (.write out (int (bit-and v 0x7F)))
      (do
        (.write out (int (bit-or (bit-and v 0x7F) 0x80)))
        (recur (unsigned-bit-shift-right v 7))))))

(defn- read-uvarint ^long [^ByteArrayInputStream in]
  (loop [shift 0
         result 0]
    (let [b (.read in)]
      (when (neg? b)
        (throw (ex-info "Unexpected EOF while reading canonical varint" {})))
      (when (and (== shift 63) (> b 1))
        (throw (ex-info "Canonical varint overflow" {})))
      (let [result (bit-or result (bit-shift-left (long (bit-and b 0x7F)) shift))]
        (if (zero? (bit-and b 0x80))
          result
          (recur (+ shift 7) result))))))

(defn- zigzag-encode ^long [^long n]
  (bit-xor (bit-shift-left n 1) (bit-shift-right n 63)))

(defn- zigzag-decode ^long [^long n]
  (bit-xor (unsigned-bit-shift-right n 1) (unchecked-negate (bit-and n 1))))

(defn- write-svarint! [^ByteArrayOutputStream out ^long n]
  (write-uvarint! out (zigzag-encode n)))

(defn- read-svarint ^long [^ByteArrayInputStream in]
  (zigzag-decode (read-uvarint in)))

(defn- read-byte! ^long [^ByteArrayInputStream in]
  (let [b (.read in)]
    (when (neg? b)
      (throw (ex-info "Unexpected EOF while reading canonical key" {})))
    b))

(defn- read-exact-bytes ^bytes [^ByteArrayInputStream in ^long len]
  (when (neg? len)
    (throw (ex-info "Negative byte length in canonical key" {:len len})))
  (let [n (int len)
        buf (byte-array n)]
    (when (pos? n)
      (let [got (.read in buf 0 n)]
        (when-not (== got n)
          (throw (ex-info "Unexpected EOF while reading canonical bytes"
                          {:expected n :read got})))))
    buf))

(defn- write-long-be! [^ByteArrayOutputStream out ^long v]
  (.write out (int (bit-and (unsigned-bit-shift-right v 56) 0xFF)))
  (.write out (int (bit-and (unsigned-bit-shift-right v 48) 0xFF)))
  (.write out (int (bit-and (unsigned-bit-shift-right v 40) 0xFF)))
  (.write out (int (bit-and (unsigned-bit-shift-right v 32) 0xFF)))
  (.write out (int (bit-and (unsigned-bit-shift-right v 24) 0xFF)))
  (.write out (int (bit-and (unsigned-bit-shift-right v 16) 0xFF)))
  (.write out (int (bit-and (unsigned-bit-shift-right v 8) 0xFF)))
  (.write out (int (bit-and v 0xFF))))

(defn- read-long-be ^long [^ByteArrayInputStream in]
  (let [b0 (read-byte! in)
        b1 (read-byte! in)
        b2 (read-byte! in)
        b3 (read-byte! in)
        b4 (read-byte! in)
        b5 (read-byte! in)
        b6 (read-byte! in)
        b7 (read-byte! in)]
    (bit-or
      (bit-shift-left b0 56)
      (bit-shift-left b1 48)
      (bit-shift-left b2 40)
      (bit-shift-left b3 32)
      (bit-shift-left b4 24)
      (bit-shift-left b5 16)
      (bit-shift-left b6 8)
      b7)))

(defn- write-bytes-with-len! [^ByteArrayOutputStream out ^bytes bs]
  (let [len (alength bs)]
    (write-uvarint! out len)
    (when (pos? len)
      (.write out bs 0 len))))

(defn- write-utf8! [^ByteArrayOutputStream out ^String s]
  (write-bytes-with-len! out (.getBytes s StandardCharsets/UTF_8)))

(defn- read-utf8 ^String [^ByteArrayInputStream in]
  (let [^bytes bs (read-exact-bytes in (read-uvarint in))]
    (String. bs StandardCharsets/UTF_8)))

(defn- write-named! [^ByteArrayOutputStream out ^long tag ns-str name-str]
  (.write out (int tag))
  (if (nil? ns-str)
    (.write out 0)
    (do
      (.write out 1)
      (write-utf8! out ns-str)))
  (write-utf8! out name-str))

(defn- write-long-val! [^ByteArrayOutputStream out ^long n]
  (.write out tag-long)
  (write-svarint! out n))

(defn- write-biginteger! [^ByteArrayOutputStream out ^BigInteger bi]
  (if (< (.bitLength bi) 64)
    (write-long-val! out (.longValue bi))
    (do
      (.write out tag-bigint)
      (write-bytes-with-len! out (.toByteArray bi)))))

(defn- write-double-val! [^ByteArrayOutputStream out ^double d]
  (let [norm (if (== d 0.0) 0.0 d)]
    (.write out tag-double)
    (write-long-be! out (Double/doubleToLongBits norm))))

(declare write! encode)

(defn- write-seq! [^ByteArrayOutputStream out x]
  (.write out tag-seq)
  (if (and (instance? Iterable x)
           (or (instance? Counted x) (instance? Collection x)))
    (let [n (count x)]
      (write-uvarint! out n)
      (when (pos? n)
        (let [^Iterator it (.iterator ^Iterable x)]
          (while (.hasNext it)
            (write! out (.next it))))))
    (let [tmp (ByteArrayOutputStream. 64)]
      (loop [s (seq x)
             n 0]
        (if s
          (do
            (write! tmp (first s))
            (recur (next s) (inc n)))
          (do
            (write-uvarint! out n)
            (.writeTo tmp out)))))))

(defn- write-set! [^ByteArrayOutputStream out x]
  (.write out tag-set)
  (let [n (count x)]
    (write-uvarint! out n)
    (cond
      (zero? n) nil

      (== n 1)
      (write! out (first x))

      :else
      (let [^objects encoded (object-array n)]
        (if (instance? Iterable x)
          (let [^Iterator it (.iterator ^Iterable x)]
            (loop [i 0]
              (when (.hasNext it)
                (aset encoded i (encode (.next it)))
                (recur (inc i)))))
          (loop [s (seq x)
                 i 0]
            (when s
              (aset encoded i (encode (first s)))
              (recur (next s) (inc i)))))
        (Arrays/sort encoded unsigned-bytes-comparator)
        (dotimes [i n]
          (let [^bytes bs (aget encoded i)]
            (.write out bs 0 (alength bs))))))))

(defn- write-map-entries! [^ByteArrayOutputStream out x]
  (let [n (count x)]
    (write-uvarint! out n)
    (cond
      (zero? n) nil

      (== n 1)
      (let [^Map$Entry e (if (instance? Map x)
                           (.next (.iterator (.entrySet ^Map x)))
                           (first x))]
        (write! out (.getKey e))
        (write! out (.getValue e)))

      :else
      (let [^objects encoded (object-array n)]
        (if (instance? Map x)
          (let [^Iterator it (.iterator (.entrySet ^Map x))]
            (loop [i 0]
              (when (.hasNext it)
                (let [^Map$Entry e (.next it)
                      ^objects pair (object-array 2)]
                  (aset pair 0 (encode (.getKey e)))
                  (aset pair 1 (encode (.getValue e)))
                  (aset encoded i pair)
                  (recur (inc i))))))
          (loop [s (seq x)
                 i 0]
            (when s
              (let [^Map$Entry e (first s)
                    ^objects pair (object-array 2)]
                (aset pair 0 (encode (.getKey e)))
                (aset pair 1 (encode (.getValue e)))
                (aset encoded i pair)
                (recur (next s) (inc i))))))
        (Arrays/sort encoded map-entry-bytes-comparator)
        (dotimes [i n]
          (let [^objects pair (aget encoded i)
                ^bytes kb (aget pair 0)
                ^bytes vb (aget pair 1)]
            (.write out kb 0 (alength kb))
            (.write out vb 0 (alength vb))))))))

(defn- write-nippy-fallback! [^ByteArrayOutputStream out x]
  (let [v (if (and (instance? IObj x) (some? (.meta ^IObj x)))
            (with-meta x nil)
            x)
        tmp (ByteArrayOutputStream. 32)
        dos (DataOutputStream. tmp)]
    (nippy/freeze-to-out! dos v)
    (.flush dos)
    (.write out tag-nippy)
    (write-bytes-with-len! out (.toByteArray tmp))))

(defn write!
  "Writes an uncompressed, self-delimiting canonical binary representation of x
  into out."
  [^ByteArrayOutputStream out x]
  (cond
    (nil? x)
    (.write out tag-nil)

    (string? x)
    (do
      (.write out tag-string)
      (write-utf8! out ^String x))

    (keyword? x)
    (write-named! out tag-keyword (namespace ^Keyword x) (name ^Keyword x))

    (or (instance? Long x)
        (instance? Integer x)
        (instance? Short x)
        (instance? Byte x))
    (write-long-val! out (.longValue ^Number x))

    (instance? Boolean x)
    (.write out (if ^Boolean x tag-true tag-false))

    (instance? UUID x)
    (let [^UUID u x]
      (.write out tag-uuid)
      (write-long-be! out (.getMostSignificantBits u))
      (write-long-be! out (.getLeastSignificantBits u)))

    (symbol? x)
    (write-named! out tag-symbol (namespace ^Symbol x) (name ^Symbol x))

    (char? x)
    (let [c (int (.charValue ^Character x))]
      (.write out tag-char)
      (.write out (unsigned-bit-shift-right c 8))
      (.write out (bit-and c 0xFF)))

    (or (instance? Double x)
        (instance? Float x))
    (write-double-val! out (.doubleValue ^Number x))

    (instance? BigInt x)
    (let [^BigInt bi x]
      (if (nil? (.-bipart bi))
        (write-long-val! out (.-lpart bi))
        (write-biginteger! out (.-bipart bi))))

    (instance? BigInteger x)
    (write-biginteger! out ^BigInteger x)

    (instance? BigDecimal x)
    (let [^BigDecimal stripped (.stripTrailingZeros ^BigDecimal x)]
      (.write out tag-bigdecimal)
      (write-svarint! out (.scale stripped))
      (write-bytes-with-len! out (.toByteArray (.unscaledValue stripped))))

    (instance? Ratio x)
    (let [^Ratio r x]
      (.write out tag-ratio)
      (write-bytes-with-len! out (.toByteArray (.-numerator r)))
      (write-bytes-with-len! out (.toByteArray (.-denominator r))))

    (bytes? x)
    (do
      (.write out tag-bytes)
      (write-bytes-with-len! out ^bytes x))

    (instance? IRecord x)
    (do
      (.write out tag-record)
      (write-utf8! out (.getName (class x)))
      (write-map-entries! out x))

    (or (instance? IPersistentMap x)
        (instance? Map x))
    (do
      (.write out tag-map)
      (write-map-entries! out x))

    (or (instance? IPersistentSet x)
        (instance? Set x))
    (write-set! out x)

    (or (instance? Sequential x)
        (instance? java.util.List x))
    (write-seq! out x)

    :else
    (write-nippy-fallback! out x)))

(defn encode
  "Returns the uncompressed canonical binary encoding of x as a byte[]."
  ^bytes [x]
  (let [out (ByteArrayOutputStream. 32)]
    (write! out x)
    (.toByteArray out)))

(defn finish-with-tail!
  "Writes x canonically into out and returns the complete byte[].
  If the encoded tail exceeds 8 KB and LZ4 compression shrinks it, replaces only
  the tail with [0x14][lz4-bytes] while leaving any leading prefix bytes in out
  untouched."
  ^bytes [^ByteArrayOutputStream out x]
  (let [tail-start (.size out)]
    (write! out x)
    (let [full (.toByteArray out)
          tail-len (- (alength full) tail-start)]
      (if (> tail-len lz4-threshold-bytes)
        (let [tail (Arrays/copyOfRange full tail-start (alength full))
              ^bytes compressed (nippy-comp/compress nippy/lz4-compressor tail)
              comp-len (alength compressed)]
          (if (< (inc comp-len) tail-len)
            (let [res (byte-array (+ tail-start 1 comp-len))]
              (System/arraycopy full 0 res 0 tail-start)
              (aset res tail-start (byte tag-lz4))
              (System/arraycopy compressed 0 res (inc tail-start) comp-len)
              res)
            full))
        full))))

(declare read!)

(defn- read-map! [^ByteArrayInputStream in]
  (let [n (int (read-uvarint in))]
    (if (zero? n)
      {}
      (loop [i 0
             m (transient {})]
        (if (< i n)
          (let [k (read! in)
                v (read! in)]
            (recur (inc i) (assoc! m k v)))
          (persistent! m))))))

(defn- read-tagged! [^ByteArrayInputStream in ^long tag]
  (case tag
    1 nil
    2 false
    3 true
    4 (read-svarint in)
    5 (let [^bytes bs (read-exact-bytes in (read-uvarint in))]
        (BigInt/fromBigInteger (BigInteger. bs)))
    6 (Double/longBitsToDouble (read-long-be in))
    7 (let [scale (int (read-svarint in))
            ^bytes bs (read-exact-bytes in (read-uvarint in))
            unscaled (BigInteger. bs)]
        (BigDecimal. unscaled scale))
    8 (let [^bytes nb (read-exact-bytes in (read-uvarint in))
            ^bytes db (read-exact-bytes in (read-uvarint in))]
        (Ratio. (BigInteger. nb) (BigInteger. db)))
    9 (let [hi (read-byte! in)
            lo (read-byte! in)]
        (char (bit-or (bit-shift-left hi 8) lo)))
    10 (read-utf8 in)
    11 (let [has-ns (read-byte! in)
             ns-str (when-not (zero? has-ns) (read-utf8 in))
             name-str (read-utf8 in)]
         (if ns-str (keyword ns-str name-str) (keyword name-str)))
    12 (let [has-ns (read-byte! in)
             ns-str (when-not (zero? has-ns) (read-utf8 in))
             name-str (read-utf8 in)]
         (if ns-str (symbol ns-str name-str) (symbol name-str)))
    13 (let [msb (read-long-be in)
             lsb (read-long-be in)]
         (UUID. msb lsb))
    14 (let [n (int (read-uvarint in))]
         (if (zero? n)
           []
           (loop [i 0
                  v (transient [])]
             (if (< i n)
               (recur (inc i) (conj! v (read! in)))
               (persistent! v)))))
    15 (let [n (int (read-uvarint in))]
         (if (zero? n)
           #{}
           (loop [i 0
                  s (transient #{})]
             (if (< i n)
               (recur (inc i) (conj! s (read! in)))
               (persistent! s)))))
    16 (read-map! in)
    17 (let [cls-name (read-utf8 in)
             m (read-map! in)
             cls (RT/classForName cls-name)]
         (Reflector/invokeStaticMethod cls "create" (object-array [m])))
    18 (read-exact-bytes in (read-uvarint in))
    19 (let [^bytes buf (read-exact-bytes in (read-uvarint in))]
         (nippy/thaw-from-in! (DataInputStream. (ByteArrayInputStream. buf))))
    (throw (ex-info "Unknown canonical tag" {:tag tag}))))

(defn read!
  "Reads one uncompressed canonical value from in."
  [^ByteArrayInputStream in]
  (read-tagged! in (read-byte! in)))

(defn read-tail!
  "Reads a canonical tail from in, transparently decompressing an LZ4-wrapped
  tail (`0x14`) if present."
  [^ByteArrayInputStream in]
  (let [tag (read-byte! in)]
    (if (== tag tag-lz4)
      (let [remaining (.available in)
            compressed (read-exact-bytes in remaining)
            ^bytes raw (nippy-comp/decompress nippy/lz4-compressor compressed)]
        (read! (ByteArrayInputStream. raw)))
      (read-tagged! in tag))))

(defn decode
  "Decodes a canonical byte[] (uncompressed or LZ4 tail) back to a Clojure value."
  [^bytes bs]
  (read-tail! (ByteArrayInputStream. bs)))
