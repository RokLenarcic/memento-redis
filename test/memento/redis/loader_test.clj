(ns memento.redis.loader-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.loader :as loader]
            [memento.base :as b]
            [memento.core :as c]
            [taoensso.carmine :as car])
  (:import (java.util UUID)
           (java.util.concurrent ConcurrentHashMap)
           (memento.base EntryMeta Segment)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Load Loader MaintenanceWait$ForeignLoad)))

(use-fixtures :each util/fixture-wipe)

(deftest write-envelope-test
  (are [v]
    (= v (do (util/add-entry "A" (EntryEnvelope/writeEnvelope v)) (util/get-entry "A")))
    :a-keyword
    "A STR"
    11
    114N
    nil
    true))

(defn create-loader
  "local-maker is boolean
   marker can be :none :our :their, which describes which marker is in the DB

   returns Loader"
  ([] (Loader. util/test-keygen nil nil nil nil nil false (ConcurrentHashMap.) loader/support))
  ([k local-marker? marker]
   (create-loader k local-marker? marker nil nil))
  ([k local-marker? marker ttl-ms fade-ms]
   (let [loader (Loader. util/test-keygen nil nil (when ttl-ms [ttl-ms :ms]) (when fade-ms [fade-ms :ms]) nil false (ConcurrentHashMap.) loader/support)
          entry (Load.)]
     (when-not local-marker?
        (.clearLoadMarker entry))
     (.put (.connMap loader {}) (util/test-key k) entry)
     (case marker
       :none nil
       :our (util/add-entry k (.getLoadMarker entry))
       :their (util/add-entry k (Load/newLoadMarker)))
     loader)))

(defn load-for [^Loader loader k] (get-in (.getMaint loader) [{} (util/test-key k)]))

(deftest malformed-entry-is-cleaned-up-on-read-test
  (let [^Loader l (create-loader)
        k (util/test-key :malformed)
        segment (Segment. (constantly :fresh) identity "" {})]
    (are [raw]
      (do
        (util/add-entry :malformed raw)
        (let [loaded (.get l {} segment nil k)]
          (util/add-entry :malformed raw)
          (= [:fresh b/absent 0]
             [loaded (.ifCached l {} segment k) (car/wcar {} (car/exists k))])))
      (byte-array [EntryEnvelope/TYPE_PLAIN_DEFLATE 0 0])
      (byte-array [EntryEnvelope/TYPE_INDEXED_DEFLATE 0 0 0 3 7 0 0])
      (byte-array [EntryEnvelope/TYPE_PLAIN])
      (byte-array [0x7f]))))

(deftest corrupt-entry-cleanup-preserves-a-concurrent-replacement-test
  (let [^Loader l (create-loader)
        k (util/test-key :replaced-malformed)
        fetch loader/fetch
        segment (Segment. (constantly :recomputed) identity "" {})]
    (util/add-entry :replaced-malformed (byte-array [EntryEnvelope/TYPE_PLAIN_DEFLATE]))
    (with-redefs [loader/fetch (fn [& args]
                                (let [reply (apply fetch args)]
                                  (when (= 1 (alength ^bytes (second reply)))
                                    (util/add-entry :replaced-malformed :replacement))
                                  reply))]
      (is (= [:replacement :replacement]
             [(.get l {} segment nil k) (util/get-entry :replaced-malformed)])))))

(deftest if-cached-skips-released-do-not-cache-result-test
  (let [^Loader l (create-loader)
        conn {}
        loads (.connMap l conn)
        k (util/test-key :no-cache)
        segment (Segment. identity identity "" {})
        load (proxy [Load] []
               (getPromise []
                 ;; Simulate owner completion after ifCached has captured this Load.
                 (let [p (proxy-super getPromise)]
                   (.remove loads k)
                   (.deliver p (c/do-not-cache :transient))
                   (.releaseResult p)
                   p)))]
    (.put loads k load)
    (is (identical? EntryMeta/absent (.ifCached l conn segment k)))))

(defn start-load [loader k]
  (let [p (promise)
        s (Segment. (fn [] (deref p 10000 :timeout)) nil "" {})
        ret (future (.get loader {} s nil (util/test-key k)))]
    (Thread/sleep 200)
    [p ret (util/get-entry k) (load-for loader k)]))

(defn deliver-val [loader start k v]
  (deliver (first start) v)
  [(deref (second start) 1000 :deliver-timeout) (util/get-entry k) (load-for loader k)])

(deftest lookup-test
  (testing "if no entry and nothing in redis, create and return maintenance entry"
    (let [l (create-loader)
          [p ret redis-val load :as start] (start-load l :x1)]
      (is (= (.getLoadMarker load) redis-val))
      (is (not (realized? ret)))
      (deliver p nil)
      (is (nil? (deref ret 5000 :timeout)))))
  (testing "if no entry and there's a load marker there, have load that is awaiting"
    (let [l (create-loader)
          marker (Load/newLoadMarker)
          _ (util/add-entry :x2 marker)
          [p ret redis-val load] (start-load l :x2)]
      (is (= nil (.getLoadMarker load)))
      (is (instance? UUID redis-val))
      (is (not (realized? ret)))
      (util/add-entry :x2 "10")
      (loader/maintenance-step (.getMaint l) false)
      (is (= "10" (deref ret 5000 :timeout)))))
  (testing "if no entry and there's a value there, return value without any load there"
    (let [l (create-loader)
          _ (util/add-entry :x3 "55")
          [p ret redis-val load] (start-load l :x3)]
      (is (realized? ret))
      (is (= nil load))
      (is (= "55" (deref ret 5000 :timeout))))))

(deftest foreign-load-waits-for-maintenance-test
  (let [l (create-loader)
        marker (Load/newLoadMarker)
        _ (util/add-entry "A" marker)
        [p ret redis-val load] (start-load l "A")]
    (try
      (deliver p :unused)
      (is (= marker redis-val))
      (is (nil? (.getLoadMarker load)))
       (is (instance? MaintenanceWait$ForeignLoad (.getMaintenanceWait load)))
      (is (not (realized? ret)))
      (util/add-entry "A" :some)
      (loader/maintenance-step (.getMaint l) false)
      (is (= :some (deref ret 5000 :timeout)))
      (is (nil? (load-for l "A")))
      (finally (future-cancel ret)))))

(deftest owned-load-returns-uncacheable-value-test
  ;; our load, should delete redis marker and deliver local
  (let [l (create-loader)
        [_ _ redis-val load :as start] (start-load l "B")
        _ (is (= (.getLoadMarker load) redis-val))
        [ret redis-after load-after] (deliver-val l start "B" (c/do-not-cache :some))]
    (is (nil? (.getLoadMarker load)))
    ;;
    (is (= (c/do-not-cache :some) ret))
    (is (= nil redis-after))
    (is (= nil load-after))))

(deftest owned-load-publishes-value-test
  ;; our load, should delete redis marker and deliver local
  (let [l (create-loader)
        [_ _ redis-val load :as start] (start-load l "B")
        _ (is (= (.getLoadMarker load) redis-val))
        [ret redis-after load-after] (deliver-val l start "B" :some)]
    (is (nil? (.getLoadMarker load)))
    ;;
    (is (= :some ret))
    (is (= :some redis-after))
    (is (= nil load-after))))

(deftest lost-marker-still-returns-uncacheable-value-test
  (let [l (create-loader)
        [_ _ redis-val load :as start] (start-load l "C")
        _ (car/wcar {} (car/del (util/test-key "C")))
        [ret redis-after load-after] (deliver-val l start "C" (c/do-not-cache :some))]
     (is (nil? (.getLoadMarker load)))
     (is (= nil redis-after))
     (is (= (c/do-not-cache :some) ret))
    (is (= nil load-after))))

(deftest lost-marker-retries-and-publishes-value-test
  (let [l (create-loader)
        [_ _ redis-val load :as start] (start-load l "C")
        _ (car/wcar {} (car/del (util/test-key "C")))
        [ret redis-after load-after] (deliver-val l start "C" :some)]
    (is (nil? (.getLoadMarker load)))
    (is (= :some redis-after))
    (is (= :some ret))
    (is (= nil load-after))))

(deftest maintenance-skips-foreign-load-without-wait-test
  (let [l (create-loader :a false :none)
        load (load-for l :a)
        calls (atom [])]
    (with-redefs [loader/cached-entries (fn [_ requests] (swap! calls into requests) nil)]
      (loader/maintenance-step (.getMaint l) false))
    (is (empty? @calls))
    (is (identical? load (load-for l :a)))
    (is (not (.isInvalid (.getPromise load))))))

(deftest invalidate-by-pred-removes-and-releases-load-test
  (are [match-result invalidated?]
    (let [l (create-loader :a false :none)
          ^Load load (load-for l :a)
          p (.getPromise load)]
      (.invalidateByPred l {} (constantly match-result))
      (= [(when-not invalidated? load) invalidated? b/absent]
         [(load-for l :a) (.isInvalid p) (.getNow p)]))
    true true
    "match" true
    false false
    nil false))

(deftest invalidation-wins-loader-exception-race-test
  (let [l (create-loader)
        started (promise)
        release (promise)
        k (util/test-key :exception-race)
        segment (Segment. (fn []
                            (deliver started true)
                            (try
                              @release
                              (catch InterruptedException _))
                            (throw (ex-info "discarded failure" {})))
                          nil "" {})
        result (future
                 (try
                   (.get l {} segment nil k)
                   (catch Throwable t t)))]
    @started
    (.invalidate l {} k)
    (deliver release true)
    (is (identical? b/absent @result))))

(deftest same-jvm-joiner-shares-stored-value-test
  (let [l (create-loader)
        k :coalesce-key
        value (c/with-sec-id "VAL" ::coalesced)
        gate (promise)
        s (Segment. (fn [] (deref gate 10000 :timeout) value) nil "" {})
        loader-fut (future (.get l {} s nil (util/test-key k)))
        _ (Thread/sleep 200)
        first-load (load-for l k)
        joiner-fut (future (.get l {} s nil (util/test-key k)))
        _ (Thread/sleep 200)
        joiner-load (load-for l k)]
    (is (some? first-load))
    (is (identical? first-load joiner-load))
    (deliver gate :go)
    (is (= [value value] [(deref loader-fut 5000 :loader-timeout)
                          (deref joiner-fut 5000 :joiner-timeout)]))))

(deftest expired-marker-retries-on-same-load-test
  (doseq [no-cache? [false true]]
    (let [l (create-loader)
          k (util/test-key :expired)
          loads (atom [])
          markers (atom [])
          segment (Segment. (fn []
                              (let [load (load-for l :expired)]
                                (swap! loads conj load)
                                (swap! markers conj (.getLoadMarker load))
                                (when (= 1 (count @loads))
                                  (car/wcar {} (car/del k)))
                                (if no-cache? (c/do-not-cache :retried) :retried)))
                            nil "" {})]
      (is (= (if no-cache? (c/do-not-cache :retried) :retried)
             (.get l {} segment nil k)))
      (is (= 2 (count @loads)))
      (is (apply identical? @loads))
      (is (= 2 (count (set @markers))))
      (is (= (when-not no-cache? :retried) (util/get-entry :expired)))
      (car/wcar {} (car/del k)))))
