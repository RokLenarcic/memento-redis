(ns memento.redis.loader-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.base :as b]
            [memento.core :as c]
            [taoensso.carmine :as car])
  (:import (java.util ArrayList)
           (java.util UUID)
           (java.util.concurrent ConcurrentHashMap)
           (memento.base EntryMeta Segment)
           (memento.redis EntryEnvelope)
            (memento.redis.poll Load Loader MaintenanceWait MaintenanceWait$ForeignLoad)))

(use-fixtures :each util/fixture-wipe)

(defn other-load-marker?
  "Returns true if v is a load marker that is not this exact load marker."
  [v load-marker]
  (and (instance? UUID v)
       (not= load-marker v)))

(deftest abandon-indexed-load-test
  (doseq [n [1 501 1001]
          [label marker-state active epoch expected]
          [["missing marker" :missing :matching 6 0]
           ["foreign marker" :foreign :matching 6 0]
           ["active invalidation takes precedence" :ours :matching 6 -2]
           ["unrelated active invalidation" :ours :unrelated nil 1]
           ["expired invalidation record" :ours :stale nil 1]
           ["missing epochs" :ours nil nil 1]
           ["older epoch" :ours nil 4 1]
           ["equal epoch" :ours nil 5 1]
           ["newer epoch" :ours nil 6 -1]]]
    (testing (str label " with " n " secondary IDs")
      (util/wipe)
      (let [key (util/test-key :abandon)
            key-list (sec-index/keys-param-for-sec-idx util/test-keygen key (range n))
            epochs-key (nth key-list 3)
            active-key (nth key-list 4)
            invalidation (util/test-key :invalidation)
            marker (Load/newLoadMarker)
            stored-marker (when-not (= :missing marker-state)
                            (if (= :foreign marker-state) (Load/newLoadMarker) marker))]
        (when stored-marker (util/add-entry :abandon stored-marker))
        (car/wcar {}
          (when active
            (car/sadd active-key invalidation)
            (when-not (= :stale active)
              ;; A match at the end also exercises the final partial HMGET batch.
              (car/hset invalidation (if (= :matching active) (last key-list) "unrelated") 1)))
          (when epoch (car/hset epochs-key (last key-list) epoch)))
        (is (= expected
               (car/wcar {}
                 (car/lua loader/abandon-load-w-sec-script key-list
                          {:load-marker (car/raw (Load/loadMarkerBytes marker))
                           :validation-epoch 5}))))
        (is (= (when (#{0 -2} expected) stored-marker) (util/get-entry :abandon)))
        (is (= (if (and active (not= :stale active)) #{invalidation} #{})
               (set (car/wcar {} (car/smembers active-key)))))))))

(deftest write-envelope-test
  (are [v]
    (= v (do (util/add-entry "A" (EntryEnvelope/writeEnvelope v)) (util/get-entry "A")))
    :a-keyword
    "A STR"
    11
    114N
    nil
    true))

(deftest cached-entries-test
  (util/add-entry "A" "X")
  (util/add-entry "B" "Y")
  (util/add-entry "C" (Load/newLoadMarker))
  (let [ks (mapv #(vector (util/test-key %) (Load.)
                          (MaintenanceWait$ForeignLoad.))
                 ["A" "B" "C" "D"])
        results (loader/cached-entries {} ks)]
    (is (= #{(util/test-key "A")
             (util/test-key "B")
             (util/test-key "D")}
           (set (map first results))))
    (is (= [(nth ks 0) (nth ks 1) (nth ks 3)] (vec results)))
    (doseq [request results]
      (is (identical? (get (into {} (map (juxt first identity) ks)) (first request)) request))))
  (is (= nil (loader/cached-entries {} [])))
  (is (= nil (loader/cached-entries {} nil))))

(deftest refresh-load-markers-test
  (testing "Refreshes a load marker"
    (let [m (Load/newLoadMarker)]
      (util/add-entry "A" m)
        (loader/refresh-load-markers
          {}
          [(util/test-key "A")]
        (doto (ArrayList.) (.add (Load/loadMarkerBytes m)))
        1)
      (Thread/sleep 2000)
      (is (= nil (util/get-entry "A")))))
  (testing "Leaves markers that aren't ours alone"
    (let [our (Load/newLoadMarker)
          their (Load/newLoadMarker)]
      (util/add-entry "A" their)
        (loader/refresh-load-markers
          {}
          [(util/test-key "A")]
        (doto (ArrayList.) (.add (Load/loadMarkerBytes our)))
        1)
      (Thread/sleep 2000)
      (is (= their (util/get-entry "A"))))))

(deftest refresh-load-markers-batches-large-input-test
  (let [calls (atom [])
        n (inc (* 2 loader/marker-refresh-batch-size))
        keys (ArrayList. (mapv str (range n)))
        markers (ArrayList. (repeatedly n #(Load/loadMarkerBytes (Load/newLoadMarker))))]
    (with-redefs [loader/refresh-load-markers-script "script"
                  loader/refresh-load-marker-batch
                  (fn [_ batch-keys batch-markers _]
                    (swap! calls conj [(count batch-keys) (count batch-markers)]))]
      (loader/refresh-load-markers {} keys markers 5))
    (is (= [[1000 1000] [1000 1000] [1 1]] @calls))))

(deftest remove-load-markers-test
  (let [l (ConcurrentHashMap.)
        submap (ConcurrentHashMap.)
        foreign-load (doto (Load.) (.clearLoadMarker))]
    (util/add-entry "A" (Load/newLoadMarker))
    (util/add-entry "B" (Load/newLoadMarker))
    (.put l {} submap)
    (.put submap (util/test-key "A") (Load.))
    (.put submap (util/test-key "B") foreign-load)
    (loader/remove-load-markers l)
    (is (.isEmpty l))
    (is (nil? (util/get-entry "A")))
    (is (some? (util/get-entry "B")))))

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

(defn fetch [k load-marker load-ms fade-ms]
  (loader/fetch {} (util/test-key k)
                 (keys/epoch-key util/test-keygen)
                  (keys/active-invalidation-records-key util/test-keygen)
                (keys/entry-sec-index-key util/test-keygen (util/test-key k))
                 load-marker load-ms fade-ms))

(deftest fetch-response-shapes-test
  (let [marker (Load/newLoadMarker)
        entry-key (util/test-key :shapes)
        id-key (keys/sec-index-id-key util/test-keygen :shapes)
        record-key (keys/active-invalidation-key util/test-keygen "shapes")
        byte-values #(mapv (fn [v] (if (bytes? v) (vec v) v)) %)]
    (is (= [nil] (fetch :shapes marker 0 nil)))
    (is (= [nil (vec (Load/loadMarkerBytes marker)) 0]
           (byte-values (fetch :shapes marker 5000 nil))))
    (is (= [1 (vec (Load/loadMarkerBytes marker)) 0]
           (byte-values (fetch :shapes (Load/newLoadMarker) 5000 nil))))
    (util/add-entry :shapes :value)
    (is (= [1 (vec (EntryEnvelope/writeEnvelope :value)) 0]
           (byte-values (fetch :shapes marker 5000 nil))))
    (car/wcar {}
      (car/sadd id-key (keys/entry-sec-index-key util/test-keygen entry-key)))
    (sec-index/start-domain-invalidation! [{} util/test-keygen] [:shapes] "shapes")
    (let [record-bytes (car/wcar {} (car/parse-raw
                                    (car/smembers (keys/active-invalidation-records-key util/test-keygen))))]
      (doseq [load-ms [0 5000]]
        (is (= [nil (vec (first record-bytes))]
               (byte-values (fetch :shapes marker load-ms nil))))))
    (is (= 1 (car/wcar {} (car/exists record-key))))))

(defn- decode-fetch-v
  "Decode the raw v returned by `loader/fetch` into a test-friendly value
  using the same envelope rules as test-util/get-entry."
  [v]
  (cond
    (nil? v) nil
    (and (bytes? v) (Load/isLoadMarker v)) (Load/loadMarker v)
    (and (bytes? v) (pos? (alength ^bytes v))
         (or (= EntryEnvelope/TYPE_PLAIN (aget ^bytes v 0))
             (= EntryEnvelope/TYPE_INDEXED (aget ^bytes v 0))))
    (EntryMeta/unwrap (EntryEnvelope/readEnvelope v))
    :else v))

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

(deftest complete-test
  (testing "foreign load waits for maintenance, not the user function"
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
  (testing "our load, finish with non-cache"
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
  (testing "our load, finish with val"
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
  (testing "our load, marker has expired, finish with non-cache"
    (let [l (create-loader)
          [_ _ redis-val load :as start] (start-load l "C")
          _ (car/wcar {} (car/del (util/test-key "C")))
          [ret redis-after load-after] (deliver-val l start "C" (c/do-not-cache :some))]
       (is (nil? (.getLoadMarker load)))
       (is (= nil redis-after))
       (is (= (c/do-not-cache :some) ret))
      (is (= nil load-after))))
  (testing "our load, marker has expired, finish with val"
    (let [l (create-loader)
          [_ _ redis-val load :as start] (start-load l "C")
          _ (car/wcar {} (car/del (util/test-key "C")))
          [ret redis-after load-after] (deliver-val l start "C" :some)]
      (is (nil? (.getLoadMarker load)))
      (is (= :some redis-after))
      (is (= :some ret))
      (is (= nil load-after)))))

(deftest fetch-test
  (testing "load marker is set if not there"
    (let [load-marker (Load/newLoadMarker)
          [present? v validation-epoch] (fetch "A" load-marker 1000000 10000)]
      (is (not present?))
      (is (= load-marker (decode-fetch-v v)))
      (is (= 0 validation-epoch))
      (is (= load-marker (util/get-entry "A")))))
  (testing "load marker captures current Redis epoch"
    (car/wcar {} (car/set (keys/epoch-key util/test-keygen) 4))
    (let [load-marker (Load/newLoadMarker)
          [present? v validation-epoch] (fetch "epoch" load-marker 1000000 10000)]
      (is (not present?))
      (is (= load-marker (decode-fetch-v v)))
      (is (= 4 validation-epoch))))
  (testing "load marker is not set if there is a value already"
    (let [_ (util/add-entry "B" (EntryEnvelope/writeEnvelope 1))
          load-marker (Load/newLoadMarker)
          [present? v] (fetch "B" load-marker 1000000 10000)]
      (is present?)
      (is (= 1 (decode-fetch-v v)))
      (is (= 1 (util/get-entry "B")))))
  (testing "load marker fade is respected"
    (let [load-marker (Load/newLoadMarker)
          [present? v] (fetch "C" load-marker 1 10000)]
      (is (not present?))
      (is (= load-marker (decode-fetch-v v)))
      (Thread/sleep 10)
      (is (= nil (util/get-entry "C")))))
  (testing "load marker fade is not renewed on access"
    (let [_ (fetch "D" (Load/newLoadMarker) 1000 10000)
          load-marker (Load/newLoadMarker)
          [present? v] (fetch "D" load-marker 1000 10000)]
      (is present?)
      (is (other-load-marker? (decode-fetch-v v) load-marker))
      (is (other-load-marker? (util/get-entry "D") load-marker))
      (Thread/sleep 500)
      (fetch "D" load-marker 1000 10000)
      (Thread/sleep 750)
      (is (= nil (util/get-entry "D")))))
  (testing "fade is refreshed if normal value is there"
    (let [_ (util/add-entry "E" "ABC")
          _ (car/wcar {} (car/pexpire (util/test-key "E") 1000))
          load-marker (Load/newLoadMarker)
          [present? v] (fetch "E" load-marker 1000 1000)]
      (is present?)
      (is (= "ABC" (decode-fetch-v v)))
      (Thread/sleep 500)
      (fetch "E" load-marker 1000 1000)
      (Thread/sleep 750)
      (is (= "ABC" (util/get-entry "E")))))
  (testing "fetch missing key without putting a load marker"
    (let [load-marker (Load/newLoadMarker)
          [present? v] (fetch "missing" load-marker -1 nil)]
      (is (not present?))
      (is (= v nil))
      (is (= nil (util/get-entry "missing"))))))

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
  (let [l (create-loader :a false :none)
        loads (-> (.getMaint l) (.get {}))
        k (util/test-key :a)
        p (-> loads (.get k) (.getPromise))]
    (.invalidateByPred l {} #(= % k))
    (is (= b/absent (.getNow p)))
    (is (nil? (.get loads k)))))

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
