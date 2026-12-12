(ns memento.redis.loader-test
  (:require [clojure.test :refer :all]
            [memento.redis.test-util :as util]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.base :as b]
            [memento.core :as c]
            [taoensso.carmine :as car]
            [taoensso.carmine.protocol :as protocol])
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
              ;; Exercise a match on the last candidate ID.
              (car/hset invalidation (if (= :matching active) (last key-list) "unrelated") 1)))
          (when epoch (car/hset epochs-key (last key-list) epoch)))
        (is (= expected
               (car/wcar {}
                 (car/lua loader/abandon-load-w-sec-script key-list
                          {:load-marker (car/raw (Load/loadMarkerBytes marker))
                           :validation-epoch 5}))))
        (is (= (when (#{0 -2} expected) stored-marker) (util/get-entry :abandon)))
        (is (= (if (and active (not= :stale active)) #{invalidation} #{})
               (util/key-set (car/wcar {} (car/smembers active-key)))))))))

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

(deftest read-envelope-test
  (testing "returns EntryMeta/absent for null, empty, load marker, and unknown tags"
    (are [raw] (identical? EntryMeta/absent (EntryEnvelope/readEnvelope raw))
      nil
      (byte-array 0)
      (Load/loadMarkerBytes (Load/newLoadMarker))
      (byte-array [(byte 0x7f) (byte 1) (byte 2)])))
  (testing "round-trips plain, nil, and indexed envelopes"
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
  (testing "writeEnvelope with key metadata and readAsMapEntry"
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
              :no-meta-as-map (EntryEnvelope/readAsMapEntry no-meta-bytes)})))))

(deftest positive-system-property-validation-test
  (let [prop "memento.redis.test.positive_prop"]
    (try
      (System/clearProperty prop)
      (is (= [42 7]
             [(MaintenanceWait/positiveLongProperty prop 42)
              (MaintenanceWait/positiveIntProperty prop 7)]))
      (System/setProperty prop "15")
      (is (= [15 15]
             [(MaintenanceWait/positiveLongProperty prop 42)
              (MaintenanceWait/positiveIntProperty prop 7)]))
      (are [bad-val]
        (do
          (System/setProperty prop bad-val)
          (and (try (MaintenanceWait/positiveLongProperty prop 42) false (catch IllegalArgumentException _ true))
               (try (MaintenanceWait/positiveIntProperty prop 7) false (catch IllegalArgumentException _ true))))
        "0"
        "-1"
        "not-a-number"
        "")
      (finally
        (System/clearProperty prop)))))

(deftest minimum-integer-system-property-validation-test
  (let [prop "memento.redis.test.min_int_prop"]
    (try
      (System/clearProperty prop)
      (is (= 5 (MaintenanceWait/minIntProperty prop 5 5)))
      (are [value] (do
                     (System/setProperty prop (str value))
                     (= value (MaintenanceWait/minIntProperty prop 5 5)))
        5 10)
      (are [value] (thrown-with-msg? IllegalArgumentException #"must be at least 5"
                                    (do
                                      (System/setProperty prop (str value))
                                      (MaintenanceWait/minIntProperty prop 5 5)))
        -1 0 1 4)
      (finally
        (System/clearProperty prop)))))

(deftest remove-load-markers-test
  (testing "removes only matching Redis markers and retains the emptied connection maps"
    (let [l (ConcurrentHashMap.)
          submap (ConcurrentHashMap.)
          empty-submap (ConcurrentHashMap.)
          foreign-only-submap (ConcurrentHashMap.)
          our-load (Load.)
          stale-load (Load.)
          value-load (Load.)
          foreign-load (doto (Load.) (.clearLoadMarker))
          foreign-marker (Load/newLoadMarker)
          other-marker (Load/newLoadMarker)]
      (util/add-entry "A" (.getLoadMarker our-load))
      (util/add-entry "B" foreign-marker)
      (util/add-entry "C" other-marker)
      (util/add-entry "D" :cached-val)
      (.put submap (util/test-key "A") our-load)
      (.put submap (util/test-key "B") foreign-load)
      (.put submap (util/test-key "C") stale-load)
      (.put submap (util/test-key "D") value-load)
      (.put foreign-only-submap (util/test-key "B") foreign-load)
      (.put l {} submap)
      (.put l {:spec {:host "unused-empty"}} empty-submap)
      (.put l {:spec {:host "unused-foreign-only"}} foreign-only-submap)
      (loader/remove-load-markers l)
      (is (= {:same-connections? true
              :empty-load-maps? true
              :a nil
              :b foreign-marker
              :c other-marker
              :d :cached-val}
             {:same-connections? (and (identical? submap (.get l {}))
                                      (identical? empty-submap (.get l {:spec {:host "unused-empty"}}))
                                      (identical? foreign-only-submap (.get l {:spec {:host "unused-foreign-only"}})))
              :empty-load-maps? (every? empty? (vals l))
              :a (util/get-entry "A")
              :b (util/get-entry "B")
              :c (util/get-entry "C")
              :d (util/get-entry "D")}))))
  (testing "batches large marker removals"
    (let [l (ConcurrentHashMap.)
          submap (ConcurrentHashMap.)
          calls (atom [])
          n (inc (* 2 loader/marker-refresh-batch-size))]
      (dotimes [i n]
        (.put submap (str "k-" i) (Load.)))
      (.put l {} submap)
      (with-redefs [loader/remove-load-marker-batch
                    (fn [_ batch-keys batch-markers]
                      (swap! calls conj [(count batch-keys) (count batch-markers)]))]
        (loader/remove-load-markers l))
      (is (= {:empty-loads? true :batches [[1000 1000] [1000 1000] [1 1]]}
             {:empty-loads? (.isEmpty submap) :batches @calls})))))

(deftest remove-load-markers-reports-failures-after-other-connections-test
  (let [maint (ConcurrentHashMap.)
        calls (atom [])
        first-failure (ex-info "First connection failed" {})
        second-failure (ex-info "Second connection failed" {})]
    (doseq [conn [:a :b :c]]
      (.put maint conn (doto (ConcurrentHashMap.) (.put "load" (Load.)))))
    (with-redefs [loader/remove-load-marker-batch
                  (fn [conn _ _]
                    (case (count (swap! calls conj conn))
                      1 (throw first-failure)
                      2 (throw second-failure)
                      nil))]
      (let [failure (try (loader/remove-load-markers maint)
                         (catch Exception e e))]
        (is (= {:connections {:a 1 :b 1 :c 1}
                :failure first-failure
                :suppressed [second-failure]
                :loads [[] [] []]}
               {:connections (frequencies @calls)
                :failure failure
                :suppressed (some-> failure .getSuppressed vec)
                :loads (mapv (comp vec keys) (vals maint))}))))))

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

(defn fetch [k load-marker load-ms fade-ms]
  (loader/fetch {} (util/test-key k)
                 (keys/epoch-key util/test-keygen)
                  (keys/active-invalidation-records-key util/test-keygen)
                (keys/entry-sec-index-key util/test-keygen (util/test-key k))
                 load-marker load-ms fade-ms))

(deftest fetch-response-shapes-test
  (let [marker (Load/newLoadMarker)
        entry-key (util/test-key :shapes)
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
    (loader/put-value {} util/test-keygen entry-key (c/with-sec-id :value :shapes) nil)
    (sec-index/start-domain-invalidation! [{} util/test-keygen] [:shapes] "shapes")
    (let [record-bytes (car/wcar {} (car/parse-raw
                                    (car/smembers (keys/active-invalidation-records-key util/test-keygen))))]
      (doseq [load-ms [0 5000]]
        (is (= [nil (vec (first record-bytes))]
               (byte-values (fetch :shapes marker load-ms nil))))))
    (is (= 1 (car/wcar {} (car/exists record-key))))))

(defn- with-sec-ids [v ids]
  (reduce c/with-sec-id v ids))

(deftest fetch-active-invalidation-modes-and-batching-test
  (let [marker (Load/newLoadMarker)
        active-key (keys/active-invalidation-records-key util/test-keygen)
        byte-values #(mapv (fn [v] (if (bytes? v) (vec v) v)) %)]
    (testing "plain hit skips active-invalidation scan"
      (util/wipe)
      (let [expired (keys/active-invalidation-key util/test-keygen "expired")
            live (keys/active-invalidation-key util/test-keygen "live")
            id-key (keys/sec-index-id-key util/test-keygen :unrelated)]
        (util/add-entry :plain :plain-val)
        (car/wcar {}
          (car/sadd active-key expired live)
          (car/hset live id-key 1))
        (is (= {:reply [1 (vec (EntryEnvelope/writeEnvelope :plain-val)) 0]
                :active #{expired live}}
               {:reply (byte-values (fetch :plain marker 5000 nil))
                :active (util/key-set (car/wcar {} (car/smembers active-key)))}))))
    (testing "indexed hit batches HMGET across 500-ID boundary and cleans expired records"
      (doseq [n [1 501 1001]]
        (util/wipe)
        (let [entry-key (util/test-key :indexed)
              sec-ids (vec (range n))
              value (with-sec-ids :indexed-val sec-ids)
              expired (keys/active-invalidation-key util/test-keygen "expired")
              unrelated (keys/active-invalidation-key util/test-keygen "unrelated")
              matching (keys/active-invalidation-key util/test-keygen "matching")
              last-id-key (keys/sec-index-id-key util/test-keygen (peek sec-ids))]
          (loader/put-value {} util/test-keygen entry-key value nil)
          (car/wcar {}
            (car/sadd active-key expired unrelated)
            (car/hset unrelated (keys/sec-index-id-key util/test-keygen :other) 1))
          (is (= {:reply [1 (vec (EntryEnvelope/writeEnvelope value)) 0]
                  :active #{unrelated}}
                 {:reply (byte-values (fetch :indexed marker 5000 nil))
                  :active (util/key-set (car/wcar {} (car/smembers active-key)))}))
          (car/wcar {}
            (car/sadd active-key matching)
            (car/hset matching last-id-key 1))
          (is (= [nil (vec (protocol/byte-str matching))]
                 (byte-values (fetch :indexed marker 5000 nil)))))))
    (testing "legacy indexed hit (0x01 + reverse hash) checks active invalidations past 500 IDs"
      (util/wipe)
      (let [entry-key (util/test-key :legacy)
            reverse-key (keys/entry-sec-index-key util/test-keygen entry-key)
            id-keys (mapv #(keys/sec-index-id-key util/test-keygen %) (range 501))
            matching (keys/active-invalidation-key util/test-keygen "legacy-match")]
        (util/add-entry :legacy :legacy-val)
        (car/wcar {}
          (car/hset reverse-key "__memento_entry__" entry-key)
          (doseq [id-key id-keys]
            (car/hset reverse-key id-key 1)))
        (is (= [1 (vec (EntryEnvelope/writeEnvelope :legacy-val)) 1]
               (byte-values (fetch :legacy marker 5000 nil))))
        (car/wcar {}
          (car/sadd active-key matching)
          (car/hset matching (peek id-keys) 1))
        (is (= [nil (vec (protocol/byte-str matching))]
               (byte-values (fetch :legacy marker 5000 nil))))))))

(deftest finish-load-w-sec-batching-test
  (doseq [n [1 501 1001]
          [label marker-state active epoch cutoff expected]
          [["missing marker" :missing :matching 6 nil 0]
           ["foreign marker" :foreign :matching 6 nil 0]
           ["active invalidation on last ID takes precedence" :ours :matching 6 nil -2]
           ["unrelated active invalidation stores value and indexes" :ours :unrelated nil nil 1]
           ["expired invalidation record is pruned and stores" :ours :stale nil nil 1]
           ["cutoff newer than validation epoch rejects" :ours nil nil 6 -1]
           ["newer epoch on last ID rejects" :ours nil 6 nil -1]
           ["equal epoch on last ID stores" :ours nil 5 nil 1]]]
    (testing (str label " with " n " secondary IDs")
      (util/wipe)
      (let [key (util/test-key :finish)
            sec-ids (vec (range n))
            value (with-sec-ids :loaded sec-ids)
            key-list (sec-index/keys-param-for-sec-idx util/test-keygen key sec-ids)
            indexes-key (nth key-list 1)
            epochs-key (nth key-list 3)
            active-key (nth key-list 4)
            reverse-key (nth key-list 5)
            id-keys (subvec key-list 6)
            invalidation (util/test-key :invalidation)
            marker (Load/newLoadMarker)
            stored-marker (when-not (= :missing marker-state)
                            (if (= :foreign marker-state) (Load/newLoadMarker) marker))]
        (when stored-marker (util/add-entry :finish stored-marker))
        (car/wcar {}
          (when active
            (car/sadd active-key invalidation)
            (when-not (= :stale active)
              (car/hset invalidation (if (= :matching active) (peek id-keys) "unrelated") 1)))
          (when cutoff (car/hset epochs-key epochs-key cutoff))
          (when epoch (car/hset epochs-key (peek id-keys) epoch)))
        (let [ret (car/wcar {}
                    (car/lua sec-index/finish-load-script key-list
                             {:load-marker (car/raw (Load/loadMarkerBytes marker))
                              :v (car/raw (EntryEnvelope/writeEnvelope value))
                              :ttl-ms -1
                              :validation-epoch 5}))]
          (is (= {:ret expected
                  :entry (cond
                           (= 1 expected) :loaded
                           (#{0 -2} expected) stored-marker
                           :else nil)
                  :active (if (and active (not= :stale active)) #{invalidation} #{})
                  :index-count (if (= 1 expected) n 0)
                  :reverse-count (if (= 1 expected) (inc n) 0)
                  :reverse-entry (when (= 1 expected) key)
                  :first-forward (if (= 1 expected) 1 0)
                  :last-forward (if (= 1 expected) 1 0)}
                 {:ret ret
                  :entry (util/get-entry :finish)
                  :active (util/key-set (car/wcar {} (car/smembers active-key)))
                  :index-count (car/wcar {} (car/scard indexes-key))
                  :reverse-count (car/wcar {} (car/hlen reverse-key))
                  :reverse-entry (util/normalize-key (car/wcar {} (car/hget reverse-key "__memento_entry__")))
                  :first-forward (car/wcar {} (car/sismember (first id-keys) reverse-key))
                  :last-forward (car/wcar {} (car/sismember (peek id-keys) reverse-key))}))))))
  (testing "replaces >500 old secondary indexes and prunes empty old master index entries"
    (util/wipe)
    (let [key (util/test-key :finish-replace)
          old-ids (mapv #(vector :old %) (range 501))
          new-ids (mapv #(vector :new %) (range 501))
          key-list (sec-index/keys-param-for-sec-idx util/test-keygen key new-ids)
          indexes-key (nth key-list 1)
          reverse-key (nth key-list 5)
          new-id-keys (subvec key-list 6)
          marker (Load/newLoadMarker)]
      (loader/put-value {} util/test-keygen key (with-sec-ids :old old-ids) nil)
      (util/add-entry :finish-replace marker)
      (is (= 1 (car/wcar {}
                 (car/lua sec-index/finish-load-script key-list
                          {:load-marker (car/raw (Load/loadMarkerBytes marker))
                           :v (car/raw (EntryEnvelope/writeEnvelope (with-sec-ids :new new-ids)))
                           :ttl-ms -1
                           :validation-epoch 0}))))
      (is (= {:entry :new
              :indexes (set new-id-keys)
              :reverse-count 502
              :old-last-exists 0}
             {:entry (util/get-entry :finish-replace)
              :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
              :reverse-count (car/wcar {} (car/hlen reverse-key))
              :old-last-exists (car/wcar {} (car/exists (keys/sec-index-id-key util/test-keygen (peek old-ids))))})))))

(deftest put-value-w-sec-batching-test
  (doseq [n [1 501 1001]
          [label active expected]
          [["active invalidation on last ID discards put" :matching -2]
           ["unrelated active invalidation stores value and indexes" :unrelated 1]
           ["expired invalidation record is pruned and stores" :stale 1]]]
    (testing (str label " with " n " secondary IDs")
      (util/wipe)
      (let [key (util/test-key :put)
            sec-ids (vec (range n))
            value (with-sec-ids :stored sec-ids)
            key-list (sec-index/keys-param-for-sec-idx util/test-keygen key sec-ids)
            indexes-key (nth key-list 1)
            active-key (nth key-list 4)
            reverse-key (nth key-list 5)
            id-keys (subvec key-list 6)
            invalidation (util/test-key :invalidation)]
        (car/wcar {}
          (car/sadd active-key invalidation)
          (when-not (= :stale active)
            (car/hset invalidation (if (= :matching active) (peek id-keys) "unrelated") 1)))
        (let [ret (car/wcar {}
                    (car/lua loader/put-value-w-sec-script key-list
                             {:v (car/raw (EntryEnvelope/writeEnvelope value))
                              :ttl-ms -1}))]
          (is (= {:ret expected
                  :entry (when (= 1 expected) :stored)
                  :active (if (= :stale active) #{} #{invalidation})
                  :index-count (if (= 1 expected) n 0)
                  :reverse-count (if (= 1 expected) (inc n) 0)
                  :reverse-entry (when (= 1 expected) key)
                  :first-forward (if (= 1 expected) 1 0)
                  :last-forward (if (= 1 expected) 1 0)}
                 {:ret ret
                  :entry (util/get-entry :put)
                  :active (util/key-set (car/wcar {} (car/smembers active-key)))
                  :index-count (car/wcar {} (car/scard indexes-key))
                  :reverse-count (car/wcar {} (car/hlen reverse-key))
                  :reverse-entry (util/normalize-key (car/wcar {} (car/hget reverse-key "__memento_entry__")))
                  :first-forward (car/wcar {} (car/sismember (first id-keys) reverse-key))
                  :last-forward (car/wcar {} (car/sismember (peek id-keys) reverse-key))}))))))
  (testing "replaces >500 old secondary indexes and prunes empty old master index entries"
    (util/wipe)
    (let [key (util/test-key :put-replace)
          old-ids (mapv #(vector :old %) (range 501))
          new-ids (mapv #(vector :new %) (range 501))
          indexes-key (keys/sec-indexes-key util/test-keygen)
          reverse-key (keys/entry-sec-index-key util/test-keygen key)
          new-id-keys (mapv #(keys/sec-index-id-key util/test-keygen %) new-ids)]
      (loader/put-value {} util/test-keygen key (with-sec-ids :old old-ids) nil)
      (loader/put-value {} util/test-keygen key (with-sec-ids :new new-ids) nil)
      (is (= {:entry :new
              :indexes (set new-id-keys)
              :reverse-count 502
              :old-last-exists 0}
             {:entry (util/get-entry :put-replace)
              :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
              :reverse-count (car/wcar {} (car/hlen reverse-key))
              :old-last-exists (car/wcar {} (car/exists (keys/sec-index-id-key util/test-keygen (peek old-ids))))})))))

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

(deftest fetch-adaptive-invalidation-directions-test
  (let [active-key (keys/active-invalidation-records-key util/test-keygen)]
    (are [entry-count inv-count match? expected-blocked?]
      (do
        (util/wipe)
        (let [entry-ids (mapv #(vector :e %) (range entry-count))
              entry-key (util/test-key :adaptive-fetch)
              invalidation (keys/active-invalidation-key util/test-keygen "inv")
              stale (keys/active-invalidation-key util/test-keygen "stale")
              inv-ids (if match?
                        (conj (mapv #(vector :other %) (range (dec inv-count))) (peek entry-ids))
                        (mapv #(vector :other %) (range inv-count)))
              inv-id-keys (mapv #(keys/sec-index-id-key util/test-keygen %) inv-ids)]
          (loader/put-value {} util/test-keygen entry-key (with-sec-ids :val entry-ids) nil)
          (car/wcar {}
            (car/sadd active-key stale invalidation)
            (doseq [chunk (partition-all 500 inv-id-keys)]
              (apply car/hset invalidation (interleave chunk (repeat 1)))))
          (let [reply (fetch :adaptive-fetch (Load/newLoadMarker) 5000 nil)]
            (= {:blocked? expected-blocked?
                :val (when-not expected-blocked? :val)
                :stale-pruned? true}
               {:blocked? (= 2 (count reply))
                :val (when (= 3 (count reply)) (decode-fetch-v (second reply)))
                :stale-pruned? (if expected-blocked?
                                 true
                                 (= #{invalidation} (util/key-set (car/wcar {} (car/smembers active-key)))))}))))
      ;; inv_len < entry_id_count with 1-ID HEXISTS
      10 1 true true
      10 1 false false
       ;; inv_len < entry_id_count with multi-ID HMGET
       10 3 true true
       10 3 false false
      ;; inv_len >= entry_id_count with 1-ID HEXISTS (including 1==1 tie) and multi-ID HMGET
      1 1 true true
      1 1 false false
      1 10 true true
      1 10 false false
       2 505 true true
       2 505 false false)))

(deftest fetch-finds-match-in-final-batch-in-either-direction-test
  (let [kg util/test-keygen
        k (util/test-key :adaptive-fetch)
        reverse-key (keys/entry-sec-index-key kg k)
        active-key (keys/active-invalidation-records-key kg)
        record (keys/active-invalidation-key kg "tail-match")
        ids (vec (range 501))
        id-keys (mapv #(keys/sec-index-id-key kg %) ids)
        id-by-key (zipmap id-keys ids)
        unrelated-ids (mapv #(vector :unrelated %) (range 550))]
    (doseq [smaller-side [:entry :invalidation]]
      (testing (str "a single match in the last batch from the " (name smaller-side))
        (util/wipe)
        (case smaller-side
          :entry
          (do
            (loader/put-value {} kg k (with-sec-ids :value ids) nil)
            (let [fields (util/key-vec (car/wcar {} (car/hkeys reverse-key)))
                  match (last (remove #{"__memento_entry__"} fields))]
              (sec-index/start-domain-invalidation! [{} kg] (conj unrelated-ids (id-by-key match)) "tail-match")))
          :invalidation
          (do
            (sec-index/start-domain-invalidation! [{} kg] ids "tail-match")
            ;; Publish the entry before making this record visible to the write guard.
            (car/wcar {} (car/srem active-key record))
            (let [match (util/normalize-key (last (car/wcar {} (car/hkeys record))))]
              (loader/put-value {} kg k (with-sec-ids :value (conj unrelated-ids (id-by-key match))) nil))
            (car/wcar {} (car/sadd active-key record))))
        ;; HKEYS order is independent of insertion order. The hash we sampled
        ;; above was left unchanged, so only the second HMGET can find the match.
        (is (= [nil (vec (protocol/byte-str record))]
               (update (fetch :adaptive-fetch (Load/newLoadMarker) 0 nil) 1 vec)))))))

(deftest indexed-write-set-diff-update-test
  (let [kg util/test-keygen
        indexes-key (keys/sec-indexes-key kg)
        id-key #(keys/sec-index-id-key kg %)
        run-write (fn [mode k sec-ids val]
                    (let [key-list (sec-index/keys-param-for-sec-idx kg k sec-ids)
                          v (car/raw (EntryEnvelope/writeEnvelope (with-sec-ids val sec-ids)))]
                      (case mode
                        :put (car/wcar {} (car/lua loader/put-value-w-sec-script key-list {:v v :ttl-ms -1}))
                        :finish (let [m (Load/newLoadMarker)]
                                  (car/wcar {} (car/set k (car/raw (Load/loadMarkerBytes m))))
                                  (car/wcar {} (car/lua sec-index/finish-load-script key-list
                                                        {:load-marker (car/raw (Load/loadMarkerBytes m))
                                                         :v v
                                                         :ttl-ms -1
                                                         :validation-epoch 0}))))))]
    (doseq [mode [:put :finish]]
      (testing (str (name mode) " exact match, partial overlap, duplicates, and missing entry field")
        (util/wipe)
        (let [k (util/test-key :diff)
              other-k (util/test-key :other)
              rev (keys/entry-sec-index-key kg k)
              other-rev (keys/entry-sec-index-key kg other-k)]
          (loader/put-value {} kg other-k (with-sec-ids :other [:shared-removed]) nil)
          (is (= 1 (run-write mode k [:keep :removed-only :shared-removed :keep] :v1)))
          ;; Exact same IDs (including duplicate in input)
          (is (= 1 (run-write mode k [:keep :removed-only :shared-removed] :v2)))
          (is (= {:val :v2
                  :reverse-fields #{"__memento_entry__" (id-key :keep) (id-key :removed-only) (id-key :shared-removed)}
                  :reverse-entry k}
                 {:val (util/get-entry :diff)
                  :reverse-fields (util/key-set (car/wcar {} (car/hkeys rev)))
                  :reverse-entry (util/normalize-key (car/wcar {} (car/hget rev "__memento_entry__")))}))
          ;; Partial overlap: keep :keep, remove :removed-only (now empty) & :shared-removed (still has other-rev), add :added
          (is (= 1 (run-write mode k [:keep :added :added] :v3)))
          (is (= {:val :v3
                  :reverse-fields #{"__memento_entry__" (id-key :keep) (id-key :added)}
                  :indexes #{(id-key :keep) (id-key :added) (id-key :shared-removed)}
                  :removed-only-exists 0
                  :shared-members #{other-rev}
                  :keep-members #{rev}
                  :added-members #{rev}}
                 {:val (util/get-entry :diff)
                  :reverse-fields (util/key-set (car/wcar {} (car/hkeys rev)))
                  :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
                  :removed-only-exists (car/wcar {} (car/exists (id-key :removed-only)))
                  :shared-members (util/key-set (car/wcar {} (car/smembers (id-key :shared-removed))))
                  :keep-members (util/key-set (car/wcar {} (car/smembers (id-key :keep))))
                  :added-members (util/key-set (car/wcar {} (car/smembers (id-key :added))))}))
          ;; Self-heal missing __memento_entry__ field when IDs are unchanged
          (car/wcar {} (car/hdel rev "__memento_entry__"))
          (is (= 1 (run-write mode k [:keep :added] :v4)))
          (is (= {:val :v4 :reverse-entry k}
                 {:val (util/get-entry :diff)
                  :reverse-entry (util/normalize-key (car/wcar {} (car/hget rev "__memento_entry__")))})))))))

(deftest bulk-set-paths-test
  (let [kg util/test-keygen
        indexes-key (keys/sec-indexes-key kg)
        id-key #(keys/sec-index-id-key kg %)
        run-bulk (fn [ks vals ttl]
                   (.putValues loader/support {} kg ks vals ttl nil nil))]
    (testing "empty KEYS is a safe no-op"
      (is (nil? (car/wcar {} (car/lua loader/bulk-set [indexes-key] [-1])))))
    (doseq [ttl [nil 60000]]
      (testing (str "ttl=" ttl " with plain fast path and mixed indexed cleanup")
        (util/wipe)
        (let [k1 (util/test-key :b1)
              k2 (util/test-key :b2)
              k3 (util/test-key :b3)
              other-k (util/test-key :b-other)]
          ;; Pure plain-to-plain fast path (both ttl <= 0 and ttl > 0)
          (run-bulk [k1 k2 k3] [:p1 :p2 :p3] ttl)
          (is (= {:vals [:p1 :p2 :p3]
                  :ttls-positive? true}
                 {:vals [(util/get-entry :b1) (util/get-entry :b2) (util/get-entry :b3)]
                  :ttls-positive? (every? #(if ttl (pos? %) (= -1 %))
                                          (car/wcar {} (car/pttl k1) (car/pttl k2) (car/pttl k3)))}))
          ;; Now index k1 and k3 (sharing :shared, plus :surviving shared with other-k), leave k2 plain
          (loader/put-value {} kg other-k (with-sec-ids :other [:surviving]) nil)
          (loader/put-value {} kg k1 (with-sec-ids :i1 [:shared :only-1 :surviving]) nil)
          (loader/put-value {} kg k3 (with-sec-ids :i3 [:shared]) nil)
          (run-bulk [k1 k2 k3] [:n1 :n2 :n3] ttl)
          (is (= {:vals [:n1 :n2 :n3]
                  :revs [0 0 0]
                  :indexes #{(id-key :surviving)}
                  :shared-exists 0
                  :only-1-exists 0
                  :surviving-members #{(keys/entry-sec-index-key kg other-k)}}
                 {:vals [(util/get-entry :b1) (util/get-entry :b2) (util/get-entry :b3)]
                  :revs (car/wcar {}
                          (car/exists (keys/entry-sec-index-key kg k1))
                          (car/exists (keys/entry-sec-index-key kg k2))
                          (car/exists (keys/entry-sec-index-key kg k3)))
                  :indexes (util/key-set (car/wcar {} (car/smembers indexes-key)))
                  :shared-exists (car/wcar {} (car/exists (id-key :shared)))
                  :only-1-exists (car/wcar {} (car/exists (id-key :only-1)))
                  :surviving-members (util/key-set (car/wcar {} (car/smembers (id-key :surviving))))})))))
    (testing "a large plain batch cleans up an indexed entry in the last batch"
      (util/wipe)
      (let [ks (mapv #(util/test-key [:bulk %]) (range 505))
            vals (vec (range 505))
            reverse-key (keys/entry-sec-index-key kg (peek ks))]
        (loader/put-value {} kg (peek ks) (c/with-sec-id :old :last-entry) nil)
        (run-bulk ks vals nil)
        (is (= {:values [0 499 500 504] :metadata [0 0 0]}
               {:values (mapv #(util/get-entry [:bulk %]) [0 499 500 504])
                :metadata (car/wcar {}
                            (car/exists reverse-key)
                            (car/exists (id-key :last-entry))
                            (car/scard indexes-key))}))))))

(deftest marker-scripts-empty-and-large-batch-test
  (testing "empty KEYS is safe for refresh and remove scripts"
    (is (= [nil 0]
           [(car/wcar {} (car/lua loader/refresh-load-markers-script [] [5]))
            (car/wcar {} (car/lua loader/remove-load-markers-script [] []))])))
  (testing "batching preserves ownership checks across the 500-key boundary"
    (let [n 505
          ks (mapv #(util/test-key [:m %]) (range n))
          markers (mapv (fn [_] (Load/newLoadMarker)) (range n))
          raw-markers (mapv #(car/raw (Load/loadMarkerBytes %)) markers)
          foreign-marker (Load/newLoadMarker)]
      (car/wcar {}
        (doseq [[i k rm] (map vector (range n) ks raw-markers)
                :when (not= i 499)]
          (car/set k rm "PX" 60000)))
      (util/add-entry [:m 500] foreign-marker)
      (util/add-entry [:m 501] :cached)
      (car/wcar {}
        (car/lua loader/refresh-load-markers-script ks (conj raw-markers 10)))
      (is (= {:owned-leases-shortened? true
              :other-ttls [-2 -1 -1]
              :deleted (- n 3)
              :survivors [nil foreign-marker :cached nil]
              :remaining 2}
             {:owned-leases-shortened? (every? #(<= 1 % 10)
                                               (car/wcar {} (car/ttl (first ks)) (car/ttl (peek ks))))
              :other-ttls (car/wcar {} (doseq [i [499 500 501]] (car/ttl (nth ks i))))
              :deleted (car/wcar {} (car/lua loader/remove-load-markers-script ks raw-markers))
              :survivors (mapv #(util/get-entry [:m %]) [499 500 501 504])
              :remaining (car/wcar {} (apply car/exists ks))})))))

(deftest indexed-writes-find-active-match-in-final-batch-test
  (let [kg util/test-keygen
        k (util/test-key :inv-dir)
        marker (Load/newLoadMarker)
        marker-args {:load-marker (car/raw (Load/loadMarkerBytes marker)) :validation-epoch 5}]
    (doseq [id-count [1 501]]
      (testing (str "only the last of " id-count " candidate IDs matches")
        (util/wipe)
        (let [ids (vec (range id-count))
              key-list (sec-index/keys-param-for-sec-idx kg k ids)
              write-args {:v (car/raw (EntryEnvelope/writeEnvelope (with-sec-ids :new ids))) :ttl-ms -1}]
          ;; A larger active record makes the scripts probe the candidate IDs.
          (sec-index/start-domain-invalidation! [{} kg]
                                                (conj (mapv #(vector :other %) (range 550)) (peek ids))
                                                "large")
          (util/add-entry :inv-dir marker)
          (is (= [-2 marker]
                 [(car/wcar {} (car/lua sec-index/finish-load-script key-list (merge marker-args write-args)))
                  (util/get-entry :inv-dir)]))
          (is (= [-2 marker]
                 [(car/wcar {} (car/lua loader/abandon-load-w-sec-script key-list marker-args))
                  (util/get-entry :inv-dir)]))
          (loader/put-value {} kg k (c/with-sec-id :existing :unrelated) nil)
          (is (= [-2 :existing #{"__memento_entry__" (keys/sec-index-id-key kg :unrelated)}]
                 [(car/wcar {} (car/lua loader/put-value-w-sec-script key-list write-args))
                  (util/get-entry :inv-dir)
                  (util/key-set (car/wcar {} (car/hkeys (keys/entry-sec-index-key kg k))))])))))))

(deftest complete-load-registers-index-only-when-stored-test
  (let [kg util/test-keygen
        k (util/test-key :reg-check)
        key-list (sec-index/keys-param-for-sec-idx kg k [:tag])
        epochs-key (nth key-list 3)
        active-key (nth key-list 4)
        id-key (nth key-list 6)
        invalidation (keys/active-invalidation-key kg "reg-check")
        marker (Load/newLoadMarker)
        base-values {:load-marker (car/raw (Load/loadMarkerBytes marker))
                     :v (car/raw (EntryEnvelope/writeEnvelope (c/with-sec-id :val :tag)))
                     :ttl-ms -1
                     :validation-epoch 5}]
    (are [setup expected-ret expected-indexes]
      (let [indexes (ConcurrentHashMap.)]
        (util/wipe)
        (setup)
        (with-redefs [sec-index/all-indexes indexes]
          (= [expected-ret expected-indexes]
             [(loader/complete-load {} key-list base-values)
              (.size indexes)])))
      ;; 0: marker mismatch
      (fn []) 0 0
      ;; -1: stale secondary-ID epoch
      (fn []
        (util/add-entry :reg-check marker)
        (car/wcar {} (car/hset epochs-key id-key 6)))
      -1 0
      ;; -2: active invalidation
      (fn []
        (util/add-entry :reg-check marker)
        (car/wcar {}
          (car/sadd active-key invalidation)
          (car/hset invalidation id-key 1)))
      -2 0
      ;; 1: stored
      (fn []
        (util/add-entry :reg-check marker))
      1 1)))
