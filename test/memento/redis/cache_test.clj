(ns memento.redis.cache-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :refer :all]
            [memento.redis :as mr]
            [memento.redis.test-util :as util]
            [memento.base :as b]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [taoensso.carmine :as car]
            [memento.redis.cache :as cache])
  (:import (clojure.lang ExceptionInfo)
           (memento.base Segment)
           (memento.mount IMountPoint)
           (memento.redis.poll Load Loader)))

(use-fixtures :each util/fixture-wipe)

(def test-conn {:a 1})

(deftest conf-conn-test
  (testing "Connection configuration parsing"
    (are [x]
      (= {:a 1} ((cache/conf-conn {mr/conn x})))
      {:a 1}
      (atom {:a 1})
      (fn [] {:a 1})
      #'test-conn))
  (testing "Throws exception on wrong parameters:"
    (is (thrown-with-msg? ExceptionInfo #"Missing configuration" (cache/conf-conn {})))
    (is (thrown-with-msg? ExceptionInfo #"Wrong configuration key" (cache/conf-conn {mr/conn 1})))))

(deftest conf-cache-name-test
  (is (= "" (cache/conf-cache-name {})))
  (is (= ::x (cache/conf-cache-name {mr/name ::x}))))

(deftest conf-keygen-test
  (are [conf] (satisfies? keys/KeysGenerator (cache/conf-keygen conf))
    {}
    {mr/anon-key :stringify}
    {mr/anon-key :empty}
    {mr/numbers :value}
    {mr/numbers :clojure}
    {mr/numbers :strict}
    {mr/anon-key :empty mr/numbers :clojure}
    {mr/anon-key :empty mr/numbers :strict})
  (let [kg (reify keys/KeysGenerator)]
    (is (= {:custom-keygen kg
            :default-is-clojure (identical? (cache/conf-keygen {}) (cache/conf-keygen {mr/numbers :clojure}))
            :distinct-policies (= 3 (count (distinct [(cache/conf-keygen {mr/numbers :value})
                                                      (cache/conf-keygen {mr/numbers :clojure})
                                                      (cache/conf-keygen {mr/numbers :strict})])))}
           {:custom-keygen (cache/conf-keygen {mr/keygen kg})
            :default-is-clojure true
            :distinct-policies true})))
  (are [conf] (thrown-with-msg? ExceptionInfo #"Wrong configuration key" (cache/conf-keygen conf))
    {mr/keygen 1}
    {mr/anon-key :unknown}
    {mr/anon-key nil}
    {mr/numbers :unknown}
    {mr/numbers nil}))

(deftest conf-key-fn-test
  (let [kg (cache/conf-keygen {})]
    (are [conf segment cname args-key]
      (= (keys/entry-key kg cname segment args-key)
         ((cache/conf-key-fn kg conf) segment [10]))
      {} (Segment. identity identity :id {}) "" (seq [10])
      {mr/name "cache-name"} (Segment. identity identity :id {}) "cache-name" (seq [10])
      {mc/key-fn (comp inc first)} (Segment. identity identity :id {}) "" 11
      {mc/key-fn inc} (Segment. identity (comp #(* 2 %) first) :id {}) "" 21)))

(deftest as-map-test
  (let [memod (memo (fn [x]
                      (case x
                        0 :plain
                        1 (with-sec-id :indexed ::indexed)
                        2 nil))
                    {mc/id ::as-map}
                    util/cache-conf)
        cache (active-cache memod)
        {:keys [keygen key-fn]} (:fns cache)]
    (doseq [x (range 3)] (memod x))
    (car/wcar {}
      (car/set (keys/epoch-key keygen) 1)
      (car/hset (keys/sec-id-epochs-key keygen) "tag" 1)
      (car/set (key-fn (.segment memod) [3])
               (car/raw (Load/loadMarkerBytes (random-uuid)))))
    (is (= [{[::as-map [0]] :plain, [::as-map [1]] :indexed, [::as-map [2]] nil}
            {[0] :plain, [1] :indexed, [2] nil}]
           [(b/as-map cache) (as-map memod)]))))

(deftest as-map-anon-key-strategies-and-unfreezable-args-test
  (testing "anonymous functions normalize segment IDs according to keygen anon-key strategy"
    (let [kg-empty (keys/default-keys-generator "ANON-E" "ANONS-E" :empty)
          fn-str (fn [x] (inc x))
          fn-empty (fn [] :zero)
          f-str (memo fn-str util/cache-conf)
          f-empty (memo fn-empty (assoc util/cache-conf mr/keygen kg-empty))]
      (try
        (is (= [2 :zero
                {[(str fn-str) [1]] 2} {[1] 2}
                {[nil nil] :zero} {nil :zero}]
               [(f-str 1) (f-empty)
                (b/as-map (active-cache f-str)) (as-map f-str)
                (b/as-map (active-cache f-empty)) (as-map f-empty)]))
        (finally
          (mr/nuke!! {} kg-empty)))))
  (testing "Equibytes-supported args that Nippy cannot freeze still cache cleanly and fall back in as-map"
    (let [calls (atom 0)
          tl (tagged-literal 'my/tag {:a 1})
          f (memo (fn [x] (swap! calls inc) [:ok (str x)])
                  {mc/id ::unfreezable-arg}
                  (assoc util/cache-conf mr/name ::unfreezable-cache))
          cache (active-cache f)
          expected-k ((-> cache :fns :key-fn) (.segment ^IMountPoint f) (list tl))]
      (is (= {:first [:ok (str tl)]
              :second [:ok (str tl)]
              :calls 1
              :as-map-fn {expected-k [:ok (str tl)]}
              :as-map-cache {expected-k [:ok (str tl)]}}
             {:first (f tl)
              :second (f tl)
              :calls @calls
              :as-map-fn (as-map f)
              :as-map-cache (b/as-map cache)})))))

(defn- check-core-features
  [factory]
  (let [mine (factory identity)
        them (memoize identity)]
    (testing "That the memo function works the same as core.memoize"
      (are [x y] (= x y)
                 (mine 42) (them 42)
                 (mine ()) (them ())
                 (mine []) (them [])
                 (mine #{}) (them #{})
                 (mine {}) (them {})
                 (mine nil) (them nil)))
    (testing "That the memo function has a proper cache"
      (is (memoized? mine))
      (is (not (memoized? them)))
      (is (= 42 (mine 42)))
      (is (= nil (meta (mine {}))))
      (is (not (empty? (into {} (as-map mine)))))
      (is (memo-clear! mine))
      (is (empty? (into {} (as-map mine))))))
  (testing "That the cache retries in case of exceptions"
    (let [access-count (atom 0)
          f (factory
              (fn []
                (swap! access-count inc)
                (throw (Exception.))))]
      (is (thrown? Exception (f)))
      (is (thrown? Exception (f)))
      (is (= 2 @access-count))))
  (testing "That the memo function does not have a race condition"
    (let [access-count (atom 0)
          slow-identity
          (factory (fn [x]
                     (swap! access-count inc)
                     (Thread/sleep 100)
                     x))]
      (is (= [[5 5] 1]
             [(vec (pvalues (slow-identity 5) (slow-identity 5)))
              @access-count]))))
  (testing "That exceptions are correctly unwrapped."
    (is (thrown? ClassNotFoundException ((factory (fn [] (throw (ClassNotFoundException.)))))))
    (is (thrown? IllegalArgumentException ((factory (fn [] (throw (IllegalArgumentException.))))))))
  (testing "Null return caching."
    (let [access-count (atom 0)
          mine (factory (fn [] (swap! access-count inc) nil))]
      (is (nil? (mine)))
      (is (nil? (mine)))
      (is (= @access-count 1)))))

(deftest core-test
  (check-core-features #(memo % util/cache-conf)))

(defmemo metadata-configured
  {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen mc/key-fn vec mc/tags [::metadata]}
  [x]
  (inc x))

(deftest root-metadata-configures-redis-test
  (is (= [2 2 {[1] 2} [::metadata]]
         [(metadata-configured 1)
          (if-cached [v (metadata-configured 1)] v :miss)
          (as-map #'metadata-configured)
          (tags #'metadata-configured)])))

(deftest memo-with-dropped-args
  ;; must use var to preserve metadata
  (let [mine (memo + (assoc util/cache-conf mc/key-fn rest))]
    (testing "that key-fnb collapses the cache key space"
      (is (= 13 (mine 1 2 10)))
      (is (= 13 (mine 10 2 1)))
      (is (= 13 (mine 10 2 10)))
      (is (= {[2 10] 13, [2 1] 13} (as-map mine))))))

(deftest put-all-no-expiry-plain-test
  (let [entries (into {} (map (fn [n] [[n] n]) (range 100)))
        f (memo inc (dissoc util/cache-conf mc/ttl))]
    (memo-add! f entries)
    (is (= entries (as-map f)))
    (is (= (vals entries)
           (map #(util/get-entry* f %) (keys entries))))))

(deftest put-all-test
  (let [f (memo inc util/cache-conf)]
    (memo-add! f {[1] 100})
    (is (= [{[1] 100} 100 100]
           [(as-map f) (util/get-entry* f [1]) (f 1)]))
    (memo-add! f {[2] (with-sec-id 200 [:my-tag 1])})
    (is (= 200 (f 2)))))

(deftest if-cached-test
  (let [f (memo inc util/cache-conf)
        g (memo dec util/cache-conf)
        generate (fn [] (f 1) (f 2) (g 1) (g 2))]
    (testing "individual clear"
      (generate)
      (is (= 3 (b/if-cached (active-cache f) (.segment f) (seq [2]))))
      (is (= b/absent (b/if-cached (active-cache f) (.segment f) (seq [5])))))))

(deftest if-cached-miss-does-not-install-load-marker-test
  (let [f (memo inc util/cache-conf)]
    (is (= b/absent (b/if-cached (active-cache f) (.segment f) (seq [5]))))
    (is (nil? (util/get-entry* f [5])))))

(deftest if-cached-local-load-returns-absent-test
  (let [started (promise)
        release (promise)
        f (memo (fn [_]
                  (deliver started true)
                  @release
                  2)
                util/cache-conf)
        fut (future (f 1))]
    @started
    (is (= b/absent (b/if-cached (active-cache f) (.segment f) (seq [1]))))
    (deliver release true)
    (is (= 2 @fut))))

(deftest hit-miss-check
  (let [f (memo (fn [x]
                  (if (= x :indexed)
                    (with-sec-id {:k :indexed} ::hit-detect)
                    x))
                (assoc util/cache-conf mr/hit-detect? true))]
    (testing "That hits and misses are recorded"
      (are [in m]
        (= m (meta (f in)))
        [1] nil
        [2] nil
        :indexed nil
        [1] #:memento.redis{:cached? true}
        [2] #:memento.redis{:cached? true}
        :indexed #:memento.redis{:cached? true}
        1 nil
        nil nil))
    (testing "if-cached marks Redis hits when hit-detect? is enabled"
      (are [in expected-val expected-meta]
        (let [v (if-cached [cached (f in)] cached :miss)]
          (= [expected-val expected-meta] [v (meta v)]))
        [1] [1] #:memento.redis{:cached? true}
        :indexed {:k :indexed} #:memento.redis{:cached? true}
        1 1 nil
        nil nil nil
        :missing :miss nil))
    (testing "if-cached marks a locally completed load before cleanup removes it"
      (let [cache (active-cache f)
            ^Loader l (:lookup cache)
            k ((-> cache :fns :key-fn) (.segment ^IMountPoint f) (list :local))
            loads (.connMap l {})
            load (Load. util/test-keygen)]
        (.deliver (.getPromise load) [:local-val])
        (.releaseResult (.getPromise load))
        (.put loads k load)
        (try
          (let [v (if-cached [cached (f :local)] cached :miss)]
            (is (= [[:local-val] #:memento.redis{:cached? true}] [v (meta v)])))
          (finally
            (.remove loads k load)))))))

(deftest exception-test
  (let [e (InterruptedException.)
        cnt (atom 0)
        f (memo #(do (Thread/sleep 1000) (swap! cnt inc) (throw e)) util/cache-conf)
        f1 (future (try (f) (catch Exception e e)))
        f2 (future (try (f) (catch Exception e e)))]
    (is (= e @f1))
    (is (= e @f2))
    (is (= 1 @cnt))))

(deftest ret-ex-fn-failure-is-delivered-to-joiners-test
  (let [started (promise)
        release (promise)
        transform-failure (ex-info "transform failed" {})
        c (create (assoc util/cache-conf mc/ret-ex-fn (fn [_ _] (throw transform-failure))))
        f (bind (fn []
                  (deliver started true)
                  @release
                  (with-sec-id :value [:ret-ex 1]))
                {}
                c)
        first-call (future (try (f) (catch Throwable t t)))
        _ @started
        joiner (future (try (f) (catch Throwable t t)))
        finish! (start-invalidation! [:ret-ex 1])]
    (try
      (with-redefs [loader/invalidation-statuses (fn [& _] (throw (ex-info "redis failed" {})))]
        (deliver release true)
        (is (identical? transform-failure @first-call))
        (is (identical? transform-failure @joiner)))
       (finally
         (finish! false)))))

(deftest ret-ex-fn-result-is-delivered-to-owner-and-joiners-test
  (let [started (promise)
        release (promise)
        original (ex-info "original failure" {})
        transformed (ex-info "transformed failure" {})
        c (create (assoc util/cache-conf mc/ret-ex-fn (fn [_ _] transformed)))
        f (bind (fn []
                  (deliver started true)
                  @release
                  (throw original))
                {}
                c)
        owner (future (try (f) (catch Throwable t t)))
        _ @started
        joiner (future (try (f) (catch Throwable t t)))]
    (deliver release true)
    (is (identical? transformed (deref owner 3000 ::timeout)))
    (is (identical? transformed (deref joiner 3000 ::timeout)))))

(deftest nil-ret-ex-fn-result-preserves-original-exception-test
  (let [failure (ex-info "original failure" {})
        f (memo (fn [] (throw failure)) {} (assoc util/cache-conf mc/ret-ex-fn (constantly nil)))]
    (is (identical? failure (try (f) (catch Throwable t t))))))

(deftest joiner-hit-mark-test
  ;; Joiners that block on RedisPromise.await must observe the same
  ;; :memento.redis/cached? hit-mark as direct-hit callers when hit-detect? is on.
  (let [f (memo (fn [_] (Thread/sleep 500) (with-sec-id {:v 1} ::hit))
                (assoc util/cache-conf mr/hit-detect? true))
        loader-fut (future (f 0))
        _ (Thread/sleep 50)
        joiner-fut (future (f 0))
        loader-v @loader-fut
        joiner-v @joiner-fut]
    (is (= {:loader-val {:v 1}
            :joiner-val {:v 1}
            :loader-meta nil
            :joiner-meta #:memento.redis{:cached? true}}
           {:loader-val loader-v
            :joiner-val joiner-v
            :loader-meta (meta loader-v)
            :joiner-meta (meta joiner-v)}))))

(deftest nil-round-trip-test
  ;; Nil values must survive a full cache round-trip (envelope discriminator
  ;; preserves nil; absent → missing-key sentinel). The second call must not re-invoke.
  (let [cnt (atom 0)
        f (memo (fn [_] (swap! cnt inc) nil) util/cache-conf)]
    (is (= {:first nil :second nil :calls 1}
            {:first (f 0) :second (f 0) :calls @cnt}))))

(deftest as-map-keeps-nil-values-test
  (let [f (memo (constantly nil) util/cache-conf)]
    (f 0)
    (is (= {[0] nil} (as-map f)))))
