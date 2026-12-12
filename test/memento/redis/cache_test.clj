(ns memento.redis.cache-test
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.test :refer :all]
            [memento.base :as b]
            [memento.core :refer :all]
            [memento.config :as mc]
            [memento.redis.cache :as cache]
            [memento.redis :as mr]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car])
  (:import (clojure.lang ExceptionInfo)
           (java.util.concurrent ConcurrentHashMap)
           (memento.base Segment)
           (memento.mount IMountPoint)
           (memento.redis.poll Load Loader)))

(use-fixtures :each util/fixture-wipe)

(def test-conn {:a 1})

(def inf {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen mc/ttl [60 :s]})

(defn- redis-invalidate! [cache & sec-ids]
  (let [{:keys [conn keygen]} (:fns cache)
        domain [(conn) keygen]
        token (str (java.util.UUID/randomUUID))]
    (sec-index/start-domain-invalidation! domain sec-ids token)
    (sec-index/finalize-domain-invalidation! domain sec-ids token true)))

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

(deftest registering-conn-registers-on-connection-change-test
  (let [conn-a {:pool {:spec :a}}
        conn-b {:pool {:spec :b}}
        current (atom conn-a)
        registered (atom [])]
    (with-redefs [sec-index/register-domain!
                  (fn [conn keygen]
                    (swap! registered conj [conn keygen]))]
      (let [conn (cache/registering-conn #(deref current) util/test-keygen)]
        (is (identical? conn-a (conn)))
        (is (identical? conn-a (conn)))
        (reset! current conn-b)
        (is (identical? conn-b (conn)))
        (reset! current conn-a)
        (is (identical? conn-a (conn)))
        (is (= [[conn-a util/test-keygen]
                [conn-b util/test-keygen]
                [conn-a util/test-keygen]]
               @registered))))))

(deftest cache-creation-registers-initial-connection-test
  (let [calls (atom 0)]
    (create (assoc inf mr/conn #(do (swap! calls inc) {})))
    (is (= 1 @calls))))

(deftest write-only-cache-registration-enables-invalidation-test
  (let [f (memo (fn [] (with-sec-id :stale [:write-only 1])) inf)]
    (is (= :stale (f)))
    ;; A separately constructed cache registers the same Redis domain eagerly.
    (create inf)
    (memo-clear-sec-id! [:write-only 1])
    (is (empty? (as-map f)))))

(deftest default-caches-share-one-invalidation-domain-test
  (with-redefs [sec-index/all-domains (ConcurrentHashMap.)]
    (let [conn (Object.)]
      (dotimes [i 20]
        (create (assoc inf mr/conn (constantly conn) mr/name (str i))))
      (is (= 1 (.size sec-index/all-domains))))))

(deftest equivalent-keygens-share-one-invalidation-domain-test
  (with-redefs [sec-index/all-domains (ConcurrentHashMap.)]
    (let [conn (Object.)]
      (dotimes [_ 20]
        (let [keygen (keys/default-keys-generator "EQ" "EQ-S" :stringify)]
          (sec-index/register-domain! conn keygen)))
      (is (= 1 (.size sec-index/all-domains))))))

(deftest conf-cache-name-test
  (is (= "" (cache/conf-cache-name {})))
  (is (= ::x (cache/conf-cache-name {mr/name ::x}))))

(deftest conf-keygen-test
  (are [conf] (satisfies? keys/KeysGenerator (cache/conf-keygen conf))
    {}
    {mr/anon-key :stringify}
    {mr/anon-key :empty})
  (let [kg (reify keys/KeysGenerator)]
    (is (= kg (cache/conf-keygen {mr/keygen kg}))))
  (are [conf] (thrown-with-msg? ExceptionInfo #"Wrong configuration key" (cache/conf-keygen conf))
    {mr/keygen 1}
    {mr/anon-key :unknown}
    {mr/anon-key nil}))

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
                    inf)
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
          f-str (memo fn-str inf)
          f-empty (memo fn-empty (assoc inf mr/keygen kg-empty))]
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
                  (assoc inf mr/name ::unfreezable-cache))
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

(deftest cache-clear-preserves-secondary-epoch-metadata-test
  (let [c (create inf)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    (car/wcar {}
      (car/set (keys/epoch-key keygen) 1)
      (car/hset (keys/sec-id-epochs-key keygen) "tag" 1))
    (memo-clear-cache! c)
    (is (= 1 (car/wcar {} (car/exists (keys/epoch-key keygen)))))
    (is (= 1 (car/wcar {} (car/exists (keys/sec-id-epochs-key keygen)))))))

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
  (check-core-features #(memo % inf)))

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

(deftest custom-string-keygen-scan-ownership-test
  (let [prefix "MMR-STR-TEST:"
        sec-prefix "MMRS-STR-TEST:"
        parse-entry (fn [k]
                      (when (and (string? k) (str/starts-with? k prefix))
                        (let [[cname seg-id args] (str/split (subs k (count prefix)) #"\|" 3)]
                          (when (and cname seg-id args)
                            [cname seg-id (edn/read-string args)]))))
        string-keygen
        (reify keys/KeysGenerator
          ;; Deliberately broad patterns also match neighboring caches, metadata, or segments.
          (cache-wildcard-key [_ cname] (str prefix cname "*"))
          (cache-key? [_ cname k] (when (= cname (first (parse-entry k))) cname))
          (segment-wildcard-key [_ cname seg] (str prefix cname "|" (.getId ^Segment seg) "*"))
          (segment-key? [_ cname seg k]
            (let [[c s] (parse-entry k)]
              (when (and (= cname c) (= (.getId ^Segment seg) s)) s)))
          (entry-key [_ cname seg args-key]
            (str prefix cname "|" (.getId ^Segment seg) "|" (pr-str (vec args-key))))
          (entry-key? [_ cname k]
            (let [[c _ a] (parse-entry k)]
              (and (= cname c) (some? a))))
          (epoch-key [_] (str prefix "str:epoch"))
          (sec-id-epochs-key [_] (str sec-prefix "t"))
          (active-invalidation-records-key [_] (str sec-prefix "a"))
          (active-invalidation-key [_ token] (str sec-prefix "a:" token))
          (sec-index-id-key [_ id] (str sec-prefix "i:" (pr-str id)))
          (entry-sec-index-key [_ entry-key] (str sec-prefix "r:" entry-key))
          (sec-indexes-key [_] (str sec-prefix "i"))
          (base-wildcard-keys [_] [(str prefix "*") (str sec-prefix "*")]))
        conf {mc/type mr/cache mr/conn {} mr/keygen string-keygen mr/name "str" mc/ttl [60 :s]}]
    (with-redefs [sec-index/all-domains (ConcurrentHashMap.)]
      (try
        (let [c (create conf)
              fa (bind (fn [x] (with-sec-id (* 10 x) [::str x])) {mc/id "a"} c)
              fab (bind (fn [x] (* 100 x)) {mc/id "ab"} c)
              neighbor (memo identity {mc/id "a"} (assoc conf mr/name "str2"))
              epoch (keys/epoch-key string-keygen)]
          (is (= [10 200] [(fa 1) (fab 2)]))
          (is (= {:cache {["a" [1]] 10, ["ab" [2]] 200}
                  :fa {[1] 10}
                  :fab {[2] 200}}
                 {:cache (b/as-map c)
                  :fa (as-map fa)
                  :fab (as-map fab)}))
          (memo-clear! fa)
          (is (= [{} {[2] 200}] [(as-map fa) (as-map fab)]))
          (fa 1)
          (neighbor :kept)
          (car/wcar {} (car/set epoch 42))
          (memo-clear-cache! c)
          (is (= [{} {[:kept] :kept} "42"]
                 [(b/as-map c) (as-map neighbor) (car/wcar {} (car/get epoch))])))
        (finally
          (mr/nuke!! {} string-keygen))))))

(deftest ttl-fn-in-mixed-configuration-test
  (let [ttl-fn (fn [_ _ v] (when (= v :short) [2 :s]))
        existing-cache (create inf)
        combined-memo (memo identity (assoc inf mc/ttl [10 :s] mr/ttl-fn ttl-fn))]
    (defmemo root-ttl-fn
      {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen mc/ttl [10 :s] mr/ttl-fn ttl-fn}
      [x] x)
    (defmemo existing-cache-ttl-fn
      {mc/cache existing-cache mc/ttl [10 :s] mr/ttl-fn ttl-fn}
      [x] x)
    (defmemo nested-cache-ttl-fn
      {mc/id ::nested-ttl-fn mc/cache (assoc inf mc/ttl [10 :s] mr/ttl-fn ttl-fn)}
      [x] x)
    (are [f]
      (let [^Loader lookup (:lookup (active-cache f))
            segment (.segment ^IMountPoint f)]
        (= [2000 10000] (mapv #(.expiryMs lookup segment nil %) [:short :fallback])))
      root-ttl-fn
      combined-memo
      existing-cache-ttl-fn
      nested-cache-ttl-fn)))

(deftest fade-cannot-combine-with-ttl-or-ttl-fn-test
  (let [ttl-fn (constantly [2 :s])
        plain-cache (create (dissoc inf mc/ttl))
        fade-cache (create (assoc (dissoc inf mc/ttl) mc/fade [10 :s]))]
    (testing "cache-level conf rejects fade + ttl and fade + ttl-fn"
      (are [conf] (thrown-with-msg? ExceptionInfo #"Fade cannot be combined" (create conf))
        (assoc inf mc/ttl [10 :s] mc/fade [5 :s])
        (assoc (dissoc inf mc/ttl) mc/fade [10 :s] mr/ttl-fn ttl-fn)))
    (testing "function-bind conf rejects fade + ttl and fade + ttl-fn across get, ifCached, and memo-add!"
      (are [bind-conf]
        (let [f (bind identity bind-conf plain-cache)]
          (every? #(try (%) false (catch ExceptionInfo e (boolean (re-find #"Fade cannot be combined" (ex-message e)))))
                  [#(f 1)
                   #(b/if-cached plain-cache (.segment ^IMountPoint f) (list 1))
                   #(memo-add! f {[1] 1})]))
        {mc/ttl [10 :s] mc/fade [5 :s]}
        {mc/fade [10 :s] mr/ttl-fn ttl-fn}))
    (testing "function-bind ttl-fn cleanly overrides cache-level fade"
      (let [f (bind identity {mr/ttl-fn (constantly [5 :s])} fade-cache)
            ^Loader lookup (:lookup fade-cache)]
        (is (= [5000 1] [(.expiryMs lookup (.segment ^IMountPoint f) nil 1) (f 1)]))))))

(deftest ttl-fn-skips-do-not-cache-results-test
  (let [f (memo (fn [n] (if (neg? n) (do-not-cache nil) n))
                (assoc inf mr/ttl-fn (fn [_ _ n] [(inc n) :m])))]
    (is (= [nil 1 {[1] 1}] [(f -1) (f 1) (as-map f)]))))

(deftest zero-ttl-results-are-not-cached-test
  (are [expiry-conf wrap k]
    (= [1 2 {} b/absent]
       (let [calls (atom 0)
             redis (create (merge inf expiry-conf))
             f (memo (fn [_] (wrap (swap! calls inc))) (tiered {mc/type mc/caffeine} redis))]
         [(f k) (f k) (as-map f) (b/if-cached redis (.segment ^IMountPoint f) (list k))]))
    {mc/ttl 0} identity :plain
    {mr/ttl-fn (constantly [500 :us])} #(with-sec-id % ::zero-ttl) :indexed))

(deftest redis-upstream-preserves-secondary-ids-test
  (let [calls (atom 0)
        upstream (create inf)
        f (fn [x] (with-sec-id (swap! calls inc) [::upstream x]))
        mount {mc/id ::upstream}
        load-through (memo f mount (tiered {mc/type mc/caffeine} upstream))
        hit-through (memo f mount (tiered {mc/type mc/caffeine} upstream))
        consult (memo f mount (consulting {mc/type mc/caffeine} upstream))
        funcs [load-through hit-through consult]]
    (is (= [[1 1 1] [{[1] 1} {[1] 1} {[1] 1}] 1]
           [(mapv #(% 1) funcs) (mapv as-map funcs) @calls]))
    (memo-clear-sec-id! [::upstream 1])
    (is (= [[{} {} {}] 2] [(mapv as-map funcs) (load-through 1)]))))

(deftest redis-upstream-does-not-promote-legacy-indexed-values-test
  (let [upstream (create inf)
        mount {mc/id ""}
        f (bind (constantly :fresh) mount upstream)
        tier (memo (constantly :fresh) mount (tiered {mc/type mc/caffeine} upstream))
        consult (memo (constantly :fresh) mount (consulting {mc/type mc/caffeine} upstream))]
    (memo-add! f {[1] (with-sec-id :legacy ::legacy)})
    ;; Older writers published 0x01 envelopes even when they created index records.
    (util/add-entry (seq [1]) :legacy)
    (is (= [:legacy :legacy {} {}] [(tier 1) (consult 1) (as-map tier) (as-map consult)]))
    (memo-clear-sec-id! ::legacy)
    (is (= :fresh (tier 1)))))

(deftest tiered-do-not-cache-test
  (let [local {mc/type mc/caffeine}
        redis (assoc inf mc/ret-fn (fn [_ v] (:result v)))]
    (are [cache-conf]
      (let [calls (atom 0)
            f (memo #(do-not-cache {:result (swap! calls inc)}) cache-conf)]
        (= [1 2 {}] [(f) (f) (as-map f)]))
      (tiered local redis)
      (tiered redis local))))

(deftest redis-return-transform-merges-secondary-ids-test
  (let [local (assoc inf
                     mc/ret-fn (fn [[id] v] (with-sec-id (:status v) [::local id]))
                     mr/ttl-fn (fn [_ _ status] [(inc status) :s]))
        f (memo (fn [id] (with-sec-id {:status 200} [::source id]))
                (tiered local {mc/type mc/caffeine}))]
    (is (= 200 (f 1)))
    (memo-clear-sec-id! [::local 1])
    (is (= [{} 200] [(as-map f) (f 1)]))
    (memo-clear-sec-id! [::source 1])
    (is (= {} (as-map f)))))

(deftest memo-with-dropped-args
  ;; must use var to preserve metadata
  (let [mine (memo + (assoc inf mc/key-fn rest))]
    (testing "that key-fnb collapses the cache key space"
      (is (= 13 (mine 1 2 10)))
      (is (= 13 (mine 10 2 1)))
      (is (= 13 (mine 10 2 10)))
      (is (= {[2 10] 13, [2 1] 13} (as-map mine))))))

(deftest put-all-no-expiry-plain-test
  (let [entries (into {} (map (fn [n] [[n] n]) (range 100)))
        f (memo inc (dissoc inf mc/ttl))]
    (memo-add! f entries)
    (is (= entries (as-map f)))
    (is (= (vals entries)
           (map #(util/get-entry* f %) (keys entries))))))

(deftest memo-add-skips-zero-ttl-entries-test
  (let [ttl-fn (fn [_ _ v]
                 (case v
                   :expired 0
                   :timed [60 :s]
                   nil))
        f (memo identity (assoc (dissoc inf mc/ttl) mr/ttl-fn ttl-fn))]
    (memo-add! f {[:existing] :original})
    (memo-add! f {[:existing] :expired
                  [:plain] :expired
                  [:indexed] (with-sec-id :expired ::zero-ttl)
                  [:timed] :timed
                  [:unlimited] :unlimited})
    (is (= {[:existing] :original, [:timed] :timed, [:unlimited] :unlimited}
           (as-map f)))))

(deftest put-all-test
  (let [f (memo inc inf)]
    (memo-add! f {[1] 100})
    (is (= [{[1] 100} 100 100]
           [(as-map f) (util/get-entry* f [1]) (f 1)]))
    (memo-add! f {[2] (with-sec-id 200 [:my-tag 1])})
    (is (= 200 (f 2)))))

(deftest invalidate-test
  (let [f (memo inc inf)
        g (memo dec inf)
        generate (fn [] (f 1) (f 2) (g 1) (g 2))]
    (testing "individual clear"
      (generate)
      (is (= {[1] 2 [2] 3} (as-map f)))
      (is (= {[1] 0 [2] 1} (as-map g)))
      (memo-clear! f 1)
      (is (= {[2] 3} (as-map f)))
      (is (= {[1] 0 [2] 1} (as-map g))))
    (testing "function clear"
      (generate)
      (is (= {[1] 2 [2] 3} (as-map f)))
      (is (= {[1] 0 [2] 1} (as-map g)))
      (memo-clear! f)
      (is (= {} (as-map f)))
      (is (= {[1] 0 [2] 1} (as-map g))))
    (testing "cache clear"
      (generate)
      (is (= {[1] 2 [2] 3} (as-map f)))
      (is (= {[1] 0 [2] 1} (as-map g)))
      (memo-clear-cache! (active-cache f))
      (is (= {} (as-map f)))
      (is (= {} (as-map g))))))

(deftest if-cached-test
  (let [f (memo inc inf)
        g (memo dec inf)
        generate (fn [] (f 1) (f 2) (g 1) (g 2))]
    (testing "individual clear"
      (generate)
      (is (= 3 (b/if-cached (active-cache f) (.segment f) (seq [2]))))
      (is (= b/absent (b/if-cached (active-cache f) (.segment f) (seq [5])))))))

(deftest if-cached-miss-does-not-install-load-marker-test
  (let [f (memo inc inf)]
    (is (= b/absent (b/if-cached (active-cache f) (.segment f) (seq [5]))))
    (is (nil? (util/get-entry* f [5])))))

(deftest if-cached-local-load-returns-absent-test
  (let [started (promise)
        release (promise)
        f (memo (fn [_]
                  (deliver started true)
                  @release
                  2)
                inf)
        fut (future (f 1))]
    @started
    (is (= b/absent (b/if-cached (active-cache f) (.segment f) (seq [1]))))
    (deliver release true)
    (is (= 2 @fut))))

(deftest if-cached-refreshes-fade-on-hit-test
  (let [f (memo inc (dissoc (assoc inf mc/fade [2 :s]) mc/ttl))]
    (is (= 2 (f 1)))
    (Thread/sleep 400)
    (is (= 2 (b/if-cached (active-cache f) (.segment f) (seq [1]))))
    (Thread/sleep 400)
    (is (= 2 (util/get-entry* f [1])))))

(deftest ttl-test
  (let [access-count (atom 0)
        f (memo (fn [] (swap! access-count inc) 1) (assoc inf mc/ttl [500 :ms]))]
    (f)
    (f)
    (is (= @access-count 1))
    (Thread/sleep 300)
    (f)
    (is (= @access-count 1))
    (Thread/sleep 300)
    (f)
    (is (= @access-count 2))))

(deftest fade-test
  (let [access-count (atom 0)
        f (memo (fn [] (swap! access-count inc) 1) (dissoc (assoc inf mc/fade [500 :ms]) mc/ttl))]
    (f)
    (f)
    (is (= @access-count 1))
    (Thread/sleep 300)
    (f)
    (is (= @access-count 1))
    (Thread/sleep 300)
    (f)
    (is (= @access-count 1))))

(deftest invalidate-by-secondary-id
  (let [access-count (atom 0)
        f (memo (fn [x] (swap! access-count inc)
                  (with-sec-id x [:test-tag 1])) inf)]
    ;; should not throw when the ID has no entries
    (memo-clear-sec-id! [:test-tag 1])
    (memo-add! f {[1] (with-sec-id 2 [:test-tag 2])})
    (f 1)
    (f 1)
    (is (= 0 @access-count))
    (memo-clear-sec-id! [:test-tag 2])
    (f 1)
    (f 1)
    (is (= 1 @access-count))
    (memo-clear-sec-id! [:test-tag 1])
    (f 1)
    (f 1)
    (is (= 2 @access-count))))

(deftest hit-miss-check
  (let [f (memo (fn [x]
                  (if (= x :indexed)
                    (with-sec-id {:k :indexed} ::hit-detect)
                    x))
                (assoc inf mr/hit-detect? true))]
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

(deftest nuke-and-retire-composed-caches-test
  (let [kg-a (keys/default-keys-generator "NUKE-A" "NUKES-A" :stringify)
        kg-b (keys/default-keys-generator "NUKE-B" "NUKES-B" :stringify)
        conf-a (assoc inf mr/keygen kg-a)
        conf-b (assoc inf mr/keygen kg-b)]
    (try
      (testing "nuke!! wipes Redis tiers inside tiered, consulting, daisy, and nested composed caches"
        (are [make-cache]
          (let [c (create (make-cache))
                f (bind (fn [x] (with-sec-id [x] [:nuke x])) {mc/id ::nuke-composed} c)
                direct (memo identity {mc/id ::nuke-direct} conf-a)]
            (f :a)
            (direct :d)
            (mr/nuke!! f)
            (= [{} {}]
               [(as-map direct)
                (b/as-map (create conf-a))]))
          #(tiered {mc/type mc/caffeine} conf-a)
          #(tiered conf-a {mc/type mc/caffeine})
          #(consulting {mc/type mc/caffeine} conf-a)
          #(daisy {mc/type mc/caffeine} conf-a))

        (let [nested (create (tiered {mc/type mc/caffeine} (tiered conf-a conf-b)))
              f (bind (fn [x] [x]) {mc/id ::nuke-nested} nested)
              direct-a (memo identity {mc/id ::nested-a} conf-a)
              direct-b (memo identity {mc/id ::nested-b} conf-b)]
          (f :x)
          (direct-a :a)
          (direct-b :b)
          (mr/nuke!! f)
          (is (= [{} {}] [(as-map direct-a) (as-map direct-b)]))
          ;; Also works when passed the composed cache instance directly.
          (direct-a :a2)
          (direct-b :b2)
          (mr/nuke!! nested)
          (is (= [{} {}] [(as-map direct-a) (as-map direct-b)])))

        (let [local-only (memo identity {mc/type mc/caffeine})]
          (local-only :k)
          (is (nil? (mr/nuke!! local-only)))))

      (testing "retire-conn! traverses composed caches"
        (let [domains (ConcurrentHashMap.)
              indexes (ConcurrentHashMap.)
              active (atom {})]
          (with-redefs [sec-index/all-domains domains
                        sec-index/all-indexes indexes
                        sec-index/active-invalidations active]
            (let [f (memo identity {mc/id ::retire-composed}
                          (tiered {mc/type mc/caffeine} conf-a))
                  local-only (memo identity {mc/type mc/caffeine})]
              (is (= {:before 1
                      :retire-local false
                      :retire-composed true
                      :after 0}
                     {:before (.size domains)
                      :retire-local (mr/retire-conn! local-only)
                      :retire-composed (mr/retire-conn! f)
                      :after (.size domains)}))))))
      (finally
        (mr/nuke!! {} kg-a)
        (mr/nuke!! {} kg-b)))))

(deftest exception-test
  (let [e (InterruptedException.)
        cnt (atom 0)
        f (memo #(do (Thread/sleep 1000) (swap! cnt inc) (throw e)) inf)
        f1 (future (try (f) (catch Exception e e)))
        f2 (future (try (f) (catch Exception e e)))]
    (is (= e @f1))
    (is (= e @f2))
    (is (= 1 @cnt))))

(deftest invalidation-test
  (let [c (create inf)
        cnt (atom 0)
        f (bind (fn [x] (swap! cnt inc) (Thread/sleep 1000) (with-sec-id {} [:aa 1])) {} c)]
    (are [invalidation-f msg]
      (let [_ (util/wipe)
            _ (reset! cnt 0)
            f1 (future (f 0))]
        (Thread/sleep 100)
        (invalidation-f)
        @f1
        (testing msg
          (is (<= 2 @cnt))
          (let [completed @cnt]
            (f 0)
            (is (= completed @cnt)))))
      #(memo-clear! f) "memo-clear"
      #(memo-clear! f 0) "memo-clear 0"
      #(memo-clear-sec-id! [:aa 1]) "memo-clear-sec-id"
      #(memo-clear-cache! c) "memo-clear-cache")))

(deftest redis-sec-id-epoch-rejects-stale-load-test
  (let [c (create inf)
        cnt (atom 0)
        f (bind (fn [_]
                  (let [n (swap! cnt inc)]
                    (Thread/sleep 1000)
                    (with-sec-id n [:aa 1])))
                {}
                c)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    (let [fut (future (f 0))]
      (Thread/sleep 100)
      ;; Simulate another JVM invalidating the secondary ID.
      (redis-invalidate! c [:aa 1])
      @fut
      (is (= 2 @cnt))
      (is (= 2 (f 0))))))

(deftest redis-sec-id-epoch-rejects-joiner-load-test
  ;; Joiners remain attached while the owner retries a stale completion and
  ;; all receive the subsequently validated result.
  (let [c (create inf)
        cnt (atom 0)
        f (bind (fn [_]
                  (let [n (swap! cnt inc)]
                    (Thread/sleep 1000)
                    (with-sec-id n [:aa 1])))
                {}
                c)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    (let [loader-fut (future (f 0))
          _ (Thread/sleep 50)
          joiner-fut (future (f 0))]
      (Thread/sleep 100)
      ;; Simulate another JVM invalidating the secondary ID.
      (redis-invalidate! c [:aa 1])
      (let [loader-v @loader-fut
            joiner-v @joiner-fut]
        (is (= {:cnt 2 :loader 2 :joiner 2}
                {:cnt @cnt :loader loader-v :joiner joiner-v}))))))

(deftest attached-joiner-shares-completed-read-test
  (let [stored (promise)
        release (promise)
        complete-load loader/complete-load
        cnt (atom 0)
        f (memo (fn [_]
                  (with-sec-id (swap! cnt inc) [:late 1]))
                inf)]
    (with-redefs [loader/complete-load
                  (fn [conn key-list values]
                    (let [ret (complete-load conn key-list values)]
                      (deliver stored true)
                      @release
                      ret))]
      (let [first-load (future (f 0))]
        @stored
        (memo-clear-sec-id! [:late 1])
        (let [result (promise)
              joiner (Thread. ^Runnable #(deliver result (try (f 0) (catch Throwable t t))))]
          (try
            (.start joiner)
            (let [start (System/nanoTime)]
              (loop []
                (when (and (not= java.lang.Thread$State/WAITING (.getState joiner))
                           (< (unchecked-subtract (System/nanoTime) start) 3000000000))
                  (Thread/sleep 1)
                  (recur))))
            (is (= java.lang.Thread$State/WAITING (.getState joiner)))
            (deliver release true)
            (is (= 1 (deref first-load 3000 ::timeout)))
            (is (= 1 (deref result 3000 ::timeout)))
            (is (= 1 @cnt))
            ;; A caller after the shared load is removed sees the invalidation.
            (is (= 2 (f 0)))
            (is (= 2 @cnt))
            (finally
              (deliver release true)
              (.join joiner 3000))))))))

(deftest redis-sec-id-epoch-ignores-unrelated-ids-test
  (let [c (create inf)
        cnt (atom 0)
        f (bind (fn [_]
                  (let [n (swap! cnt inc)]
                    (Thread/sleep 1000)
                    (with-sec-id n [:aa 1])))
                {}
                c)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    (let [fut (future (f 0))]
      (Thread/sleep 100)
      (redis-invalidate! c [:bb 1])
      (is (= 1 @fut))
      (is (= 1 @cnt))
      (is (= 1 (f 0)))
      (is (= 1 @cnt)))))

(deftest indexed-loads-retry-when-invalidation-history-was-discarded-test
  (doseq [[label wrap] [["cached" identity] ["do-not-cache" do-not-cache]]]
    (testing label
      (util/wipe)
      (with-redefs [sec-index/sec-id-epoch-limit 2]
        (let [cache (create inf)
              calls (atom {})
              f (bind (fn [load]
                        (let [attempt (get (swap! calls update load (fnil inc 0)) load)]
                          (when (= attempt 1)
                            ;; Acts as an invalidator in another JVM, after this load claimed its marker.
                            (if (= load :older)
                              (do
                                (redis-invalidate! cache :matching)
                                (redis-invalidate! cache :other-a :other-b))
                              ;; This time the claim epoch equals the cutoff after pruning.
                              (redis-invalidate! cache :other-c :other-d)))
                          (wrap (with-sec-id attempt :matching))))
                      {}
                      cache)
              kg util/test-keygen]
          (is (= [2 1 {:older 2 :newer 1} nil (if (= label "cached") {[:older] 2, [:newer] 1} {})]
                 [(f :older) (f :newer) @calls
                  (car/wcar {} (car/hget (keys/sec-id-epochs-key kg)
                                         (keys/sec-index-id-key kg :matching)))
                  (as-map f)])))))))

(deftest redis-sec-id-epoch-allows-manual-add-after-invalidation-test
  (let [f (memo inc inf)
        cache (active-cache f)
        keygen (-> cache :fns :keygen)
        cname (:cname cache)]
    (redis-invalidate! cache [:test-tag 1])
    (memo-add! f {[1] (with-sec-id 100 [:test-tag 1])})
    (is (= 100 (f 1)))
    (is (= {[1] 100} (as-map f)))))

(deftest secondary-invalidation-does-not-require-mount-tag-test
  (let [cnt (atom 0)
        f (memo (fn [x] (with-sec-id (swap! cnt inc) [:unmounted x])) inf)]
    (is (= 1 (f 1)))
    (memo-clear-sec-id! [:unmounted 1])
    (is (= 2 (f 1)))
    (is (= 2 @cnt))))

(deftest active-secondary-invalidation-rejects-load-test
  (let [started (promise)
        release-first (promise)
        calls (atom 0)
        f (memo (fn []
                  (let [n (swap! calls inc)]
                    (when (= n 1)
                      (deliver started true)
                      @release-first)
                    (with-sec-id n [:active 1])))
                inf)
        load (future (f))]
    @started
    (let [finish! (start-invalidation! [:active 1])]
      (deliver release-first true)
      (Thread/sleep 100)
      (is (not (realized? load)))
      (is (instance? java.util.UUID (util/get-entry* f [])))
      (finish! true))
    (is (= 2 @load))
    (is (= 2 @calls))))

(deftest active-secondary-invalidation-wait-is-interruptible-test
  (let [f (memo (fn [] (with-sec-id :value [:interrupt 1])) inf)
        finish! (start-invalidation! [:interrupt 1])
        result (promise)
        thread (Thread. ^Runnable
                        (fn []
                          (deliver result
                                   (try
                                     (f)
                                     (catch Throwable t t)))))]
    (.start thread)
    (Thread/sleep 100)
    (.interrupt thread)
    (is (instance? InterruptedException (deref result 5000 :timeout)))
    (finish! false)))

(deftest active-secondary-invalidation-wait-times-out-test
  (let [f (memo (fn [] (with-sec-id :value [:timeout 1])) inf)
        finish! (start-invalidation! [:timeout 1])
         old-timeout memento.redis.poll.MaintenanceWait/INVALIDATION_TIMEOUT_MS]
    (try
       (set! memento.redis.poll.MaintenanceWait/INVALIDATION_TIMEOUT_MS 20)
      (is (thrown-with-msg? IllegalStateException
                            #"did not complete within 20 milliseconds.*leaked or waiting on its own lockout"
                            (f)))
      (finally
         (set! memento.redis.poll.MaintenanceWait/INVALIDATION_TIMEOUT_MS old-timeout)
        (finish! false)))))

(deftest active-secondary-invalidation-check-failure-is-not-retried-test
  (let [started (promise)
        release (promise)
        calls (atom 0)
        failure (ex-info "active check failed" {})
        f (memo (fn []
                  (deliver started true)
                  @release
                  (with-sec-id (swap! calls inc) [:check-failure 1]))
                inf)
        load (future
               (try
                 (f)
                 (catch Throwable t t)))]
    @started
    (let [finish! (start-invalidation! [:check-failure 1])]
      (with-redefs [loader/invalidation-statuses (fn [& _] (throw failure))]
        (deliver release true)
        (is (identical? failure @load)))
      (finish! false))
    (is (= 1 @calls))))

(deftest ret-ex-fn-failure-is-delivered-to-joiners-test
  (let [started (promise)
        release (promise)
        transform-failure (ex-info "transform failed" {})
        c (create (assoc inf mc/ret-ex-fn (fn [_ _] (throw transform-failure))))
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
        c (create (assoc inf mc/ret-ex-fn (fn [_ _] transformed)))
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
        f (memo (fn [] (throw failure)) {} (assoc inf mc/ret-ex-fn (constantly nil)))]
    (is (identical? failure (try (f) (catch Throwable t t))))))

(deftest replacing-indexed-entry-removes-old-membership-test
  (let [f (memo inc inf)]
    (memo-add! f {[1] (with-sec-id :old :old-id)})
    (memo-add! f {[1] :replacement})
    (let [finish! (start-invalidation! :old-id)]
      (is (= :replacement (f 1)))
      (finish! true))
    (is (= :replacement (f 1)))))

(deftest replacing-indexed-entry-changes-membership-test
  (let [f (memo inc inf)]
    (memo-add! f {[1] (with-sec-id :old :old-id)})
    (memo-add! f {[1] (with-sec-id :replacement :new-id)})
    (memo-clear-sec-id! :old-id)
    (is (= :replacement (f 1)))
    (memo-clear-sec-id! :new-id)
    (is (= 2 (f 1)))))

(deftest active-secondary-invalidation-hides-existing-entry-test
  (let [calls (atom 0)
        f (memo (fn [] (with-sec-id (swap! calls inc) [:active-hit 1])) inf)]
    (is (= 1 (f)))
    (let [finish! (start-invalidation! [:active-hit 1])
          load (future (f))]
      (Thread/sleep 100)
      (is (not (realized? load)))
      (finish! true)
      (is (= 2 @load)))
    (is (= 2 @calls))))

(deftest overlapping-secondary-invalidations-remain-active-test
  (let [calls (atom 0)
        f (memo (fn [] (with-sec-id (swap! calls inc) [:overlap 1])) inf)
        finish-a (start-invalidation! [:overlap 1])
        finish-b (start-invalidation! [:overlap 1])]
    (finish-a false)
    (let [load (future (f))]
      (Thread/sleep 100)
      (is (not (realized? load)))
      (finish-b false)
      (is (= 2 @load)))
    (is (= 2 @calls))))

(deftest failed-secondary-invalidation-releases-lockout-test
  (let [calls (atom 0)
        f (memo (fn [] (with-sec-id (swap! calls inc) [:failed-write 1])) inf)]
    (is (= 1 (f)))
    (let [finish! (start-invalidation! [:failed-write 1])
          read (future (f))]
      (Thread/sleep 100)
      (is (not (realized? read)))
      (finish! false)
      (is (= 1 @read)))
    (is (= 1 @calls))))

(deftest memo-add-during-active-invalidation-is-discarded-test
  (let [f (memo inc inf)
        finish! (start-invalidation! [:manual 1])]
    (memo-add! f {[1] (with-sec-id 100 [:manual 1])})
    (finish! false)
    (is (= 2 (f 1)))))

(deftest indexed-no-cache-load-rejects-native-invalidation-test
  (let [started (promise)
        release (promise)
        cnt (atom 0)
        f (memo (fn [x]
                  (let [n (swap! cnt inc)]
                    (when (= n 1)
                      (deliver started true)
                      @release)
                    (-> n
                        (with-sec-id [:no-cache x])
                        do-not-cache)))
                inf)
        load (future (f 1))]
    @started
    (memo-clear-sec-id! [:no-cache 1])
    (deliver release true)
    (is (= 2 @load))
    (is (= 2 @cnt))))

(deftest joiner-hit-mark-test
  ;; Joiners that block on RedisPromise.await must observe the same
  ;; :memento.redis/cached? hit-mark as direct-hit callers when hit-detect? is on.
  (let [f (memo (fn [_] (Thread/sleep 500) (with-sec-id {:v 1} ::hit))
                (assoc inf mr/hit-detect? true))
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
        f (memo (fn [_] (swap! cnt inc) nil) inf)]
    (is (= {:first nil :second nil :calls 1}
            {:first (f 0) :second (f 0) :calls @cnt}))))

(deftest as-map-keeps-nil-values-test
  (let [f (memo (constantly nil) inf)]
    (f 0)
    (is (= {[0] nil} (as-map f)))))

(deftest stale-indexed-hit-reloads-test
  ;; An indexed 0x02 envelope already in Redis whose write epoch is
  ;; older than the current secondary-ID epoch (i.e. an ID was invalidated after the
  ;; entry was written) must be treated as a miss on the next read. The outer
  ;; RedisCache.cached loop reloads and produces a fresh value; the stale
  ;; envelope must NOT be returned and must not be silently deleted (no DEL on
  ;; the hit slow-path — the new write replaces it).
  (let [c (create inf)
        cnt (atom 0)
        f (bind (fn [_] (with-sec-id (swap! cnt inc) [:st 1])) {} c)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    ;; Populate: cnt=1, value 1 cached as an indexed envelope.
    (f 0)
    ;; Bump the secondary-ID epoch by invalidating the cached envelope without
    ;; touching the entry key itself.
    (redis-invalidate! c [:st 1])
    ;; Second call: slow-path stale check trips, outer loop reloads, cnt=2.
    (is (= {:second 2 :third 2 :calls 2}
           {:second (f 0) :third (f 0) :calls @cnt}))))

(deftest multi-sec-id-any-stale-rejects-test
  ;; A value carrying multiple secondary IDs is stale if any ID epoch is newer
  ;; than the entry's write epoch.
  (let [c (create inf)
        cnt (atom 0)
        f (bind (fn [_]
                  (-> (swap! cnt inc)
                      (with-sec-id [:mt1 1])
                      (with-sec-id [:mt2 2])))
                {}
                c)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    (f 0)
    (redis-invalidate! c [:mt2 2])
    (is (= {:second 2 :calls 2}
           {:second (f 0) :calls @cnt}))))

(deftest sec-id-invalidation-spans-cache-names-test
  ;; Cache names isolate entry keys, not secondary-ID invalidation.
  (let [ca (create (assoc inf mr/name "iso-A"))
        cb (create (assoc inf mr/name "iso-B"))
        cnt-a (atom 0)
        cnt-b (atom 0)
        fa (bind (fn [_] (with-sec-id (swap! cnt-a inc) [:iso 1])) {} ca)
        fb (bind (fn [_] (with-sec-id (swap! cnt-b inc) [:iso 1])) {} cb)
        keygen (-> ca :fns :keygen)
        cname-a (:cname ca)]
    (fa 0) (fb 0)
    ;; One secondary ID clears both named caches.
    (memo-clear-sec-id! [:iso 1])
    (is (= {:fa-second 2 :fb-second 2 :cnt-a 2 :cnt-b 2}
           {:fa-second (fa 0)
            :fb-second (fb 0)
            :cnt-a @cnt-a
            :cnt-b @cnt-b}))))

(deftest var-expiry-test
  (testing "uses segment expiry"
    (let [c (create (assoc inf mc/ttl 5 mr/ttl-fn (fn [_ _ v] (when (= v -1) 1))))
          f (bind (comp identity identity) {mc/ttl 1 mr/ttl-fn (fn [_ _ v] (when (= v -1) 5))} c)
          f2 (bind (comp identity identity) {} c)]
      (f 1)
      (f -1)
      (f2 1)
      (f2 -1)
      (is (= {[-1] -1 [1] 1} (as-map f)))
      (is (= {[-1] -1 [1] 1} (as-map f2)))
      (Thread/sleep 1500)
      (is (= {[-1] -1} (as-map f)))
      (is (= {[1] 1} (as-map f2))))))

(deftest canonical-invocation-if-cached-add-clear-and-hit-detect-test
  (testing "direct call, apply, public if-cached, memo-clear!, and list/vector memo-add! share keys with default key-fn"
    (let [calls (atom 0)
          f (memo (fn [x] (swap! calls inc) [:val x]) {mc/id ::canonical-default} inf)]
      (is (= {:direct [:val 1]
              :apply [:val 1]
              :if-cached [:val 1]
              :calls-after-hits 1
              :as-map-1 {[1] [:val 1]}}
             {:direct (f 1)
              :apply (apply f (list 1))
              :if-cached (if-cached [v (f 1)] v :miss)
              :calls-after-hits @calls
              :as-map-1 (as-map f)}))
      (memo-clear! f 1)
      (is (= {:after-clear :miss
              :recomputed [:val 1]
              :calls 2}
             {:after-clear (if-cached [v (f 1)] v :miss)
              :recomputed (apply f (list 1))
              :calls @calls}))
      (apply memo-clear! f (list 1))
      (is (= :miss (if-cached [v (f 1)] v :miss)))
      (memo-add! f {'(2) [:seeded 2]})
      (is (= {:seeded-direct [:seeded 2]
              :seeded-if-cached [:seeded 2]
              :seeded-as-map {[2] [:seeded 2]}
              :calls-unchanged 2}
             {:seeded-direct (f 2)
              :seeded-if-cached (if-cached [v (f 2)] v :miss)
              :seeded-as-map (as-map f)
              :calls-unchanged @calls}))))

  (testing "equal nested args and hit-detect? metadata share the same Redis entry"
    (let [inner-calls (atom 0)
          outer-calls (atom 0)
          inner (memo (fn [x] (swap! inner-calls inc) [x (array-map :a 1 :b 2)])
                      {mc/id ::canonical-inner}
                      (assoc inf mr/hit-detect? true))
          outer (memo (fn [v] (swap! outer-calls inc) (count v))
                      {mc/id ::canonical-outer}
                      inf)
          first-res (inner 1)
          second-res (inner 1)]
      (is (= {:first-meta nil
              :second-meta {:memento.redis/cached? true}
              :outer-from-miss 2
              :outer-from-hit 2
              :outer-from-reordered 2
              :inner-calls 1
              :outer-calls 1}
             {:first-meta (meta first-res)
              :second-meta (meta second-res)
              :outer-from-miss (outer first-res)
              :outer-from-hit (outer second-res)
               :outer-from-reordered (outer (list (int 1) (hash-map :b 2N :a (int 1))))
               :inner-calls @inner-calls
               :outer-calls @outer-calls})))))

(deftest canonical-zero-argument-key-test
  (let [calls (atom 0)
        f (memo #(swap! calls inc) {mc/id ::canonical-zero-arguments} inf)]
    (is (= [1 1 1 1 {nil 1} 1]
           [(f) (apply f '()) (apply f []) (if-cached [v (f)] v :miss) (as-map f) @calls]))
    (are [args value]
      (= [value value {nil value} 1]
         (do
           (memo-add! f {args value})
           [(f) (if-cached [v (f)] v :miss) (as-map f) @calls]))
      [] :vector
      '() :list
      nil :nil)))

(deftest nil-conn-bypasses-caching-and-supports-lifecycle-test
  (let [domains (ConcurrentHashMap.)
        indexes (ConcurrentHashMap.)
        active (atom {})]
    (with-redefs [sec-index/all-domains domains
                  sec-index/all-indexes indexes
                  sec-index/active-invalidations active]
      (testing "nil returned from atom or 0-arg fn bypasses caching without registering"
        (let [conn-atom (atom nil)
              calls (atom 0)
              cache-ret-calls (atom 0)
              transformed-ex (ex-info "transformed" {})
              c (create (assoc inf
                               mr/conn conn-atom
                               mr/hit-detect? true
                               mc/ret-fn (fn [_ v] (swap! cache-ret-calls inc) [:wrapped v])
                               mc/ret-ex-fn (fn [_ _] transformed-ex)))
              f (bind (fn [x]
                        (swap! calls inc)
                        (if (= x :boom)
                          (throw (ex-info "orig" {}))
                          [x @calls]))
                      {mc/id ::nil-conn}
                      c)
              f-fn-conn (memo (fn [x] (swap! calls inc) [:fn-conn x @calls])
                              {mc/id ::nil-fn-conn}
                              (assoc inf mr/conn (constantly nil)))]
          (let [r1 (f :a)
                r2 (f :a)
                fn-r1 (f-fn-conn :b)
                fn-r2 (f-fn-conn :b)]
            (is (= {:r1 [:wrapped [:a 1]]
                    :r2 [:wrapped [:a 2]]
                    :r1-meta nil
                    :r2-meta nil
                    :fn-conn-1 [:fn-conn :b 3]
                    :fn-conn-2 [:fn-conn :b 4]
                    :if-cached :miss
                    :as-map-fn {}
                    :as-map-cache {}
                    :cache-ret-calls 2
                    :domains 0
                    :indexes 0
                    :retire-nil false
                    :nuke-nil nil}
                   {:r1 r1
                    :r2 r2
                    :r1-meta (meta r1)
                    :r2-meta (meta r2)
                    :fn-conn-1 fn-r1
                    :fn-conn-2 fn-r2
                    :if-cached (if-cached [v (f :a)] v :miss)
                    :as-map-fn (as-map f)
                    :as-map-cache (b/as-map c)
                    :cache-ret-calls @cache-ret-calls
                    :domains (.size domains)
                    :indexes (.size indexes)
                    :retire-nil (mr/retire-conn! conn-atom)
                    :nuke-nil (mr/nuke!! f)})))
          (is (identical? transformed-ex (try (f :boom) (catch Throwable t t))))
          ;; Mutating cache operations are safe no-ops when conn is nil
          (memo-add! f {[:a] [:seeded]})
          (memo-clear! f :a)
          (memo-clear! f)
          (memo-clear-cache! c)
          (is (= {:as-map {} :domains 0}
                 {:as-map (as-map f) :domains (.size domains)}))))

      (testing "Component/Integrant lifecycle: nil -> pool1 -> stop (nil + retire + close) -> pool2"
        (let [conn-atom (atom nil)
              pool-1 (car/connection-pool {})
              pool-2 (car/connection-pool {})
              calls (atom 0)
              f (memo (fn [x] (with-sec-id [x (swap! calls inc)] [:lc x]))
                      {mc/id ::nil-lifecycle}
                      (assoc inf mr/conn conn-atom))]
          (try
            ;; Before start: uncached, no domain
            (is (= [[:x 1] [:x 2] 0] [(f :x) (f :x) (.size domains)]))
            ;; Start with pool-1: cached and invalidatable
            (reset! conn-atom {:pool pool-1})
            (is (= [[:x 3] [:x 3] 1] [(f :x) (f :x) (.size domains)]))
            (memo-clear-sec-id! [:lc :x])
            (is (= [:x 4] (f :x)))
            ;; Stop: reset to nil, retire old conn, close pool-1
            (let [old @conn-atom]
              (reset! conn-atom nil)
              (is (true? (mr/retire-conn! old)))
              (.close pool-1))
            (memo-clear-sec-id! [:lc :x])
            (is (= [[:x 5] [:x 6] 0] [(f :x) (f :x) (.size domains)]))
            ;; Restart with pool-2: automatically re-registers and resumes caching
            (reset! conn-atom {:pool pool-2})
            (is (= [[:x 4] [:x 4] 1] [(f :x) (f :x) (.size domains)]))
            (memo-clear-sec-id! [:lc :x])
            (is (= [:x 7] (f :x)))
            (finally
              (.close pool-1)
              (.close pool-2))))))))
