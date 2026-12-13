(ns memento.redis.cache-keygen-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :refer :all]
            [memento.redis :as mr]
            [memento.redis.test-util :as util]
            [memento.base :as b]
            [memento.redis.keys :as keys]
            [memento.redis.sec-index :as sec-index]
            [taoensso.carmine :as car]
            [clojure.edn :as edn]
            [clojure.string :as str])
  (:import (java.util.concurrent ConcurrentHashMap)
           (memento.base Segment)))

(use-fixtures :each util/fixture-wipe)

(defn- parse-string-entry [prefix k]
  (when (and (string? k) (str/starts-with? k prefix))
    (let [[cname seg-id args] (str/split (subs k (count prefix)) #"\|" 3)]
      (when (and cname seg-id args)
        [cname seg-id (edn/read-string args)]))))

(defn- string-keygen []
  (let [prefix "MMR-STR-TEST:"
        sec-prefix "MMRS-STR-TEST:"
        parse-entry (partial parse-string-entry prefix)]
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
      (base-wildcard-keys [_] [(str prefix "*") (str sec-prefix "*")]))))

(deftest custom-string-keygen-scan-ownership-test
  (let [string-keygen (string-keygen)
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

(deftest canonical-invocation-uses-same-entry-test
  (let [calls (atom 0)
        f (memo (fn [x] (swap! calls inc) [:val x]) {mc/id ::canonical-default} util/cache-conf)]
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

(deftest canonical-arguments-ignore-hit-detection-metadata-test
  (let [inner-calls (atom 0)
        outer-calls (atom 0)
        inner (memo (fn [x] (swap! inner-calls inc) [x (array-map :a 1 :b 2)])
                    {mc/id ::canonical-inner}
                    (assoc util/cache-conf mr/hit-detect? true))
        outer (memo (fn [v] (swap! outer-calls inc) (count v))
                    {mc/id ::canonical-outer}
                    util/cache-conf)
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
             :outer-calls @outer-calls}))))

(deftest canonical-zero-argument-key-test
  (let [calls (atom 0)
        f (memo #(swap! calls inc) {mc/id ::canonical-zero-arguments} util/cache-conf)]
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

(deftest numbers-policy-end-to-end-cache-test
  (let [kg-val (keys/default-keys-generator "NUM-E2E" "NUMS-E2E" :stringify {:numbers :value})
        kg-clj (keys/default-keys-generator "NUM-E2E" "NUMS-E2E" :stringify {:numbers :clojure})
        kg-str (keys/default-keys-generator "NUM-E2E" "NUMS-E2E" :stringify {:numbers :strict})]
    (try
      (testing ":clojure policy via mr/numbers and keygen distinguishes 1, 1.0, and 1M while equating 1 and (int 1)"
        (let [calls (atom 0)
              f (memo (fn [x] (swap! calls inc) [(.getSimpleName (class x)) x])
                      {mc/id ::num-clojure}
                      {mc/type mr/cache mr/conn {} mr/keygen kg-clj mc/ttl [60 :s]})
              r-long (f 1)
              r-int (f (int 1))
              r-dbl (f 1.0)
              r-flt (f (float 1.0))
              r-dec (f 1.0M)
              r-dec2 (f 1.00M)]
          (is (= {:long ["Long" 1]
                  :int-hits-long ["Long" 1]
                  :double ["Double" 1.0]
                  :float-hits-double ["Double" 1.0]
                  :decimal ["BigDecimal" 1.0M]
                  :decimal-scale-hits ["BigDecimal" 1.0M]
                  :calls 3
                  :if-cached-long ["Long" 1]
                  :if-cached-double ["Double" 1.0]
                  :as-map {[1] ["Long" 1], [1.0] ["Double" 1.0], [1.0M] ["BigDecimal" 1.0M]}}
                 {:long r-long
                  :int-hits-long r-int
                  :double r-dbl
                  :float-hits-double r-flt
                  :decimal r-dec
                  :decimal-scale-hits r-dec2
                  :calls @calls
                  :if-cached-long (if-cached [v (f (int 1))] v :miss)
                  :if-cached-double (if-cached [v (f 1.0)] v :miss)
                  :as-map (as-map f)}))
          (memo-clear! f 1.0)
          (is (= {:long-kept ["Long" 1]
                  :double-cleared :miss
                  :decimal-kept ["BigDecimal" 1.0M]}
                 {:long-kept (if-cached [v (f 1)] v :miss)
                  :double-cleared (if-cached [v (f 1.0)] v :miss)
                  :decimal-kept (if-cached [v (f 1M)] v :miss)}))))
      (testing ":strict policy distinguishes concrete JVM types, BigDecimal scales, and -0.0 vs 0.0"
        (let [calls (atom 0)
              f (memo (fn [x] (swap! calls inc) [(.getSimpleName (class x))
                                                 (if (instance? BigDecimal x) (.scale ^BigDecimal x) x)])
                      {mc/id ::num-strict}
                      {mc/type mr/cache mr/conn {} mr/keygen kg-str mc/ttl [60 :s]})
              r-int (f (int 1))
              r-long (f (long 1))
              r-bd1 (f 1.0M)
              r-bd2 (f 1.00M)
              r-nz (f -0.0)
              r-pz (f 0.0)
              r-int2 (f (int 1))
              r-long2 (f (long 1))]
          (is (= {:int ["Integer" 1]
                  :long ["Long" 1]
                  :bd-1 ["BigDecimal" 1]
                  :bd-2 ["BigDecimal" 2]
                  :neg-zero ["Double" -0.0]
                  :pos-zero ["Double" 0.0]
                  :calls 6
                  :cached-int ["Integer" 1]
                  :cached-long ["Long" 1]}
                 {:int r-int
                  :long r-long
                  :bd-1 r-bd1
                  :bd-2 r-bd2
                  :neg-zero r-nz
                  :pos-zero r-pz
                  :calls @calls
                  :cached-int r-int2
                  :cached-long r-long2}))))
      (testing "mixed :value and :clojure caches register separate secondary-index domains and invalidate per policy"
        (with-redefs [sec-index/all-domains (ConcurrentHashMap.)
                      sec-index/all-indexes (ConcurrentHashMap.)
                      sec-index/active-invalidations (atom {})]
          (let [v-ver (atom 1)
                c-ver (atom 1)
                f-val (memo (fn [x] (with-sec-id [:val x @v-ver] [:entity x]))
                            {mc/id ::mixed-sec}
                            {mc/type mr/cache mr/conn {} mr/keygen kg-val mc/ttl [60 :s]})
                f-clj (memo (fn [x] (with-sec-id [:clj x @c-ver] [:entity x]))
                            {mc/id ::mixed-sec}
                            {mc/type mr/cache mr/conn {} mr/keygen kg-clj mc/ttl [60 :s]})]
            (is (= {:val-1 [:val 1 1]
                    :clj-1 [:clj 1 1]
                    :clj-1d [:clj 1.0 1]
                    :domains 2}
                   {:val-1 (f-val 1)
                    :clj-1 (f-clj 1)
                    :clj-1d (f-clj 1.0)
                    :domains (.size sec-index/all-domains)}))
            (reset! v-ver 2)
            (reset! c-ver 2)
            ;; Invalidating [:entity 1.0] clears [:entity 1] in :value and [:entity 1.0] in :clojure,
            ;; while leaving [:entity 1] in :clojure untouched.
            (memo-clear-sec-id! [:entity 1.0])
            (is (= {:val-1 [:val 1 2]
                    :clj-1 [:clj 1 1]
                    :clj-1d [:clj 1.0 2]}
                   {:val-1 (f-val 1)
                    :clj-1 (f-clj 1)
                    :clj-1d (f-clj 1.0)}))
            ;; with-invalidation on [:entity 1] invalidates both domains cleanly.
            (with-invalidation [[:entity 1]]
              (reset! v-ver 3)
              (reset! c-ver 3))
            (is (= {:val-1 [:val 1 3]
                    :clj-1 [:clj 1 3]
                    :clj-1d [:clj 1.0 2]}
                   {:val-1 (f-val 1)
                    :clj-1 (f-clj 1)
                    :clj-1d (f-clj 1.0)}))
            ;; nuke!! on the :clojure cache wipes only :clojure entries, leaving :value intact.
            (mr/nuke!! f-clj)
            (is (= {:val-still-cached [:val 1 3]
                    :clj-nuked :miss}
                   {:val-still-cached (if-cached [v (f-val 1)] v :miss)
                    :clj-nuked (if-cached [v (f-clj 1)] v :miss)})))))
      (testing "mr/numbers option works directly in cache configuration map"
        (let [calls (atom 0)
              f (memo (fn [x] (swap! calls inc) [(.getSimpleName (class x)) x])
                      {mc/id ::mr-numbers-conf}
                      {mc/type mr/cache mr/conn {} mr/numbers :clojure mr/name ::mr-numbers-conf mc/ttl [60 :s]})]
          (try
            (let [r-long (f 1)
                  r-dbl (f 1.0)
                  r-int (f (int 1))]
              (is (= {:long ["Long" 1]
                      :double ["Double" 1.0]
                      :int-hit ["Long" 1]
                      :calls 2}
                     {:long r-long
                      :double r-dbl
                      :int-hit r-int
                      :calls @calls})))
            (finally
              (memo-clear! f)))))
      (finally
        (mr/nuke!! {} kg-val)
        (mr/nuke!! {} kg-clj)
        (mr/nuke!! {} kg-str)))))
