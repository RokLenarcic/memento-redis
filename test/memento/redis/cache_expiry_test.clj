(ns memento.redis.cache-expiry-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :refer :all]
            [memento.redis :as mr]
            [memento.redis.test-util :as util]
            [memento.base :as b])
  (:import (clojure.lang ExceptionInfo)
           (memento.mount IMountPoint)
           (memento.redis.poll Loader)))

(use-fixtures :each util/fixture-wipe)

(deftest ttl-fn-in-mixed-configuration-test
  (let [ttl-fn (fn [_ _ v] (when (= v :short) [2 :s]))
        existing-cache (create util/cache-conf)
        combined-memo (memo identity (assoc util/cache-conf mc/ttl [10 :s] mr/ttl-fn ttl-fn))]
    (defmemo root-ttl-fn
      {mc/type mr/cache mr/conn {} mr/keygen util/test-keygen mc/ttl [10 :s] mr/ttl-fn ttl-fn}
      [x] x)
    (defmemo existing-cache-ttl-fn
      {mc/cache existing-cache mc/ttl [10 :s] mr/ttl-fn ttl-fn}
      [x] x)
    (defmemo nested-cache-ttl-fn
      {mc/id ::nested-ttl-fn mc/cache (assoc util/cache-conf mc/ttl [10 :s] mr/ttl-fn ttl-fn)}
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
        plain-cache (create (dissoc util/cache-conf mc/ttl))
        fade-cache (create (assoc (dissoc util/cache-conf mc/ttl) mc/fade [10 :s]))]
    (testing "cache-level conf rejects fade + ttl and fade + ttl-fn"
      (are [conf] (thrown-with-msg? ExceptionInfo #"Fade cannot be combined" (create conf))
        (assoc util/cache-conf mc/ttl [10 :s] mc/fade [5 :s])
        (assoc (dissoc util/cache-conf mc/ttl) mc/fade [10 :s] mr/ttl-fn ttl-fn)))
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
                (assoc util/cache-conf mr/ttl-fn (fn [_ _ n] [(inc n) :m])))]
    (is (= [nil 1 {[1] 1}] [(f -1) (f 1) (as-map f)]))))

(deftest zero-ttl-results-are-not-cached-test
  (are [expiry-conf wrap k]
    (= [1 2 {} b/absent]
       (let [calls (atom 0)
             redis (create (merge util/cache-conf expiry-conf))
             f (memo (fn [_] (wrap (swap! calls inc))) (tiered {mc/type mc/caffeine} redis))]
         [(f k) (f k) (as-map f) (b/if-cached redis (.segment ^IMountPoint f) (list k))]))
    {mc/ttl 0} identity :plain
    {mr/ttl-fn (constantly [500 :us])} #(with-sec-id % ::zero-ttl) :indexed))

(deftest memo-add-skips-zero-ttl-entries-test
  (let [ttl-fn (fn [_ _ v]
                 (case v
                   :expired 0
                   :timed [60 :s]
                   nil))
        f (memo identity (assoc (dissoc util/cache-conf mc/ttl) mr/ttl-fn ttl-fn))]
    (memo-add! f {[:existing] :original})
    (memo-add! f {[:existing] :expired
                  [:plain] :expired
                  [:indexed] (with-sec-id :expired ::zero-ttl)
                  [:timed] :timed
                  [:unlimited] :unlimited})
    (is (= {[:existing] :original, [:timed] :timed, [:unlimited] :unlimited}
           (as-map f)))))

(deftest if-cached-refreshes-fade-on-hit-test
  (let [f (memo inc (dissoc (assoc util/cache-conf mc/fade [2 :s]) mc/ttl))]
    (is (= 2 (f 1)))
    (Thread/sleep 400)
    (is (= 2 (b/if-cached (active-cache f) (.segment f) (seq [1]))))
    (Thread/sleep 400)
    (is (= 2 (util/get-entry* f [1])))))

(deftest hits-renew-fade-but-not-ttl-test
  (are [expiry expected-calls]
    (do
      (util/wipe)
      (let [calls (atom 0)
            f (memo (fn [] (swap! calls inc)) (merge (dissoc util/cache-conf mc/ttl) expiry))]
        (f)
        (f)
        (let [initial @calls]
          (Thread/sleep 300)
          (f)
          (let [after-first-hit @calls]
            (Thread/sleep 300)
            (f)
            (= expected-calls [initial after-first-hit @calls])))))
    {mc/ttl [500 :ms]}  [1 1 2]
    {mc/fade [500 :ms]} [1 1 1]))

(deftest var-expiry-test
  (testing "uses segment expiry"
    (let [c (create (assoc util/cache-conf mc/ttl 5 mr/ttl-fn (fn [_ _ v] (when (= v -1) 1))))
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
