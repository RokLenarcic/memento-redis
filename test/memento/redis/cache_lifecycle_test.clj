(ns memento.redis.cache-lifecycle-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :refer :all]
            [memento.redis :as mr]
            [memento.redis.test-util :as util]
            [memento.base :as b]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [taoensso.carmine :as car]
            [memento.redis.cache :as cache])
  (:import (java.util.concurrent ConcurrentHashMap)
           (memento.mount IMountPoint)))

(use-fixtures :each util/fixture-wipe)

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
    (create (assoc util/cache-conf mr/conn #(do (swap! calls inc) {})))
    (is (= 1 @calls))))

(deftest write-only-cache-registration-enables-invalidation-test
  (let [f (memo (fn [] (with-sec-id :stale [:write-only 1])) util/cache-conf)]
    (is (= :stale (f)))
    ;; A separately constructed cache registers the same Redis domain eagerly.
    (create util/cache-conf)
    (memo-clear-sec-id! [:write-only 1])
    (is (empty? (as-map f)))))

(deftest default-caches-share-one-invalidation-domain-test
  (with-redefs [sec-index/all-domains (ConcurrentHashMap.)]
    (let [conn (Object.)]
      (dotimes [i 20]
        (create (assoc util/cache-conf mr/conn (constantly conn) mr/name (str i))))
      (is (= 1 (.size sec-index/all-domains))))))

(deftest equivalent-keygens-share-one-invalidation-domain-test
  (with-redefs [sec-index/all-domains (ConcurrentHashMap.)]
    (let [conn (Object.)]
      (dotimes [_ 20]
        (let [keygen (keys/default-keys-generator "EQ" "EQ-S" :stringify)]
          (sec-index/register-domain! conn keygen)))
      (is (= 1 (.size sec-index/all-domains))))))

(deftest nuke-composed-caches-test
  (let [kg-a (keys/default-keys-generator "NUKE-A" "NUKES-A" :stringify)
        kg-b (keys/default-keys-generator "NUKE-B" "NUKES-B" :stringify)
        conf-a (assoc util/cache-conf mr/keygen kg-a)
        conf-b (assoc util/cache-conf mr/keygen kg-b)]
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
      (finally
        (mr/nuke!! {} kg-a)
        (mr/nuke!! {} kg-b)))))

(defn- with-isolated-domains [f]
  (let [domains (ConcurrentHashMap.)
        indexes (ConcurrentHashMap.)]
    (with-redefs [sec-index/all-domains domains
                  sec-index/all-indexes indexes
                  sec-index/active-invalidations (atom {})]
      (f domains indexes))))

(deftest retire-composed-caches-test
  (with-isolated-domains
    (fn [^ConcurrentHashMap domains _]
      (let [f (memo identity {mc/id ::retire-composed}
                    (tiered {mc/type mc/caffeine} util/cache-conf))
            local-only (memo identity {mc/type mc/caffeine})]
        (is (= {:before 1 :retire-local false :retire-composed true :after 0}
               {:before (.size domains)
                :retire-local (mr/retire-conn! local-only)
                :retire-composed (mr/retire-conn! f)
                :after (.size domains)}))))))

(deftest nil-conn-bypasses-cache-and-registration-test
  (with-isolated-domains
    (fn [^ConcurrentHashMap domains ^ConcurrentHashMap indexes]
      (let [conn-atom (atom nil)
            calls (atom 0)
            cache-ret-calls (atom 0)
            transformed-ex (ex-info "transformed" {})
            c (create (assoc util/cache-conf mr/conn conn-atom mr/hit-detect? true
                             mc/ret-fn (fn [_ v] (swap! cache-ret-calls inc) [:wrapped v])
                             mc/ret-ex-fn (constantly transformed-ex)))
            f (bind (fn [x] [x (swap! calls inc)]) {mc/id ::nil-conn} c)
            failing (bind (fn [] (throw (ex-info "orig" {}))) {mc/id ::nil-failure} c)
            f-fn-conn (memo (fn [x] (swap! calls inc) [:fn-conn x @calls])
                            {mc/id ::nil-fn-conn}
                            (assoc util/cache-conf mr/conn (constantly nil)))]
        (let [r1 (f :a)
              r2 (f :a)
              fn-r1 (f-fn-conn :b)
              fn-r2 (f-fn-conn :b)]
          (is (= {:atom-results [[:wrapped [:a 1]] [:wrapped [:a 2]]]
                  :result-metadata [nil nil] :fn-results [[:fn-conn :b 3] [:fn-conn :b 4]]
                  :if-cached :miss :entries [{} {}] :return-transforms 2
                  :registrations [0 0] :retire false :nuke nil}
                 {:atom-results [r1 r2] :result-metadata [(meta r1) (meta r2)]
                  :fn-results [fn-r1 fn-r2] :if-cached (if-cached [v (f :a)] v :miss)
                  :entries [(as-map f) (b/as-map c)] :return-transforms @cache-ret-calls
                  :registrations [(.size domains) (.size indexes)]
                  :retire (mr/retire-conn! conn-atom) :nuke (mr/nuke!! f)})))
        (is (identical? transformed-ex (try (failing) (catch Throwable t t))))
        ;; Mutating cache operations are safe no-ops when conn is nil
        (memo-add! f {[:a] [:seeded]})
        (memo-clear! f :a)
        (memo-clear! f)
        (memo-clear-cache! c)
        (is (= {:as-map {} :domains 0}
               {:as-map (as-map f) :domains (.size domains)}))))))

(deftest invalidation-discovers-deferred-connection-before-first-read-test
  (with-isolated-domains
    (fn [^ConcurrentHashMap domains _]
      (let [conn (atom nil)
            c (create (assoc util/cache-conf mr/conn #(deref conn)))
            f (bind (constantly :fresh) {mc/id ::deferred} c)
            k ((-> c :fns :key-fn) (.segment ^IMountPoint f) nil)
            active-key (keys/active-invalidation-records-key util/test-keygen)
            sec-id ::deferred]
        ;; Seed what another process cached without registering its domain here.
        (loader/put-value {} util/test-keygen k (with-sec-id :stale sec-id) nil)
        (reset! conn {})
        (let [active-count (with-invalidation [sec-id]
                             (car/wcar {} (car/scard active-key)))]
          (is (= [1 0 :fresh] [active-count (car/wcar {} (car/exists k)) (f)])))
        (is (true? (mr/retire-conn! {})))
        (memo-clear-sec-id! sec-id)
        (is (zero? (.size domains)))))))

(deftest cache-resumes-after-a-nil-connection-test
  (with-isolated-domains
    (fn [^ConcurrentHashMap domains _]
      (let [conn-atom (atom nil)
            pool-1 (car/connection-pool {})
            pool-2 (car/connection-pool {})
            calls (atom 0)
            f (memo (fn [x] (with-sec-id [x (swap! calls inc)] [:lc x]))
                    {mc/id ::nil-lifecycle}
                    (assoc util/cache-conf mr/conn conn-atom))]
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
            (.close pool-2)))))))
