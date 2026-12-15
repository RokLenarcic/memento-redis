(ns memento.redis.sec-index-domain-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :as m]
            [memento.redis :as mr]
            [memento.redis.keys :as keys]
            [memento.redis.sec-index :as sec-idx]
            [memento.redis.test-util :as util]
            [taoensso.carmine :as car])
  (:import (java.lang AutoCloseable)
           (java.util.concurrent ConcurrentHashMap)))

(use-fixtures :each util/fixture-wipe)

(deftest slow-multi-domain-start-does-not-return-expired-leases-test
  (let [kg-a (keys/default-keys-generator "LEASE-A" "LEASE-SA" :stringify)
        kg-b (keys/default-keys-generator "LEASE-B" "LEASE-SB" :stringify)
        domains (doto (ConcurrentHashMap.)
                  (.put (sec-idx/domain-key {} kg-a) {:conn {} :keygen kg-a :sources []})
                  (.put (sec-idx/domain-key {} kg-b) {:conn {} :keygen kg-b :sources []}))
        started (atom [])
        original-start sec-idx/start-domain-invalidation!]
    (with-redefs [sec-idx/all-domains domains
                  sec-idx/active-invalidations (atom {})
                  sec-idx/active-invalidation-fade-ms 50
                  sec-idx/start-domain-invalidation!
                  (fn [domain ids token]
                    (original-start domain ids token)
                    (swap! started conj [domain token])
                    (when (= 2 (count @started))
                      (Thread/sleep 100)))]
      (is (thrown-with-msg? IllegalStateException
                            #"lease expired while starting"
                            (sec-idx/start-invalidation! [:lease 1]))))))

(deftest failed-domain-registration-rolls-back-active-invalidations-test
  (let [kg util/test-keygen
        existing-kg (keys/default-keys-generator "EXISTING" "EXISTING-SEC" :stringify)
        existing-domain [{} existing-kg]
        existing-key (sec-idx/domain-key {} existing-kg)
        existing-entry {:conn {} :keygen existing-kg :sources []}
        initial (array-map "first" {:ids [:a] :domains {existing-key existing-domain}}
                           "second" {:ids [:b] :domains {existing-key existing-domain}})
        domains (doto (ConcurrentHashMap.) (.put existing-key existing-entry))
        active (atom initial)
        refresh @#'sec-idx/refresh-domain-invalidation!]
    (with-redefs-fn {#'sec-idx/all-domains domains
                     #'sec-idx/active-invalidations active
                     #'sec-idx/refresh-domain-invalidation!
                     (fn [domain token]
                       (if (= "second" token)
                         (throw (ex-info "refresh failed" {}))
                         (refresh domain token)))}
      (fn []
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"refresh failed"
                              (sec-idx/register-domain! {} kg)))
        (is (= [initial {existing-key existing-entry} [0 0]]
               [@active (into {} domains)
                (car/wcar {}
                  (car/scard (keys/active-invalidation-records-key kg))
                  (car/exists (keys/active-invalidation-key kg "first")
                              (keys/active-invalidation-key kg "second")))]))))))

(deftest invalidation-domain-is-shared-across-cache-names-test
  (let [domain [{} util/test-keygen]
        sec-id [:user 1]
        id-key (keys/sec-index-id-key util/test-keygen sec-id)
         active-key (keys/active-invalidation-records-key util/test-keygen)
        token "shared"
        invalidation-key (keys/active-invalidation-key util/test-keygen token)]
    (sec-idx/start-domain-invalidation! domain [sec-id] token)
    (is (= [id-key] (util/key-vec (car/wcar {} (car/hkeys invalidation-key)))))
    (sec-idx/finalize-domain-invalidation! domain [sec-id] token false)
    (is (= [0 0]
           (car/wcar {}
             (car/exists active-key)
             (car/exists invalidation-key))))))

(deftest conn-target-normalization-test
  (let [pool-a (car/connection-pool {})
        pool-b (car/connection-pool {})
        sentinel (Object.)]
    (try
      (are [expected conn]
        (= expected (sec-idx/conn-target conn))
        {:host "127.0.0.1" :port 6379 :db 0} {}
        {:host "127.0.0.1" :port 6379 :db 0} {:pool pool-a}
        {:host "127.0.0.1" :port 6379 :db 0} {:pool pool-b :spec {:host "127.0.0.1" :port 6379 :db 0}}
        {:host "127.0.0.1" :port 6379 :db 0} {:pool :none :spec {:uri "redis://user:pw@127.0.0.1:6379/0"
                                                                  :read-timeout-ms 1000
                                                                  :conn-timeout-ms 2000
                                                                  :instrument {:on-conn-open identity}}}
        {:host "redis.example.com" :port 6380 :db 3} {:pool pool-a :spec {:uri "rediss://u:p1@REDIS.EXAMPLE.COM:6380/3"}}
        {:host "redis.example.com" :port 6380 :db 3} {:pool pool-b :spec {:host "redis.example.com" :port 6380 :db 3 :password "p2"}}
        {:host "127.0.0.1" :port 6379 :db 1 :master "alpha"} {:pool pool-a :spec {:master "alpha" :db 1}}
        sentinel sentinel)
      (is (not= (sec-idx/conn-target {:spec {:db 0}})
                (sec-idx/conn-target {:spec {:db 1}})))
      (is (not= (sec-idx/conn-target {:spec {:master "alpha"}})
                (sec-idx/conn-target {:spec {:master "beta"}})))
      (finally
        (.close pool-a)
        (.close pool-b)))))

(defn- with-isolated-domains [f]
  (let [domains (ConcurrentHashMap.)
        indexes (ConcurrentHashMap.)]
    (with-redefs [sec-idx/all-domains domains
                  sec-idx/all-indexes indexes
                  sec-idx/active-invalidations (atom {})]
      (f domains indexes))))

(deftest expired-lease-is-reported-and-finalization-still-clears-entries-test
  (with-isolated-domains
    (fn [_ _]
      (let [source (atom :old)
            sec-id ::expired-lease
            active-key (keys/active-invalidation-records-key util/test-keygen)
            f (m/memo #(m/with-sec-id @source sec-id) util/cache-conf)]
        (is (= :old (f)))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Redis invalidation lease expired"
                              (m/with-invalidation [sec-id]
                                (let [[record] (car/wcar {} (car/smembers active-key))]
                                  (car/wcar {} (car/pexpire (keys/normalize-key record) 0)))
                                (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Redis invalidation lease expired"
                                                      (sec-idx/refresh-active-invalidations!)))
                                (reset! source :new))))
        (is (= [{} 0 {} :new]
               [@sec-idx/active-invalidations
                (car/wcar {} (car/scard active-key))
                (m/as-map f)
                (f)]))))))

(defn- rotate-pool! [conn replacement]
  (let [[old _] (reset-vals! conn {:pool replacement})]
    (.close ^AutoCloseable (:pool old))))

(defn- pool-swap-cache [conn source]
  (m/memo (fn [_] (m/with-sec-id @source [:pool-swap 1]))
          {mc/id ::pool-swap}
          (assoc util/cache-conf mr/conn conn)))

(deftest replacing-a-closed-pool-updates-invalidation-and-cleanup-test
  (with-isolated-domains
    (fn [^ConcurrentHashMap domains ^ConcurrentHashMap indexes]
      (with-open [original (car/connection-pool {})
                  replacement (car/connection-pool {})
                  cleanup-pool (car/connection-pool {})]
        (let [conn (atom {:pool original})
              source (atom :v1)
              f (pool-swap-cache conn source)]
          (is (= [:v1 1 1] [(f :k) (.size domains) (.size indexes)]))
          (rotate-pool! conn replacement)
          (reset! source :v2)
          (m/memo-clear-sec-id! [:pool-swap 1])
          (is (= [:v2 1 1] [(f :k) (.size domains) (.size indexes)]))
          (rotate-pool! conn cleanup-pool)
          (is (= [nil 1 1] [(sec-idx/maintenance-step indexes) (.size domains) (.size indexes)])))))))

(deftest replacing-a-pool-mid-invalidation-updates-refresh-and-finalize-test
  (with-isolated-domains
    (fn [_ _]
      (with-open [original (car/connection-pool {})
                  replacement (car/connection-pool {})]
        (let [conn (atom {:pool original})
              source (atom :v1)
              f (pool-swap-cache conn source)
              entered (promise)
              swapped (promise)]
          (is (= :v1 (f :k)))
          (let [invalidation (future
                               (m/with-invalidation [[:pool-swap 1]]
                                 (deliver entered true)
                                 (deref swapped 5000 ::timeout)
                                 (sec-idx/refresh-active-invalidations!)
                                 (reset! source :v3)))]
            (try
              (is (= true (deref entered 3000 ::timeout)))
              (rotate-pool! conn replacement)
              (deliver swapped true)
              (is (= [:v3 :v3] [(deref invalidation 3000 ::timeout) (f :k)]))
              (finally
                (deliver swapped true)
                (deref invalidation 3000 ::timeout)))))))))

(defn- tagged-cache [conn id value-fn]
  (m/memo (fn [_] (m/with-sec-id (value-fn) [:ret 1]))
          {mc/id id}
          (assoc util/cache-conf mr/conn conn)))

(deftest retire-conn-removes-all-keygens-and-unblocks-other-domains-test
  (let [alternate-kg (keys/default-keys-generator "ALT-RET" "ALTS-RET" :stringify)
        retired-db {:spec {:db 1}}]
    (with-isolated-domains
      (fn [^ConcurrentHashMap domains ^ConcurrentHashMap indexes]
        (with-open [live-pool (car/connection-pool {})
                    retired-pool (car/connection-pool {})]
          (let [source (atom :live-1)
                retired (assoc retired-db :pool retired-pool)
                live (tagged-cache {:pool live-pool} ::retire-live #(deref source))
                f1 (tagged-cache retired ::retire-1 (constantly :r1))
                f2 (m/memo (fn [_] (m/with-sec-id :r2 [:ret 1]))
                           {mc/id ::retire-2}
                           (assoc util/cache-conf mr/conn retired mr/keygen alternate-kg))]
            (try
              (is (= [:live-1 :r1 :r2 3 3]
                     [(live :k) (f1 :k) (f2 :k) (.size domains) (.size indexes)]))
              (.close retired-pool)
              (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Carmine connection error"
                                    (m/memo-clear-sec-id! [:ret 1])))
              (is (= [true false 1 1]
                     [(mr/retire-conn! retired) (mr/retire-conn! retired) (.size domains) (.size indexes)]))
              (reset! source :live-2)
              (m/memo-clear-sec-id! [:ret 1])
              (is (= [:live-2 nil] [(live :k) (sec-idx/maintenance-step indexes)]))
              (finally
                (mr/nuke!! retired-db util/test-keygen)
                (mr/nuke!! retired-db alternate-kg)))))))))

(deftest retire-conn-accepts-all-target-types-and-registers-again-on-reuse-test
  (with-isolated-domains
    (fn [^ConcurrentHashMap domains _]
      (let [conn {}
            f (tagged-cache conn ::re-register (constantly :value))]
        (are [target]
          (do
            (f :k)
            (let [before (.size domains)
                  retired? (mr/retire-conn! target)
                  after (.size domains)]
              (f :k)
              (= [1 true 0 1] [before retired? after (.size domains)])))
          f
          (m/active-cache f)
          (atom conn)
          (constantly conn))))))

(deftest retiring-an-active-domain-lets-other-domains-finalize-test
  (with-isolated-domains
    (fn [_ _]
      (with-open [pool (car/connection-pool {})]
        (let [source (atom :old)
              live (tagged-cache {} ::live-during-retire #(deref source))
              other-db {:spec {:db 2}}
              extra (assoc other-db :pool pool)]
          (try
            (is (= :old (live :k)))
            (sec-idx/register-domain! extra util/test-keygen)
            (let [finish! (m/start-invalidation! [:ret 1])]
              (.close pool)
              (is (= [true nil] [(mr/retire-conn! extra) (sec-idx/refresh-active-invalidations!)]))
              (reset! source :new)
              (finish! true)
              (is (= :new (live :k))))
            (finally
              (mr/nuke!! other-db util/test-keygen))))))))
