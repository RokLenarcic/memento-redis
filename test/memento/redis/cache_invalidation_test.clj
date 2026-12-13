(ns memento.redis.cache-invalidation-test
  (:require [clojure.test :refer :all]
            [memento.core :refer :all]
            [memento.redis :as mr]
            [memento.redis.test-util :as util]
            [memento.redis.keys :as keys]
            [memento.redis.loader :as loader]
            [memento.redis.sec-index :as sec-index]
            [memento.redis.worker-test-support :refer [start-worker! stop-workers! waiting! wait-kind!]]
            [taoensso.carmine :as car])
  (:import (memento.mount IMountPoint)
           (memento.redis.poll Loader MaintenanceWait$InvalidationRecord)))

(use-fixtures :each util/fixture-wipe)

(defn- redis-invalidate! [cache & sec-ids]
  (let [{:keys [conn keygen]} (:fns cache)
        domain [(conn) keygen]
        token (str (java.util.UUID/randomUUID))]
    (sec-index/start-domain-invalidation! domain sec-ids token)
    (sec-index/finalize-domain-invalidation! domain sec-ids token true)))

(deftest cache-clear-preserves-secondary-epoch-metadata-test
  (let [c (create util/cache-conf)
        keygen (-> c :fns :keygen)
        cname (:cname c)]
    (car/wcar {}
      (car/set (keys/epoch-key keygen) 1)
      (car/hset (keys/sec-id-epochs-key keygen) "tag" 1))
    (memo-clear-cache! c)
    (is (= 1 (car/wcar {} (car/exists (keys/epoch-key keygen)))))
    (is (= 1 (car/wcar {} (car/exists (keys/sec-id-epochs-key keygen)))))))

(deftest invalidate-test
  (let [f (memo inc util/cache-conf)
        g (memo dec util/cache-conf)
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

(deftest invalidate-by-secondary-id
  (let [access-count (atom 0)
        f (memo (fn [x] (swap! access-count inc)
                  (with-sec-id x [:test-tag 1])) util/cache-conf)]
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

(deftest invalidation-test
  (let [c (create util/cache-conf)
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

(deftest secondary-id-epoch-only-rejects-loads-for-matching-ids-test
  (are [invalidated-id expected]
    (do
      (util/wipe)
      (let [cache (create util/cache-conf)
            calls (atom 0)
            entered (promise)
            release (promise)
            f (bind (fn [_]
                      (let [n (swap! calls inc)]
                        (when (= n 1)
                          (deliver entered true)
                          (deref release 5000 ::timeout))
                        (with-sec-id n [:aa 1])))
                    {} cache)
            load (future (f 0))]
        (try
          (is (= true (deref entered 3000 ::timeout)))
          ;; Update Redis directly, as another JVM would.
          (redis-invalidate! cache invalidated-id)
          (deliver release true)
          (= expected [(deref load 3000 ::timeout) @calls (f 0) @calls])
          (finally
            (deliver release true)
            (deref load 3000 ::timeout)))))
    [:aa 1] [2 2 2 2]
    [:bb 1] [1 1 1 1]))

(deftest redis-sec-id-epoch-rejects-joiner-load-test
  ;; Joiners remain attached while the owner retries a stale completion and
  ;; all receive the subsequently validated result.
  (let [cache (create util/cache-conf)
        calls (atom 0)
        entered (promise)
        release (promise)
        workers (atom [])
        f (bind (fn [_]
                  (let [n (swap! calls inc)]
                    (when (= n 1)
                      (deliver entered true)
                      (deref release 5000 ::timeout))
                    (with-sec-id n [:aa 1])))
                {} cache)]
    (try
      (let [owner (start-worker! workers #(f 0))
            _ (is (= true (deref entered 3000 ::timeout)))
            joiner (start-worker! workers #(f 0))]
        (waiting! joiner)
        (redis-invalidate! cache [:aa 1])
        (deliver release true)
        (is (= {:calls 2 :owner 2 :joiner 2}
               {:owner (deref (:result owner) 3000 ::timeout)
                :joiner (deref (:result joiner) 3000 ::timeout)
                :calls @calls})))
      (finally
        (deliver release true)
        (stop-workers! workers)))))

(deftest indexed-loads-retry-when-invalidation-history-was-discarded-test
  (doseq [[label wrap] [["cached" identity] ["do-not-cache" do-not-cache]]]
    (testing label
      (util/wipe)
      (with-redefs [sec-index/sec-id-epoch-limit 2]
        (let [cache (create util/cache-conf)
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
  (let [f (memo inc util/cache-conf)
        cache (active-cache f)
        keygen (-> cache :fns :keygen)
        cname (:cname cache)]
    (redis-invalidate! cache [:test-tag 1])
    (memo-add! f {[1] (with-sec-id 100 [:test-tag 1])})
    (is (= 100 (f 1)))
    (is (= {[1] 100} (as-map f)))))

(deftest secondary-invalidation-does-not-require-mount-tag-test
  (let [cnt (atom 0)
        f (memo (fn [x] (with-sec-id (swap! cnt inc) [:unmounted x])) util/cache-conf)]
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
                util/cache-conf)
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
  (let [f (memo (fn [] (with-sec-id :value [:interrupt 1])) util/cache-conf)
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
  (let [f (memo (fn [] (with-sec-id :value [:timeout 1])) util/cache-conf)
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
                util/cache-conf)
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

(deftest replacing-indexed-entry-removes-old-membership-test
  (let [f (memo inc util/cache-conf)]
    (memo-add! f {[1] (with-sec-id :old :old-id)})
    (memo-add! f {[1] :replacement})
    (let [finish! (start-invalidation! :old-id)]
      (is (= :replacement (f 1)))
      (finish! true))
    (is (= :replacement (f 1)))))

(deftest replacing-indexed-entry-changes-membership-test
  (let [f (memo inc util/cache-conf)]
    (memo-add! f {[1] (with-sec-id :old :old-id)})
    (memo-add! f {[1] (with-sec-id :replacement :new-id)})
    (memo-clear-sec-id! :old-id)
    (is (= :replacement (f 1)))
    (memo-clear-sec-id! :new-id)
    (is (= 2 (f 1)))))

(deftest active-invalidation-hides-an-existing-entry-until-finalized-test
  (are [invalidate? expected]
    (do
      (util/wipe)
      (let [calls (atom 0)
            f (memo (fn [] (with-sec-id (swap! calls inc) [:active-hit 1])) util/cache-conf)]
        (is (= 1 (f)))
        (let [{:keys [lookup fns]} (active-cache f)
              conn ((:conn fns))
              key ((:key-fn fns) (.segment ^IMountPoint f) nil)
              finish! (start-invalidation! [:active-hit 1])
              read (future (f))
              blocked? (try
                         (wait-kind! (.connMap ^Loader lookup conn) key MaintenanceWait$InvalidationRecord)
                         (not (realized? read))
                         (finally (finish! invalidate?)))]
          (= expected [blocked? (deref read 3000 ::timeout) @calls]))))
    true  [true 2 2]
    false [true 1 1]))

(deftest overlapping-secondary-invalidations-remain-active-test
  (let [calls (atom 0)
        f (memo (fn [] (with-sec-id (swap! calls inc) [:overlap 1])) util/cache-conf)
        finish-a (start-invalidation! [:overlap 1])
        finish-b (start-invalidation! [:overlap 1])]
    (finish-a false)
    (let [load (future (f))]
      (Thread/sleep 100)
      (is (not (realized? load)))
      (finish-b false)
      (is (= 2 @load)))
    (is (= 2 @calls))))

(deftest memo-add-during-active-invalidation-is-discarded-test
  (let [f (memo inc util/cache-conf)
        finish! (start-invalidation! [:manual 1])]
    (memo-add! f {[1] (with-sec-id 100 [:manual 1])})
    (finish! false)
    (is (= 2 (f 1)))))

(deftest stale-indexed-hit-reloads-test
  ;; An indexed 0x02 envelope already in Redis whose write epoch is
  ;; older than the current secondary-ID epoch (i.e. an ID was invalidated after the
  ;; entry was written) must be treated as a miss on the next read. The outer
  ;; RedisCache.cached loop reloads and produces a fresh value; the stale
  ;; envelope must NOT be returned and must not be silently deleted (no DEL on
  ;; the hit slow-path — the new write replaces it).
  (let [c (create util/cache-conf)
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
  (let [c (create util/cache-conf)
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
  (let [ca (create (assoc util/cache-conf mr/name "iso-A"))
        cb (create (assoc util/cache-conf mr/name "iso-B"))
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
