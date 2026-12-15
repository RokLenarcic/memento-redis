(ns memento.redis.cache
  (:require
    [memento.base :as b]
    [memento.config :as mc]
    [memento.redis.keys :as keys]
    [memento.redis.loader :as loader]
    [memento.redis.poll.daemon :as daemon]
    [memento.redis.sec-index :as sec-index]
    [memento.redis.util :as util]
    [taoensso.carmine :as car])
  (:import (clojure.lang IDeref)
           (memento.base EntryMeta ICache Segment)
           (memento.redis EntryEnvelope)
           (memento.redis.poll Loader)))

(defn- read-as-map [conn wildcard-key key-pred meta->key]
  (if-let [c (conn)]
    (util/kv-by-pattern-raw
      c
      wildcard-key
      key-pred
      (fn [k raw]
        (when-let [[key-meta val] (EntryEnvelope/readAsMapEntry raw)]
          [(if (some? key-meta) (meta->key key-meta) (keys/normalize-key k)) val])))
    {}))

(defrecord RedisCache [conf fns cname ^Loader lookup]
  ICache
  (conf [this] conf)
  (cached [this segment args]
    (let [{:keys [conn args-key-fn entry-key-fn]} fns]
      (if-let [c (conn)]
        (let [args-key (args-key-fn segment args)
              k (entry-key-fn segment args-key)]
          (loop []
            (let [ret (.get lookup c segment args args-key k)]
              (if (identical? EntryMeta/absent ret) (recur) ret))))
        (.invokeUncached lookup segment args))))
  (ifCached [this segment args]
    (let [{:keys [conn key-fn]} fns]
      (if-let [c (conn)]
        (.ifCached lookup c segment (key-fn segment args))
        EntryMeta/absent)))
  (invalidate [this segment]
    (let [{:keys [conn keygen]} fns]
      (when-let [c (conn)]
        (let [key-pred (keys/segment-key-pred keygen cname segment)]
          (.invalidateByPred lookup c key-pred)
          (util/del-keys-by-pattern c (keys/segment-wildcard-key keygen cname segment) key-pred)))
      this))
  (invalidate [this segment args]
    (let [{:keys [conn key-fn]} fns]
      (when-let [c (conn)]
        (let [k (key-fn segment args)]
          ;; Order matters: signal the in-JVM promise FIRST, then delete from Redis.
          ;;
          ;; Redis has no local map CAS that can interlock invalidation with publication.
          ;; Removing the local Load and invalidating its promise first ensures same-JVM
          ;; joiners wake with absent rather than observing the discarded result.
          ;;
          ;; The subsequent Redis DEL removes either the old value or this JVM's load marker.
          ;; An interrupt-aware loader abandons immediately; one that continues cannot publish
          ;; because finish-load.lua atomically requires its marker to still be present.
          ;;
          ;; The narrow window where a fresh caller enters between (A) and (B) and reads the
          ;; pre-invalidation Redis value is intrinsic to non-atomic read+invalidate flows
          ;; and self-healing on the next access after (B).
          (.invalidate lookup c k)
          (car/wcar c (car/del k))))
      this))
  (invalidateAll [this]
    (let [{:keys [conn keygen]} fns]
      (when-let [c (conn)]
        (let [key-pred (keys/cache-key-pred keygen cname)]
          (.invalidateByPred lookup c key-pred)
          (util/del-keys-by-pattern c (keys/cache-wildcard-key keygen cname) key-pred)))
      this))
  (addEntries [this segment args-to-vals]
    (when (seq args-to-vals)
      (let [{:keys [args-key-fn entry-key-fn conn]} fns]
        (when-let [c (conn)]
          (.putEntries lookup c segment args-to-vals args-key-fn entry-key-fn))))
    this)
  (asMap [this]
    (let [{:keys [conn keygen]} fns]
      (read-as-map conn
                   (keys/cache-wildcard-key keygen cname)
                   (keys/entry-key-pred keygen cname)
                   identity)))
  (asMap [this segment]
    (let [{:keys [conn keygen]} fns]
      (read-as-map conn
                   (keys/segment-wildcard-key keygen cname segment)
                   (keys/segment-key-pred keygen cname segment)
                   second))))

(defn conf-cache-name [conf]
  (:memento.redis/name conf ""))

(def ^:private supported-anon-keys #{:stringify :empty})

(def default-keygens
  (into {}
        (for [anon-key supported-anon-keys
              numbers keys/numbers-policies]
          [[anon-key numbers]
           (keys/default-keys-generator "M^" "MS^" anon-key {:numbers numbers})])))

(defn conf-conn [conf]
  (let [c (:memento.redis/conn conf)]
    (cond
      (nil? c) (throw (ex-info "Missing configuration key: Redis connection" {:key :memento.redis/conn}))
      (instance? IDeref c) #(deref c)
      (map? c) (constantly c)
      (ifn? c) c
      :else (throw (ex-info "Wrong configuration key: Redis connection value is not one of the supported types"
                            {:key :memento.redis/conn
                             :val c})))))

(defn- validate-custom-keygen [kg]
  (when-not (satisfies? keys/KeysGenerator kg)
    (throw (ex-info "Wrong configuration key: Keygen value is not one of the supported types"
                    {:key :memento.redis/keygen
                     :val kg})))
  kg)

(defn- validate-supported-opt [v k supported label]
  (when-not (contains? supported v)
    (throw (ex-info (str "Wrong configuration key: unknown " label)
                    {:key k
                     :val v
                     :supported supported})))
  v)

(defn conf-keygen [conf]
  (if-let [kg (:memento.redis/keygen conf)]
    (validate-custom-keygen kg)
    (let [anon-key (validate-supported-opt (:memento.redis/anon-key conf :stringify)
                                           :memento.redis/anon-key supported-anon-keys "anon-key strategy")
          numbers (validate-supported-opt (:memento.redis/numbers conf keys/default-numbers-policy)
                                          :memento.redis/numbers keys/numbers-policies "numbers policy")]
      (get default-keygens [anon-key numbers]))))

(defn conf-args-key-fn [conf]
  (if-let [key-fn (mc/key-fn conf)]
    (fn [^Segment segment args]
      (key-fn ((.getKeyFn segment) (seq args))))
    (fn [^Segment segment args]
      ((.getKeyFn segment) (seq args)))))

(defn conf-key-fn [kg conf]
  (let [cache-name (conf-cache-name conf)
        args-key-fn (conf-args-key-fn conf)]
    (fn [^Segment segment args]
      (keys/entry-key kg cache-name segment (args-key-fn segment args)))))

(defn registering-conn
  ([conn keygen]
   (registering-conn conn keygen nil))
  ([conn keygen conn-source]
   (let [unset (Object.)
         last-conn (volatile! unset)
         last-epoch (volatile! -1)]
     (fn resolve-conn []
       (let [current (conn)]
         (when (some? current)
           (let [epoch (.get sec-index/retirement-epoch)]
             (when (or (not (identical? current @last-conn))
                       (not= epoch @last-epoch))
               (if (some? conn-source)
                 (sec-index/register-domain! current keygen conn-source)
                 (sec-index/register-domain! current keygen))
               (sec-index/unregister-deferred-conn! resolve-conn)
               (vreset! last-conn current)
               (vreset! last-epoch epoch))))
         current)))))

(defn functions [conf]
  (let [kg (conf-keygen conf)
        cname (conf-cache-name conf)
        args-key-fn (conf-args-key-fn conf)
        entry-key-fn (fn [^Segment segment args-key]
                       (keys/entry-key kg cname segment args-key))]
    {:conn (registering-conn (conf-conn conf) kg (:memento.redis/conn conf))
     :args-key-fn args-key-fn
     :entry-key-fn entry-key-fn
     :key-fn (fn [^Segment segment args]
               (entry-key-fn segment (args-key-fn segment args)))
     :ret-fn (mc/ret-fn conf)
     :keygen kg}))

(defn assert-no-size [conf]
  (when (mc/size< conf)
    (throw (ex-info "Wrong configuration key: size based eviction not supported"
                    {:key mc/size<
                     :val (mc/size< conf)}))))

(defn- has-ttl-conf? [conf]
  (or (mc/ttl conf) (:memento.redis/ttl-fn conf)))

(defn assert-not-both-fade-ttl
  [conf]
  (when (and (mc/fade conf) (has-ttl-conf? conf))
    (throw (ex-info "Wrong configuration key combination: Fade cannot be combined with TTL or ttl-fn."
                    {:key (vec (filter conf [mc/fade mc/ttl :memento.redis/ttl-fn]))
                     :val (select-keys conf [mc/fade mc/ttl :memento.redis/ttl-fn])}))))

(defmethod b/new-cache :memento.redis/cache [conf]
  (assert-no-size conf)
  (assert-not-both-fade-ttl conf)
  (let [cache (->RedisCache
                conf
                (functions conf)
                (conf-cache-name conf)
                nil)]
    ;; Register eagerly so a process that only performs invalidation still knows
    ;; which Redis domain to clear. The resolver continues registering rotations.
    (let [resolve-conn (-> cache :fns :conn)]
      (when (nil? (resolve-conn))
        (sec-index/register-deferred-conn! resolve-conn)))
    (deref daemon/daemon-thread)
    (assoc cache :lookup (loader/for-conf conf (-> cache :fns :keygen)))))

(defmethod b/start-secondary-invalidation! :memento.redis/cache [_ ids]
  (sec-index/start-invalidation! ids))

(defmethod b/finalize-invalidation! :memento.redis/cache [_ _ state invalidate?]
  (sec-index/finalize-invalidation! state invalidate?))
