(ns memento.redis.util
  (:require [memento.redis.keys :as keys]
            [taoensso.carmine :as car])
  (:import (java.util ArrayList)
           (java.util.concurrent ExecutionException)))

(defn fatal-error?
  "Returns true for JVM-level errors that maintenance loops should not swallow."
  [t]
  (or (and (instance? VirtualMachineError t)
           (not (instance? StackOverflowError t)))
      (instance? ThreadDeath t)
      (instance? LinkageError t)))

(defn- add-suppressed-failures! [^Throwable primary failures]
  (doseq [^Throwable other failures]
    (when-not (identical? primary other)
      (.addSuppressed primary other))))

(defn throw-failures! [^ArrayList failures]
  (when-let [^Throwable failure (or (some #(when (fatal-error? %) %) failures)
                                    (first failures))]
    (add-suppressed-failures! failure failures)
    (throw failure)))

(defn- await-job! [job ^ArrayList results ^ArrayList failures]
  (try
    (.add results (deref job))
    (catch ExecutionException e
      (.add failures (or (.getCause e) e)))
    (catch Throwable t
      (.add failures t))))

(defn run-parallel!
  "Runs f on each item in items, executing the first on the current thread and
   launching the rest eagerly in futures. Always awaits every launched future
   even if one fails, then returns a vector of results or throws the first
   failure (preferring fatal errors) with any additional failures suppressed."
  [f items]
  (when-let [[first-item & more] (seq items)]
    (let [jobs (mapv #(future (f %)) more)
          failures (ArrayList.)
          results (ArrayList.)]
      (try
        (.add results (f first-item))
        (catch Throwable t
          (.add failures t)))
      (run! #(await-job! % results failures) jobs)
      (throw-failures! failures)
      (vec results))))

(defn kv-by-pattern
  "Returns a map with all the keys matching the pattern and their values. The final
  map has keys transformed by key-xf-fn"
  ([conn key key-xf-fn]
   (kv-by-pattern conn key (constantly true) key-xf-fn))
  ([conn key key-pred key-xf-fn]
   (car/wcar conn
     (car/return
       (transduce
         (keep (fn [key-batch]
                 (let [matched-keys (filter key-pred key-batch)]
                   (when (seq matched-keys)
                     (interleave (map key-xf-fn matched-keys)
                                 (car/with-replies (apply car/mget matched-keys)))))))
         (completing (fn [acc kv-seq] (apply assoc acc kv-seq)))
         {}
         (keys/by-pattern key))))))

(defn kv-by-pattern-raw
  "Like kv-by-pattern but reads values with car/parse-raw so each value is a
  byte[] (or nil for missing keys). Calls entry-fn with [k raw-val]; returns a
  2-element [map-key map-val] to include the entry, or nil to skip it (e.g.
  in-flight load markers or missing/unknown values). Nil is a legitimate
  map-val."
  [conn key key-pred entry-fn]
  (car/wcar conn
    (car/return
      (transduce
        (keep (fn [key-batch]
                (let [matched-keys (filter key-pred key-batch)]
                  (when (seq matched-keys)
                    (let [raw-vals (car/with-replies
                                     (car/parse-raw (apply car/mget matched-keys)))
                          pairs (remove nil? (map entry-fn matched-keys raw-vals))]
                      (when (seq pairs)
                        (apply concat pairs)))))))
        (completing (fn [acc kv-seq] (apply assoc acc kv-seq)))
        {}
        (keys/by-pattern key)))))

(defn del-keys-by-pattern
  ([conn key]
   (del-keys-by-pattern conn key (constantly true)))
  ([conn key key-pred]
   (car/wcar conn
     (doseq [key-batch (keys/by-pattern key)]
       (when-let [matched-keys (seq (filter key-pred key-batch))]
         (car/with-replies (apply car/del matched-keys)))))))

(defn nuke-keyspace
  "Nukes keyspace"
  [conn keygen]
  (doseq [k (keys/base-wildcard-keys keygen)]
    (del-keys-by-pattern conn k)))
