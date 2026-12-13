(ns memento.redis.worker-test-support
  (:require [clojure.test :refer [is]])
  (:import (java.lang Thread$State)
           (java.util.concurrent ConcurrentHashMap)
           (memento.redis.poll Load)))

(defn eventually!
  ([pred] (eventually! "Timed out waiting for worker state" pred))
  ([message pred]
   (let [start (System/nanoTime)]
     (loop []
       (let [result (pred)]
         (cond
           result result
           (>= (unchecked-subtract (System/nanoTime) start) 3000000000) (throw (ex-info message {}))
           :else (do (Thread/sleep 1) (recur))))))))

(defn start-worker! [workers f]
  (let [result (promise)
        thread (Thread. ^Runnable #(deliver result (try (f) (catch Throwable t t))))
        worker {:thread thread :result result}]
    (swap! workers conj worker)
    (.start thread)
    worker))

(defn stop-workers! [workers]
  (doseq [{:keys [^Thread thread]} @workers]
    (when (.isAlive thread) (.interrupt thread)))
  (doseq [{:keys [^Thread thread]} @workers]
    (.join thread 3000)
    (is (not (.isAlive thread)) "worker joined")))

(defn waiting! [{:keys [^Thread thread]}]
  (eventually! #(= Thread$State/WAITING (.getState thread))))

(defn wait-kind! [^ConcurrentHashMap loads k wait-class]
  (eventually! #(when-let [load (.get loads k)]
                 (when (instance? wait-class (.getMaintenanceWait ^Load load)) load))))
