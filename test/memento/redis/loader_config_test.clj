(ns memento.redis.loader-config-test
  (:require [clojure.test :refer :all]
            )
  (:import (memento.redis.poll MaintenanceWait)))

(deftest positive-system-property-validation-test
  (let [prop "memento.redis.test.positive_prop"]
    (try
      (System/clearProperty prop)
      (is (= [42 7]
             [(MaintenanceWait/positiveLongProperty prop 42)
              (MaintenanceWait/positiveIntProperty prop 7)]))
      (System/setProperty prop "15")
      (is (= [15 15]
             [(MaintenanceWait/positiveLongProperty prop 42)
              (MaintenanceWait/positiveIntProperty prop 7)]))
      (are [bad-val]
        (do
          (System/setProperty prop bad-val)
          (and (try (MaintenanceWait/positiveLongProperty prop 42) false (catch IllegalArgumentException _ true))
               (try (MaintenanceWait/positiveIntProperty prop 7) false (catch IllegalArgumentException _ true))))
        "0"
        "-1"
        "not-a-number"
        "")
      (finally
        (System/clearProperty prop)))))

(deftest minimum-integer-system-property-validation-test
  (let [prop "memento.redis.test.min_int_prop"]
    (try
      (System/clearProperty prop)
      (is (= 5 (MaintenanceWait/minIntProperty prop 5 5)))
      (are [value] (do
                     (System/setProperty prop (str value))
                     (= value (MaintenanceWait/minIntProperty prop 5 5)))
        5 10)
      (are [value] (thrown-with-msg? IllegalArgumentException #"must be at least 5"
                                    (do
                                      (System/setProperty prop (str value))
                                      (MaintenanceWait/minIntProperty prop 5 5)))
        -1 0 1 4)
      (finally
        (System/clearProperty prop)))))
