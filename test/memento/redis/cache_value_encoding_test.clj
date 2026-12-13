(ns memento.redis.cache-value-encoding-test
  (:require [clojure.test :refer :all]
            [memento.config :as mc]
            [memento.core :as c]
            [memento.redis.test-util :as util]))

(use-fixtures :each util/fixture-wipe)

(deftest compressed-cache-values-support-hits-and-secondary-id-invalidation-test
  (let [calls (atom 0)
        plain (apply str (repeat 4000 "plain-"))
        indexed (apply str (repeat 4000 "indexed-"))
        f (c/memo (fn [k]
                    (swap! calls inc)
                    (case k
                      :plain plain
                      :indexed (c/with-sec-id indexed [::doc 1])))
                  {mc/id ::compressed}
                  util/cache-conf)
        cached (fn [k] (c/if-cached [v (f k)] v :miss))]
    (is (= {:results [plain plain indexed indexed]
            :calls 2
            :indexed-hit indexed
            :as-map {[:plain] plain, [:indexed] indexed}}
           {:results (mapv f [:plain :plain :indexed :indexed])
            :calls @calls
            :indexed-hit (cached :indexed)
            :as-map (c/as-map f)}))
    (is (= {:during {:plain plain, :indexed :miss}
            :after {:plain plain, :indexed :miss}}
           {:during (c/with-invalidation [[::doc 1]]
                      {:plain (cached :plain), :indexed (cached :indexed)})
            :after {:plain (cached :plain), :indexed (cached :indexed)}}))))
