(ns yggdrasil.private-landing-test
  (:require [clojure.test :refer [deftest is]]
            [yggdrasil.private-landing :as model]))

(defn- components [expected]
  (for [current [expected (inc expected)]
        complete [false true]
        held [false true]
        present [false true]]
    [expected current complete held present]))

(deftest all-pair-boundaries
  (doseq [[e1 c1 done1 held1 p1 :as left] (components 0)
          [e2 c2 done2 held2 p2 :as right] (components 2)]
    (let [accept? (and (= e1 c1) (= e2 c2) done1 done2 held1 held2 p1 p2)
          args (into left right)]
      (is (= accept? (apply model/pair-ready args)))
      (is (= (if accept? [4 5] [c1 c2])
             (apply model/land-pair (conj args 4 5)))))))
