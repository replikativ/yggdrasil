(ns yggdrasil.convergent.reachability-test
  (:require [clojure.test :refer [deftest is]]
            [yggdrasil.convergent.managed.reachability :as reach]
            [yggdrasil.reachability :as model]))

(defn- closure [parents roots]
  (into #{} (mapcat #(take-while some? (iterate parents %))) (vals roots)))

(deftest compare-with-fresh-mark
  ;; Forked, overlapping histories, root moves, deletion, aliasing and
  ;; reacquisition. The independent oracle recomputes the whole union.
  (let [rng (java.util.Random. 7481)
        graph (into {0 nil} (for [i (range 1 256)] [i (.nextInt rng i)]))]
    (loop [n 0 before {} index reach/empty-index]
      (when (< n 2000)
        (let [slot (.nextInt rng 16)
              after (if (zero? (.nextInt rng 3))
                      (dissoc before slot)
                      (assoc before slot (.nextInt rng 256)))
              visits (atom [])
              actual (reach/move index before after
                                 (fn [state id] (swap! visits conj id) [(graph id) state]))
              live (closure graph after)
              expected (frequencies (concat (vals after) (keep graph live)))]
          (is (= (select-keys graph live) (:parents actual)))
          (is (= expected (:refs actual)))
          (is (= (frequencies (remove (set (keys (:parents index))) live))
                 (frequencies @visits)))
          (is (every? (fn [id]
                        (let [n (get expected id 0)]
                          (= (model/edge-live n)
                             (not (model/release-edge n))
                             (contains? (:parents actual) id))))
                      (keys (:parents index))))
          (recur (inc n) after actual))))))

(deftest stack-safe-handover
  (let [parent (fn [id] (when (pos? id) (dec id)))
        start (reach/move reach/empty-index {} {:tip 20000}
                          (fn [state id] [(parent id) state]))
        next (reach/move start {:tip 20000} {:tip 20001}
                         (fn [state id] (is (= 20001 id)) [(parent id) state]))]
    (is (= 20002 (count (:parents next))))
    (is (= reach/empty-index (reach/move next {:tip 20001} {} nil)))))

(deftest propagation-agrees-with-the-executable-model
  (doseq [other (range 5) aliases (range 5)]
    (let [parents {0 nil 1 0}
          discover (fn [state id] [(parents id) state])
          root-names (zipmap (range other) (repeat 0))
          before (merge root-names (zipmap (range 5 (+ 5 aliases)) (repeat 1)))
          after (assoc before :hold 1)
          start (reach/move reach/empty-index {} before discover)
          next (reach/move start before after discover)
          final (reach/move next after before discover)
          at-parent #(get (:refs %) 0 0)]
      (is (= (model/recount other aliases) (at-parent start)))
      (is (= (model/add-link (at-parent start) aliases) (at-parent next)))
      (is (= (model/drop-link (at-parent next) aliases) (at-parent final)))
      (is (= start final)))))
