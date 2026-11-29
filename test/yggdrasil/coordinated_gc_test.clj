(ns yggdrasil.coordinated-gc-test
  (:require [clojure.test :refer [deftest is]]
            [konserve.core :as k]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.gc :as gc]
            [yggdrasil.protocols :as p]
            [yggdrasil.registry :as reg]
            [yggdrasil.test-async :refer [file-cfg]]
            [yggdrasil.types :as t]))

(deftest coordinated-gset-preserves-registered-and-current-roots
  (let [sid "probe"
        old (g/conj (g/gset sid {:store-config (file-cfg)}) :old)
        candidate (p/snapshot-id old)
        held-value (g/conj old :held)
        held (p/snapshot-id held-value)
        current (g/conj held-value :live)
        live (p/snapshot-id current)
        registry (reg/create-registry)
        entry #(t/->RegistryEntry %1 sid :main (t/->HLC %2 0) nil nil nil)
        result (promise)]
    (try
      (reg/register-batch! registry [(entry candidate 0) (entry held (t/now-ms))])
      ((gc/gc-sweep! registry [current] {:grace-period-ms 60000
                                         :remove-before (java.util.Date. Long/MAX_VALUE)})
       #(deliver result %) #(deliver result %))
      (let [report (deref result 10000 ::timeout)
            remaining (into #{} (map :key) (k/keys (:kv-store current) {:sync? true}))]
        (is (= {} (:errors report)))
        (is (= [candidate] (mapv :snapshot-id (:swept report))))
        (doseq [[id retained?] [[candidate false] [held true] [live true]]]
          (is (= retained? (contains? remaining (parse-uuid id))) (str id)))
        (is (= [held] (mapv :snapshot-id (reg/all-entries registry)))))
      (finally (reg/close! registry)))))
