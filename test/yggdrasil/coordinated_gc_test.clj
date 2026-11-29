(ns yggdrasil.coordinated-gc-test
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [yggdrasil.convergent.cdvcs :as cd]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.twopset :as two]
            [yggdrasil.gc :as gc]
            [yggdrasil.protocols :as p]
            [yggdrasil.registry :as reg]
            [yggdrasil.test-async :refer [file-cfg]]
            [yggdrasil.types :as t]
            [yggdrasil.workspace :as ws]))

(defn- collect [computation]
  (let [result (promise)]
    (computation #(deliver result %) #(deliver result %))
    (deref result 10000 ::timeout)))

(deftest coordinated-gc-preserves-registered-and-current-roots
  (doseq [[sid create append] [["gset" g/gset g/conj]
                               ["2p-set" two/twopset two/conj]
                               ["or-set" o/orset o/conj]
                               ["or-map" m/ormap #(m/assoc %1 %2 %2)]
                               ["cdvcs" cd/cdvcs #(cd/commit %1 "probe" [[:assoc :x %2]])]]]
    (testing sid
      (let [old (append (create sid {:store-config (file-cfg)}) :old)
            candidate (p/snapshot-id old)
            released-value (append old :released)
            released (p/snapshot-id released-value)
            late-value (append released-value :late)
            late (p/snapshot-id late-value)
            held-value (append late-value :held)
            held (p/snapshot-id held-value)
            current (append held-value :live)
            live (p/snapshot-id current)
            expected (into {} (for [id [late held live]] [id (p/as-of current id)]))
            registry (reg/create-registry)
            entry #(t/->RegistryEntry %1 sid :main (t/->HLC %2 0) nil nil nil)
            opts {:grace-period-ms 60000 :remove-before (java.util.Date. Long/MAX_VALUE)}]
        (try
          (reg/register-batch! registry [(entry candidate 0)
                                         (assoc (entry candidate 0) :branch-name :other)
                                         (entry released 0)
                                         (entry late 0)
                                         (entry held (t/now-ms))])
          (reg/deregister! registry (entry released 0))
          (let [unknown (entry "00000000-0000-0000-0000-000000000000" (t/now-ms))]
            (reg/register! registry unknown)
            (let [report (collect (gc/gc-sweep! registry [current] opts))]
              (is (contains? (:errors report) sid))
              (is (zero? (:snapshots-deleted report)))
              (is (seq (reg/snapshot-refs registry candidate)))
              (doseq [id [candidate released held late live]]
                (is (some? (k/get (:kv-store current) (parse-uuid id) nil {:sync? true})))))
            (reg/deregister! registry unknown))
          ;; Add a younger observation with the same stable identity after planning.
          (let [begin reg/begin-sweep!
                report (with-redefs [reg/begin-sweep!
                                     (fn [r system planned roots]
                                       (reg/register! r (entry late (t/now-ms)))
                                       (begin r system planned roots))]
                         (collect (gc/gc-sweep! registry [current] opts)))
                remaining (into #{} (map :key) (k/keys (:kv-store current) {:sync? true}))]
            (is (= {} (:errors report)))
            (is (= [candidate candidate] (mapv :snapshot-id (:swept report))))
            (is (= 2 (:snapshots-deleted report)))
            (doseq [[id retained?] [[candidate false] [released false] [late true] [held true] [live true]]]
              (is (= retained? (contains? remaining (parse-uuid id))) (str id)))
            (doseq [[id value] expected]
              (is (= value (p/as-of current id))))
            (is (= #{held late} (set (map :snapshot-id (reg/all-entries registry))))))
          (finally (reg/close! registry)))))))

(deftest workspace-hold-and-release
  (let [workspace (ws/create-workspace)
        old (g/conj (g/gset "holds" {:store-config (file-cfg)}) :old)
        id (p/snapshot-id old)
        head (g/conj old :head)
        collect (fn []
                  (let [result (promise)]
                    ((ws/gc! workspace {:grace-period-ms 0 :remove-before (java.util.Date. Long/MAX_VALUE)})
                     #(deliver result %) #(deliver result %))
                    (deref result 10000 ::timeout)))]
    (try
      (reset! (:hlc-atom workspace) (t/->HLC 0 0))
      (ws/add-system! workspace head)
      (ws/hold-ref! workspace :reader old)
      (is (= [] (:swept (collect))))
      (is (= #{:old} (p/as-of head id)))
      (ws/release-ref! workspace :reader)
      (is (= [id] (mapv :snapshot-id (:swept (collect)))))
      (is (nil? (k/get (:kv-store head) (parse-uuid id) nil {:sync? true})))
      (finally (ws/close! workspace)))))

(deftest workspace-history-ids-are-retained-roots
  (doseq [[sid create append] [["single" g/gset g/conj] ["halves" two/twopset two/conj]]]
    (let [workspace (ws/create-workspace)
          old (append (create sid {:store-config (file-cfg)}) :old)
          candidate (p/snapshot-id old)
          previous (p/commit! (append old :held))
          held (p/snapshot-id previous)
          head (p/commit! (append previous :current))]
      (try
        (ws/add-system! workspace head)
        (ws/sync-registry! workspace sid)
        (reg/register! (:registry workspace)
                       (t/->RegistryEntry candidate sid :old (t/->HLC 0 0) nil nil nil))
        (let [report (collect (ws/gc! workspace {:grace-period-ms 60000
                                                 :remove-before (java.util.Date. Long/MAX_VALUE)}))]
          (is (= {} (:errors report)))
          (is (= [candidate] (mapv :snapshot-id (:swept report))))
          (is (= #{:old :held} (p/as-of head held))))
        (finally (ws/close! workspace))))))
