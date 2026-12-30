(ns yggdrasil.coordinated-gc-test
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [yggdrasil.composite :as comp]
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
                                     (fn [r system planned roots child-ids]
                                       (reg/register! r (entry late (t/now-ms)))
                                       (begin r system planned roots child-ids))]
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

(deftest composite-sweep-retains-child-holds-and-observations
  (doseq [colocated? [false true]]
    (testing (if colocated? "co-located child" "adopted child")
      (let [sid "child"
            initial (if colocated?
                      (comp/composite [(fn [kv-store opts]
                                         (g/conj (g/gset sid {:kv-store kv-store :cell-ns sid} opts) :initial))]
                                      {:store-config (file-cfg)})
                      (comp/composite [(g/conj (g/gset sid {:store-config (file-cfg)}) :initial)]))
            obsolete (p/snapshot-id initial)
            held-comp (comp/update-subsystem initial sid #(g/conj % :held))
            held (comp/get-subsystem held-comp sid)
            held-id (p/snapshot-id held)
            observed-comp (comp/update-subsystem held-comp sid #(g/conj % :observed))
            observed-id (p/snapshot-id (comp/get-subsystem observed-comp sid))
            current (comp/update-subsystem observed-comp sid #(g/conj % :current))
            child (comp/get-subsystem current sid)
            workspace (ws/create-workspace)
            registry (:registry workspace)
            entry #(t/->RegistryEntry %1 %2 "main" (t/->HLC 0 0) nil nil nil)
            opts {:grace-period-ms 0 :remove-before (java.util.Date. Long/MAX_VALUE)}]
        (try
          (reset! (:hlc-atom workspace) (t/->HLC 0 0))
          (ws/hold-ref! workspace :reader held)
          (when colocated?
            ;; Exercise the pin independently of its live observation.
            (reg/deregister-batch! registry (reg/snapshot-refs registry held-id)))
          (ws/add-system! workspace current)
          (reg/register! registry (entry obsolete (p/system-id current)))
          (reg/register! registry (entry observed-id sid))
          (let [begin reg/begin-sweep!
                report (with-redefs [reg/begin-sweep!
                                     (fn [& args]
                                       (let [sweep (apply begin args)
                                             unmarked (entry "unmarked" sid)]
                                         (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not marked"
                                                               (reg/register! registry unmarked)))
                                         sweep))]
                         (collect (ws/gc! workspace opts)))]
            (is (= {} (:errors report)))
            (is (= [obsolete] (mapv :snapshot-id (:swept report))))
            (is (= 1 (:snapshots-deleted report)))
            (doseq [id [held-id observed-id]]
              (is (some? (k/get (:kv-store child) (parse-uuid id) nil {:sync? true}))))
            (is (= #{:initial :held} (p/as-of child held-id)))
            (is (= #{:initial :held :observed} (p/as-of child observed-id))))
          (finally
            (ws/close! workspace)
            (comp/close! current)))))))

(deftest coordinated-sweep-rejects-reopened-file-store
  (let [config (file-cfg)
        old (g/conj (g/gset "a" {:cell-ns "a" :store-config config}) :old)
        old-id (p/snapshot-id old)
        current (g/conj old :current)
        reopened (assoc config :id (random-uuid) :path (str (:path config) "/."))
        other (g/conj (g/gset "b" {:cell-ns "b" :store-config reopened}) :live)
        other-id (p/snapshot-id other)
        registry (reg/create-registry)]
    (try
      (is (not= (:kv-store current) (:kv-store other)))
      (reg/register! registry (t/->RegistryEntry old-id "a" :main (t/->HLC 0 0) nil nil nil))
      (doseq [systems [[current other]
                       [current (comp/composite [other])]
                       [(comp/composite [current other])]]]
        (let [report (collect (gc/gc-sweep! registry systems {:grace-period-ms 0}))]
          (is (= :yggdrasil.convergent.durable/shared-gc-store (:type (ex-data report))))))
      (is (some? (k/get (:kv-store current) (parse-uuid old-id) nil {:sync? true})))
      (is (some? (k/get (:kv-store other) (parse-uuid other-id) nil {:sync? true})))
      (finally (reg/close! registry)))))

(deftest coordinated-sweep-after-composite-checkout
  (let [old (g/conj (g/gset "child" {:store-config (file-cfg)}) :old)
        obsolete-comp (comp/composite [old])
        obsolete (p/snapshot-id obsolete-comp)
        main (comp/update-subsystem obsolete-comp "child" #(g/conj % :main))
        branched (p/branch! main :feature)
        _ (comp/update-subsystem (p/checkout branched :feature) "child" #(g/conj % :feature))
        checkout (p/checkout main :feature)
        current-id (p/snapshot-id checkout)
        registry (reg/create-registry)]
    (try
      (is (nil? (p/snapshot-meta checkout current-id)))
      (reg/register! registry (t/->RegistryEntry obsolete (p/system-id checkout) :main (t/->HLC 0 0) nil nil nil))
      (let [report (collect (gc/gc-sweep! registry [checkout] {:grace-period-ms 0}))]
        (is (= {} (:errors report)))
        (is (= [obsolete] (mapv :snapshot-id (:swept report))))
        (is (= #{:old :main :feature} (g/elements (comp/get-subsystem checkout "child")))))
      (finally (reg/close! registry)))))

(defn exercise-handover [observe]
  ;; Replay the consistent observation in formal/src/yggdrasil/handover.clj.
  ;; A second, obsolete version forces a real sweep even while the first is held.
  (doseq [phase [:before-mark :both-held :after-mark]]
    (testing (name phase)
      (let [workspace (ws/create-workspace)
            old (g/conj (g/gset "handover" {:store-config (file-cfg)}) :old)
            held (g/conj old :held)
            head (g/conj held :live)
            id (p/snapshot-id held)
            opts {:grace-period-ms 0 :remove-before (java.util.Date. Long/MAX_VALUE)}
            begin reg/begin-sweep!
            marks (atom [])
            transfer! (fn []
                        (ws/hold-ref! workspace :destination held)
                        (ws/release-ref! workspace :source))]
        (try
          (reset! (:hlc-atom workspace) (t/->HLC 0 0))
          (ws/add-system! workspace head)
          (ws/hold-ref! workspace :source held)
          (ws/hold-ref! workspace :obsolete old)
          (ws/release-ref! workspace :obsolete)
          (when (= phase :both-held) (ws/hold-ref! workspace :destination held))
          (let [report (with-redefs [reg/begin-sweep!
                                     (fn [& args]
                                       (when (= phase :before-mark) (transfer!))
                                       (let [mark (apply begin args)]
                                         (swap! marks conj (contains? (:retained mark) id))
                                         (when (= phase :after-mark) (transfer!))
                                         (when (= phase :both-held) (ws/release-ref! workspace :source))
                                         mark))]
                         (collect (ws/gc! workspace opts)))]
            (observe phase (first @marks)
                     (some? (k/get (:kv-store head) (parse-uuid id) nil {:sync? true})))
            (is (= [true] @marks))
            (is (= {} (:errors report)))
            (is (= [(p/snapshot-id old)] (mapv :snapshot-id (:swept report)))))
          (is (= #{:destination} (set (keys (ws/held-refs workspace)))))
          (is (= #{:old :held} (p/as-of head id)))
          (ws/release-ref! workspace :destination)
          (let [report (collect (ws/gc! workspace opts))]
            (is (= {} (:errors report)))
            (is (= #{id} (set (map :snapshot-id (:swept report)))))
            (is (nil? (k/get (:kv-store head) (parse-uuid id) nil {:sync? true}))))
          (finally (ws/close! workspace)))))))

(deftest transfer-held-version-across-the-mark-boundary
  (exercise-handover (fn [_ _ _])))
