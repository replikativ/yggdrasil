(ns yggdrasil.checkpoint-oracle-test
  "Replay real ownership changes against the functions used by the kernel."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [yggdrasil.adapters.datahike :as dh]
            [yggdrasil.adapters.git-versions-test :as git]
            [yggdrasil.coordinated-gc-test :as gc]
            [yggdrasil.convergent.checkpoints-test :as crdt]
            [yggdrasil.handover :as model]
            [yggdrasil.installation :as install]
            [yggdrasil.protocols :as p]
            [yggdrasil.version-contract-test :as fixtures]))

(defn- check-transfer [system read-value put]
  (let [base (p/checkpoint-id system)
        [id _] (p/write-at! system "source" base #(put % "reviewed"))
        payload #(p/with-checkpoint system % read-value)]
    (try
      ;; Root membership follows the schedule independently of the backend.
      ;; The canonical head belongs to neither private owner.
      (doseq [[action source dest] [[:write true false] [:retain true true] [:release false true]]]
        (testing (name action)
          (case action
            :write nil
            :retain (p/retain! system "destination" id)
            :release (p/release! system ["source"]))
          (let [roots (set (p/root-names system))
                marked (model/mark-roots source dest)
                present (model/sweep-mark marked true)]
            (is (= source (contains? roots "source")))
            (is (= dest (contains? roots "destination")))
            (is (= present (= "reviewed" (payload id))))
            (is (= "base" (payload (p/checkpoint-id system)))))))
      (finally (p/release! system ["destination" "source"])))
    (is (empty? (p/root-names system)))))

(deftest native-transfer
  (fixtures/exercise-adapters check-transfer))

(deftest collector-observation
  (gc/exercise-handover
   (fn [phase observed-mark present]
     (let [source (not= phase :before-mark)
           dest (not= phase :after-mark)
           mark (model/mark-roots source dest)]
       (is (= mark observed-mark))
       (is (= (model/sweep-mark mark true) present))))))

(deftest durable-directory-handover
  (crdt/exercise-sweep
   (fn [phase observed present]
     (let [mark (model/mark-roots (= phase :source) (= phase :destination))]
       (is (= mark observed))
       (is (= (model/sweep-mark mark true) present))))))

(deftest installation-boundary
  ;; Protect the executable projection against e.g. a swapped argument or a
  ;; code generator that treats an incomplete attempt as successful.
  (doseq [current [7 8] complete [false true] held [false true] present [false true]]
    (is (= (if (and (= current 7) complete held present) 9 current)
           (install/install-held 7 current 9 complete held present)))))

(defn- check-publication [system ids current-id check-payload]
  (is (p/supports-conditional-publication? system))
  ;; A -> B, stale A -> C, fresh B -> C, stale no-op B -> C.
  (doseq [[expected result] [[0 1] [0 2] [1 2] [1 2]]]
    (let [current (.indexOf ids (current-id))
          present (contains? (p/root-names system) (if (= result 1) "b" "c"))
          installed (install/install-held expected current result true present true)
          answer (try (p/publish! system (ids expected) (ids result))
                      (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))]
      (is (= (if (install/installable expected current true present)
               (ids result) ::p/stale-head)
             answer))
      (is (= (ids installed) (current-id)))
      (check-payload installed))))

(deftest exact-git-publication
  (git/exercise-publication check-publication))

(deftest exact-publication
  (when (Boolean/getBoolean "yggdrasil.test.guarded-writer")
    (let [cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (let [system (p/with-checkpoints (dh/create conn))
              a (p/checkpoint-id system)
              [b] (p/write-at! system "b" a #(do (d/transact % [{:n 1}]) nil))
              [c] (p/write-at! system "c" b #(do (d/transact % [{:n 2}]) nil))
              ids [a b c]]
          (check-publication system ids #(d/commit-id @conn)
                             (fn [installed]
                               (is (= (set (range 1 (inc installed)))
                                      (set (d/q '[:find [?n ...] :where [_ :n ?n]] @conn))))))
          (p/release! system ["b" "c"]))
        (finally (d/release conn true) (d/delete-database cfg))))))
