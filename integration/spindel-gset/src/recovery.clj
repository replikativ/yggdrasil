(ns recovery
  "Disposable process-death test. Run via bash run.sh only."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [org.replikativ.spindel.core :as sp :refer [task]]
            [org.replikativ.spindel.stores :as stores]
            [org.replikativ.spindel.stores.yggdrasil :as y]
            [yggdrasil.convergent.managed-gset :as mg]
            [yggdrasil.convergent.managed-ormap :as mm]
            [yggdrasil.convergent.managed-orset :as ms]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.managed :as managed]
            [yggdrasil.convergent.managed-twopset :as mt]
            [yggdrasil.convergent.twopset :as t]
            [yggdrasil.protocols :as p]
            [yggdrasil.convergent.gset :as g]))

(defn- close! [world]
  (assert (= :deleted (:status (stores/await-closed (stores/close! world) 20000)))))

(defn- read-doc [v]
  (case (p/system-type v)
    :gset (g/elements v)
    :2p-set (t/elements v)
    :orset (o/elements v)
    :ormap (into #{} (map :status) (m/get v {:id :record}))))

(defn- commit-doc! [w]
  (case (p/system-type @w)
    :gset (swap! w g/conj "approved")
    :2p-set (swap! w #(-> % (t/disj "retired") (t/conj "retired") (t/conj "approved")))
    :orset (swap! w #(-> % (o/conj "approved") (o/disj "approved") (o/conj "approved")))
    :ormap (swap! w #(-> %
                         (m/assoc {:id :record} {:status "approved"})
                         (m/dissoc {:id :record})
                         (m/assoc {:id :record} {:status "approved"}))))
  :ok)

(defn- publish-and-halt! [root journal moment]
  (let [author (stores/fork! root)
        _ (assert (= :ok (sp/value (sp/with-world author (task (stores/write :records commit-doc!)))
                                   20000 ::timeout)))
        {:keys [changes status]} @(stores/retain! (stores/changes author))
        _ (assert (= :retained status))
        _ (close! author)
        plan (stores/publication-plan changes [:records])
        runner #'managed/store-authority!
        actual @runner]
    (spit journal (pr-str plan))
    ;; Stop only this disposable process at the exact publication CAS.
    ;; The second scenario loses the acknowledgement after installation.
    (with-redefs-fn
      {runner (fn [store rev dir]
                (let [prepared (get-in plan [:entries :records :after :version])]
                  (if (= prepared (some #(get-in % [:roots :canonical]) (vals dir)))
                    (do (when (= moment "after") (actual store rev dir))
                        (.halt (Runtime/getRuntime) 17))
                    (actual store rev dir))))}
      #(throw (ex-info "Writer did not halt at the decision"
                       {:result (deref (stores/publish! root changes plan) 30000 ::timeout)})))))

(defn- recover! [root store owner journal moment]
  (let [plan (edn/read-string (slurp journal))
        _ (assert (seq (get (stores/leftovers store) (:session plan))))
        {:keys [status observations changes holder roots] :as recovered} @(stores/recover! root plan)]
    (assert (= :recovered status) recovered)
    (assert (= {:records (if (= moment "after") :included :pending)} observations))
    (assert (= (get-in plan [:entries :records (keyword moment) :version])
               (p/snapshot-id owner)))
    (assert (not= roots (:roots plan)))
    (spit (str journal ".recovery") (pr-str (select-keys recovered [:roots :status :observations])))
    ;; This fixture owns the whole namespace. The old JVM has exited and
    ;; recovery acquired new holds before any old one is removed.
    (stores/remove-session! store (:session plan))
    (managed/collect! (p/with-checkpoints owner {:exclusive? true}))
    (assert (= #{} (stores/view-change changes :records :before read-doc)))
    (assert (= #{"approved"} (stores/view-change changes :records :after read-doc)))
    (when (= :managed-twopset (p/system-type owner))
      (assert (= #{"retired"} (stores/view-change changes :records :after #(into #{} (:removals %))))))
    (when (#{:managed-orset :managed-ormap} (p/system-type owner))
      (assert (= [2 1]
                 (stores/view-change changes :records :after
                                     (fn [v] (mapv #(count (into #{} (% v))) [:adds :removals]))))))
    (when (= moment "after")
      (assert (= #{"approved"} (stores/view-in root :records read-doc))))
    (close! holder)
    (close! root)
    (assert (empty? (stores/leftovers store)))
    (prn {:type (p/system-type owner) :halt moment :status status :observations observations :cleanup :complete})))

(defn -main [phase dir moment kind]
  (assert (#{"before" "after"} moment))
  (let [base (.getCanonicalPath (io/file dir))
        journal (io/file base "plan.edn")
        path (str base "/fresh")
        id (io/file base "epoch.edn")
        _ (when (= phase "write") (spit id (pr-str (random-uuid))))
        epoch (edn/read-string (slurp id))
        [create reopen] (case kind
                          "gset" [mg/create! mg/reopen!]
                          "twopset" [mt/create! mt/reopen!]
                          "orset" [ms/create! ms/reopen!]
                          "ormap" [mm/create! mm/reopen!])]
    (with-open [owner ((if (= phase "write") create reopen) path epoch)]
      (let [store (y/world-store owner {:exclusive? true})
            root (sp/world)]
        (stores/register! root :records store)
        (case phase
          "write" (publish-and-halt! root journal moment)
          "recover" (recover! root store owner journal moment)))))
  (shutdown-agents))
