(ns recovery
  "Disposable process-death test. Run via bash run.sh only."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [org.replikativ.spindel.core :as sp :refer [task]]
            [org.replikativ.spindel.stores :as stores]
            [org.replikativ.spindel.stores.yggdrasil :as y]
            [yggdrasil.adapters.git :as g]
            [yggdrasil.adapters.git.versions :as gv :refer [git]]))

(defn- close! [world]
  (assert (= :deleted (:status (stores/await-closed (stores/close! world) 20000)))))

(defn- read-doc [{:keys [dir commit]}]
  (git dir "show" (str commit ":a")))

(defn- commit-doc! [path]
  (spit (io/file path "a") "approved")
  (git path "add" "a")
  (git path "commit" "-q" "-m" "approved")
  :ok)

(defn- publish-and-halt! [root journal moment]
  (let [author (stores/fork! root)
        _ (assert (= :ok (sp/value (sp/with-world author (task (stores/write :records commit-doc!)))
                                   20000 ::timeout)))
        {:keys [changes status]} @(stores/retain! (stores/changes author))
        _ (assert (= :retained status))
        _ (close! author)
        plan (stores/publication-plan changes [:records])
        runner #'gv/run
        actual @runner]
    (spit journal (pr-str plan))
    ;; Stop only this disposable process. Execute the real compare under
    ;; Git's ref lock in the second scenario, then lose its acknowledgement.
    (with-redefs-fn
      {runner (fn [path args & opts]
                (if (= ["update-ref" "--no-deref" "refs/heads/main"] (vec (take 3 args)))
                  (do
                    (when (= moment "after")
                      (let [result (actual path args (first opts))]
                        (assert (zero? (:exit result)) result)))
                    (.halt (Runtime/getRuntime) 17))
                  (actual path args (first opts))))}
      #(throw (ex-info "Writer did not halt at the decision"
                       {:result (deref (stores/publish! root changes plan) 30000 ::timeout)})))))

(defn- recover! [root store path journal moment]
  (let [plan (edn/read-string (slurp journal))
        _ (assert (seq (get (stores/leftovers store) (:session plan))))
        {:keys [status observations changes holder roots] :as recovered} @(stores/recover! root plan)]
    (assert (= :recovered status) recovered)
    (assert (= {:records (if (= moment "after") :included :pending)} observations))
    (assert (= (get-in plan [:entries :records (keyword moment) :version])
               (git path "rev-parse" "refs/heads/main")))
    (assert (not= roots (:roots plan)))
    (spit (str journal ".recovery") (pr-str (select-keys recovered [:roots :status :observations])))
    ;; This fixture owns the whole namespace. The old JVM has exited and
    ;; recovery acquired new holds before any old one is removed.
    (stores/remove-session! store (:session plan))
    (assert (= "approved" (stores/view-change changes :records :after read-doc)))
    (when (= moment "after")
      (assert (= "approved" (stores/view-in root :records read-doc))))
    (close! holder)
    (close! root)
    (assert (empty? (stores/leftovers store)))
    (prn {:halt moment :status status :observations observations :cleanup :complete})))

(defn -main [phase dir moment]
  (assert (#{"before" "after"} moment))
  (let [base (.getCanonicalPath (io/file dir))
        journal (io/file base "plan.edn")
        path (str base "/bare.git")]
    (when (= phase "write")
      (assert (.mkdir (io/file path)))
      (git base "init" "-q" "--bare" "--initial-branch=main" path)
      (git path "update-ref" "refs/heads/main" (git path "commit-tree" (git path "mktree") "-m" "base")))
    (let [store (y/world-store (g/create path) {:publication :exclusive-bare})
          root (sp/world)]
      (stores/register! root :records store)
      (case phase
        "write" (publish-and-halt! root journal moment)
        "recover" (recover! root store path journal moment))))
  (shutdown-agents))
