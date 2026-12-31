(ns landing
  "Compare one private Spindel decision with the executable pair model."
  (:require [clojure.test :as t :refer [deftest is testing]]
            [org.replikativ.spindel.core :as sp :refer [task]]
            [org.replikativ.spindel.stores :as stores]
            [org.replikativ.spindel.stores.yggdrasil :as y]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.managed-gset :as mg]
            [yggdrasil.private-landing :as model]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def sides [:left :right])

(defn- result [pending]
  (let [reply (deref pending 30000 ::timeout)]
    (when-let [error (:error reply)] (throw error))
    (when-not (:status reply) (throw (ex-info "No reply" {})))
    reply))

(defn- close! [x]
  (is (= :deleted (:status (stores/await-closed (stores/close! x) 30000)))))

(defn- edit! [world sid value]
  (let [add #(do (swap! % g/conj value) :ok)]
    (is (= :ok (sp/value (sp/with-world world (task (stores/write sid add))) 30000 ::timeout)))))

(defn- payloads [world]
  (into {} (for [sid sides] [sid (stores/view-in world sid g/elements)])))

(defn- ids [changes side]
  (mapv #(get-in @changes [% side :id]) sides))

(defn- replay! [target review status]
  ;; Compare entry incarnations, including the one carried through prepare!.
  ;; Both candidates are complete and retained. Even granting both destination
  ;; holds, a stale proposal must fail. Spindel may reject before acquiring them.
  (let [cs (:changes review)
        [e1 e2] (ids cs :before)
        [c1 c2] (ids (stores/changes target) :after)
        proposed (ids cs :after)
        args [e1 c1 true true true e2 c2 true true true]
        expected (apply model/land-pair (into args proposed))]
    (is (= :retained (:status review)))
    (is (= status (if (apply model/pair-ready args) :landed :conflict)))
    (is (= status (:status (result (stores/land-in-fork! target cs)))))
    (is (= expected (ids (stores/changes target) :after)))))

(defn- schedule! [root systems moved]
  (let [target (stores/fork! root)
        _ (doseq [sid sides] (edit! target sid "base"))
        author (stores/fork! target)
        _ (doseq [sid sides] (edit! author sid (name sid)))
        review (result (stores/retain! (stores/changes author)))]
    (close! author)
    (edit! target moved "human")
    (let [prior (stores/versions target)
          current (payloads target)]
      (replay! target review :conflict)
      (is (= prior (stores/versions target)))
      (is (= current (payloads target)))
      (let [resolve! (fn [{:keys [sid writer after]}]
                       (is (= moved sid))
                       (swap! writer #(reduce g/conj % (g/elements after)))
                       :ok)
            prepared (result (stores/prepare! (:changes review) target resolve!))]
        (close! (:holder review))
        (is (= prior (stores/versions target)))
        (replay! target prepared :landed)
        (close! (:holder prepared))
        (run! mg/collect! systems)
        (is (= (update {:left #{"base" "left"} :right #{"base" "right"}} moved conj "human")
               (payloads target)))
        (is (= {:left #{} :right #{}} (payloads root)))))
    (close! target)))

(deftest private-pair
  (let [dir (.toFile (Files/createTempDirectory "private-pair" (make-array FileAttribute 0)))
        opts {:exclusive? true}]
    (try
      (with-open [left (mg/create! (str dir "/left") (random-uuid))
                  right (mg/create! (str dir "/right") (random-uuid))]
        (let [owners [left right]
              systems (mapv #(p/with-checkpoints % opts) owners)
              root (sp/world)]
          (doseq [[sid owner] (map vector sides owners)]
            (stores/register! root sid (y/world-store owner opts)))
          (doseq [moved sides]
            (testing (str "stale " moved)
              (schedule! root systems moved)))
          (close! root)
          (doseq [system systems] (is (empty? (p/root-names system))))))
      (finally (doseq [file (reverse (file-seq dir))] (.delete file))))))

(defn -main []
  (let [results (try (t/run-tests 'landing) (finally (shutdown-agents)))]
    (when-not (t/successful? results) (System/exit 1))))
