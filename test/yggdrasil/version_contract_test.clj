(ns yggdrasil.version-contract-test
  "The same native payload observations for every admitted JVM adapter.
   Each fixture starts with the string base and replaces it with a new string."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.versioning]
            [geschichte.repo :as repo]
            [yggdrasil.adapters.datahike :as dh]
            [yggdrasil.adapters.geschichte :as gs]
            [yggdrasil.adapters.git :as git]
            [yggdrasil.convergent.gset :as g]
            [yggdrasil.convergent.ormap :as m]
            [yggdrasil.convergent.orset :as o]
            [yggdrasil.convergent.twopset :as t]
            [yggdrasil.convergent.lwwr :as reg]
            [yggdrasil.compliance :as compliance]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- with-directory [f]
  (let [dir (.toFile (Files/createTempDirectory "version-laws" (make-array FileAttribute 0)))]
    (try (f dir)
         (finally (run! io/delete-file (reverse (file-seq dir)))))))

(defn- with-git [f]
  (with-directory
    (fn [dir]
      (let [system (git/init! (str dir "/repo") {:worktrees-dir (str dir "/trees")})
            put (fn [path value]
                  (spit (io/file path "payload") value)
                  (git/checkpoint-git path "add" "payload")
                  (git/checkpoint-git path "commit" "-q" "-m" value))]
        (git/checkpoint-git (:repo-path system) "config" "gc.auto" "0")
        (put (:repo-path system) "base")
        (f (p/with-checkpoints system)
           (fn [{:keys [dir commit]}] (git/checkpoint-git dir "show" (str commit ":payload")))
           put)))))

(defn- with-db [files? f]
  (with-directory
    (fn [dir]
      (let [cfg {:store {:backend :file :path (str dir "/db") :id (random-uuid)}
                 :schema-flexibility :read :commit-graph? true}
            _ (d/create-database cfg)
            conn (d/connect cfg)]
        (try
          (if files?
            (let [put (fn [c s] (repo/write! c "payload" (.getBytes ^String s "UTF-8")))]
              (repo/init! conn)
              (put conn "base")
              (f (p/with-checkpoints (gs/create conn))
                 (fn [db] (String. ^bytes (repo/read (atom db) "payload") "UTF-8"))
                 put))
            (let [id (-> (d/transact conn [{:db/id -1 :payload "base"}]) :tempids (get -1))]
              (f (p/with-checkpoints (dh/create conn))
                 (fn [db] (:payload (d/entity db id)))
                 (fn [c s] (d/transact c [{:db/id id :payload s}])))))
          (finally (d/release conn true)))))))

(defn- with-memory [f]
  (f (p/with-checkpoints (reg/lwwr "fixture" {:init "base"}) {:ephemeral true})
     reg/value (fn [a value] (swap! a reg/set-register value))))

(defn- failure-type [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn exercise-adapters [exercise]
  ;; Read the most recent insertion in a single chain. G-Set and 2P-Set
  ;; cannot replace arbitrary values, so assign each edit its own position.
  (doseq [[label create add elements] [["gset" g/gset g/conj g/elements]
                                       ["twopset" t/twopset t/conj t/elements]
                                       ["orset" o/orset o/conj o/elements]]]
    (testing label
      (exercise (p/with-checkpoints (p/commit! (add (create label) [0 "base"])) {:exclusive? true})
                #(second (last (sort (elements %))))
                (fn [writer value]
                  (swap! writer #(add % [(count (elements %)) value]))))))
  (testing "ormap"
    (exercise (p/with-checkpoints (p/commit! (m/assoc (m/ormap "m") :k "base")) {:exclusive? true})
              #(first (m/get % :k))
              (fn [writer value] (swap! writer #(m/assoc (m/dissoc % :k) :k value)))))
  (testing "Git" (with-git exercise))
  (testing "persistent values" (with-memory exercise))
  (when (or (Boolean/getBoolean "yggdrasil.test.world-versions")
            (ns-resolve 'datahike.versioning 'fast-forward!))
    (testing "Datahike" (with-db false exercise))
    (testing "Geschichte workspace" (with-db true exercise))))

(deftest scoped-writes-and-retention
  (exercise-adapters compliance/test-checkpoint-contract))

(deftest admission
  (is (= ::p/unsupported (failure-type #(p/with-checkpoints {:branchable true}))))
  (doseq [bad [nil :name "" "../x" "a/b" "a b" "a\nb" (apply str (repeat 121 "a"))]]
    (is (= ::p/invalid-root (failure-type #(p/check-root! bad))))))
