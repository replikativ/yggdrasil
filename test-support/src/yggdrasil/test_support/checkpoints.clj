(ns yggdrasil.test-support.checkpoints
  "The same native payload observations for every admitted JVM adapter.
   Each fixture starts with the string base and replaces it with a new string."
  (:require [clojure.java.io :as io]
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
        (f system {}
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
              (f (gs/create conn) {}
                 (fn [db] (String. ^bytes (repo/read (atom db) "payload") "UTF-8"))
                 put))
            (let [id (-> (d/transact conn [{:db/id -1 :payload "base"}]) :tempids (get -1))]
              (f (dh/create conn) {}
                 (fn [db] (:payload (d/entity db id)))
                 (fn [c s] (d/transact c [{:db/id id :payload s}])))))
          (finally (d/release conn true)))))))

(defn- with-memory [f]
  (f (reg/lwwr "fixture" {:init "base"}) {:ephemeral true}
     reg/value (fn [a value] (swap! a reg/set-register value))))

(defn- set-fixture [label create add elements]
  ;; Each append gets its own position, so a native set can represent edits
  ;; on one path without pretending to support arbitrary replacement.
  (fn [f]
    (f (p/commit! (add (create label) [0 "base"])) {:exclusive? true}
       #(second (last (sort (elements %))))
       (fn [writer value]
         (swap! writer #(add % [(count (elements %)) value]))))))

(defn- with-ormap [f]
  (f (p/commit! (m/assoc (m/ormap "m") :k "base")) {:exclusive? true}
     #(first (m/get % :k))
     (fn [writer value] (swap! writer #(m/assoc (m/dissoc % :k) :k value)))))

(def ^:private fixtures
  {:gset (set-fixture "gset" g/gset g/conj g/elements)
   :twopset (set-fixture "twopset" t/twopset t/conj t/elements)
   :orset (set-fixture "orset" o/orset o/conj o/elements)
   :ormap with-ormap
   :git with-git
   :register with-memory
   :datahike (partial with-db false)
   :geschichte (partial with-db true)})

(defn expectations
  "The caller chooses a profile independently of runtime capability detection."
  [profile]
  (let [db (case profile
             :legacy :unsupported
             :private :private
             :guarded :publish)]
    {:gset :private :twopset :private :orset :private :ormap :private
     :git :private :register :private :datahike db :geschichte db}))

(defn exercise
  "Run f once per fresh native fixture, within its lifetime. Configure system
   with opts in the consumer. Close all holders before f returns."
  [profile f]
  (let [expected (expectations profile)
        seen (atom [])]
    (when-not (= (set (keys expected)) (set (keys fixtures)))
      (throw (ex-info "Incomplete checkpoint fixture coverage"
                      {:profile profile :expected (keys expected) :available (keys fixtures)})))
    (doseq [[id open] fixtures]
      (open (fn [system opts read-value put]
              (swap! seen conj id)
              (f {:id id :expected (expected id) :system system :opts opts
                  :read-value read-value :put put}))))
    (when-not (= (zipmap (keys expected) (repeat 1)) (frequencies @seen))
      (throw (ex-info "Incomplete checkpoint fixture coverage"
                      {:profile profile :expected (keys expected) :observed @seen})))))
