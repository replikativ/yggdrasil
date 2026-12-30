(ns yggdrasil.adapters.datahike.versions
  "Exact Datahike commits for forkable worlds. The host keeps the source
   connection open, runs all writers and GC in one process, and preserves
   branch history (no age cutoff). Memory stores last only for this process."
  (:require [clojure.string :as str]
            [datahike.api :as d]
            [datahike.store :as ds]
            [datahike.versioning :as dv]
            [yggdrasil.protocols :as p])
  (:import [java.nio.charset StandardCharsets]
           [java.util Base64]))

(def supported? (boolean (ns-resolve 'datahike.versioning 'fast-forward!)))

(def ^:private prefix "yggdrasil.versions.")

(defn- root-scope [branch]
  ;; Include the entire canonical branch keyword, including its namespace.
  (str prefix (.encodeToString (.withoutPadding (Base64/getUrlEncoder))
                               (.getBytes (str branch) StandardCharsets/UTF_8))))

(defn- caused-by? [t pred]
  (some pred (keep ex-data (take-while some? (iterate ex-cause t)))))

(defn- database [conn version]
  (when-not (uuid? version) (throw (p/gone version)))
  (let [db (try (dv/commit-as-db conn version)
                (catch Exception e
                  (if (caused-by? e #(#{:node-not-found :schema-meta-missing} (:type %)))
                    (throw (p/gone version e))
                    (throw e))))]
    (when-not (and db (= version (d/commit-id db))) (throw (p/gone version)))
    db))

(defn- descends? [conn version ancestor]
  (loop [todo [version] seen #{}]
    (when-let [id (peek todo)]
      (cond
        (= id ancestor) true
        (seen id) (recur (pop todo) seen)
        :else (let [parents (dv/parent-commit-ids (database conn id))]
                (recur (into (pop todo) (filter uuid?) parents) (conj seen id)))))))

(defn includes-checkpoint? [{:keys [conn]} head id]
  (database conn id)
  (boolean (descends? conn head id)))

(defn- drain! [conn forward!]
  ;; A no-op fast-forward runs behind all accepted writes. If the branch has
  ;; advanced in the meantime, enqueue a fresh barrier at the new head.
  (or (try (:db-after (forward! conn (d/commit-id @conn)))
           (catch Exception e
             (when-not (caused-by? e #(= :fast-forward/diverged (:type %))) (throw e))))
      (recur conn forward!)))

(defn- close-writer! [conn]
  (when-not (try (d/release conn {:sync? true}) true
                 (catch Exception e
                   (when-not (caused-by? e #(= :datahike/connection-closing (:type %)))
                     (throw e))))
    (recur conn)))

(defn- with-end [f end]
  ;; Preserve the callback's error if draining or closing fails as well.
  (let [[value error] (try [(f)] (catch Throwable t [nil t]))]
    (try (end)
         (catch Throwable t
           (cond
             (nil? error) (throw t)
             (not (identical? error t)) (.addSuppressed ^Throwable error t))))
    (if error (throw error) value)))

;; Serialize competing reservations of the same name across open handles.
;; Native writes and unrelated reservations run outside this critical section.
(def ^:private reservation-locks (vec (repeatedly 128 #(Object.))))

(defn- reserve! [conn scope root version]
  (let [branch (keyword scope (p/check-root! root))]
    (try (database conn version)
         (catch Exception e
           (if (contains? (dv/branches conn) branch)
             (throw (ex-info "Private root already exists" {:type ::p/root-exists :root root} e))
             (throw e))))
    (locking (reservation-locks (mod (hash branch) (count reservation-locks)))
      (try (dv/branch! conn version branch)
           (catch Exception e
             (if (caused-by? e #(= :branch-already-exists (:type %)))
               (throw (ex-info "Private root already exists" {:type ::p/root-exists :root root} e))
               (throw e)))))
    branch))

(defn- invoke-writer [f conn]
  ;; Only reservation can issue this refusal. If the callback reports a
  ;; collision of its own, the host must still release our private branch.
  (try (f conn)
       (catch clojure.lang.ExceptionInfo e
         (if (= ::p/root-exists (:type (ex-data e)))
           (throw (ex-info "Write callback failed" {:type ::callback-failed} e))
           (throw e)))))

(defn checkpoint-id [{:keys [conn]}]
  ;; A deleted branch can still have a stored head until the next GC.
  (let [db @conn]
    (when (contains? (dv/branches conn) (:branch (:config db)))
      (d/commit-id db))))

(defn with-checkpoint [{:keys [conn]} version f]
  (let [db (database conn version)]
    (try (f db)
         (catch Exception e
           (if (caused-by? e #(and (= :node-not-found (:type %))
                                   (contains? % :address)
                                   (= (class (:store db)) (class (:store %)))))
             (throw (p/gone version e))
             (throw e))))))

(defn retain! [{:keys [conn scope]} root version]
  (reserve! conn scope root version)
  nil)

(defn write-at! [{:keys [conn scope forward!]} root base f]
  (let [branch (reserve! conn scope root base)
        own (d/connect (assoc (:config @conn) :branch branch))]
    (with-end
      (fn []
        (when-not (= base (d/commit-id @own))
          (throw (p/incomplete :base "Private branch opened at a different version" {:base base})))
        (let [value (with-end #(invoke-writer f own) #(drain! own forward!))
              version (d/commit-id @own)]
          (when-not (and (contains? (dv/branches conn) branch)
                         (= version (some-> (dv/branch-as-db conn branch) d/commit-id))
                         (descends? conn version base))
            (throw (p/incomplete :history "Private branch lost its base or current head"
                                 {:before base :after version})))
          [version value]))
      #(close-writer! own))))

(defn release! [{:keys [conn scope]} roots]
  (let [branches (into #{} (map #(keyword scope (p/check-root! %))) roots)
        live (dv/branches conn)]
    (run! #(dv/delete-branch! conn %) (filter live branches))))

(defn root-names [{:keys [conn scope]}]
  (into #{} (keep #(when (= scope (namespace %)) (name %))) (dv/branches conn)))

(defn publication-supported? [system]
  ;; The revision domain belongs to the configured store. Reuse the scope
  ;; check so changing connections also invalidates this capability.
  (boolean (when (::p/scope system)
             (try (:compare-and-forward! (p/checkpoint-config system))
                  (catch clojure.lang.ExceptionInfo _ nil)))))

(defn publish! [{:keys [conn compare-and-forward!]} expected prepared]
  (when-not compare-and-forward!
    (throw (p/unsupported :conditional-publication
                          "Datahike requires a revision-fenced compare-and-fast-forward! writer" {})))
  (when-not (uuid? expected)
    (throw (p/unsupported :expected-head "Expected a Datahike commit UUID" {:expected expected})))
  ;; A native branch name could resolve to an unreviewed commit in the queue.
  (when-not (uuid? prepared) (throw (p/gone prepared)))
  (try
    (compare-and-forward! conn expected prepared)
    prepared
    (catch clojure.lang.ExceptionInfo e
      ;; Inspect only the writer's answer. A nested cause can belong to an
      ;; operation whose outcome is still unknown.
      (case (:type (ex-data e))
        :fast-forward/stale-head
        (throw (ex-info "The canonical Datahike head changed"
                        {:type ::p/stale-head :expected expected :prepared prepared
                         :actual (:actual-head (ex-data e))} e))
        :fast-forward/target-not-found (throw (p/gone prepared e))
        (throw e)))))

(defn configure [{:keys [conn]} opts]
  (let [db @conn
        {:keys [store branch writer commit-graph?]} (:config db)
        forward! (ns-resolve 'datahike.versioning 'fast-forward!)]
    (when (seq opts)
      (throw (p/unsupported :options "Unknown Datahike version options" {:keys (keys opts)})))
    (when (false? commit-graph?)
      (throw (p/unsupported :commit-graph "Datahike needs the commit graph" {})))
    (when-not (= :self (:backend writer :self))
      (throw (p/unsupported :writer "Datahike requires an in-process writer" {})))
    (when-not forward!
      (throw (p/unsupported :writer-barrier "Datahike requires fast-forward! for writer completion" {})))
    (when-not (and (keyword? branch) (not (str/starts-with? (or (namespace branch) "") prefix)))
      (throw (p/unsupported :branch "Expected a canonical Datahike branch" {:branch branch})))
    {:key [:datahike (ds/canonical-store-id (:store db) store) branch]
     :conn conn :scope (root-scope branch) :forward! forward!
     :compare-and-forward!
     (when-let [guard (ns-resolve 'datahike.versioning 'compare-and-fast-forward!)]
       (when-let [domain (ns-resolve 'konserve.core 'conditional-write-domain)]
         (when (domain (:store db)) guard)))}))
