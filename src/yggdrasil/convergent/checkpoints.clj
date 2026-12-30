(ns ^:no-doc yggdrasil.convergent.checkpoints
  "Exact commits of local, exclusively owned durable CRDT stores."
  (:require [yggdrasil.convergent :as c]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.fence :as fence]
            [yggdrasil.fn-registry :as fr]
            [yggdrasil.kbridge :as kb]
            [yggdrasil.protocols :as p]))

(def ^:private opts {:sync? true})

(defn- directory [store]
  (let [entries (kb/k-get store d/directory-key opts)]
    (when-not (or (nil? entries) (map? entries))
      (throw (p/incomplete :directory "Unreadable CRDT checkpoint directory" {})))
    (or entries {})))

(defn- roots-for [{:keys [cell schema]} entries]
  (when (contains? entries cell)
    (let [entry (get entries cell)]
      (when-not (and (= schema (:schema entry)) (map? (:roots entry)))
        (throw (p/unsupported :schema "CRDT type or behavior changed on the same head" {:cell cell})))
      (:roots entry))))

;; Serialize directory changes on the admitted handle. No application code
;; runs under this monitor. The collector reads one immutable map.
(defn- change! [{:keys [store cell schema] :as config} f]
  (locking (fence/gate store)
    (let [entries (directory store)
          before (roots-for config entries)
          after (f before)]
      (when-not (identical? before after)
        (kb/k-assoc store d/directory-key (assoc entries cell {:schema schema :roots after}) opts))))
  nil)

(defn configure [{:keys [kv-store comparator branch config] :as system} options]
  (let [{:keys [backend id path]} (:konserve.protocols/store-config kv-store)
        location (case backend
                   :file (when (and path (nil? (:filesystem (:backing kv-store))))
                           (.getCanonicalPath (java.io.File. (str path))))
                   :memory id
                   nil)
        cell (d/head-key config branch)
        behavior (select-keys config [:tag-fn-id :merge-fn-id])]
    (when-not (and (= {:exclusive? true} options) location (:locks kv-store)
                   (not (::d/overlay kv-store)) (keyword? branch)
                   (not= (:branches-key config) d/directory-key)
                   (or (identical? compare comparator)
                       (and (#{:ormap :merging-ormap} (p/system-type system))
                            (identical? d/compare-ormap-entries comparator)))
                   (every? fr/resolve-fn (vals behavior))
                   (or (nil? (:merge-fn system)) (:merge-fn-id config))
                   (or (nil? (:tag-fn system)) (:tag-fn-id config)
                       (identical? (:tag-fn system) d/default-tag)))
      (throw (p/unsupported :scope "Require exclusive local CRDT storage and stable behavior" {})))
    (when (or (:dirty system) (:dirty? system))
      (throw (p/incomplete :dirty "Commit pending changes before configuring checkpoints" {})))
    (let [binding {:key [:crdt backend location cell]
                   :schema [(p/system-type system) behavior]
                   :cell cell :system system :store kv-store
                   :fields (if (contains? system :root) [:root] [:adds :removals])}]
      ;; Aliases of the same head are the same registration. Bind the
      ;; interpretation once, including for the shared empty sentinel.
      (change! binding #(or % {}))
      binding)))

(defn- commit [store id]
  (let [record (when (uuid? id) (d/read-commit store id))]
    (when-not (d/valid-commit? id record) (throw (p/gone id)))
    record))

(defn- resolve-head [{:keys [store fields]} id]
  (let [root (:root (commit store id))]
    (when (and root (not= (= fields [:root]) (string? root))) (throw (p/gone id)))
    (reduce (fn [head k]
              (let [address (when root (parse-uuid (if (= k :root) root (get root k))))]
                (when (and root (not (d/pss-node? (kb/k-get store address opts))))
                  (throw (p/gone id)))
                (assoc head k address)))
            {:commit id} fields)))

(defn- descends? [store id previous]
  (loop [todo [id] seen #{}]
    (when-let [tip (peek todo)]
      (cond
        (= tip previous) true
        (seen tip) (recur (pop todo) seen)
        :else (recur (into (pop todo) (:parents (commit store tip))) (conj seen tip))))))

(defn checkpoint-id [{:keys [system store fields] :as config}]
  (fence/materialize
   store
   (fn []
     (let [anchor :canonical]
       (locking (fence/gate store)
         (let [head (d/load-source-head system (:branch system) opts)
               tip (:commit head)
               stored (resolve-head config tip)]
           (doseq [k fields]
             (let [address (get stored k)
                   current (get head k)]
               (when-not (if address
                           (= address (d/head-address current (:storage system) (:comparator system) opts))
                           (nil? current))
                 (throw (p/incomplete :dirty "Commit the current CRDT payload before capture" {})))))
           (change! config
                    (fn [roots]
                      (let [old (get roots anchor)]
                        (when (and old (not (descends? store tip old)))
                          (throw (p/incomplete :lineage "Canonical history was reset" {})))
                        (if (= old tip) roots (assoc roots anchor tip)))))
           tip))))))

(defn- view [{:keys [system fields] :as config} id]
  (let [head (resolve-head config id)
        private (d/isolate (c/clear-delta (merge system head)))]
    (reduce (fn [value k]
              (assoc value k (d/restore-fused (:comparator private) (get head k) (:storage private) opts)))
            private fields)))

(defn with-checkpoint [config id f]
  (f (view config id)))

(defn retain! [config root id]
  (let [slot (p/check-root! root)]
    (change! config
             (fn [roots]
               (when (contains? roots slot)
                 (throw (ex-info "Private root already exists" {:type ::p/root-exists :root root})))
               (resolve-head config id)
               (assoc roots slot id)))))

(defn release! [config roots]
  (let [slots (mapv p/check-root! roots)]
    (change! config #(reduce dissoc % slots))))

(defn root-names [{:keys [store] :as config}]
  (disj (set (keys (roots-for config (directory store)))) :canonical))

(defn- capture! [original value]
  (when-not (and (= (type original) (type value))
                 (identical? (:storage original) (:storage value))
                 (identical? (:kv-store original) (:kv-store value))
                 (= (dissoc original :root :adds :removals :dirty :dirty?)
                    (dissoc value :root :adds :removals :dirty :dirty?)))
    (throw (p/incomplete :identity "Use private CRDT value operations only" {})))
  (:commit (if (identical? original value) original (p/commit! value))))

(defn write-at! [{:keys [store] :as config} root base f]
  (retain! config root base)
  (try
    (fence/materialize
     store
     (fn []
       (let [original (view config base)
             writer (atom original)
             result (f writer)
             id (capture! original @writer)]
         (change! config
                  (fn [roots]
                    (when-not (= base (get roots root))
                      (throw (p/incomplete :ownership "Attempt lost its reservation" {})))
                    (assoc roots root id)))
         [id result])))
    (catch clojure.lang.ExceptionInfo e
      (if (= ::p/root-exists (:type (ex-data e)))
        (throw (ex-info "Write callback failed" {:type ::callback-failed} e))
        (throw e)))))
