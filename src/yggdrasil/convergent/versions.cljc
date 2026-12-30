(ns yggdrasil.convergent.versions
  "Process-local versions of persistent ConflictFreeSystem values (including
   LWW registers). Open with {:ephemeral true}. Each opening captures one fixed
   canonical value and starts a separate history. There is no I/O on either
   platform. Callbacks run synchronously and must use immutable payloads and
   pure join functions, as required by ConflictFreeSystem.

   with-checkpoint receives the system value. write-at! receives a private atom holding that
   value. Use swap! with a value-semantic CRDT operation. Only the final system
   is captured, and its parent is the base of this attempt."
  (:require [yggdrasil.protocols :as p]))

(defn- at [state id]
  (or (get-in state [:history id :system]) (throw (p/gone id))))

;; One persistent state for both the roots and the parent graph. Each node
;; counts incoming edges from roots and children. The canonical version has
;; one permanent reference. A writer's reservation keeps its base live.
(defn- reserve [state root id writing?]
  (when (contains? (:roots state) root)
    (throw (ex-info "Private root already exists" {:type ::p/root-exists :root root})))
  (at state id)
  (-> state
      (assoc-in [:roots root] {:id id :writing? writing?})
      (update-in [:history id :refs] inc)))

(defn- release-root [state root]
  (if-let [{:keys [id writing?]} (get-in state [:roots root])]
    (do
      (when writing?
        (throw (ex-info "Private write still running" {:type ::writing :root root})))
      (loop [state (update state :roots dissoc root) id id]
        (let [{:keys [parent refs]} (get-in state [:history id])]
          (if (= 1 refs)
            (recur (update state :history dissoc id) parent)
            (update-in state [:history id :refs] dec)))))
    state))

(defn- finish [state root base id system]
  ;; A new child's parent edge replaces the reservation's edge to the base.
  (cond-> (assoc-in state [:roots root] {:id id})
    (not= id base) (assoc-in [:history id] {:system system :parent base :refs 1})))

(defn- check-system! [original value]
  (when-not (and (= (type original) (type value))
                 (= (dissoc original :store) (dissoc value :store))
                 (map? (:store value))
                 (contains? (:store value) (:current original)))
    (throw (p/incomplete :identity "A write must preserve the system and selected branch" {}))))

(defn configure [system opts]
  (when-not (= {:ephemeral true} opts)
    (throw (p/unsupported :ephemeral "In-memory checkpoints require {:ephemeral true}" {})))
  (check-system! system system)
  (let [id (random-uuid)]
    {:key [:memory (:stype system) (:id system) (:current system) id]
     :canonical id
     :state (atom {:roots {} :history {id {:system system :refs 1}}})}))

(defn checkpoint-id [{:keys [canonical]}] canonical)

(defn with-checkpoint [{:keys [state]} id f] (f (at @state id)))

(defn retain! [{:keys [state]} root id]
  (swap! state reserve (p/check-root! root) id false)
  nil)

(defn release! [{:keys [state]} roots]
  (let [checked (mapv p/check-root! roots)]
    (swap! state #(reduce release-root % checked)))
  nil)

(defn root-names [{:keys [state]}] (set (keys (:roots @state))))

(defn write-at! [{:keys [state]} root base f]
  (let [original (at (swap! state reserve (p/check-root! root) base true) base)]
    (try
      ;; Keep user code outside swap! so concurrent edits cannot repeat it.
      (let [writer (atom original)
            result (f writer)
            value @writer
            id (if (identical? original value) base (random-uuid))]
        (check-system! original value)
        (swap! state finish root base id value)
        [id result])
      (catch #?(:clj Throwable :cljs :default) e
        (swap! state #(release-root (assoc-in % [:roots root :writing?] false) root))
        ;; A callback cannot turn an admitted attempt into a refusal.
        (if (= ::p/root-exists (:type (ex-data e)))
          (throw (ex-info "Write callback failed" {:type ::callback-failed} e))
          (throw e))))))
