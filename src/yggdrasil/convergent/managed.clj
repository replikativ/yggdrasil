(ns ^:no-doc yggdrasil.convergent.managed
  "Shared JVM owner of dedicated, monotone durable sets. See docs/WORLD_VERSIONS.md for enrollment,
   recovery and the host's obligations. Use only via the checkpoint API."
  (:require [clojure.core.async :as ca]
            [konserve.core :as k]
            [konserve.gc :as kgc]
            [konserve.utils :as ku]
            [org.replikativ.persistent-sorted-set :as pss]
            [yggdrasil.convergent.checkpoints :as cp]
            [yggdrasil.convergent.durable :as d]
            [yggdrasil.convergent.managed.file :as file]
            [yggdrasil.protocols :as p])
  (:import [java.io Closeable]
           [java.util.concurrent CompletableFuture]
           [java.util.concurrent.locks ReentrantReadWriteLock]))

(def ^:private opts {:sync? true})
(def ^:private cell (d/head-key {} :main))
(def ^:private registry :crdt/branches)

(defn- reject! [why] (throw (ex-info (name why) {:type why})))

;; The dedicated layout uses a tag outside the branch map schema, so
;; the ordinary native collector refuses before sweeping any keys.
(defn- authority [{:keys [store schema layout marker]}]
  (when-not (and (= #{:main} (k/get store registry nil opts))
                 (= {marker layout} (k/get store cell nil opts)))
    (reject! ::invalid-layout))
  (let [[dir rev] (k/get store d/directory-key nil (assoc opts :with-revision? true))
        entry (get dir cell)
        roots (:roots entry)]
    (when-not (and rev (= layout (get dir marker))
                   (= #{marker cell} (set (keys dir)))
                   (= #{:schema :roots} (set (keys entry)))
                   (= schema (:schema entry)) (map? roots)
                   (every? p/check-root! (keys (dissoc roots :canonical)))
                   (uuid? (:canonical roots)) (every? uuid? (vals roots)))
      (reject! ::invalid-authority))
    [dir rev]))

(defn- store-authority! [store rev dir]
  (k/assoc store d/directory-key dir (assoc opts :expected-revision rev)))

(defn- read-commit! [{:keys [store fields]} id]
  (let [{:keys [parents root] :as rec} (when (uuid? id) (d/read-commit store id))]
    (when-not (and (d/valid-commit? id rec)
                   (or (and (= 1 (count parents))
                            (if (= fields [:root])
                              (string? root)
                              (and (map? root) (= (set fields) (set (keys root))))))
                       (= id (:id (d/base-commit)))))
      (throw (p/gone id)))
    rec))

;; The runtime's reachability walker tolerates absent leaves. Share its
;; structural and HashRef edge discovery, rejecting a missing value at any
;; depth. Reuse marks within this operation only, never across a reopen or
;; a subsequent mutation.
(defn- tree! [store id root seen]
  (let [address (when root (parse-uuid root))]
    (loop [todo (if address [address] []) checked seen]
      (if-let [key (peek todo)]
        (if (contains? checked key)
          (recur (pop todo) checked)
          (let [node (k/get store key nil opts)]
            (when (or (nil? node) (and (= key address) (not (d/pss-node? node))))
              (throw (p/gone id)))
            (recur (into (pop todo) (d/follow-addresses node)) (conj checked key))))
        checked))))

(defn- payload! [{:keys [store fields]} id root seen]
  (if (= fields [:root])
    (tree! store id root seen)
    (reduce (fn [marks field] (tree! store id (get root field) marks)) seen fields)))

(defn- walk!
  ([owner ids] (walk! owner ids {:parents {} :payload #{}}))
  ([owner ids {:keys [parents payload]}]
   (when-not (every? uuid? ids) (reject! ::invalid-id))
   (loop [todo (vec ids) links parents checked payload]
     (if-let [id (peek todo)]
       (if (contains? links id)
         (recur (pop todo) links checked)
         (let [commit (read-commit! owner id)
               parent (first (:parents commit))]
           (recur (cond-> (pop todo) parent (conj parent))
                  (assoc links id parent) (payload! owner id (:root commit) checked))))
       {:parents links :payload checked}))))

(defn- live-keys [owner roots]
  (let [{:keys [parents payload]} (walk! owner (vals roots))]
    (into (conj payload d/directory-key cell registry) (keys parents))))

(defn- initialize! [{:keys [store schema layout marker]}]
  (let [c (d/base-commit)]
    (d/append-commit! store c opts)
    ;; A legacy default open sees a registered head with no native payload
    ;; and refuses. The reserved cell cannot act as a second current value.
    (k/assoc store cell {marker layout} (assoc opts :expected-revision k/absent))
    (k/assoc store registry #{:main} (assoc opts :expected-revision k/absent))
    (store-authority! store k/absent
                      {marker layout cell {:schema schema :roots {:canonical (:id c)}}})))

;; Callbacks on sibling private writers can overlap. The exclusive lock
;; prevents close or sweep in the middle of any operation, including a
;; callback. Only directory changes serialize on the active writers atom.
(defn- access [{:keys [^ReentrantReadWriteLock lifecycle backend]} mode f]
  (let [lock (if (= :shared mode) (.readLock lifecycle) (.writeLock lifecycle))]
    (when-not (.tryLock lock) (reject! ::file/busy))
    (try
      (when-not (= :close mode) (file/check! backend))
      (f)
      (finally (.unlock lock)))))

(defn- roots [owner]
  (get-in (first (authority owner)) [cell :roots]))

(defn- check-tip! [owner id]
  (payload! owner id (:root (read-commit! owner id)) #{})
  id)

(defn- head [owner]
  (access owner :shared #(check-tip! owner (:canonical (roots owner)))))

(defn- protected!
  "A named tip costs no history walk. For intermediate snapshots, follow
   parent links only until membership is established. Never adopt orphans."
  [owner tips id]
  (when-not (uuid? id) (throw (p/gone id)))
  (when-not (some #{id} tips)
    (loop [todo (vec tips) seen #{}]
      (let [tip (peek todo)]
        (cond
          (nil? tip) (throw (p/gone id))
          (= tip id) true
          (seen tip) (recur (pop todo) seen)
          :else (recur (into (pop todo) (:parents (read-commit! owner tip))) (conj seen tip)))))))

(defn- view [owner id f]
  (access owner :shared
          (fn []
            (protected! owner (vals (roots owner)) id)
            (check-tip! owner id)
            (cp/with-checkpoint owner id f))))

(defn- descends? [links tip base]
  (loop [id tip]
    (cond (= id base) true
          (nil? id) false
          :else (recur (get links id)))))

(defn- includes? [owner tip id]
  (access owner :shared
          (fn []
            (let [tips (vals (roots owner))]
              (protected! owner tips tip)
              (protected! owner tips id)
              (descends? (:parents (walk! owner [tip id])) tip id)))))

;; Verify all existing claims before dropping anything, and any new history
;; before the revision-guarded write. Only internal transitions run here.
(defn- change! [{:keys [store active] :as owner} reserve transition]
  (locking active
    (let [[dir rev] (authority owner)
          roots (get-in dir [cell :roots])]
      (when (and reserve (contains? roots reserve))
        (throw (ex-info "Private root already exists" {:type ::p/root-exists :root reserve})))
      (let [checked (walk! owner (vals roots))
            next-roots (transition roots (:parents checked))]
        (when-not (= roots next-roots)
          (walk! owner (vals next-roots) checked)
          (store-authority! store rev (assoc-in dir [cell :roots] next-roots))))))
  nil)

(defn- reserve! [owner slot id]
  (p/check-root! slot)
  (change! owner slot
           (fn [roots links]
             (when-not (contains? links id) (throw (p/gone id)))
             (assoc roots slot id))))

(defn- release! [{:keys [active] :as owner} names]
  (let [slots (mapv p/check-root! names)]
    (change! owner nil
             (fn [roots _]
               (when (some @active slots) (reject! ::busy))
               (reduce dissoc roots slots)))))

(defn- preserves-state? [fields original value]
  ;; PSS skips unchanged subtrees. Compare each growing field independently,
  ;; including tombstones that may have no effect on today's live elements.
  (or (identical? original value)
      (and (= (type original) (type value))
           (every? (fn [field]
                     (let [a (field original) b (field value)]
                       (and (= (type a) (type b))
                            (empty? (:removed (pss/diff a b))))))
                   fields))))

(defn- validate-observed! [tag-of {:keys [adds removals]}]
  ;; A tag identifies one immutable addition, including after removal.
  ;; Reject malformed deltas or an incomplete, out-of-order removal.
  (let [by-tag (reduce (fn [seen entry]
                         (let [tag (tag-of entry)]
                           (when (or (nil? tag) (contains? seen tag))
                             (throw (p/incomplete :tag "Invalid or reused addition tag" {})))
                           (assoc seen tag entry)))
                       {} adds)]
    (doseq [entry removals]
      (when-not (and (vector? entry) (= entry (get by-tag (tag-of entry))))
        (throw (p/incomplete :unobserved "A tombstone requires its original addition" {}))))))

(defn- write! [{:keys [active] :as owner} slot base f]
  (locking active
    (reserve! owner slot base)
    (swap! active conj slot))
  (try
    (cp/with-checkpoint
      owner base
      (fn [original]
        (let [writer (atom original)
              result (f writer)
              value @writer]
          (when-not (preserves-state? (:fields owner) original value)
            (throw (p/incomplete :non-monotone "Preserve all additions and tombstones" {})))
          (when-let [tag-of (:tag-of owner)]
            (when-not (identical? original value)
              (validate-observed! tag-of value)))
          (let [id (cp/capture! original value)]
            (change! owner nil
                     (fn [roots _]
                       (when-not (= base (get roots slot)) (reject! ::lost-hold))
                       (assoc roots slot id)))
            [id result]))))
    (catch clojure.lang.ExceptionInfo e
      (if (= ::p/root-exists (:type (ex-data e)))
        (throw (ex-info "Write callback failed" {:type ::callback-failed} e))
        (throw e)))
    (finally (swap! active disj slot))))

(defn- publish! [owner expected prepared]
  (change! owner nil
           (fn [roots links]
             (when-not (= expected (:canonical roots)) (reject! ::p/stale-head))
             (when-not (some #{prepared} (vals roots)) (throw (p/gone prepared)))
             (when-not (descends? links prepared expected) (reject! ::diverged))
             (assoc roots :canonical prepared)))
  prepared)

(defn- scoped [owner]
  (p/checkpoint-config owner)
  owner)

(defrecord ManagedSet [path epoch backend store schema key system lifecycle active]
  Closeable
  (close [this] (access this :close #(file/close! backend)))

  p/SystemIdentity
  (system-id [_] (str epoch))
  (system-type [this] (:kind this))
  (capabilities [this]
    {:snapshotable true :checkpoints true :retainable true :isolated-writes true
     :conditional-publication (boolean (::p/scope this))})

  p/Snapshotable
  (snapshot-id [this] (head this))
  (parent-ids [this] (access this :shared #(set (:parents (read-commit! this (head this))))))
  (as-of [this id] (view this id (:elements this)))
  (as-of [this id _] (p/as-of this id))
  (snapshot-meta [this id] (view this id (fn [_] (read-commit! this id))))
  (snapshot-meta [this id _] (p/snapshot-meta this id))

  p/Checkpointable
  (-checkpoint-config [this options]
    (when-not (= {:exclusive? true} options)
      (throw (p/unsupported :scope "Require exclusive managed store ownership" {})))
    (access this :shared #(do (authority this) key)))
  (checkpoint-key [this] (p/checkpoint-config this))
  (checkpoint-id [this] (head (scoped this)))
  (with-checkpoint [this id f] (view (scoped this) id f))

  p/Retainable
  (retain! [this root id] (access (scoped this) :shared #(reserve! this root id)))
  (release! [this names] (access (scoped this) :shared #(release! this names)))
  (root-names [this] (access (scoped this) :shared #(set (keys (dissoc (roots this) :canonical)))))

  p/IsolatedWrites
  (write-at! [this root base f] (access (scoped this) :shared #(write! this root base f)))

  p/ConditionalPublication
  (publish! [this expected prepared]
    (access (scoped this) :shared #(publish! this expected prepared)))
  (includes-checkpoint? [this tip id] (includes? (scoped this) tip id)))

(defn attach!
  "Admit a fixed catalog layout. The marker and epoch are checked on every
   access, even when the current commit is still the shared empty base."
  [path epoch create? {:keys [layout fields factory comparator behavior] :or {comparator compare} :as spec}]
  (file/attach!
   path epoch create?
   (fn [{:keys [kv-store storage store-config path directory] :as backend}]
     (let [template (factory (merge {:id (str epoch) :branch :main :config {}
                                     :storage storage :kv-store kv-store :store-config store-config
                                     :comparator comparator}
                                    (into {} (map (fn [field] [field (d/empty-set storage comparator)]) fields))))
           owner (map->ManagedSet
                  (merge spec
                         {:path path :epoch epoch :key [layout path epoch]
                          :store kv-store :backend backend
                          :schema (cond-> [layout epoch path directory] behavior (conj behavior))
                          :system (d/isolate template) :cell cell :active (atom #{})
                          :lifecycle (ReentrantReadWriteLock.)}))]
       (when create? (initialize! owner))
       (walk! owner (vals (roots owner)))
       (file/recover! backend)
       owner))))

(defn collect!
  "Sweep unprotected versions of a configured owner under exclusive access."
  [{:keys [store backend] :as owner}]
  (access (scoped owner) :sweep
          (fn []
            (let [cutoff (ku/now)
                  live (live-keys owner (roots owner))
                  done (CompletableFuture.)]
              (file/recover! backend)
              ;; Konserve 0.9.428 dispatches a group before draining it.
              ;; If a later dispatch throws synchronously, earlier deletes
              ;; could outlive the sweep and erase reused keys. Dispatch
              ;; only one at a time and join even if the caller is interrupted.
              (ca/take! (kgc/sweep! store live cutoff 256 {:concurrency 1})
                        #(.complete done %))
              (let [deleted (.join done)]
                (when (instance? Throwable deleted) (throw deleted))
                (when-not (set? deleted) (reject! ::incomplete-sweep))
                deleted)))))
