(ns yggdrasil.registry
  "Cross-system snapshot registry — a query lens over a durable 2P-Set of
   RegistryEntry (`yggdrasil.convergent.twopset`).

   The registry is a conflict-free yggdrasil system: it grows and reconciles by
   union, but also needs convergent REMOVE (deregister a head, GC an old
   snapshot), which is exactly a **2P-Set** — two grow-only, content-addressed
   PSS sets (adds + removals), live = adds − removals. Content-addressing makes
   register! idempotent and a deregistered entry stay gone (a GC'd snapshot's
   content is gone; new work is a new snapshot-id, never a dead re-add).

   This namespace is the registry-flavored projection: RegistryEntry elements,
   the tsbs order (`[hlc system-id branch-name snapshot-id]`), and the temporal /
   per-system queries. The CRDT mechanics (durability, -join, sync via
   konserve-sync, system-hood) all come from the 2P-Set underneath — which is a
   first-class yggdrasil system (`registry-system`), so another yggdrasil can
   itself track/fork/merge a registry.

   Entries serialize via the 2P-Set's element codec (`entry->map`/`map->entry`):
   bare-element keys, so the codec applies cleanly (no `[elem tag]` pairs).
   Queries full-scan the live set — fast enough at the expected scale."
  (:require [hasch.core :as hasch]
            [yggdrasil.types :as t]
            [yggdrasil.storage :as store]
            [yggdrasil.convergent.durable :as durable]
            [yggdrasil.convergent.twopset :as d2p])
  #?(:clj (:import [org.fressian.handlers WriteHandler ReadHandler]
                   [yggdrasil.types RegistryEntry])))

;; RegistryEntry is a JVM record → it needs a fressian element handler so durable
;; (file/IndexedDB) stores serialize the registry's node keys via the canonical PSS
;; node handlers (which recurse into element values). cljs registry entries are plain
;; maps (fressian-native), so no handler there. The codec is the existing
;; entry->map / map->entry (storage).
#?(:clj
   (def ^:private element-write-handlers
     {RegistryEntry
      {"yggdrasil/registry-entry"
       (reify WriteHandler
         (write [_ w e]
           (.writeTag w "yggdrasil/registry-entry" 1)
           (.writeObject w (store/entry->map e))))}}))

#?(:clj
   (def ^:private element-read-handlers
     {"yggdrasil/registry-entry"
      (reify ReadHandler
        (read [_ rdr _tag _n] (store/map->entry (.readObject rdr))))}))

;; ============================================================
;; tsbs comparator
;; ============================================================

(defn- safe-compare [a b]
  (cond (and (nil? a) (nil? b)) 0
        (nil? a) -1 (nil? b) 1
        :else (compare a b)))

(defn- hlc-cmp [a b]
  (cond (and (nil? a) (nil? b)) 0
        (nil? a) -1 (nil? b) 1
        :else (t/hlc-compare a b)))

(def ^:private tsbs-comparator
  "Sort by [hlc system-id branch-name snapshot-id]."
  (fn [a b]
    (let [c (hlc-cmp (:hlc a) (:hlc b))]
      (if-not (zero? c) c
              (let [c (safe-compare (:system-id a) (:system-id b))]
                (if-not (zero? c) c
                        (let [c (safe-compare (:branch-name a) (:branch-name b))]
                          (if-not (zero? c) c
                                  (safe-compare (:snapshot-id a) (:snapshot-id b))))))))))

;; ============================================================
;; Registry — a lens over a durable 2P-Set
;; ============================================================

;; The registry is a CONN: a stable handle whose `tpset-atom` holds the durable
;; 2P-Set VALUE (value-semantic — every d2p op returns a new value, which the
;; mutators `swap!` in). The one mutable cell is this atom (the service boundary,
;; like a datahike conn) — the CRDT it holds carries no internal mutable state.
;; The external API (register!/deregister!/flush!/queries) is unchanged, so
;; callers (workspace/gc) are unaffected by the value-semantic conversion.
(defrecord Registry [tpset-atom kv-store store-config sweeps pins])

(defn registry-system
  "A SNAPSHOT of the underlying durable 2P-Set value — a first-class conflict-free
   yggdrasil system (SystemIdentity/Snapshotable/Branchable/Mergeable/PConvergent).
   This is what another yggdrasil (a composite or meta-registry) tracks, forks, or
   merges: the registry, being content-addressed, has a stable snapshot identity."
  [^Registry registry]
  @(:tpset-atom registry))

(defn entry-identity
  "Stable semantic identity of a registry observation. Adapter hooks may deliver
   an event repeatedly and separate replicas may observe it at different HLCs."
  [entry]
  [(:system-id entry) (:branch-name entry) (:snapshot-id entry)])

(defn live-observations
  "Raw live observations, including independent registrations of one identity."
  [^Registry registry]
  (d2p/elements @(:tpset-atom registry)))

(defn gc-observations
  "Read one registry version. Tombstones name snapshots explicitly released
   before GC, including ones whose physical deletion may have been deferred."
  [registry]
  (let [state (registry-system registry)
        removed (durable/set->clj (:removals state) {:sync? true})]
    {:live (remove removed (durable/set->clj (:adds state) {:sync? true}))
     :removed removed}))

(defn- earlier-entry
  "Choose one deterministic public projection for duplicate observations."
  [a b]
  (let [c (tsbs-comparator a b)]
    (cond
      (neg? c) a
      (pos? c) b
      ;; Equal causal coordinates can still carry different observation
      ;; metadata. Canonical content hashes supply an order-independent tie.
      (neg? (compare (str (hasch/uuid (store/entry->map a)))
                     (str (hasch/uuid (store/entry->map b))))) a
      :else b)))

(defn project-entries
  "One public entry per stable identity, using the earliest observation."
  [observations]
  ;; Deduplicate inside the registry lens, not in downstream consumers. This
  ;; remains true after two independently observed registries are joined.
  (vals (reduce (fn [by-id entry]
                  (update by-id (entry-identity entry)
                          #(if % (earlier-entry % entry) entry)))
                {}
                observations)))

(defn- live-entries [registry]
  (project-entries (live-observations registry)))

;; ============================================================
;; CRUD
;; ============================================================

(defn- admitted [registry entries f]
  (locking (:sweeps registry)
    (when (::storage @(:sweeps registry))
      (throw (ex-info "Registry storage reclamation in progress" {:type ::sweep-in-progress})))
    (doseq [{:keys [system-id snapshot-id]} entries]
      (when-let [retained (get @(:sweeps registry) system-id)]
        (when-not (contains? retained snapshot-id)
          (throw (ex-info "Snapshot was not marked by the active sweep"
                          {:type ::sweep-in-progress :system-id system-id :snapshot-id snapshot-id})))))
    (f)))

(defn pin! [registry ref-key entry]
  (admitted registry [entry]
            (fn []
              (swap! (:tpset-atom registry) #(d2p/conj % entry))
              (swap! (:pins registry) assoc ref-key [(:system-id entry) (:snapshot-id entry)]))))

(defn unpin! [registry ref-key]
  (locking (:sweeps registry)
    (swap! (:pins registry) dissoc ref-key)))

(defn begin-sweep!
  "Freeze candidate membership against pin acquisition. Re-read entries under
   the same admission lock as register! so observations since planning win.
   A composite marks child observations and pins under their own system IDs."
  ([registry system-id planned roots]
   (begin-sweep! registry system-id planned roots []))
  ([registry system-id planned roots child-ids]
   (locking (:sweeps registry)
     (let [scope (cons system-id child-ids)
           active @(:sweeps registry)]
       (when-not (apply distinct? scope)
         (throw (ex-info "Composite sweep requires distinct system IDs"
                         {:type ::overlapping-sweep-scope :system-id system-id})))
       (when (or (::storage active) (some #(contains? active %) scope))
         (throw (ex-info "Concurrent sweep" {:type ::sweep-in-progress :system-id system-id})))
       (let [pins (group-by first (vals @(:pins registry)))
             live-by-system (group-by :system-id (live-observations registry))
             retained-ids (fn [sid observations]
                            (into (into #{} (map second) (get pins sid))
                                  (map :snapshot-id) observations))
             live (get live-by-system system-id)
             retained (into (retained-ids system-id (remove planned live)) roots)
             retained-children (into {} (for [sid child-ids]
                                          [sid (retained-ids sid (get live-by-system sid))]))
             targets (into #{} (comp (map :snapshot-id) (remove retained)) planned)
             candidates (filter #(contains? targets (:snapshot-id %)) live)]
         (swap! (:sweeps registry) merge (assoc retained-children system-id retained))
         (cond-> {:retained retained :targets targets :entries (project-entries candidates)}
           (seq child-ids) (assoc :retained-children retained-children)))))))

(defn end-sweep!
  ([registry system-id] (end-sweep! registry system-id []))
  ([registry system-id child-ids]
   (locking (:sweeps registry)
     (apply swap! (:sweeps registry) dissoc system-id child-ids))))

(defn register!
  "Add a RegistryEntry (idempotent — content-addressed)."
  [^Registry registry entry]
  (admitted registry [entry] (fn [] (swap! (:tpset-atom registry) #(d2p/conj % entry))))
  registry)

(defn register-once!
  "Atomically register ENTRY unless its stable event identity already exists.
   Returns true exactly when this call added the identity."
  [^Registry registry entry]
  (admitted registry [entry]
            (fn []
              (let [identity (entry-identity entry)
                    [before after]
                    (swap-vals! (:tpset-atom registry)
                                (fn [state]
                                  (if (some #(= identity (entry-identity %)) (d2p/elements state))
                                    state
                                    (d2p/conj state entry))))]
                (not (identical? before after))))))

(defn register-batch!
  "Register multiple entries at once."
  [^Registry registry entries]
  (admitted registry entries (fn [] (swap! (:tpset-atom registry) #(d2p/into % entries))))
  registry)

(defn deregister-batch!
  "Tombstone all observations of these identities in one registry update."
  [registry entries]
  (when (seq entries)
    (let [identities (into #{} (map entry-identity) entries)]
      (admitted registry []
                (fn []
                  (swap! (:tpset-atom registry)
                         (fn [state]
                           (let [observed (filter #(contains? identities (entry-identity %))
                                                  (d2p/elements state))]
                             (d2p/flush! (reduce #(d2p/disj %1 %2 {:sync? true :flush? false})
                                                 state observed)))))))))
  registry)

(defn deregister!
  "Convergent observed-remove: tombstone the entry (permanent per content)."
  [registry entry]
  (deregister-batch! registry [entry]))

(defn flush!
  "Persist the 2P-Set (both halves + the :crdt/roots cell + freed) and adopt the
   flushed (dirty-cleared) value back into the conn."
  [^Registry registry]
  (admitted registry [] #(swap! (:tpset-atom registry) d2p/flush!))
  registry)

;; ============================================================
;; Query — temporal
;; ============================================================

(defn as-of
  "World state at time T: latest live entry per [system-id branch-name] with
   HLC <= T. Result: {[system-id branch-name] -> RegistryEntry}."
  [^Registry registry hlc]
  (->> (live-entries registry)
       (filter #(<= (hlc-cmp (:hlc %) hlc) 0))
       (sort tsbs-comparator)
       (group-by (juxt :system-id :branch-name))
       (reduce-kv (fn [m k vs] (assoc m k (last vs))) {})))

(defn entries-in-range
  "All live entries with HLC between from-hlc and to-hlc (inclusive)."
  [^Registry registry from-hlc to-hlc]
  (seq (->> (live-entries registry)
            (filter #(and (<= (hlc-cmp from-hlc (:hlc %)) 0)
                          (<= (hlc-cmp (:hlc %) to-hlc) 0)))
            (sort tsbs-comparator))))

;; ============================================================
;; Query — per-system history
;; ============================================================

(defn system-history
  "History for a system+branch, newest first. opts: {:limit n :since snapshot-id}."
  ([^Registry registry system-id branch-name]
   (system-history registry system-id branch-name {}))
  ([^Registry registry system-id branch-name opts]
   (cond->> (->> (live-entries registry)
                 (filter #(and (= (:system-id %) system-id)
                               (= (:branch-name %) branch-name)))
                 (sort tsbs-comparator)
                 reverse)
     (:limit opts) (take (:limit opts))
     (:since opts) (take-while #(not= (:snapshot-id %) (:since opts))))))

(defn system-branches
  "All branches known for a given system-id."
  [^Registry registry system-id]
  (into #{} (comp (filter #(= (:system-id %) system-id)) (map :branch-name))
        (live-entries registry)))

;; ============================================================
;; Query — snapshot refs
;; ============================================================

(defn snapshot-refs
  "All live references to a given snapshot-id, or nil if none."
  [^Registry registry snapshot-id]
  (seq (filter #(= (:snapshot-id %) snapshot-id) (live-entries registry))))

(defn snapshot-systems
  "Which systems reference a given snapshot-id (set of system-id)."
  [^Registry registry snapshot-id]
  (into #{} (map :system-id) (or (snapshot-refs registry snapshot-id) [])))

;; ============================================================
;; Bulk
;; ============================================================

(defn all-entries [^Registry registry] (live-entries registry))

(defn entry-count [^Registry registry] (count (live-entries registry)))

(defn max-hlc
  "Maximum HLC among live entries, or nil if empty."
  [^Registry registry]
  (let [live (live-entries registry)]
    (when (seq live)
      (:hlc (last (sort-by :hlc hlc-cmp live))))))

;; ============================================================
;; Factory
;; ============================================================

(defn create-registry
  "Create a registry.

     {:store-config {:backend :file   :id (random-uuid) :path \"/tmp/reg\"}}
     {:store-config {:backend :memory :id (random-uuid)}}
     {:ephemeral true}   ; a fresh in-memory konserve store

   A no-arg call is ephemeral."
  ([] (create-registry {:ephemeral true}))
  ([opts]
   (let [store-config (cond
                        (:store-config opts) (:store-config opts)
                        (:store-path opts) {:backend :file :id (random-uuid)
                                            :path (:store-path opts)}
                        (:ephemeral opts) {:backend :memory :id (random-uuid)}
                        :else (throw (ex-info
                                      (str "Registry requires an explicit persistence choice: "
                                           "{:store-config …} | {:ephemeral true}")
                                      {:opts opts})))
         tpset (d2p/twopset "registry"
                            {:store-config store-config
                             :comparator tsbs-comparator
                             :element-read-handlers  #?(:clj element-read-handlers  :cljs nil)
                             :element-write-handlers #?(:clj element-write-handlers :cljs nil)}
                            {:sync? true})]
     (->Registry (atom tpset) (:kv-store tpset) store-config (atom {}) (atom {})))))

(defn gc!
  "Reclaim PSS B-tree nodes superseded by prior flushes (mark-and-sweep over the
   underlying 2P-Set). Tombstoned (deregistered) entries remain — they're live
   2P-Set members; this reclaims the old index-tree versions. Returns the set of
   deleted node keys."
  ([registry] (gc! registry {}))
  ([registry opts]
   (let [opts (t/async-gc-opts "registry/gc!" opts)]
     (fn [ok fail]
       (let [sweeps (:sweeps registry)
             state (locking sweeps
                     (when (empty? @sweeps)
                       (swap! sweeps assoc ::storage true)
                       @(:tpset-atom registry)))]
         (if state
           (let [finish (fn [callback value]
                          (end-sweep! registry ::storage)
                          (callback value))]
             (try
               ((d2p/gc! state opts) #(finish ok %) #(finish fail %))
               (catch #?(:clj Throwable :cljs :default) e
                 (finish fail e))))
           (ok #{})))))))

(defn close!
  "Flush and close the registry."
  [^Registry registry]
  (flush! registry)
  (when (and (:kv-store registry) (:store-config registry))
    (store/close! (:kv-store registry) (:store-config registry))))
