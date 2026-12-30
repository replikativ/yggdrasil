(ns yggdrasil.gc
  "Coordinated garbage collection across heterogeneous systems.

   GC follows a two-tier pattern inspired by Datahike:

   Tier 1 (ref-counting): The registry tracks all snapshot references.
   Each register/deregister adjusts visibility. No actual deletion.

   Tier 2 (mark-and-sweep with grace period):
   1. Mark: Walk all systems' branch heads → compute reachable set
   2. Retain: Keep snapshots within retention window (configurable)
   3. Sweep: For unreachable snapshots beyond grace period,
             delegate deletion to each adapter's native GC
   4. Conservative on failure: If any system is unreachable,
             skip GC for all its snapshots

   Each system runs its own internal GC (Btrfs prunes snapshots,
   Git runs git gc, etc.) but coordinates externally via the registry
   to prevent cross-system reference breakage."
  (:refer-clojure :exclude [await])
  (:require [is.simm.partial-cps.core-async :as ca]
            [yggdrasil.composite :as composite]
            [yggdrasil.protocols :as p]
            [yggdrasil.convergent.durable :as durable]
            [yggdrasil.registry :as reg]
            [yggdrasil.types :as t]
            #?(:clj  [is.simm.partial-cps.async :refer [async await]]
               :cljs [is.simm.partial-cps.async :refer [await]]))
  #?(:cljs (:require-macros [is.simm.partial-cps.async :refer [async]])))

;; ============================================================
;; Reachability analysis
;; ============================================================

(defn compute-reachable-set
  "Walk all systems' branch heads and compute the set of reachable
   snapshot-ids. A snapshot is reachable if it is a branch head or
   an ancestor of a branch head.

   Returns #{snapshot-id}."
  [systems]
  (let [reachable (atom #{})]
    (doseq [sys systems]
      (when (and (satisfies? p/Branchable sys)
                 (satisfies? p/Snapshotable sys))
        ;; Add the current branch head
        (when-let [head (p/snapshot-id sys)]
          (swap! reachable conj head))
        ;; Walk all branches
        (doseq [branch (p/branches sys)]
          (let [checked-out (p/checkout sys branch)
                head (p/snapshot-id checked-out)]
            (when head
              (swap! reachable conj head)
              (when (satisfies? p/Graphable checked-out)
                (swap! reachable into (p/ancestors checked-out head))))))))
    @reachable))

(defn compute-gc-roots
  "Collect gc-roots from all GarbageCollectable systems.
   Falls back to branch heads for non-GarbageCollectable systems.
   Returns #{snapshot-id}."
  [systems]
  (let [roots (atom #{})]
    (doseq [sys systems]
      (if (satisfies? p/GarbageCollectable sys)
        (swap! roots into (p/gc-roots sys))
        ;; Fallback: branch heads
        (when (satisfies? p/Snapshotable sys)
          (when-let [head (p/snapshot-id sys)]
            (swap! roots conj head)))))
    @roots))

;; ============================================================
;; GC candidate selection
;; ============================================================

(defn- candidate-observations
  [registry reachable-set grace-period-ms]
  (let [{:keys [live removed]} (reg/gc-observations registry)
        cutoff (t/->HLC (- (t/now-ms) grace-period-ms) 0)
        recent? #(not (neg? (t/hlc-compare (:hlc %) cutoff)))
        protected (into reachable-set (map second) (vals @(:pins registry)))
        protected (into protected (comp (filter recent?) (map :snapshot-id)) live)
        protected? #(contains? protected (:snapshot-id %))]
    {:live (remove protected? live)
     :released (remove #(or (protected? %) (recent? %)) removed)}))

(defn gc-candidates
  "Projected entries whose snapshots are unreachable, unpinned and old across
   every observation."
  [registry reachable-set grace-period-ms]
  (vec (reg/project-entries (:live (candidate-observations registry reachable-set grace-period-ms)))))

;; ============================================================
;; GC execution
;; ============================================================

(defn- adapter-sweep [system snapshot-ids opts]
  (fn [complete _]
    ;; Both callbacks complete the coordinator's per-system attempt. Processing
    ;; either outcome through the success continuation resumes its sweep loop
    ;; even when a native error arrives outside the CPS trampoline.
    (let [failed #(complete {:error %})]
      (try
        (p/require-retaining-sweep! system)
        ((ca/->cps (p/gc-sweep! system snapshot-ids opts))
         (fn [report] (complete {:report report}))
         failed)
        (catch #?(:clj Throwable :cljs :default) e
          (failed e))))))

(defn- sweep-entries [registry system planned opts]
  (async
   (let [sid (p/system-id system)
         child-ids (composite/sweep-child-ids system)
         {:keys [entries retained retained-children targets]}
         (reg/begin-sweep! registry sid (set planned) (p/gc-roots system) child-ids)]
     (try
       (if (empty? targets)
         {:swept [] :snapshots-deleted 0}
         (let [sweep-opts (cond-> (assoc opts :candidate-ids targets)
                            (seq child-ids) (assoc ::composite/retained-children retained-children))
               result (await (adapter-sweep system retained sweep-opts))]
           (if (contains? result :error)
             result
             (let [report (:report result)
                   deleted (t/deleted-snapshot-ids report)
                   missing (into (set deleted) (:already-absent-snapshot-ids report))
                   swept (filterv #(contains? missing (:snapshot-id %)) entries)]
               (reg/deregister-batch! registry swept)
               {:swept swept :snapshots-deleted (count (filter #(contains? deleted %) targets))}))))
       (finally (reg/end-sweep! registry sid child-ids))))))

(defn gc-sweep!
  "Perform coordinated garbage collection (JVM only).

   1. Compute reachable set from all systems
   2. Find candidates (unreachable + beyond grace period)
   3. Delegate to each system's GarbageCollectable.gc-sweep!
   4. Deregister entries whose snapshot the adapter confirms deleted or already absent
   5. Sweep freed PSS B-tree nodes from registry storage

   opts:
     :grace-period-ms       - minimum age before collection (default 7 days)
     :dry-run?              - if true, return report without deleting
     :freed-grace-period-ms - grace period for freed B-tree nodes (default 1 hour)

   Returns {:swept [RegistryEntry ...], :snapshots-deleted count, :errors {system-id Exception ...},
            :freed-nodes-swept count}"
  ([registry systems] (gc-sweep! registry systems {}))
  ([registry systems opts]
   ;; GC is async-only: coerce opts (throws on explicit `:sync? true`) and return an
   ;; await-able CPS — the registry's own node-reclamation (`reg/gc!`) is async-only,
   ;; so the coordinator awaits it. Callers block at their OWN boundary.
   (let [opts (t/async-gc-opts "gc/gc-sweep!" opts)]
     (async
      (durable/check-sweep-stores! (cons registry (mapcat composite/sweep-store-owners systems)))
      (let [grace-ms (or (:grace-period-ms opts)
                         (* 7 24 60 60 1000))
            reachable (into (compute-reachable-set systems) (compute-gc-roots systems))
            candidates (candidate-observations registry reachable grace-ms)]
        (if (:dry-run? opts)
          {:swept [] :snapshots-deleted 0 :candidates (vec (reg/project-entries (:live candidates)))
           :released-candidates (vec (reg/project-entries (:released candidates))) :reachable reachable
           :errors {} :freed-nodes-swept 0}
          (let [by-system (group-by :system-id (concat (:live candidates) (:released candidates)))
                deleted-count (atom 0)
                swept (atom [])
                errors (atom {})]
            (loop [remaining (seq by-system)]
              (when-let [[system-id entries] (first remaining)]
                (when-let [sys (first (filter #(= (p/system-id %) system-id) systems))]
                  (when (satisfies? p/GarbageCollectable sys)
                    (try
                      (let [result (await (sweep-entries registry sys entries opts))]
                        (if (contains? result :error)
                          (swap! errors assoc system-id (:error result))
                          (do (swap! deleted-count + (:snapshots-deleted result))
                              (swap! swept into (:swept result)))))
                      (catch #?(:clj Throwable :cljs :default) e
                        (swap! errors assoc system-id e)))))
                (recur (next remaining))))
            ;; Flush registry changes
            (reg/flush! registry)
            ;; Reclaim superseded PSS B-tree nodes from the registry's own storage
            ;; (the registry is a durable 2P-Set — mark-and-sweep, datahike-style).
            (let [freed-count (try (count (await (reg/gc! registry opts)))
                                   (catch #?(:clj Exception :cljs :default) _ 0))]
              {:swept @swept
               :snapshots-deleted @deleted-count
               :errors @errors
               :freed-nodes-swept freed-count}))))))))

;; ============================================================
;; GC reporting
;; ============================================================

(defn gc-report
  "Generate a coordinated GC report without performing any deletions (JVM only).

   Returns:
     {:reachable    #{snapshot-id}
      :candidates   [RegistryEntry ...]
      :by-system    {system-id [RegistryEntry ...]}
      :total-entries count
      :gc-eligible   count}"
  ([registry systems] (gc-report registry systems {}))
  ([registry systems opts]
   (let [grace-ms (or (:grace-period-ms opts)
                      (* 7 24 60 60 1000))
         reachable (into (compute-reachable-set systems) (compute-gc-roots systems))
         candidates (gc-candidates registry reachable grace-ms)]
     {:reachable reachable
      :candidates candidates
      :by-system (group-by :system-id candidates)
      :total-entries (reg/entry-count registry)
      :gc-eligible (count candidates)})))

;; ============================================================
;; Single-system GC (no coordinator/registry needed)
;; ============================================================

(defn gc-system!
  "Reclaim unreachable storage for ONE GarbageCollectable system — datahike, git,
   or a composite of them — without a coordinator or registry. The system uses its
   own reachability and history policy. An explicit cutoff may remove ancestors
   of live branches.

   opts (all optional, adapter-specific):
     :remove-before <java.util.Date> — datahike: also collapse snapshots before it
                                       (default epoch = keep all history)
     :grace-period-ms <ms>           — git: prune horizon (default git's 2 weeks)
     :dry-run?                       — report without deleting

   Returns a CPS computation yielding the adapter's reclamation report. A
   composite reports {system-id → report}.
   Explicit snapshot-removal adapters receive their eligible IDs from coordinated GC."
  ([system] (gc-system! system {}))
  ([system opts]
   (let [opts (t/async-gc-opts "gc/gc-system!" opts)]
     (async
      (p/require-retaining-sweep! system)
      (await (ca/->cps (p/gc-sweep! system nil opts)))))))
