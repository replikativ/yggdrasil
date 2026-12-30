(ns yggdrasil.protocols
  "Unified Copy-on-Write memory model protocols.

  All protocols use VALUE SEMANTICS: mutating operations return a new
  system value rather than modifying in place. This aligns with Clojure
  idioms and supports threading:

    (-> (create-system config)
        (branch! :feature)
        (checkout :feature)
        ...)

  Seven layers and optional checkpoint capabilities:
    1. Snapshotable        - point-in-time immutable snapshots
       Checkpointable, Retainable, IsolatedWrites - exact capture and ownership
    2. Branchable          - named references (value-semantic)
    3. Graphable           - history/DAG traversal
    4. Mergeable           - combine lineages (value-semantic)
    5. Overlayable         - live fork with observation modes
    6. Watchable           - state change observation
    7. GarbageCollectable  - coordinated cross-system GC

  ## Execution model: ONE portable codebase, sync on JVM / async on cljs

  Every IO-touching op takes `:sync?` in its `opts` and dispatches through the
  `async+sync` duality (`yggdrasil.macros`): with `:sync? true` it BLOCKS and returns
  a plain value; with `:sync? false` it returns a partial-cps CPS you `await`. The
  point is that you write your logic ONCE — `(await (snapshot-id sys opts))`, etc. —
  and it runs synchronously on the JVM and as non-blocking CPS on cljs, with no
  per-platform branching. (In the sync branch `async+sync` rewrites `await`→`do`, so a
  plain value flows straight through.)

  `:sync?` is a PER-CALL choice, not a property of the system (systems carry no
  execution mode). Omitted, it defaults to the PLATFORM default — `:sync? true` on the
  JVM, `:sync? false` on cljs. So the two natural regimes are **JVM-sync** and
  **cljs-async**, and portable code targets both for free.

  Fixed-arity reads with no `opts` slot (`snapshot-id`/`parent-ids`/`gc-roots`/
  `current-branch`) necessarily use the platform default; they are the reason a
  *mixed* JVM-async regime (`:sync? false` ON the JVM) is not a supported target — on
  the JVM those reads run sync and return a bare value, which a CPS caller cannot
  `await`. Use `:sync? false` on cljs (its platform default) or for explicitly
  async-konserve ops; do not force it on a JVM read path.

  VERSIONED ADAPTERS (git/datahike/dolt/iceberg/…) are JVM-only and inherently
  blocking (filesystem / JDBC / shelling out), so they are SYNC-ONLY: they accept
  `opts` for uniform protocol shape but ignore `:sync?` and always return plain
  values. This is sound because they only ever live where sync is the platform
  default (the JVM); they have no cljs incarnation, so the async branch never reaches
  them. Do NOT place a versioned adapter inside a `:sync? false` (async) composite —
  there is no async git/JDBC to dispatch to, and the bare value would break the
  caller's `await`. Only the convergent catalog + composite + storage layer are truly
  cross-platform."
  (:refer-clojure :exclude [ancestors]))

;; ============================================================
;; Layer 1: Snapshotable (fundamental)
;; ============================================================

(defprotocol Snapshotable
  "Point-in-time immutable snapshots. Every CoW system implements this."

  (snapshot-id [this]
    "Current snapshot ID. Returns UUID or content-hash string.")

  (parent-ids [this]
    "Parent snapshot IDs of current state. Returns set of snapshot-id strings.")

  (as-of [this snap-id] [this snap-id opts]
    "Read-only view at given snapshot. Returns system-specific read view.
     opts: {:sync? true} — when false, returns channel/promise.")

  (snapshot-meta [this snap-id] [this snap-id opts]
    "Metadata for snapshot. Returns map with :timestamp, :author, :message, etc.
     opts: {:sync? true} — when false, returns channel/promise."))

;; ============================================================
;; Layer 2: Branchable (named references)
;; ============================================================

(defprotocol Branchable
  "Named references to snapshots.

   BRANCH IDENTITY (pinned contract): branch names are KEYWORDS everywhere — both as
   inputs (`branch!`/`checkout`/`delete-branch!`/`from`) and outputs
   (`current-branch`/`branches`). Pass keywords. Adapters MAY coerce a string with
   `keyword`, but callers should not rely on it. Default branch differs by adapter:
   CRDT/composite/git default `:main`; DATAHIKE has NO `:main` — its branch is the
   conn's `:config :branch`, conventionally `:db`. Do not hardcode `:main` against a
   datahike system (see `composite`/`pullback` for the mixed-default caveat).

   RETURN CONTRACT: value-semantic systems (CRDT, composite) return a NEW system value;
   `current-branch` is unchanged by `branch!`. STATEFUL adapters (datahike, git) are an
   exception: `branch!`/`delete-branch!` side-effect the shared conn/worktree and return
   `this` (the same record aliasing the now-mutated backend). `checkout` returns a fresh
   value on every adapter. Thread results functionally and do not assume `branch!` left
   the receiver untouched on stateful adapters."

  (branches [this] [this opts]
    "List all branch names. Returns set of KEYWORDS.
     opts: {:sync? true} — when false, returns channel/promise.")

  (current-branch [this]
    "Current branch name. Returns a KEYWORD.")

  (branch! [this name] [this name from] [this name from opts]
    "Create branch `name` (keyword) from current state (or `from` snapshot-id/branch).
     Value-semantic adapters return a new system with the branch created (current branch
     unchanged); stateful adapters (datahike/git) side-effect and return `this`.
     opts: {:sync? true} — when false, returns channel/promise.")

  (delete-branch! [this name] [this name opts]
    "Remove branch `name` (keyword). Returns new system (value-semantic) or `this`
     (stateful) without the branch. Underlying data remains until GC.
     opts: {:sync? true} — when false, returns channel/promise.")

  (checkout [this name] [this name opts]
    "Switch to branch `name` (keyword). Returns a NEW system value at the branch head
     (on every adapter). opts: {:sync? true} — when false, returns channel/promise."))

;; ============================================================
;; Layer 3: Graphable (history/DAG traversal)
;; ============================================================

(defprotocol Graphable
  "DAG traversal and history. For systems with rich commit graphs."

  (history [this] [this opts]
    "Commit history as seq of snapshot-ids, newest first.
     opts: {:limit n, :since snap-id, :sync? true}")

  (ancestors [this snap-id] [this snap-id opts]
    "All ancestor snapshot-ids of given snapshot.
     opts: {:sync? true} — when false, returns channel/promise.")

  (ancestor? [this a b] [this a b opts]
    "True if snapshot a is an ancestor of snapshot b.
     opts: {:sync? true} — when false, returns channel/promise.")

  (common-ancestor [this a b] [this a b opts]
    "Merge base: most recent common ancestor of a and b.
     Returns snapshot-id or nil if unrelated.
     opts: {:sync? true} — when false, returns channel/promise.")

  (commit-graph [this] [this opts]
    "Full DAG structure.
     Returns {:nodes {id {:parent-ids #{...} :meta {...}}}
              :branches {:main id ...}
              :roots #{...}}
     opts: {:sync? true} — when false, returns channel/promise.")

  (commit-info [this snap-id] [this snap-id opts]
    "Metadata for specific commit.
     Returns {:parent-ids, :timestamp, :author, :message, ...}
     opts: {:sync? true} — when false, returns channel/promise."))

;; ============================================================
;; Layer 4: Mergeable (combine lineages)
;; ============================================================

(defprotocol Mergeable
  "Merge support. RETURN CONTRACT mirrors `Branchable`: value-semantic systems (CRDT,
   composite) return a NEW system; stateful adapters (datahike/git) side-effect and
   return `this`. `source` is a branch KEYWORD or a snapshot/commit id (string/uuid).

   OPTS are ADVISORY and adapter-specific — not every adapter honors every key:
     :strategy :ours|:theirs|:union|fn   — recognized by graph/CRDT mergers; datahike
                                           IGNORES it (it does identity-keyed 3-way tx).
     :message  \"…\"                       — commit message where the adapter records one.
     :tx-data :tx-meta                    — datahike-specific passthrough.
     :sync? true                          — when false, returns channel/promise.
   Treat unrecognized opts as no-ops; consult the adapter for what it actually uses."

  (merge! [this source] [this source opts]
    "Merge `source` (branch keyword or snapshot/commit id) into current. Returns a new
     system (value-semantic) or `this` (stateful). Use (snapshot-id result) for the merge
     commit id. See the protocol docstring for the advisory, adapter-specific opts.")

  (conflicts [this a b] [this a b opts]
    "Detect conflicts between two snapshots without merging.
     Returns seq of conflict descriptors.
     opts: {:sync? true} — when false, returns channel/promise.")

  (diff [this a b] [this a b opts]
    "Compute delta between two snapshots.
     Returns system-specific delta representation.
     opts: {:sync? true} — when false, returns channel/promise."))

;; ============================================================
;; Layer 5: Overlayable (live fork - Spindel integration)
;; ============================================================

(defprotocol Overlayable
  "An ISOLATED WORKSPACE over a parent system — fork → mutate → merge-down/discard.
   Distinct from Branchable: a branch is a durable named ref; an overlay is a
   transient, abandonable workspace with an observation MODE relative to the
   parent (this is the spindel-fork / OverlayBackend relationship):

     :frozen    pinned at the parent's state AT FORK TIME — the parent's later
                evolution is INVISIBLE. (A snapshot clone / branch.) Available on
                EVERY system.
     :following the workspace sees the parent's LIVE state for everything it
                hasn't overwritten, with its own writes isolated — it TRACKS the
                parent's concurrent evolution. Clean only for CONVERGENT systems
                (read = join(parent-live, own-delta), can't conflict); a VERSIONED
                system (datahike/git) can't do this cheaply and DEGRADES to :frozen
                + manual `advance!`.
     :gated     :following with an ATOMIC observation point (sequence-lock) for
                consistent reads of a moving parent. (Deferred.)

   MODE NEGOTIATION: you REQUEST a mode; each system grants it or degrades, and
   the resulting overlay reports the GRANTED mode in its `:mode`. So a composite
   overlay is honestly mixed-mode (CRDT subs :following, datahike/git subs :frozen)."

  (overlay [this opts]
    "Create an isolated overlay workspace over this system.
     opts: {:mode :frozen|:following|:gated (default :frozen), :sync? true}
     Historical creation is a stronger optional contract: use `overlay-at`,
     which checks positive :snapshot-overlay capability before supplying
     :snapshot. Do not pass that option optimistically to older adapters.
     Returns an overlay whose `:mode` is the GRANTED mode. Read the effective
     value with `yggdrasil.convergent.overlay/overlay-value`, write via
     `overlay-system`, and `merge-down!`/`discard!` to finish.")

  (advance! [overlay] [overlay opts]
    "Sync overlay to parent's current state (gated mode).
     Uses sequence lock pattern for atomic observation.
     opts: {:sync? true} — when false, returns channel/promise.")

  (peek-parent [overlay] [overlay opts]
    "Read parent's current state without advancing overlay's base-ref.
     Returns read-only view of parent's latest state.
     opts: {:sync? true} — when false, returns channel/promise.")

  (base-ref [overlay]
    "SnapshotRef of overlay's current observation point.")

  (overlay-writes [overlay]
    "Delta of overlay's isolated writes since creation/last-advance.")

  (merge-down! [overlay] [overlay opts]
    "Push overlay writes to the parent. RETURNS the merged PARENT SYSTEM value (the new
     parent at the post-merge head) — re-seat your reference to it. May throw on conflict;
     pre-check with `Mergeable/conflicts`. opts: {:sync? true} — when false returns
     channel/promise (yielding the parent system).")

  (discard! [overlay] [overlay opts]
    "Abandon the overlay and all its isolated writes. RETURNS the unchanged PARENT SYSTEM
     value. opts: {:sync? true} — when false, returns channel/promise."))

;; ============================================================
;; Layer 6: Watchable (state change observation)
;; ============================================================

(defprotocol Watchable
  "Observe state changes via polling or event notification.
   Supports both orchestrator mode (yggdrasil drives changes)
   and observer mode (external changes detected automatically).

   Commit events used for versioned-DAG dissemination should be self-contained:
   include the exact `:snapshot-id`, `:parent-ids`, and mutable `:branch`/`:ref`
   observed after durability. Notifications may be duplicated and process-local
   hooks may miss delivery; durable consumers reconcile the underlying commit
   graph and deduplicate by system, ref, and snapshot rather than arrival time.
   `:ordering` is an optional opaque coordinator fence, not a wall-clock claim."

  (watch! [this callback] [this callback opts]
    "Register callback for state change events. Returns watch-id string.
     callback: (fn [{:type :commit|:branch-created|:branch-deleted|:checkout
                     :snapshot-id \"...\"
                     :parent-ids #{\"...\"}
                     :branch \"...\"
                     :ref \"...\"
                     :timestamp <millis>
                     :ordering {...}}])
     opts: {:poll-interval-ms 1000, :sync? true}")

  (unwatch! [this watch-id] [this watch-id opts]
    "Stop watching. Removes callback and cleans up if last watcher.
     opts: {:sync? true} — when false, returns channel/promise."))

;; ============================================================
;; Layer 7: GarbageCollectable (optional, coordinated GC)
;; ============================================================

(defprotocol SweepContract
  "Declare how gc-sweep! interprets its second argument. Older adapters
   treated it as a deletion list. Dispatchers must check before calling."
  (sweep-input [this] "Return :retain-ids for the current retention contract."))

(defn require-retaining-sweep!
  "Reject ambiguous adapters before exposing any live IDs to a collector."
  [system]
  (when-not (and (satisfies? SweepContract system)
                 (= :retain-ids (sweep-input system)))
    (throw (ex-info "Adapter must declare that gc-sweep! retains the supplied IDs"
                    {:type ::unknown-sweep-contract}))))

(defprotocol GarbageCollectable
  "Coordinated garbage collection support. Systems implement this
   to participate in cross-system GC via the registry.

   The GC coordinator calls gc-roots to discover live references,
   then gc-sweep! to delete unreachable snapshots. Each system
   performs deletion using its native mechanism."

  (gc-roots [this]
    "Return set of snapshot-ids that are live roots (branch heads, etc.).
     These snapshots are retained. Adapter history cutoffs may remove ancestors.")

  (gc-sweep! [this retain-ids] [this retain-ids opts]
    "Retain every snapshot in retain-ids and all storage needed to reopen it,
     in addition to native roots. nil means no external pins. Reject before
     deletion if the adapter cannot honor a pin. :candidate-ids bounds named
     snapshot removals in coordinated GC. Report confirmed deletions in
     :deleted-snapshot-ids and verified prior absences in
     :already-absent-snapshot-ids. Durable CRDTs return the set of deleted storage
     keys (snapshot handles have UUID keys). Native GC may reclaim less than
     requested. A composite reports per-system results.
     Asynchronous implementations return a partial-CPS computation. The public
     coordinated and single-system GC entry points always return CPS.
     opts (all optional, adapter-specific):
       :remove-before <java.util.Date> — datahike: also collapse snapshots before it
                                         (default epoch = keep all history)
       :grace-period-ms <ms>           — git: prune horizon (default git's 2 weeks)
       :dry-run?                       — report without deleting"))

;; ============================================================
;; Addressable (filesystem-backed systems)
;; ============================================================

(defprotocol Addressable
  "Systems with a filesystem working directory for the current branch.
   Not all systems are addressable — e.g. IPFS, Datahike, LakeFS are not."

  (working-path [this]
    "Filesystem path (String) for the current branch's writable directory."))

;; ============================================================
;; Committable (explicit commit operations)
;; ============================================================

(defprotocol Committable
  "Create commits/snapshots. Systems that support explicit commit operations."

  (commit! [this] [this message] [this message opts]
    "Create a commit on the current branch. Returns new system value.
     opts map is system-specific (e.g. IPFS requires :root CID)."))

;; ============================================================
;; System identity
;; ============================================================

(defprotocol SystemIdentity
  "System identification and capability advertisement."

  (system-id [this]
    "Unique identifier for this system instance. Returns string.")

  (system-type [this]
    "Type keyword: :datahike, :proximum, :git, :zfs, :docker, :repl, etc.")

  (capabilities [this]
    "Map of supported protocols.
     {:snapshotable true
      :branchable true
      :graphable true
      :mergeable false
      :overlayable false}
     Optional :snapshot-overlay true advertises historical frozen workspace
     creation through overlay-at. Checkpointable, Retainable and IsolatedWrites
     advertise :checkpoints, :retainable and :isolated-writes independently.
     A positive flag requires the matching protocol and configuration checks."))

(defn supports-snapshot-overlay?
  "Whether a system positively advertises owned historical workspace creation.
   Pure capability inspection; no allocation, snapshot loading or side effects."
  [system]
  (and (satisfies? Snapshotable system)
       (satisfies? Overlayable system)
       (satisfies? SystemIdentity system)
       (true? (:snapshot-overlay (capabilities system)))))

(defn overlay-at
  "Create an OWNED isolated workspace at a historical snapshot, or refuse.

   A positive :snapshot-overlay capability promises that the adapter resolves
   the requested snapshot before exposing the child, retains its immutable
   base, leaves the parent workspace untouched, and owns exactly the resources
   merge-down!/discard! will settle. This is not a full dirty-workspace capture.

   Frozen only. Options may include :sync? with the ordinary per-call execution
   convention. The returned value-or-CPS is the adapter's, not a synchronous
   substitute. Unsupported systems never fall back to today's/shared state."
  ([system snapshot] (overlay-at system snapshot nil))
  ([system snapshot opts]
   (when-not (and (or (nil? opts) (map? opts))
                  (or (uuid? snapshot) (and (string? snapshot) (seq snapshot)))
                  (or (not (contains? opts :mode)) (= :frozen (:mode opts)))
                  (not (contains? opts :snapshot))
                  (not (contains? opts :checkpoint)))
     (throw (ex-info "Invalid historical workspace request"
                     {:type ::invalid-historical-workspace})))
   (when-not (supports-snapshot-overlay? system)
     (throw (ex-info "System does not support isolated historical workspaces"
                     {:type ::unsupported-historical-workspace})))
   (overlay system (assoc (or opts {}) :snapshot snapshot :mode :frozen))))

(defn checkpoint-origin?
  "Nonnil portable adapter-defined data, without backend field assumptions.
   Bound descriptor traversal to 1024 values, depth 16, collection width 256
   and string length 8192. Native handles, metadata, records and lazy sequences refuse.
   This validates transport shape only; the adapter validates its own identity."
  [value]
  (and (some? value)
       (loop [pending [[value 0]] visited 0]
         (if (empty? pending) true
             (let [[v depth] (peek pending) remaining (pop pending)]
               (and (< visited 1024) (<= depth 16) (not (seq (meta v)))
                    (cond
                      (or (nil? v) (boolean? v) (keyword? v) (symbol? v) (uuid? v))
                      (recur remaining (inc visited))
                      (string? v) (and (<= (count v) 8192) (recur remaining (inc visited)))
                      (number? v) (and #?(:clj (Double/isFinite (double v)) :cljs (js/isFinite v))
                                       (recur remaining (inc visited)))
                      (record? v) false
                      (or (map? v) (vector? v) (set? v) (list? v))
                      (and (<= (count v) 256)
                           (recur (into remaining (map #(vector % (inc depth)))
                                        (if (map? v) (mapcat identity v) v)) (inc visited)))
                      :else false)))))))

(defn supports-checkpoint-overlay?
  "Pure capability/execution check, before allocation or source loading.
   Absent :sync? uses the platform default; explicit modes never fall back."
  ([system] (supports-checkpoint-overlay? system nil))
  ([system opts]
   (and (or (nil? opts) (map? opts))
        (every? #{:sync? :mode} (keys opts))
        (or (not (contains? opts :mode)) (= :frozen (:mode opts)))
        (or (not (contains? opts :sync?)) (boolean? (:sync? opts)))
        (satisfies? SystemIdentity system) (satisfies? Overlayable system)
        (let [caps (capabilities system) modes (:checkpoint-overlay-modes caps)
              sync? (get opts :sync? #?(:clj true :cljs false))]
          (and (true? (:checkpoint-overlay caps)) (set? modes)
               (contains? modes (if sync? :sync :async)))))))

(defprotocol CheckpointOriginValidator
  "Optional read-only source validation, distinct from workspace allocation."
  (-validate-checkpoint-origin [system origin opts]
    "Verify the exact source is currently readable; return descriptor unchanged.
     Preserve the adapter's value-or-CPS convention. Never allocate a workspace,
     acquire retention or return native database/connection handles."))

(defn supports-checkpoint-validation?
  "Pure check for advertised checkpoint execution support and its validator."
  ([system] (supports-checkpoint-validation? system nil))
  ([system opts]
   (and (supports-checkpoint-overlay? system opts)
        (satisfies? CheckpointOriginValidator system))))

(defn validate-checkpoint-origin!
  "Read-only preflight of an adapter-specific checkpoint before allocation.
   This proves current availability, not permission or future GC retention.
   Returns the same portable descriptor, using the adapter's value-or-CPS mode.
   Construction must still revalidate after preflight."
  ([system descriptor] (validate-checkpoint-origin! system descriptor nil))
  ([system descriptor opts]
   (when-not (and (checkpoint-origin? descriptor)
                  (or (nil? opts) (map? opts))
                  (every? #{:sync? :mode} (keys opts))
                  (or (not (contains? opts :sync?)) (boolean? (:sync? opts)))
                  (or (not (contains? opts :mode)) (= :frozen (:mode opts))))
     (throw (ex-info "Invalid checkpoint validation request"
                     {:type ::invalid-checkpoint-validation})))
   (when-not (supports-checkpoint-validation? system opts)
     (throw (ex-info "System does not support checkpoint validation"
                     {:type ::unsupported-checkpoint-validation})))
   (-validate-checkpoint-origin system descriptor (or opts {}))))

(defn overlay-at-checkpoint
  "Create an owned workspace from an exact adapter-specific checkpoint.
   The descriptor is portable adapter-defined data; generic dispatch does not
   interpret its fields. The adapter validates its shape and exact source before
   allocation. The caller owns checkpoint retention and authorization.
   Preserve the adapter's value-or-CPS result; unsupported systems refuse."
  ([system checkpoint] (overlay-at-checkpoint system checkpoint nil))
  ([system checkpoint opts]
   (when-not (and (checkpoint-origin? checkpoint) (or (nil? opts) (map? opts))
                  (every? #{:sync? :mode} (keys opts))
                  (or (not (contains? opts :sync?)) (boolean? (:sync? opts)))
                  (or (not (contains? opts :mode)) (= :frozen (:mode opts)))
                  (not-any? #(contains? opts %) [:snapshot :checkpoint]))
     (throw (ex-info "Invalid checkpoint workspace request" {:type ::invalid-checkpoint-workspace})))
   (when-not (supports-checkpoint-overlay? system opts)
     (throw (ex-info "System does not support exact checkpoint workspaces"
                     {:type ::unsupported-checkpoint-workspace})))
   (overlay system (assoc (or opts {}) :checkpoint checkpoint :mode :frozen))))

;; NOTE: the per-system runtime-mode helpers `system-sync?`/`system-async?` were
;; REMOVED — a system no longer carries an execution mode (`:opts {:sync?}` was
;; dropped from every convergent record). `:sync?` is now a PER-CALL choice on each
;; op, defaulting to `yggdrasil.convergent/default-opts`. A caller that needs the
;; mode passes it explicitly to the op (it always knew the platform).

;; Exact checkpoints are a stronger contract than logical history. In
;; particular a workspace may include an index, dirty files or a DAG tip.
(defprotocol Checkpointable
  (-checkpoint-config [system opts]
    "Validate the capture scope and return adapter configuration. Called once
     on the original system. Never allocate a private root here.")
  (checkpoint-key [system]
    "Stable physical store, canonical ref and capture scope identity.")
  (checkpoint-id [system]
    "Exact head in this scope. Return nil only for an absent canonical ref.")
  (with-checkpoint [system id f]
    "Run f once on a read-only view at id, return plain data and close the view."))

(defprotocol Retainable
  (retain! [system root id]
    "Protect id independently, including its lineage. A definite collision
     throws ::root-exists and grants no cleanup rights.")
  (release! [system roots]
    "Release only these owned roots after last use. Absence is harmless.
     Report incomplete cleanup for retry.")
  (root-names [system]
    "Inventory of private names. Ownership and session death need separate proof."))

(defprotocol IsolatedWrites
  (write-at! [system root base f]
    "Reserve a fresh root at base. Run f once privately, drain and close the
     writer and return [protected-id result]. Require complete capture and
     preserved ancestry. Failed attempts can leave a cleanup obligation."))

(defprotocol ConditionalPublication
  (publish! [system expected prepared]
    "Atomically advance the canonical head from expected to its protected
     descendant prepared. Return prepared on success. A definite mismatch
     throws ::stale-head. The caller owns retention and outcome recovery.")
  (includes-checkpoint? [system head id]
    "Whether the observed physical head includes this protected result,
     including equality. Incomplete history must throw."))

(defn supports-checkpoints?
  "Pure inspection. Admission still requires with-checkpoints. A plain
   synchronous implementation does not advertise async I/O."
  [system]
  (and (satisfies? SystemIdentity system)
       (satisfies? Snapshotable system)
       (satisfies? Checkpointable system)
       (true? (:checkpoints (capabilities system)))))

(defn supports-isolated-writes?
  "Whether the adapter advertises independent roots and isolated attempts."
  [system]
  (and (supports-checkpoints? system)
       (satisfies? Retainable system)
       (satisfies? IsolatedWrites system)
       (let [caps (capabilities system)]
         (and (true? (:retainable caps)) (true? (:isolated-writes caps))))))

(defn supports-conditional-publication? [system]
  (and (supports-checkpoints? system)
       (satisfies? ConditionalPublication system)
       (true? (:conditional-publication (capabilities system)))))

(defn unsupported [why message data]
  (ex-info message (assoc data :type ::unsupported :why why)))

(defn gone
  ([id] (gone id nil))
  ([id cause]
   (ex-info "The complete checkpoint is unavailable" {:type ::version-gone :version id} cause)))

(defn incomplete [why message data]
  (ex-info message (assoc data :type ::incomplete :why why)))

(defn check-root!
  "Check a portable private name. The caller records ownership before dispatch."
  [root]
  (when-not (and (string? root) (re-matches #"[A-Za-z0-9][A-Za-z0-9_-]{0,119}" root))
    (throw (ex-info "Invalid private root name" {:type ::invalid-root :root root})))
  root)

(defn with-checkpoints
  "Bind this native system to a capture scope. Existing snapshot and overlay
   semantics stay unchanged. Reconfigure after switching branch or value.
   The caller owns the original system and keeps it open through cleanup."
  ([system] (with-checkpoints system {}))
  ([system opts]
   (when-not (supports-checkpoints? system)
     (throw (unsupported :adapter "System has no exact checkpoint support" {})))
   (when-not (map? opts)
     (throw (unsupported :options "Expected a checkpoint options map" {})))
   (let [source (dissoc system ::scope)
         config (-checkpoint-config source opts)]
     (assoc source ::scope {:source source :config config}))))

(defn checkpoint-config
  "For adapter implementations. A checkout or a value update must never
   silently keep operating on the previously bound branch or payload."
  [system]
  (let [{:keys [source config]} (::scope system)]
    (when-not (and source config (= source (dissoc system ::scope)))
      (throw (unsupported :scope "Configure this system with with-checkpoints" {})))
    config))
