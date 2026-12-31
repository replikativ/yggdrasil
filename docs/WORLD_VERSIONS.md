# Exact versions for forkable worlds

Opt-in extension to the [consistency model](CONSISTENCY.md). These are admission
requirements for a new use of an adapter. The [audit](WORLD_ADAPTERS.md) records
the gaps. No existing capability flag implies admission.

## Shared history index for adapters

JVM adapters with immutable, single-parent versions can use
[`yggdrasil.history`](../src/yggdrasil/history.clj). Supply a map of slot
names to non-nil version IDs, including any permanent seed. Distinct slots
may name the same ID. A version has at most one parent and its ancestry
must be acyclic. A fork introduces a child. A merge with multiple parents
requires another traversal.

```clojure
(require '[yggdrasil.history :as history])

(defn discover [index id]
  (let [parents {:seed nil :edit :seed}]
    (when-not (contains? parents id)
      (throw (ex-info "Unknown version" {:id id})))
    [(parents id) index]))

(def initial {:main :seed})
(def reviewed {:main :seed :review :edit})
(def opened (history/move history/empty-index {} initial discover))
(def draft (history/move opened initial reviewed discover))
;; (:refs draft) => {:seed 2 :edit 1}
```

The invariant is one incoming reference per slot plus one per **distinct
live child**. The parent map and counts describe exactly the union of the
named histories. The [formal model](../formal/README.md#incremental-reachability-in-a-single-parent-history)
checks the local zero-crossing laws. Each transition examines the two slot
maps, then follows only newly reachable and newly unreachable paths. A
release evicts optional metadata at `[:entries id]` on the last reference.

The adapter must validate each newly discovered record and its payload
before returning its parent. It must authorize new roots independently,
guard the directory revision, and discard a draft if installation fails
or the result is uncertain. Rebuild from the durable roots on open or loss
of exclusive ownership. Keep payload presence checks and collection
separate. Auxiliary fields on the index are carried forward unchanged
unless updated by the adapter. They never grant permission to adopt or
delete a version.

## Yggdrasil 0.5 protocol design

The public operations live in `yggdrasil.protocols`. Requiring an adapter
loads its implementation. Existing `Snapshotable`, `SystemIdentity` and
`Overlayable` implementations keep their method sets. An adapter opts into
stronger guarantees using the protocols below. An application never needs
a second copy of a backend adapter.

| Operation | Meaning |
|---|---|
| `snapshot-id`, `as-of` | Existing logical snapshot and its read projection |
| `with-checkpoints` | Validate configuration once and return the same type of system bound to a physical capture scope |
| `Checkpointable` | `checkpoint-key` identifies physical storage, canonical ref and capture scope. `checkpoint-id` resolves its current exact head. `with-checkpoint` scopes a read at that ID. |
| `Retainable` | `retain!`, `release!` and `root-names` manage independent named protections |
| `IsolatedWrites` | `write-at!` takes a fresh root, exact base and callback and returns the protected result ID and callback result |
| `ConditionalPublication` | `publish!` compares the exact canonical ID and fast-forwards atomically to a protected prepared descendant. Requires independent backend support. |

Use `supports-checkpoints?` for pure capability inspection and
`with-checkpoints` for actual admission. A configured value belongs to the
selected branch. After checkout or changes to a value, configure the new
system again. Keep the host connection open through the final release.
The [audit](WORLD_ADAPTERS.md) lists execution modes and deployment limits.

A system label can have aliases. A logical snapshot can omit dirty files,
and an immutable content address can occur at two different points in a DAG.
These facts prevent generic conversion of a label and snapshot ID into an
exact checkpoint. In particular, Geschichte and its physical Datahike system
share a checkpoint key. Geschichte's ordinary snapshot stays a logical commit.
The existing portable checkpoint descriptor used by `overlay-at-checkpoint`
also carries adapter-specific restore information. Do not interchange that
descriptor and a store-local checkpoint ID.

```clojure
(require '[yggdrasil.protocols :as p]
         '[yggdrasil.convergent.lwwr :as reg])

(def s (p/with-checkpoints (reg/lwwr "example" {:init :base}) {:ephemeral true}))
(def a (p/checkpoint-id s))
(def root (str "example-" (random-uuid)))
;; The host records this fresh name before the attempt.
(def result (p/write-at! s root a (fn [w] (swap! w reg/set-register :new) :ok)))
(p/with-checkpoint s (first result) reg/value) ; => :new
(p/release! s [root])
```

A host must also release after a failed attempt once physical work ends.
A `::p/root-exists` reservation refusal means another owner already holds
the name. Discard the obligation and **never** release that root. Use fresh
names in an exclusive namespace, starting with an ASCII letter or digit and
up to 119 more letters, digits, underscores or hyphens. Never reuse one.

A separate owner calls `(p/retain! s its-root b)` before the first owner
releases its root. `p/root-names` is an inventory. The caller must still
establish which roots are safe to remove. A process-local value loses its
history at exit.

## Durable CRDT sources

A branch head binds the payload and the actual DAG tip in the same read.
A flush can advance the payload without authoring a commit. The old tip alone
cannot reconstruct the current payload. A bare content snapshot can support
a historical read, but supplies no unique parent. Ordinary `branch!` imports
such content under the canonical base, preserving tombstones. Only a named
source carries its recorded history. An implicit source copies the working
value including pending writes. Reject a lineage-dependent operation on an
ambiguous source before touching the destination. Never pair
an old payload with the receiver's latest tip. A branch keyword must
resolve to a registered, complete head, including both additions and
removals on two-part CRDTs. Missing and empty are distinct. An invalid
checkout must fail before flushing the current dirty value.

### Local durable checkpoint contract

Use `(p/with-checkpoints committed-system {:exclusive? true})` on the JVM.
This asserts sole process ownership of a local Konserve file or memory store,
one live handle per store, stable CRDT type and cell layout, and collection
only through the owning Yggdrasil system or shared composite. Serialize ordinary
branch maintenance and canonical writes with collection. Do not reset, delete
or reuse the canonical branch. Use the default comparator and stable registered
functions. Configuration records the type and function IDs under the physical
head cell in the checkpoint directory. An alias must match them, even for
an empty set. Finish any pending changes with `p/commit!` before registration
or refresh. Capture rejects an uncommitted payload and checks that the
previously captured tip remains an ancestor. The initial empty tip is valid.

A checkpoint names a DAG commit. A read opens its immutable sets lazily.
A write receives an atom holding a private CRDT. Use synchronous value
operations and let the adapter commit the result. Neither operation switches
the parent's checkout. The store keeps a durable directory containing one
canonical history anchor per registered head and independent named holds.
A write reserves the base before calling application code and replaces it
with the protected result before returning. Interruptions can leave a hold
at either tip. Reopen the same store and reconcile the recorded names.

The physical sweep reads the whole directory once, including all co-located
children, and always follows protected history past the normal cutoff.
After the first successful capture, each sweep follows both the recorded
anchor and the current commit of that physical head. This protects commits
made since the last capture, even if collection runs first on restart.
The sweep refuses a missing anchored head or commit without deleting data.
Only a successful capture advances the anchor. Other branches keep their
ordinary history window.
Handovers may overlap that read. A writer and a physical sweep cannot
overlap, even when reusing old unmarked nodes. Contention fails with a
retryable busy error. The canonical anchor persists across releases, so
registration opts that branch into permanent historical retention.

### Managed GSet publication

Use a **new dedicated store** for a publishable GSet. Ordinary durable sets
keep their existing checkpoint and private write capabilities. There is no
in-place conversion. This opt-in requires the JVM, Konserve 0.9.428 with
its default local file backend, and a host that excludes other writers,
maintenance, directory replacement and direct store access. Reserve a fresh
UUID and an absolute path under an existing parent in host recovery state.

```clojure
(require '[yggdrasil.convergent.managed-gset :as managed]
         '[yggdrasil.convergent.gset :as g]
         '[yggdrasil.protocols :as p])

(with-open [owner (managed/create! path epoch)]
  (let [s (p/with-checkpoints owner {:exclusive? true})
        a (p/checkpoint-id s)
        [b] (p/write-at! s "review" a #(do (swap! % g/conj :item) nil))]
    ;; Persist the decision, including epoch, path, name, a and b, before dispatch.
    (p/publish! s a b)
    ;; Record the outcome before relinquishing protection.
    (p/release! s ["review"])))
```

Use synchronous GSet additions on the private writer atom. Supply mutually
comparable, immutable Konserve values with stable ordering and encoding.
The default comparator must agree with equality for these elements.
Read with `(p/with-checkpoint s id g/elements)`. Keep the value, writer
and all storage operations inside the callback. No branch operations,
native commits, deletion, ordinary GC or storage handles belong in it.
Prepare a union as explicit reviewed additions on the target. Publication
itself accepts only an independently protected linear descendant of the
exact current commit, including equality. Commit UUIDs identify snapshots
and checkpoints in this scope.

The revision-guarded checkpoint directory stores the incarnation, canonical
commit and private holds together. The canonical commit anchors its whole
history. Its immutable record binds the payload and parent. The ordinary
branch cell and registry are format guards. No second mutable checkout
requires repair. Reserve a fresh name before invoking a writer, then install
its result under that name before replying. A failure can leave either hold.
Keep the name through an uncertain outcome. After exclusive recovery using
`(managed/reopen! path epoch)`, reconfigure the scope, reconcile inventory
and check `(p/includes-checkpoint? s (p/checkpoint-id s) b)`. A sibling gives
false. Missing history fails observation. Apply the host's recorded decision
before retrying or releasing. A JVM and OS lease excludes a second cooperating
owner. Never reuse an interrupted creation or restore a backup under the
same identity.

Use `(managed/collect! s)` for exclusive collection. Close and sweep refuse
while callbacks run. The owner serializes deletes and waits for completion
under exclusion, including on interruption or dispatch failure. A failed
sweep can have reclaimed some unreachable keys. Retry it under the same
owner. Process termination tests do not establish power-loss behavior.

#### Verification during an exclusive lease

**Upgrade from 0.5.77.** The four managed stores now default to
`:verification :incremental` with `{:exclusive? true}`. The durable layout
and checkpoint identity are unchanged. This mode relies on immutable objects
remaining present and unchanged between scans while the owner holds the lease.
An unnoticed external deletion or media fault can escape detection during
a directory change. If detecting missing objects on every transition is
required, keep the previous policy on every handle, including after reopen.

```clojure
(p/with-checkpoints owner {:exclusive? true :verification :full})
```

Both policies check the physical lease, layout, authority and directory
revision. Both walk the complete protected graph on opening, including
recovery. Collection always computes a fresh mark from the durable roots.
An inclusion query independently checks the histories being compared.
A read validates the requested payload. Neither mode permits external
writers, pruning or mutation of immutable objects.

The incremental owner records incoming counts for a single-parent history.
Each name contributes one reference, including aliases and the canonical
head. Each distinct live child contributes one reference to its parent.
Acquire a first reference by reading the commit and following its parent
until a known commit or the base. Drop a last reference by forgetting the
commit and releasing its parent reference. Acquire before dropping so a
move to a child preserves the common history. An unreachable commit cannot
be retained, even while its bytes are still waiting for collection.

Verification of new payloads stops at previously verified immutable keys.
A payload mark never confers ownership. A draft becomes reusable only after
a successful conditional directory write, under the revision returned by
that write. Changed revisions, failed operations, sweep attempts and close
discard or bypass prior evidence. Konserve notifications invalidate evidence
on deletions and unexpected mutable writes through this handle. They cannot
detect changes made behind the owner's back.

| Operation | Incremental work with a current index |
|---|---|
| Retain an existing protected version | Look up the version and increment its count |
| Release names | Decrement counts and unlink the newly unreachable prefix |
| Edit a version | Verify new commits and previously unseen payload nodes, including referenced values |
| Publish | Follow parent links back to the exact expected head, then change the canonical reference |
| Reopen, collect, or rebuild after invalidation | Traverse the retained graph and verify reachable payloads |

All directory operations also read and validate the directory. Rewriting
it scales with the number of names. The index keeps one entry per protected
commit, observed tag sets where applicable and verified object addresses
until invalidation or collection. The canonical head still retains its
entire ancestry. Budget memory for this history. Periodically collect
discarded private work. The first mutation after a sweep rebuilds the index.

The [scale tests](../integration/managed-gset/yggdrasil/convergent/managed_scale_test.clj)
compare storage calls across successive equal windows of edits, count tag
checks, and verify contents after reopen. For a larger run, pass
`-J-Dyggdrasil.scale=1024` before `-M` in the managed test command.
Full verification still visits each reachable commit and payload once per
directory change, even with several aliases of a single tip.

### Managed TwoPSet publication

`yggdrasil.convergent.managed-twopset` offers the same `create!`, `reopen!`
and `collect!` operations under the managed GSet ownership and recovery
contract. Choose the type at creation. Its durable format and checkpoint
key are distinct, including for empty stores. Neither factory converts an
existing store. Ordinary TwoPSet remains available for private checkpoints.

Every commit after the empty base binds both additions and permanent removals, even
when the live value is empty. Both physical sets can only grow. Removing
an absent element records a tombstone. Later or concurrent additions
cannot restore it. Observe the live difference with
`yggdrasil.convergent.twopset/elements`. When preparing a reviewed union,
join the two physical halves with `yggdrasil.convergent/-join` inside a
private write based on the target. Copying just the visible elements loses
tombstones. The new commit descends from the target. Publication checks
the exact expected target commit. A retained sibling stays independent.

### Managed observed-remove stores

`yggdrasil.convergent.managed-orset` and
`yggdrasil.convergent.managed-ormap` use the same creation, lease,
checkpoint, publication and collection contract as the managed sets.
Each has its own format and fixed behavior recorded at enrollment.
Use ORSet's default fresh UUID tags and mutually comparable elements.
Use plain multi-value ORMap with its native key hashes and UUID strings.
Keys and values must round-trip through Konserve with stable equality.
Custom tag functions, comparators and merging folds remain outside this scope.

A removal tombstones the tags observed at that point. A fresh concurrent
tag survives the union, even for the same element or key. Repeated ORMap
associations accumulate live values. Remove observed values first if an
edit should replace them. Prepare on the reviewed target with
`yggdrasil.convergent/-join` of full same-store values inside the callback.
Preserve both physical sets. Reconstructing from visible values loses tags.

Use synchronous native additions and observed removals. Each new candidate
must have well-formed unique tags and retain every tombstoned addition.
Partial deltas awaiting out-of-order additions cannot be installed. The first
edit of a cold version checks its additions and removals and builds a
persistent set of tags. Subsequent edits use the persistent sorted set
difference to reject shrinking fields, check new tags and verify each new
tombstone against the exact entry in the candidate additions. Sibling
edits share the base tag set. The index retains tags without holding
application values. The native operation itself, such as finding observed
tags for a removal, can still require scanning the set.

### Retention and lifecycle

Durable checkpoint admission requires a protected manifest for the payload
and lineage, with collection tests for standalone and composite stores.
Ordinary snapshot reads or branches alone do not establish admission.

## A fork copies a value

A world stores a map of registration to version. At the cut it copies that map
by structural sharing. It does no native I/O, opens no handles, and creates no
roots. An ancestor's lifetime protects the inherited versions until all users
(including descendants, saved continuations and physical operations) have ended.
The runtime must retain separately before a value outlives that lifetime.

Example with one store and a parent at A

1. Copy the parent to L and R. Both read A even after the parent advances to B.
2. L computes C from A in isolation. If the observed entry still matches,
   L installs C in one world commit. R still sees A. A failed comparison can
   repeat the callback on a fresh base. A failed attempt never changes a world.
3. To adopt C into R, R first protects C independently, then compares its
   entry with the reviewed base A and installs C. L can close. If R had
   advanced, the comparison would fail and R would owe cleanup of its own hold.
4. To publish to the parent at B, prepare a new result D against B, resolve
   conflicts and review D. Publication conditional on A must fail, even when
   B is an ancestor of D.

## What an adapter must guarantee

Operations below describe observable behavior. They do not prescribe a second
kind of branch or an implementation language. Reuse Snapshotable, Branchable,
Graphable and native operations where they meet these laws. Require positive,
configuration-specific admission for each level. Unsupported requests fail
before allocation. A frozen [historical overlay](HISTORICAL_WORKSPACES.md)
alone does not establish any level.

### Read and retain (Spindel V1–3, V8–10, V17–18)

* **Identity.** A registration identifies a physical store, its canonical ref
  and capture scope across reopen. Reject aliases that cannot be distinguished.
  A version is opaque plain data within that identity. Equal versions imply
  equal observable state and lineage. Equal content alone need not imply the
  same version. A version conveys neither authority nor protection.
* **Head and view.** Resolve the canonical head once on registration or refresh.
  Distinguish an absent ref, unavailable data and operational failure. Read
  exactly the requested version in a scoped read-only view. Missing payload
  encountered during a read fails the read. Never substitute the current head,
  empty data or a partial state. Return plain results and close acquired resources
  even on exceptions. Independent views must not change a shared checkout.
* **Retention.** While the input is protected, acquire an independent, named
  root. It can be a native ref, a pin with sufficient reachability, or a branch.
  Keep everything required to read, branch and verify lineage, including side
  indexes and tombstones. A pin that keeps only the tip cannot substitute for
  a history root. A cheap fork requires canonical history to remain protected
  as the head advances. Where this cannot be guaranteed, retain the observed
  base at registration and refresh under a collection fence, or refuse.
* **Collection.** Protect continuously through handover, including a collector
  that observes the destination before acquisition and the source after release.
  Coordinate the root set and the sweep, or exclude incompatible collectors,
  history cutoffs and pruning for the full lifetime including crash recovery.
  Test this with the real collector. A local registry cannot fence independent
  collectors. See [storage GC](STORAGE_GC.md).
* **Ownership.** Record unique owner and operation IDs before side effects.
  Reserve names without replacement. A collision grants no cleanup rights.
  Never infer ownership solely from a matching prefix. On restart enumerate
  owned resources including partial allocations, reconcile unknown outcomes,
  then release only a proven dead session's unneeded resources. Retrying a
  completed release is harmless. Report failures and preserve the obligation.
  An absent branch alone cannot confirm a workspace or process has ended.

### Isolated writes (V4–7)

* Each attempt has exclusive mutable state initialized at the exact base.
  A native writer may be allocated lazily. A branch per attempt is sufficient
  if the branch can never be reused by another attempt. A backend can instead
  construct immutable output directly and retain it under the attempt ID.
* Finish the callback, drain native writes, check completeness and ancestry,
  protect the result and close the writer before reporting success. The resulting
  version includes all in-scope writes and descends from the base, allowing
  equality for a no-op. Uncommitted changes require explicit capture or refusal.
  A Geschichte workspace includes its dirty files and index when the registered
  scope is the physical database. A logical Git commit has a different scope.
* The host may retry. Callbacks must confine effects to the provided handle,
  join their work and never leak handles. Timeouts and cancellation end waiting.
  Physical completion determines when release is safe. An unresolved operation
  keeps its resources. A losing attempt is cleaned up by its owner.
* Follow Yggdrasil's value-or-CPS convention. On an async platform, wait for
  actual completion, including disposal. A blocking JVM implementation alone
  does not establish browser support.

### Preparation and publication (V11–16)

* Freeze the exact before/after entries and read dependencies for review.
  Prepare on a private version of the target, using a native merge, CRDT join
  or application resolver. Neither input changes. Changing the base or result
  requires a new decision. Preserve the target's history.
* Adoption into a fork compares every required entry and atomically changes
  the target map. Signal merging cannot publish stores. Canonical publication
  is an additional backend capability. Atomically compare the **exact** expected
  head and move to the prepared version, or refuse without moving it. Reading
  and then fast-forwarding leaves a race. Exclude head resets and ref reuse
  or compare an incarnation as well. Guard visible checkout repair separately.
* Use `supports-conditional-publication?` on the configured system. The
  JVM Datahike and physical Geschichte path requires a revision-fenced
  writer with `datahike.api/compare-and-fast-forward!`. Ordinary fast-forward support
  alone is insufficient. Success returns the prepared ID. A definite
  comparison failure reports `::p/stale-head`. Do not infer failure to
  publish from transport errors, cancellation or an unknown outcome.
* [Git publication](WORLD_ADAPTERS.md#opt-in-on-a-dedicated-bare-repository)
  requires explicit `{:publication :exclusive-bare}`. The host owns the
  repository exclusively through recovery and enforces a monotone direct
  branch with no checkouts. The adapter validates protected descendants
  and uses the exact expected object ID under Git's native ref lock.
  Ordinary Git workspaces stay private-only.
* The host persists approval, identities, protected versions and order before
  publication. After a lost reply, remain uncertain until the attempt cannot
  still take effect. With monotone history, reachability establishes inclusion,
  never who authorized or performed the write. Use `includes-checkpoint?`
  on a freshly observed canonical head and the protected result. The
  comparison follows physical commit parents, including for a dirty
  Geschichte workspace. Missing history fails observation. Reconcile effects before retry.
  A multi-store publication may be incomplete. Record per-store results and
  outstanding work. Never reset an advanced branch to compensate. Unchanged
  dependencies require host exclusion for stability across publications.

The [kernel-checked models](../formal/README.md) compose a single protected
handover with exact installation. The oracle compares the executable
definitions with adapter payloads, real GC marks and Spindel entry IDs.

## Evidence required for admission

Use the same fixture laws for every backend with native payload reads. Fail a
claimed capability whose fixture is missing. Report an unavailable platform
separately from a pass.

| Scenario | Required observation |
|---|---|
| Capture A, advance to B, view and branch at A | Actual payload A, canonical B, unchanged parent workspace |
| Missing data, name collision, invalid alias | No substitution, no foreign cleanup, no partial success |
| Concurrent siblings and two same-world writers | Isolated data, one installation per matching entry, retry on changed base |
| Fork or cancel during write, fail after allocation | No leaked handle, no premature release, no partial world |
| Retain, collect during transfer, release original, reopen | Exact payload and required lineage remain, final release permits collection |
| Kill at each native boundary, reopen and repeat cleanup | No live resource reclaimed, every outstanding resource discoverable |
| Race expected A against B on the path A–B–C | Conditional A to C refuses at B, including after lost replies |
| Two stores with one refusal | Exact published subset and remaining obligations survive restart |

Count native calls independently of time. Fork and untouched descendants must
add zero reads, writes and pins. Measure first read, first write, repeated writes,
contention retries, maximum live roots, bytes retained and time until physical
cleanup. Compare identical programs and seeds with and without stores.
