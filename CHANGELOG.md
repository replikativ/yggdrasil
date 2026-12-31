# Changelog

All notable changes to yggdrasil are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/); versions are `0.MINOR.<commit-count>`.

## [Unreleased] (0.5.x)

### IPFS collection reports

- Report removed DAG-JSON candidates under their original snapshot IDs
  when Kubo names the corresponding raw blocks in `repo gc` output.
  Existing recursive pin requirements still apply.

### Adapter history

- Added [`yggdrasil.history`](docs/WORLD_VERSIONS.md#shared-history-index-for-adapters)
  for incremental retention of immutable single-parent versions on the JVM.
  Managed CRDTs now use the same public implementation.

### Managed checkpoint verification

- Managed GSet, TwoPSet, ORSet and ORMap now reuse verified history within
  an exclusive owner and a matching directory revision. ORSet and ORMap
  also share a persistent tag index between edits. Reopening, collection
  and recovery observations still scan the required graph.
- **Change of default.** Stable, immutable storage is required throughout
  the lease. To recheck all protected bytes for presence at each directory
  transition as in 0.5.77, configure
  `{:exclusive? true :verification :full}`. See the [verification contract](docs/WORLD_VERSIONS.md#verification-during-an-exclusive-lease).
  No on-disk migration is required.

### Upgrade notes for durable CRDTs

- GSet, TwoPSet, ORSet, ORMap and merging ORMap now validate explicit
  branch sources before writing a destination or flushing the current
  branch. An omitted source copies the current working value. An explicit
  name reads the stored head. Importing a content snapshot preserves
  tombstones and starts from the canonical base without inventing parents.
- New stores write an explicit empty head before registration. **Check 0.4
  stores before upgrading.** A branch that was opened but never written in
  0.4 may have a registry entry without a head. This is indistinguishable
  from a lost head. Back up the store and verify its history independently.
  Only for a verified empty branch, open that branch using 0.4 and call
  `p/commit!` to persist its empty head. Restore lost heads from a known
  good backup. Version 0.5 refuses an incomplete registered head.

### Exact versions for forkable worlds

- Serialize private branch creation and deletion across Datahike and
  Geschichte checkpoint handles sharing a physical store in one JVM.
  This prevents competing forks from exhausting registry retries on
  Datahike 0.8.2083 while keeping their transactions concurrent.
- Added `Checkpointable`, `Retainable` and `IsolatedWrites` to
  `yggdrasil.protocols`. Load the ordinary adapter, check
  `supports-isolated-writes?` and call `with-checkpoints` once. Existing
  logical snapshot IDs retain their meaning. The prototype
  `yggdrasil.versions` entry point is deprecated.
- Added opt-in scoped reads, private attempts and retention for Git, Datahike,
  physical Geschichte workspaces and ephemeral convergent values. See the
  [tested configurations](docs/WORLD_ADAPTERS.md#implemented-since-the-baseline)
  and the [host obligations](docs/WORLD_VERSIONS.md).
- JVM GSet, TwoPSet, ORSet and ORMap checkpoints require committed heads
  and exclusive local ownership. Their protected history survives collection
  and file reopen. The new `:crdt/checkpoints` directory is local to a store.
  **Do not run an older collector on a store with checkpoints.**
- Added `ConditionalPublication` for configuration-specific, atomic canonical
  fast-forward. Datahike and physical Geschichte require a revision-fenced
  writer with `datahike.api/compare-and-fast-forward!`. The default dependency and the
  released 0.8.2080 writer do not enable this capability.
- Historical reads and branches now check Git object identity, round-trip
  Datahike commit IDs and refuse missing Btrfs or OverlayFS bases.

### Upgrade notes for external collectors

- GC dispatch now requires adapters to declare `p/SweepContract`. Audit the
  second argument of `gc-sweep!` before opting in. Passing retained IDs to a
  legacy deletion-list implementation can destroy live data. See the
  [GC compatibility note](docs/STORAGE_GC.md#adapter-compatibility).

### Upgrade notes for 0.4.54

- `gc/gc-system!` returned a report map immediately for Git in 0.3.53. Starting
  with 0.4.54, it returns a partial-CPS computation. Run or await it to perform
  collection and receive the report.
- Composite `gc-roots` now returns composite snapshot IDs. Child IDs belong
  to the child's own system namespace.
- The first coordinated sweep after upgrading can physically reclaim snapshots
  named by eligible registry tombstones written by earlier versions. Preview
  with `:dry-run? true` and inspect `:released-candidates` before sweeping.
- IPFS repository GC now refuses to run unless live and retained commits,
  their ancestors, and their payload roots have recursive native IPFS pins.
  Existing repositories must supply these pins before sweeping.

### Fixed

- Datahike accepts its own snapshot IDs as historical branch bases. Git
  resolves views to commits immediately. Btrfs and OverlayFS reject missing
  historical bases before allocation. A failed Btrfs snapshot command leaves
  the branch head unchanged.

- Geschichte `merge-down!` refuses an overlay with uncommitted changes with
  `:type :geschichte/uncommitted-changes` and their `:paths`, also with `:force?`
  or `:commit`, and before it writes to the parent. A merge takes commits only:
  such files were left out silently and lost when the overlay was discarded.
  Commit or undo them and merge again. Files the overlay inherited uncommitted
  and has not touched, and ignored untracked files, do not refuse it.
- `merge-down!` of a durable CRDT's overlay no longer drops what the parent wrote
  after the overlay was taken. It joined into the parent value forked from and
  overwrote the branch head with that, elements, removals and commits alike. It
  now also joins what the parent's branch durably holds by then, so overlays of
  one parent can be merged one after another. The branch keeps its later tip; if
  the value forked from has commits the branch lacks, a merge commit names both.
- Geschichte `merge-down!` of an overlay on another logical ref than the parent
  has checked out no longer resets the parent's current ref to it. A
  fast-forward moves only that ref; one that diverged is refused with
  `:type :geschichte/diverged-ref` until the parent checks it out.
- A Geschichte `merge!` or `merge-down!` that fails half way takes back the merge
  it prepared, which had blocked later ones as a dirty worktree, and removes its
  temporary ref.
- Geschichte `merge-down!` with `:force?` no longer drops commits the parent made
  after the overlay forked, nor moves its branch back when the overlay has no
  commits. It merges three-way like an unforced one and resolves conflicting
  paths to the overlay's side. `:commit` selects what to merge the same way, and
  merging what the parent already has writes nothing.
- Overlays of the durable CRDTs no longer write their parent's branch heads. A
  write, `flush!`, `commit!`, `branch!` or `delete-branch!` in an overlay, or a
  write on its `overlay-value`, was found after reopening the store even when
  the overlay had been discarded, and in `:following` mode it replaced the
  parent's elements. An overlay now has branch heads of its own, in memory, and
  only `merge-down!` reaches the parent's. A flush in an overlay can no longer
  drop nodes the parent is flushing at the same time.
- GC run through a CRDT's handle spares what live overlays taken from it hold.
  GC through an overlay's own system is refused.
- ClojureScript: writing one half of an OR-Set, 2P-Set or OR-Map right after
  opening its store saved the other half as empty (removed elements came back),
  and `snapshot-id` right after opening stored nothing under the id it returned.
- Datahike `common-ancestor` returns the lowest common ancestor. After a branch
  forked earlier had merged, the walk could meet that branch's older fork point
  (a parent of its merge commit) first and return it as the merge base of a
  sibling forked later. That sibling's 3-way merge then replayed what it had
  only inherited over the target's newer edits, reverting cardinality-one
  values (and re-asserting retracted datoms) without a conflict.
- Composite GC protects holds and live registry observations under child system
  IDs and can mark a current tuple produced by checkout before it is indexed.
- Coordinated GC rejects independent sweeps over separately opened handles to
  the same file-backed Konserve store, including stores of adopted children.
- A later Git or Dolt sweep can retire an observation for a candidate verified
  to be already absent. The deletion count reflects deletions in that pass.

## [0.4.54]

### Changed

- **Breaking for adapter authors and direct protocol callers:** the second
  argument of `GarbageCollectable/gc-sweep!` is now `retain-ids`, the snapshots
  to keep (`nil` means no external pins). The candidate snapshots to delete,
  which this argument used to carry, move to the `:candidate-ids` option.
  See the upgrade notes above for the `gc/gc-system!` return value change.
- The `Registry` record has two new fields, `sweeps` and `pins`. Create
  registries with the registry constructor rather than `->Registry`.
- New registry operations `pin!`, `unpin!`, `begin-sweep!` and `end-sweep!`.
  The `gc-sweep!` report gains a `:snapshots-deleted` count.

### Fixed

- Coordinated storage GC protects external snapshot roots, active workspace
  holds, and registry observations admitted before marking. It waits for each
  adapter, continues after delayed adapter errors, and retires registry
  observations only after confirmed deletion.
- Geschichte reports the number of storage keys actually reclaimed by a
  completed sweep.

### Documentation

- Added the [storage garbage collection guide](docs/STORAGE_GC.md) with caller
  responsibilities, adapter policies, and report fields.

## [0.3] — convergent CRDTs + cross-platform

The headline of 0.3 is a **convergent CRDT catalog** that runs on the JVM *and*
ClojureScript, on the same persistent-sorted-set + konserve substrate as the snapshot
registry. It is **additive** for existing 0.2 API (the protocol / adapter / workspace /
registry surfaces are preserved); the one breaking change is the snapshot registry's
on-disk format, for which an in-place migration is provided.

### Added

- **Convergent CRDT catalog** (`yggdrasil.convergent.*`) — see [doc/crdts.md](doc/crdts.md):
  - `gset` (grow-only set), `orset` (observed-remove, add-wins), `twopset` (two-phase,
    permanent remove), `ormap` (observed-remove map), `merging-ormap` (per-key values
    folded by a lattice merge-fn), `lwwr` (LWW-register, HLC).
  - `cdvcs` — a versioned, multi-head datatype ported from replikativ: a grow-only
    commit DAG whose join converges but lifts conflict into multiple heads, resolved by
    an explicit `merge`. See [doc/cdvcs-convergent-system.md](doc/cdvcs-convergent-system.md).
  - All durable by construction (content-addressed PSS over konserve), **read on the
    fly** (per-key reads are O(log n) range slices through an in-memory node cache — no
    full in-memory materialization), and cross-platform via `async+sync`.
  - The collection CRDTs read like Clojure collections — `conj`/`disj`/`contains?`/
    `into` (sets), `assoc`/`dissoc`/`get`/`keys` (maps) — aliased at the call site. They
    are **synchronous on the JVM and asynchronous on ClojureScript** (`:sync? false` +
    `await`); `lwwr` is in-memory and synchronous on both.
- **Cross-platform core.** `storage`, `registry`, `workspace` (and the convergent
  catalog) are now `.cljc` — yggdrasil's durable systems run in the browser/Node.
- `yggdrasil.composite` `-join` — composites are the **product** in the systems
  category: conflict-free iff every sub is; mixed (versioned + convergent) composites
  route each sub through its own join/merge path.
- `yggdrasil.migrate/migrate-registry-0.2->0.3!` — registry store migration (below).
- Datahike-style LRU node cache in `storage` (bounded; no `core.cache` dependency —
  inlined cross-platform, like `datahike.lru`).

### Changed (breaking)

- **Convergent CRDT + composite constructors are now `(ctor id config opts)`** (was a
  single merged map). The DOMAIN map (`config`, 2nd arg) carries the construction
  arguments — `:store-config`, `:comparator`, `:branch`, `:kv-store`, `:roots-key`/
  `:freed-key`, element handlers, `:author`/`:state-key` (cdvcs); the RUNTIME map
  (`opts`, 3rd arg) carries ONLY the execution mode `:sync?`, matching konserve's
  `(op … {:sync?})` convention. So `opts` no longer holds store/domain arguments.
  Applies to `gset`/`orset`/`twopset`/`ormap`/`merging-ormap`/`cdvcs` and
  `composite`/`pullback`; `lwwr` is unchanged (in-memory, no runtime mode). Migrate by
  moving `:sync?` out of the construction map into a trailing `{:sync?}`:
  `(gset "k" {:store-config sc :sync? false})` → `(gset "k" {:store-config sc} {:sync? false})`.
- **The snapshot registry's on-disk format changed.** It is now a durable **2P-Set**
  (adds + removals halves) — giving it convergent removal — instead of a single index.
  The PSS *node* format is unchanged, but the root cell moved from
  `:registry/roots {:tsbs <root>}` to `:crdt/roots {:adds <root> :removals <root>}`. The
  public registry API (`create-registry` / `register!` / `deregister!` / queries) and
  all other 0.2 surfaces are unchanged; only the persisted bytes differ, so a 0.2
  registry store needs the one-time migration below. (Adapter stores — datahike/git/… —
  are untouched; the convergent CRDT catalog is new, so it has no prior data.)

### Migration

A 0.2 deployment upgrades with **no source changes** — the protocol, adapter,
workspace, and registry APIs are preserved. The only step is migrating an existing
**registry** store in place:

```clojure
(require '[yggdrasil.migrate :as migrate])
(migrate/migrate-registry-0.2->0.3! {:backend :file :path "/var/lib/app/registry" :id (random-uuid)})
```

It is idempotent (a store already on 0.3 is a no-op) and leaves the old cells in place;
a windowed `registry/gc!` reclaims them.

## [0.2] and earlier

Adapter framework (git, IPFS, ZFS, Btrfs, OverlayFS, Podman, datahike, LakeFS, Dolt,
Iceberg), the protocol layers (Snapshotable / Branchable / Graphable / Mergeable /
Watchable / Addressable / Committable / GarbageCollectable), the HLC-indexed snapshot
registry, workspaces, and composite systems. See the git history and `README.md`.
