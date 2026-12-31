# Storage garbage collection

Yggdrasil can reclaim storage through a workspace, through an explicit registry
and set of systems, or through a single adapter. Choose the entry point based on
where your live references are tracked.

| Entry point | Use |
| --- | --- |
| `yggdrasil.workspace/gc!` | Sweep the systems currently added to a JVM workspace using its registry. |
| `yggdrasil.gc/gc-sweep!` | Supply a registry and the systems to coordinate explicitly on the JVM. |
| `yggdrasil.gc/gc-system!` | Run one system's collector using its native roots. Use this when no external registry references need protection. |

All three return a partial-CPS computation. Consume its completion before
using the report, closing the workspace, or releasing the underlying stores.
In an async context, use partial-CPS `await`. On the JVM you can block at your
application boundary as shown below. GC rejects `:sync? true`. Coordinated GC
and `gc/gc-report` are JVM-only. On ClojureScript you can use single-system GC
with a supported adapter, including the durable CRDTs.

```clojure
(require '[yggdrasil.workspace :as ws])

(defn await-gc [work]
  (let [result (promise)]
    (work #(deliver result [:ok %]) #(deliver result [:error %]))
    (let [[status value] @result]
      (if (= :ok status) value (throw value)))))

;; w is an open JVM workspace with its systems added.
(def gc-opts {:grace-period-ms (* 7 24 60 60 1000)})
(def preview (await-gc (ws/gc! w (assoc gc-opts :dry-run? true))))
;; Run the sweep after reviewing the preview.
(def report (await-gc (ws/gc! w gc-opts)))
```

## Durable CRDT checkpoints

For [local JVM checkpoints](WORLD_VERSIONS.md#local-durable-checkpoint-contract),
the owning standalone or composite sweep also reads `:crdt/checkpoints`
once per physical store. It keeps every commit and payload reachable from
the canonical anchor and named holds regardless of the requested cutoff.
Independent transfers may overlap the mark. If a private writer is active,
the physical sweep reports `:yggdrasil.convergent.fence/busy`. Retry after
the writer completes. Retrying a refused writer requires cleanup of its
reservation and a fresh name.

Use one process and one open store handle. Serialize ordinary branch
maintenance with collection. Never let an older collector or independent
Konserve sweep reclaim a store with checkpoints. Such a sweep cannot see
the directory. Restore the directory and content together from backup.

## Adapter compatibility

The second argument of `p/gc-sweep!` contains IDs to **retain**. Some older
external adapters interpret it as a deletion list. Before dispatch, the GC
coordinator, single-system helper, composite and compliance runner require
`p/SweepContract` with `(sweep-input [_] :retain-ids)`. A composite checks
every child before sweeping any child. Existing third-party implementations
must audit and update the operation before adding the declaration. A direct
protocol call bypasses the dispatcher. Use the entry points above.

This declaration only disambiguates the input. Protecting all history required
by [forkable worlds](WORLD_VERSIONS.md) is a separate obligation.

## What stays live

- **Native roots.** The coordinator checks current snapshots, branch heads and
  their graph ancestors where available, and each adapter's `gc-roots`. The
  adapter also applies its own reachability and storage policy. Durable CRDTs
  mark the storage backing their current snapshot handles even if those handles
  were never registered. They also retain the records and nodes needed to reopen
  held snapshots, including state roots named by held commit-DAG records.
- **Recent registry observations.** The coordinated grace period defaults to
  seven days. A live observation at or newer than the cutoff protects that
  snapshot, even when an older observation of the same snapshot exists. An
  explicit deregistration leaves a durable tombstone so a later sweep can
  consider the released snapshot. The released observation must also be older
  than the cutoff to qualify.
- **Workspace holds.** Call `ws/hold-ref!` with a ref key and a system value
  identifying the snapshot you need. The hold protects the captured ID even
  after its registry observation ages out of the grace window. Keep the hold
  until all readers are done, then call `ws/release-ref!` with the same key.
  Release removes the active hold. The observation remains subject to ordinary
  eligibility checks. Active holds are local to the registry instance. Reacquire
  them after a restart while the snapshots are still available, or use native
  retention for protection across processes and restarts.
- **Composite snapshots.** Retained composite IDs resolve to child IDs from the
  history index or the current tuple. The same sweep also protects holds and all
  live observations registered directly under its child system IDs. Deregister
  child observations when you no longer need that protection. To select child
  snapshots for reclamation through a composite, register the composite
  snapshots that refer to them.

A live CRDT overlay has no head in the store. A sweep run through the handle the overlay
was taken from spares what it holds; through another handle or process, keep the window
longer than the overlay lives or retain its `snapshot-id`. GC through an overlay's own
system is refused.

Use one Konserve store per independently swept durable CRDT. Share a store only
through an owning composite that opens its children on the shared handle and
sweeps once over their combined marks, including its index and manifest. The
coordinator checks stores owned by the registry and by systems, including
adopted children. It rejects independent owners of the same file store even
when they use separately opened handles.

The registry's observation window and the backend's physical cutoff are
independent. Git uses its native prune policy unless `:grace-period-ms` is
supplied, which also sets the adapter's reflog expiry horizon. An explicit
`:remove-before` intentionally removes unprotected history older than the cutoff,
including ancestors of live branches. Datahike defaults to an epoch cutoff to
preserve history and applies its native writer's age floor. For durable Konserve
sweeps, `:remove-before` takes precedence over an
explicit `:grace-period-ms`. With neither option, their cutoff is the epoch and
no keys are reclaimed. The seven-day coordinator default is for selecting
observations. Pass a physical window appropriate for your readers. Konserve
caps the cutoff at the start of marking. A reader that needs a superseded
snapshot should hold it explicitly, as its storage may already be old.

## How a coordinated sweep runs

1. Collect roots and plan from older live observations and tombstones. A dry run
   returns this plan before invoking adapters. A plan can change as writers
   publish new observations or a backend applies its own retention policy.
2. For each candidate system that is present and implements `GarbageCollectable`,
   re-read its live observations and holds under the registry's admission lock.
   A composite reserves the registry namespaces of its children in the same step.
   This protects references that arrived during planning. Invoke the adapter
   only if targets remain. The second argument to `p/gc-sweep!` is the set of
   additional IDs to **retain**. `:candidate-ids` separately bounds explicit
   snapshot removal. An adapter must reject before deletion if it cannot mark a
   retained snapshot. A native collector may also reclaim unrelated garbage.
3. Wait for the adapter to finish before deregistering anything. While its sweep
   runs, the same registry admits registrations and holds for the snapshots it
   marked and for systems outside the sweep. It rejects a new reference to an
   unmarked snapshot in a swept namespace with `:yggdrasil.registry/sweep-in-progress` in
   `ex-data`. Retry after the sweep only while you still have a valid snapshot.
   Registry-node GC briefly excludes admissions to the registry's own storage.
4. Retire live observations for snapshot IDs the adapter confirms were deleted
   or were already absent. A delayed failure is recorded for that system and the
   coordinator continues with the remaining systems. Its observations stay live
   on adapter rejection, even if some garbage was already removed. The sweep
   provides no cross-store rollback. After processing the systems, the
   coordinator flushes the registry and attempts to reclaim superseded registry
   index nodes. Tombstones remain part of the registry's durable set.

Route registrations, workspace holds, and coordinated sweeps through the same
registry instance. Use native pins or external exclusion when multiple registries
or processes share physical storage, or when running native maintenance outside
Yggdrasil. Releasing a reference or observing a successful run does not establish
physical deletion. Fix reported errors before retrying, and expect backend age
floors, native pins, and service-managed retention to defer reclamation.

Serialize native branch creation from older snapshots with storage sweeps.
Publishing a branch after marking can give it a fresh head that points to old,
unmarked nodes eligible for deletion under the physical cutoff.

## Reading the reports

| Coordinated result | Meaning |
| --- | --- |
| `:swept` | Live registry entries retired in this pass. Several branch observations can name one deleted snapshot. |
| `:snapshots-deleted` | Confirmed candidate IDs deleted, counted once per system. Includes snapshots whose observations were already deregistered. |
| `:errors` | Map from system ID to error for failed system sweeps. Inspect it even when the overall computation completes successfully. |
| `:freed-nodes-swept` | Keys reclaimed from the registry's own store. A failed registry-node collection also yields zero here. |

A coordinated dry run also returns `:reachable`, `:candidates` (live), and
`:released-candidates` (tombstoned), with empty sweep results and zero deletion
counts. Review `:released-candidates` before the first sweep after an upgrade to
see eligible legacy tombstones. `gc/gc-report` provides a read-only summary of
live candidates grouped by system. Planning or registry flush failures can fail
the overall computation.

`gc/gc-system!` returns the adapter's report. Durable CRDTs report deleted storage
keys. Composites collect per-child reports and include `:deleted` for a shared
store sweep. In coordinated mode a composite confirms a candidate ID when a
child confirms that a snapshot needed to reopen it was deleted or already absent.

## Adapter behavior

| Adapter | Retention and reporting |
| --- | --- |
| Git | Temporarily anchors retained commits with native refs during `git gc`. Checks candidate commits before and after GC, reporting already-absent candidates separately from current deletions. `:pruned-loose` measures the change in loose-object count, which also reflects packing. |
| Dolt | Temporarily tags retained commits during native GC and checks candidate commit presence before and after, with the same distinction as Git. |
| Datahike | Pins retained commit records and their indexes through native GC. `:reclaimed` counts storage keys. Only returned addresses matching candidate snapshot IDs confirm deletion. |
| Geschichte | Resolves retained logical commits to Datahike checkpoints and pins those checkpoints. History-preserving GC uses an epoch cutoff and refuses any other `:remove-before` with `:geschichte/unsafe-gc-cutoff`. `:reclaimed` counts completed key reclamation. It reports no logical commit deletions. |
| Btrfs, OverlayFS, Podman, ZFS | Remove named candidates outside native and external roots and report removed IDs. Single-system GC supplies no candidates by default. Btrfs also has independent commit-time pruning, which you can disable with `:max-snapshots 0` if you want coordinated retention. |
| IPFS | Refuses repository GC unless retained and live commit CIDs, their ancestors, and their payload roots have recursive native pins. Parent and payload CIDs in commit records are strings and require their own pins. This applies to existing repositories and new commits. Callers manage the pins. Before a sweep with eligible candidates, the adapter calls Kubo's `cid format` once to get equivalent raw block CIDs. Invalid input or incomplete conversion stops the sweep. A `repo gc` removal of the candidate itself or its raw block is reported under the original snapshot CID. |
| Iceberg, lakeFS | Expiration is service-managed. The adapters report zero local snapshot deletions. |

Git refs, Dolt tags, and Datahike pins acquired for a sweep are released during
normal cleanup. Interrupted processes can leave them behind for reconciliation.
