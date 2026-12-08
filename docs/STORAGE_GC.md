# Storage garbage collection

Yggdrasil can reclaim storage through a workspace, through an explicit registry
and set of systems, or through a single adapter. Choose the entry point based on
where your live references are tracked.

| Entry point | Use |
| --- | --- |
| `yggdrasil.workspace/gc!` | Sweep the systems currently added to a JVM workspace using its registry. |
| `yggdrasil.gc/gc-sweep!` | Supply a registry and the systems to coordinate explicitly. |
| `yggdrasil.gc/gc-system!` | Run one system's collector using its native roots. Use this when no external registry references need protection. |

All three return a partial-CPS computation. Consume its completion before
using the report, closing the workspace, or releasing the underlying stores.
In an async context, use partial-CPS `await`. On the JVM you can block at your
application boundary as shown below. GC rejects `:sync? true`. The workspace
entry point is JVM-only. On ClojureScript you can use single-system GC with a
supported adapter, including the durable CRDTs.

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
- **Composite snapshots.** Retained composite IDs resolve through the history
  index to IDs in each child's namespace. Independent stores receive their own
  retained and candidate IDs. Co-located durable children mark their own roots
  and metadata, and the owning composite sweeps once over the combined marks,
  preserving its index and manifest. Sweep those children through the owning
  composite. The coordinator rejects duplicate Konserve stores among independent
  owners it can identify.

The registry's observation window and the backend's physical cutoff are
independent. Git uses its native prune policy unless `:grace-period-ms` is
supplied, which also sets the adapter's reflog expiry horizon. Datahike defaults
to an epoch `:remove-before` to preserve history and applies its native writer's
age floor. For durable Konserve sweeps, `:remove-before` takes precedence over an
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
   This protects references that arrived during planning. Invoke the adapter
   only if targets remain. The second argument to `p/gc-sweep!` is the set of
   additional IDs to **retain**. `:candidate-ids` separately bounds explicit
   snapshot removal. An adapter must reject before deletion if it cannot mark a
   retained snapshot. A native collector may also reclaim unrelated garbage.
3. Wait for the adapter to finish before deregistering anything. While its sweep
   runs, the same registry admits registrations and holds for already marked
   snapshots and other systems. It rejects a new reference to an unmarked
   snapshot of that system with `:yggdrasil.registry/sweep-in-progress` in
   `ex-data`. Retry after the sweep only while you still have a valid snapshot.
   Registry-node GC briefly excludes admissions to the registry's own storage.
4. Retire live observations only for snapshot IDs whose physical deletion the
   adapter confirms. A delayed failure is recorded for that system and the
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

## Reading the reports

| Coordinated result | Meaning |
| --- | --- |
| `:swept` | Live registry entries retired in this pass. Several branch observations can name one deleted snapshot. |
| `:snapshots-deleted` | Confirmed candidate IDs deleted, counted once per system. Includes snapshots whose observations were already deregistered. |
| `:errors` | Map from system ID to error for failed system sweeps. Inspect it even when the overall computation completes successfully. |
| `:freed-nodes-swept` | Keys reclaimed from the registry's own store. A failed registry-node collection also yields zero here. |

A coordinated dry run also returns `:reachable`, `:candidates` (live), and
`:released-candidates` (tombstoned), with empty sweep results and zero deletion
counts. `gc/gc-report` provides a read-only summary of live candidates grouped by
system. Planning or registry flush failures can fail the overall computation.

`gc/gc-system!` returns the adapter's report. Durable CRDTs report deleted storage
keys. Composites collect per-child reports and include `:deleted` for a shared
store sweep. In coordinated mode a composite confirms a candidate ID when a
child reports deletion of a snapshot needed to reopen that composite snapshot.

## Adapter behavior

| Adapter | Retention and reporting |
| --- | --- |
| Git | Temporarily anchors retained commits with native refs during `git gc`. Checks which candidate commits existed before GC and are missing afterward. `:pruned-loose` measures the change in loose-object count, which also reflects packing. |
| Dolt | Temporarily tags retained commits during native GC and checks candidate commit presence before and after. |
| Datahike | Pins retained commit records and their indexes through native GC. `:reclaimed` counts storage keys. Only returned addresses matching candidate snapshot IDs confirm deletion. |
| Geschichte | Resolves retained logical commits to Datahike checkpoints and pins those checkpoints. History-preserving GC uses an epoch cutoff and refuses any other `:remove-before` with `:geschichte/unsafe-gc-cutoff`. `:reclaimed` counts completed key reclamation. It reports no logical commit deletions. |
| Btrfs, OverlayFS, Podman, ZFS | Remove named candidates outside native and external roots and report removed IDs. Single-system GC supplies no candidates by default. Btrfs also has independent commit-time pruning, which you can disable with `:max-snapshots 0` if you want coordinated retention. |
| IPFS | Runs repository GC after checking recursive native pins for retained and live commit CIDs, their parents, and payload roots. Parent and payload CIDs in commit records are strings and require their own pins. The adapter leaves pin ownership to callers and reports eligible CIDs observed in GC removal output. |
| Iceberg, lakeFS | Expiration is service-managed. The adapters report zero local snapshot deletions. |

Git refs, Dolt tags, and Datahike pins acquired for a sweep are released during
normal cleanup. Interrupted processes can leave them behind for reconciliation.
