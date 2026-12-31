# Adapter audit and integration plan

Baseline for [exact versions](WORLD_VERSIONS.md) at Yggdrasil `eedde99`.
This is a source audit. The table describes work required for admission.
No row certifies a backend or promises publication. Existing historical
overlays remain a separate facility.

## Implemented since the baseline

Use the ordinary adapter constructor followed by
`yggdrasil.protocols/with-checkpoints`. No extension namespace is required.
The table below this one keeps the baseline observations and remaining tests.

| Adapter | Scope tested | Conditions |
|---|---|---|
| Git | JVM. Full commit IDs, object reads with `{:dir :commit}`, detached worktree for each write, independent refs for holds | Complete local repository. Disable automatic and external pruning, GC and maintenance. Reserve the private ref namespace and worktree directory exclusively. Use the same directory on reopen. |
| Datahike | JVM. Physical commit UUIDs, immutable DB read and private connection for writes | Tested with 0.8.2080 and 0.8.2083. In-process writer and GC, commit graph enabled, no history cutoff. Older releases without the writer barrier refuse admission. |
| Geschichte | JVM. Whole Datahike database including staged and dirty files, same identity and handles as Datahike | Tested with Geschichte 0.1.107. Same restrictions as Datahike. |
| GSet, TwoPSet, ORSet, ORMap | JVM. Immutable DAG commits, reader values and private writer atoms. Tested on memory and local file stores with shared and standalone collection. | `{:exclusive? true}` and committed canonical head. See [storage and behavior restrictions](WORLD_VERSIONS.md#local-durable-checkpoint-contract). Canonical history is retained permanently. |
| Managed GSet | JVM. Dedicated local file store, private GSet writer atoms and conditional publication | Explicit [managed factory and recovery contract](WORLD_VERSIONS.md#managed-gset-publication). Requires Konserve 0.9.428 and an exclusive host. |
| Managed TwoPSet | JVM. Dedicated local file store with two permanent grow-only halves | [Managed TwoPSet contract](WORLD_VERSIONS.md#managed-twopset-publication). Same storage restrictions as managed GSet. |
| Managed ORSet and plain ORMap | JVM. Dedicated local file store with observed removal and default UUID tags | [Managed observed-remove contract](WORLD_VERSIONS.md#managed-observed-remove-stores). Same storage restrictions as managed GSet. |
| ConflictFreeSystem | JVM and CLJS. Persistent values with synchronous callbacks. Shared JVM laws exercise an LWW register | Explicit `{:ephemeral true}`. Each opening creates an independent fixed base and process-local history. Use immutable payloads and pure joins. No restart recovery. |

Datahike stores all branch names in a single registry. The JVM checkpoint
adapter serializes private branch creation and deletion per physical store,
including across Datahike and Geschichte handles on different branches.
Private transactions, callbacks, reads and work on other stores remain
concurrent. Hosts creating native pins can share this lock with
`yggdrasil.adapters.datahike.versions/with-branch-registry!`. Pass the
open connection and a synchronous function that only checks and changes
branches in that store. Acquire any host grant first. Direct calls that
skip this lock and writers in other JVMs can still exhaust Datahike's
registry retries. The lock does not coordinate collection.

The `:guarded-writer` alias selects released Datahike 0.8.2083 for conditional publication to configured
Datahike and physical Geschichte systems with revision fencing. Released
0.8.2080 supports private completion only. Run the publication oracle
with `clojure -M:test:world-versions:guarded-writer:oracle -d test -d formal/test -n yggdrasil.checkpoint-oracle-test -n yggdrasil.adapters.datahike-versions-test -n yggdrasil.adapters.datahike-publication-test`.

Run the payload laws and adapter tests from the repository root.

```sh
clojure -M:test:world-versions:oracle -d test -d formal/test \
  -n yggdrasil.checkpoint-oracle-test -n yggdrasil.checkpoint-test \
  -n yggdrasil.convergent.branch-source-test -n yggdrasil.version-contract-test \
  -n yggdrasil.adapters.git-versions-test -n yggdrasil.adapters.datahike-versions-test \
  -n yggdrasil.convergent.checkpoints-test -n yggdrasil.convergent.versions-test -n yggdrasil.convergent.overlay-isolation-test
```

The [JVM fixture catalog](../test-support/src/yggdrasil/test_support/checkpoints.clj)
is a test-only project. Consumers pin the same Git revision with
`:deps/root "test-support"` and supply Yggdrasil and the optional backend
dependencies themselves. Pass `:legacy`, `:private` or `:guarded` to
`yggdrasil.test-support.checkpoints/exercise`. Its callback gets a fresh
native system, checkpoint options, native read and edit functions, and the
expected capability. Close all holders before the callback returns.
The profile specifies expected results independently of the loaded writer.

The alias selects a matched dependency set and requires all eight fixtures.
With `:test` alone the older Datahike pin exercises refusal. The Git
fixture here is an ordinary checkout and remains private-only. The
installation oracle separately exercises exclusive bare Git publication.
Restart recovery of approvals
remains with the host. Unlisted adapters have no checkpoint admission yet.

## Git checkpoint scope

Use a normal checkout for private work at its **committed** branch head.
A private writer gets a detached worktree. Staged changes, unstaged edits
and untracked files stay in the caller's checkout. To include them in a
fork, first prepare and commit the intended tree on a separate branch.
Publication is disabled by default, including on bare repositories.

### Opt in on a dedicated bare repository

Use this only when the host can guarantee exclusive control of the entire
repository through recovery. An existing branch must directly name a commit.

```clojure
(require '[yggdrasil.adapters.git :as git] '[yggdrasil.protocols :as p])

(def repo (git/create "/srv/managed.git" {:initial-branch "main"}))
(def managed (p/with-checkpoints repo {:publication :exclusive-bare}))
(p/supports-conditional-publication? managed)  ; true
```

The Spindel provider accepts the same options on the raw `repo`. The
ordinary Git adapter retains its usual checkout semantics. Use checkpoint
operations exclusively on the managed repository.

**Host obligations.** Enforce append-only branch history. All changes to
the designated branch go through conditional publication. Exclude direct
ref writes, resets, deletion, name reuse, symbolic changes and branch
checkouts for the lifetime of the repository, including restart. Restrict
private writers to their detached worktrees and trusted Git settings.
Prevent configuration changes, hooks that mutate refs, repository
replacement, external pruning, GC and maintenance. Reserve private refs
and worktree paths for this adapter. Preserve every required object.
The option asserts these obligations. It does not install a lock or
change Git configuration.

**Provider checks.** Admission, publication and recovery check for a bare
repository, detached worktrees only, a direct canonical commit, and no
shallow, partial, alternate, grafted or replacement history. The adapter
walks the complete candidate history with `rev-list --objects` to check
object availability, including merge parents. This costs a traversal on
publication and recovery, outside ordinary private reads and writes. It
does not verify every stored byte or cover submodule contents.

Use a private root at the reviewed commit and hold it through the decision.
`(p/publish! managed expected prepared)` requires full commit IDs and a
descendant of the exact expected head. A no-op at that head is allowed.
A definite mismatch throws `::p/stale-head`. The host journals approval,
the two protected IDs and roots before dispatch. Following an uncertain
outcome, wait until the previous operation cannot still change the ref.
Reopen the same repository, branch and worktree directory. Inspect
`(p/includes-checkpoint? managed (p/checkpoint-id managed) prepared)`
before releasing any holds. Inclusion establishes reachability only.
No automatic retry or rollback is safe.

### Evidence for the restrictions

The [native probes](../test/yggdrasil/adapters/git_versions_test.clj)
exercise a disposable bare repository. The adapter opens it, writes in
detached worktrees and reopens protected commits after a ref move. A
native `git update-ref --no-deref <ref> <new> <old>` compares the exact old
object ID under the ref lock. Only one of two competing moves from the
same base succeeds. A raw update also accepts a rewind. Check ancestry
separately using immutable commits and treat incomplete history as an error.

Three counterexamples explain why the host restrictions matter.

* An outside writer can recreate a branch at the same ID. The old
  comparison still succeeds.
* On Git 2.53 the update can replace a symbolic branch whose target has
  the expected ID. The adapter refuses a symbolic head when observed.
  A prior read cannot prevent a later substitution.
* A bare repository permits linked worktrees. Fast-forwarding the checked
  out ref leaves the old index and files under a new HEAD.

Inspecting the repository at registration cannot enforce any of these
lifetime obligations.

## Native adapters

Paths below are under `src/yggdrasil/adapters/`. Each row needs the shared
laws plus the indicated backend test.

| Adapter | Constraint at baseline | Implementation and decisive test |
|---|---|---|
| Datahike | `datahike.cljc` returns strings but branch creation needs native UUIDs. A pin may preserve only a tip. | Round-trip IDs, drain the writer, close the private connection and preserve the commit graph. Test concurrent GC and delete/reopen. Require atomic expected-head support in the writer before publication. |
| Geschichte | `geschichte.cljc` exposes logical history. Checkout changes workspace state. | Use the complete physical Datahike version for workspaces. Distinguish the logical commit API. Test staged and dirty files, concurrent parent edits and restart. |
| Git | `git.clj` creates worktrees eagerly, can echo a revision as a view and relies on checkouts for some roots. | Retain a full commit with a ref. Use temporary worktrees only for writes. Verify modes, clean index and actual files, complete objects, ancestry and crash debris. Exclude pruning. Test guarded ref publication and checkout repair independently. |
| ZFS | `zfs.clj` can select a snapshot suffix on the current dataset. Clones depend on origins. | Resolve dataset and immutable identity. Hold snapshots and clone lazily. Test same suffix on two datasets and dependency-ordered release. |
| Btrfs | `btrfs.clj` can substitute live data, copy all history and prune after 50 snapshots. | Require recorded subvolume, share retained read-only bases, fence pruning and check removal. Reopen the oldest retained state after 51 commits. |
| OverlayFS | `overlayfs.clj` copies uppers, may substitute an empty directory, and assumes a stable lower. | Retain immutable lower identity plus deltas. Test mutable lower refusal, whiteouts, opaque directories and duplicate names. |
| Podman | `podman.clj` scopes tags by branch and starts containers before durable listing. | Use immutable image IDs, owned tags and lazy containers. Kill during creation, reconcile labels and check native deletion. |
| Dolt | `dolt.clj` shares checkout across CLI calls. | Use revision-bound readers and independent writer sessions. Interleave two writers at the command boundary. |
| LakeFS | `lakefs.clj` returns an unchecked ID, suppresses read errors and bounds history. | Validate commits, paginate, require service retention. Test a history over 1000 entries and separate unavailable data from I/O failure. |
| IPFS | `ipfs.clj` publishes names for private work and has string references outside recursive pin traversal. | Pin all needed commits and payloads behind an atomic local ownership catalog. Collect and reopen the grandparent without IPNS publication. |
| Iceberg | `iceberg.clj` can fall back to main and constructs empty manifests. | Require branch-aware reader, real file manifests, catalog preconditions and expiration exclusion. Read real rows after independent writes. |

## Convergent and composed systems

| Family | Required changes and tests |
|---|---|
| In-memory GSet, TwoPSet, ORSet, ORMap and LWW register | Carry persistent values directly where possible. A current-state hash alone cannot reopen history. Prove isolation of old values without storage calls. |
| Durable GSet | Bind the exact root and its matching commit tip. Test branch from an old root after independent advancement. |
| Durable TwoPSet, ORSet and ORMap | Preserve both halves, including tombstones, with a matching DAG tip. A snapshot cannot be interpreted as an absent branch. Kill between head and branch registry updates, collect, then verify merge semantics. |
| CDVCS | Bind graph, state and heads in one durable manifest. Test interrupted flush and restoration. Branch and checkout stubs cannot admit writes. |
| Composite | Prefer distinct world entries for independent stores. Require a single atomic manifest to claim one version across components. Inject failure on a later child and check earlier acquisitions, holds and cleanup. |

## External repositories

| Adapter and revision inspected | Required changes and tests |
|---|---|
| Proximum `37c2a8e` | Preserve source version while creating a private ref. Close mmap views and reconcile separate inventory and file changes after a crash. |
| Scriptum `02fb89d` | Use Konserve snapshot manifests instead of branching at today's writer. Test closed writers after restart. Migrate the legacy GC deletion list before enabling coordinated sweeps. |
| Stratum `2b1037f` | Resolve index and dataset generation IDs separately from branch names. Make ref inventory atomic. Race create/delete, reopen and reject missing sources. |
| konserve-lmdb ZFS `e720cb4` | Persist physical snapshot before publishing its identity. Resolve exact dataset and tag. Migrate deletion-list GC before enabling coordinated sweeps. |

## Order of integration

1. **Yggdrasil.** Correct baseline historical selection and protect mixed-version
   GC dispatch. Establish exact read and retain laws before private writes.
   Begin with Git and Datahike including the Geschichte physical workspace.
   Run storage tests independently of Spindel. Keep the remaining adapters on
   the same test matrix. No fallback for an unsupported backend.
2. **Spindel.** Reuse the isolated engine fix and world model from #528.
   Consume the Yggdrasil capability, remove backend code from Spindel and
   replay the holder tests. Audit recovery by ownership, including name
   collisions. Exercise JVM and asynchronous completion separately. Prove
   protection through handover and compare recorded traces with the model.
3. **Publication.** Implement retained changes and atomic adoption into a fork.
   Test stale approvals and closing the source during adoption. Add canonical
   publication only for adapters with exact comparison and outcome recovery.
   Datahike 0.8.2080 fast-forward alone accepts an intervening ancestor.
4. **dvergr and simmis.** Before removing the old integration, migrate room
   registrations, grants, reviewed subsets and durable fork rows. Reconcile
   approvals and partial publication before boot cleanup. Test an intervening
   room commit, dirty files, an unrelated conflicting store and wallet release.
   No force across stores. Preserve review inputs after the source closes.
5. **Foerster.** Exercise inference on the same store API. Verify first-read
   cut, sibling isolation, cancellation, resampling, savepoints and a one-thread
   executor. Count storage calls on untouched forks. Compare against #528 on
   the same disk-backed workload before changing retention strategy. Pin
   released dependencies only after downstream checks pass.

## Downstream landing checklist

The local Spindel integration on top of #528 exercises shared registrations,
frozen reviews, independently retained subsets and conditional landing into a
fork. It also tests ordered publication of retained reviews on guarded
writers, including a partial result and an unknown acknowledgment. The
host owns durable decisions, exclusion for unchanged guards and recovery.
The dvergr development alias exercises selective in-fork room review.
Its host API is JVM-only. The Foerster integration exercises the same
Datahike-backed inference tests through a development alias. Neither change
requires upgrading a downstream release to test it.

At dvergr `82228d8c`, Spindel 0.2.236 and Yggdrasil 0.4.65 still serve the
previous API. A dependency bump alone would remove
`org.replikativ.spindel.yggdrasil` from active callers. Migrate these
boundaries explicitly before switching the application.

| dvergr path under `src/dvergr/` | Required behavior and test |
|---|---|
| `substrate/systems.clj`, `substrate/geschichte.clj` | Register a physical store once. Preserve grants, sid, metadata and workspace bases independently of the native handle. Fork a dirty workspace, change the parent and read the inherited bytes. |
| `agent/checkpoint.clj`, `agent/evaluation.clj`, `runtime/preparation.clj` | Keep the exact version map protected through the last evaluation and checkpoint reader. Release after a cancelled reader physically exits. |
| `discourse.clj`, `rooms/forks.clj` | Bind approval to a frozen subset plus read dependencies. Prepare each conflict privately, inspect the actual resulting version and require fresh approval. A choice in one store must never force a second store through a stale guard. Cover the existing force paths in both namespaces. |
| `substrate/kontor_book.clj` | Preserve claim checks and replay semantics. A competing claim must stop publication and repeated recovery must settle the wallet once. |
| `system/forks.clj`, `system/rooms.clj` | Persist the approval, protected roots, order and per-store outcome before discarding the source. Restart after each publication boundary and recover unknown outcomes before any cleanup. |

For a concrete release test, approve the code and room database at A. Let an
unrelated writer advance the database to B, an ancestor of the prepared C.
Publishing C against A must fail at B, even after a successful publication of
the code. Report that precise partial result across restart and keep the
unpublished database review available. A writer-side atomic expected-head
operation is a prerequisite for this test. Datahike's writer barrier is
sufficient for private completion only.

## Optional Git process-death check

Run `bash integration/spindel-git/run.sh` on the JVM with Git and the
Clojure CLI. The isolated dependency file uses this checkout and Spindel
0.3.244. The script creates a disposable bare repository for each case
and halts its own writer JVM before or just after the canonical ref
update. A new JVM reads the saved approval, verifies pending or included
status and the exact head, protects the payload before removing old holds,
then closes everything. This tests process interruption. Power loss and
host journal durability need separate qualification.

## Managed set checks

Run the optional file tests with the released Konserve profile. They replay
the installation model, the shared private writer contract, damage injection
and competing publishers.

```sh
clojure -M:test:world-versions:oracle:managed-gset -d integration/managed-gset \
  -n yggdrasil.convergent.managed-gset-test \
  -n yggdrasil.convergent.managed-twopset-test \
  -n yggdrasil.convergent.managed-observed-test
```

Run `bash integration/spindel-gset/run.sh gset` to check restart with
Spindel 0.3.244. Repeat with `twopset`, `orset` and `ormap` as the final
argument. The harness terminates a disposable JVM on each side of the
canonical directory update. A new JVM recovers the plan, verifies the
exact head and pending or included outcome, transfers protection, removes
the old session and checks both values after collection.
