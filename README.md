# Yggdrasil

[![CircleCI](https://circleci.com/gh/replikativ/yggdrasil.svg?style=shield)](https://circleci.com/gh/replikativ/yggdrasil)
[![Clojars](https://img.shields.io/clojars/v/org.replikativ/yggdrasil.svg)](https://clojars.org/org.replikativ/yggdrasil)
[![Slack](https://img.shields.io/badge/slack-join_chat-brightgreen.svg)](https://clojurians.slack.com/archives/CB7GJAN0L)

> *In Norse mythology, [Yggdrasil](https://en.wikipedia.org/wiki/Yggdrasil) is the immense World Tree whose branches extend into the heavens and whose roots reach into disparate realms, connecting diverse worlds into a unified cosmos.*

Unified copy-on-write memory model protocols for heterogeneous storage systems.

Yggdrasil defines a layered protocol stack that abstracts over Git, ZFS, Btrfs, OverlayFS, Podman, IPFS, Iceberg, Datahike, LakeFS, Dolt, [Proximum](https://github.com/replikativ/proximum), and [Scriptum](https://github.com/replikativ/scriptum), enabling cross-system composition with causal consistency guarantees.

## Motivation

Modern applications compose multiple storage systems — a Git repo for code, a database for structured data, a filesystem for artifacts, object storage for datasets. Each has its own versioning model (or none at all). When an agent or pipeline modifies several of these systems together, there is no unified way to snapshot, branch, or roll back across all of them atomically.

Yggdrasil solves this by defining a common protocol stack over copy-on-write storage. Every adapter — whether it wraps Git commits, ZFS snapshots, Datahike transactions, or IPFS CIDs — speaks the same `branch!` / `commit!` / `merge!` vocabulary. A workspace coordinates them with a shared Hybrid Logical Clock (HLC), so you can query the consistent state of *all* systems at any point in time.

## Quick Start

A typical workflow: fork isolated branches across a Git repo and a Datahike database, do work, commit, merge back, and clean up.

```clojure
(require '[yggdrasil.protocols :as p])
(require '[yggdrasil.workspace :as ws])
(require '[yggdrasil.adapters.git :as git])
(require '[yggdrasil.adapters.datahike :as dh])

;; 1. Create a workspace with persistent registry
(def w (ws/create-workspace {:store-config {:backend :file
                                            :id #uuid "f47ac10b-58cc-4372-a567-0e02b2c3d479"
                                            :path "/var/lib/myapp/registry"}}))
(def git-sys (git/create "/path/to/repo" {:system-name "my-repo"}))
(def db-sys  (dh/create conn {:system-name "my-db"}))
(ws/manage! w git-sys)
(ws/manage! w db-sys)

;; 2. Fork — branch both systems for isolated work
(def child-git (-> git-sys (p/branch! :agent-42) (p/checkout :agent-42)))
(def child-db  (-> db-sys  (p/branch! :agent-42) (p/checkout :agent-42)))

;; 3. Work — write via adapter APIs or filesystem paths
(spit (str (p/working-path child-git) "/result.edn") data)

;; 4. Commit — coordinated across systems with a shared HLC
(ws/coordinated-commit! w
  {"my-repo" (fn [sys] (p/snapshot-id (p/commit! sys "Agent work")))
   "my-db"   (fn [sys] (p/snapshot-id sys))})

;; 5. Merge back to main
(def git-sys (-> git-sys (p/checkout :main) (p/merge! :agent-42)))

;; 6. Query the world at any wall-clock time
(let [world (ws/as-of-time w (.getTime some-date))]
  (let [db (p/as-of (ws/get-system w "my-db")
                     (:snapshot-id (get world ["my-db" "main"])))]
    (d/q '[:find ?e ?v :where [?e :attr ?v]] db)))

;; 7. Clean up
(p/delete-branch! git-sys :agent-42)
(ws/close! w)
```

To reclaim storage before closing the workspace, see [Garbage Collection](#garbage-collection).

## Installation

Add to your dependencies: [![Clojars](https://img.shields.io/clojars/v/org.replikativ/yggdrasil.svg)](https://clojars.org/org.replikativ/yggdrasil)

> **Note:** A Python binding (`py/`) exists with protocol definitions and types, but it has not been updated since the initial release and is missing newer protocols (GarbageCollectable, Addressable, Committable) and coordination features (workspace, registry, composite). Use it as a reference, not a production dependency.

## Public API

These are the supported namespaces. **Everything else under `yggdrasil.*` is implementation detail and may change between releases** (marked `^:no-doc`): the storage/serialization plumbing (`storage`, `fressian`, `kbridge`, `fn-registry`, `macros`) and the durable backing (`convergent.durable`, `convergent.overlay`, `convergent.cdvcs.commit`, `convergent.dag`).

**Core**
- `yggdrasil.protocols` — the CoW memory-model protocols every system implements (Snapshotable, Branchable, Graphable, Mergeable, Overlayable, Watchable, GarbageCollectable, …).
- `yggdrasil.types` — shared value types: `SnapshotRef`, `HLC`, `Conflict`, `RegistryEntry`, + HLC helpers.
- `yggdrasil.convergent` — the conflict-free convergent merge law (`join`): symmetric, no-ancestor CRDT merge of peer replicas.

**Convergent (CRDT) catalog** — each a durable yggdrasil system
- `yggdrasil.convergent.gset` (`gset`) · `…orset` (`orset`) · `…twopset` (`twopset`) · `…ormap` (`ormap`/`merging-ormap`) · `…lwwr` (`lwwr`) · `…cdvcs` (`cdvcs`)
- `yggdrasil.convergent.system` — build your own CRDT-as-system (`conflict-free-system`).

> [!WARNING]
> **Experimental — the durable convergent CRDT layer is not yet stable.** Its **on-disk
> storage format** (per-branch head cells, commit lineage, node fusion) is actively evolving
> and may change between releases **without a migration path** while we stabilize durable
> branchability. Pin an exact version and expect to rebuild stores until this settles. The
> in-memory value/`join` semantics are stable; the **durability + branchability substrate is
> the moving part**.

**Composition & orchestration**
- `yggdrasil.composite` — pullback of N sub-systems as one logical system (`composite`/`pullback`).
- `yggdrasil.compose` — mechanical multi-system commit/discard helpers.
- `yggdrasil.workspace` — HLC-coordinated multi-system workspace + ref management.
- `yggdrasil.registry` — cross-system snapshot registry (a durable 2P-Set lens).
- `yggdrasil.gc` — coordinated and single-system [storage garbage collection](docs/STORAGE_GC.md).
- `yggdrasil.migrate` — on-disk store migration between yggdrasil versions.

**Adapters** (pick a backend; call its `create` / `init!`)
- `yggdrasil.adapters.{datahike, git, dolt, lakefs, iceberg, ipfs, btrfs, zfs, overlayfs, podman}`

**Extension points** (for new backends)
- `yggdrasil.protocols` + `yggdrasil.hooks` — implement the protocols + commit hooks.
- `yggdrasil.compliance` — run the protocol conformance suite against your adapter (`run-compliance-tests`).
- Advanced cross-platform adapters also use `yggdrasil.macros/async+sync` and the `yggdrasil.convergent.system` toolkit (documented here in prose rather than the generated API index).

## Protocol Layers

| Layer | Protocol | Purpose |
|-------|----------|---------|
| 0 | `SystemIdentity` | System identification and capability advertisement |
| 1 | `Snapshotable` | Point-in-time immutable snapshots |
| 2 | `Branchable` | Named mutable references (branches) |
| 3 | `Graphable` | DAG traversal, history, ancestry |
| 4 | `Mergeable` | Three-way merge, conflict detection |
| 5 | `Overlayable` | Live forks with observation modes |
| 6 | `Watchable` | State change observation (polling) |
| 7 | `GarbageCollectable` | Coordinated cross-system GC (optional) |
| - | `Addressable` | Filesystem working path (optional) |
| - | `Committable` | Explicit commit operations (optional) |

### Snapshotable

```clojure
(require '[yggdrasil.protocols :as p])

(p/snapshot-id sys)          ; => "abc123" (current snapshot ID)
(p/parent-ids sys)           ; => #{"parent-id"}
(p/as-of sys "abc123")       ; => read-only view at that snapshot
(p/snapshot-meta sys "abc123") ; => {:timestamp ..., :message ..., ...}
```

### Branchable

```clojure
(p/branches sys)             ; => #{:main :feature}
(p/current-branch sys)       ; => :main
(p/branch! sys :feature)     ; create branch from current HEAD
(p/branch! sys :fix "abc123") ; create branch from specific snapshot
(p/checkout sys :feature)    ; switch to branch
(p/delete-branch! sys :feature)
```

### Graphable

```clojure
(p/history sys)              ; => ["newest" "older" ...]
(p/history sys {:limit 5})   ; => last 5 commits
(p/ancestors sys "abc123")   ; => all ancestor IDs
(p/ancestor? sys "a" "b")   ; => true if a is ancestor of b
(p/common-ancestor sys "a" "b") ; => merge-base ID
(p/commit-graph sys)         ; => {:nodes {...} :branches {...} :roots #{...}}
```

### Mergeable

```clojure
(p/merge! sys :feature)                    ; merge branch
(p/merge! sys :feature {:message "Merge"}) ; with message
(p/conflicts sys "a" "b")                  ; => [] or [{:path ...}]
(p/diff sys "a" "b")                       ; => delta between snapshots
```

### Watchable

```clojure
(let [watch-id (p/watch! sys (fn [event]
                               ;; Commit events identify the exact DAG edge;
                               ;; duplicate delivery is allowed.
                               (println (:snapshot-id event)
                                        (:parent-ids event)
                                        (:ref event)))
                             {:poll-interval-ms 500})]
  ;; ... later ...
  (p/unwatch! sys watch-id))
```

### Addressable

```clojure
(require '[yggdrasil.protocols :as p])

(p/working-path sys)  ; => "/path/to/repo-worktrees/feature"
```

### Committable

```clojure
(p/commit! sys)                              ; commit with no message
(p/commit! sys "Add feature X")              ; with message
(p/commit! sys "IPFS snapshot" {:root "Qm…"}) ; adapter-specific opts
```

## Adapters

### Capabilities Matrix

| Adapter | Snapshot | Branch | Graph | Merge | Overlay | Watch | GC | Addressable | Committable |
|---------|----------|--------|-------|-------|---------|-------|----|-------------|-------------|
| Git | commits | branches (worktrees) | full DAG | 3-way | worktree fork | poll | yes | yes | yes |
| ZFS | snapshots | clones | linear | - | - | poll | yes | yes | yes |
| Btrfs | ro snapshots | subvolumes | full DAG | file-level | - | poll | yes | yes | yes |
| IPFS | commit CIDs | IPNS names | full DAG | manual | - | poll | yes | - | yes |
| Iceberg | snapshots | branches | full DAG | manual | - | poll | service-managed | - | yes |
| Datahike | commit-id | branch! | full DAG | merge! | branch fork | via hooks¹ | yes | - | - |
| Geschichte | logical commits | logical refs | full DAG | 3-way | Datahike workspace | - | yes | - | yes |
| Scriptum | generations | COW dirs | full DAG | add-only | - | - | yes | yes | yes |
| OverlayFS | upper dir archives | overlay dirs | full DAG | file-level | - | poll | yes | yes | yes |
| Podman | image layers | containers | full DAG | diff+apply | - | poll | yes | - | yes |
| LakeFS | commits | branches | full DAG | 3-way | - | poll | service-managed | - | yes |
| Dolt | commits | branches | full DAG | 3-way | - | poll | yes | yes | yes |
| **Composite** | composite UUID | intersection | composite DAG | per-system | - | - | coordinated across children | - | delegates |

¹ Datahike does not implement the `Watchable` protocol; commit notification is delivered through `yggdrasil.hooks/install-commit-hook!` (`d/listen` under the hood), a separate mechanism from the `Watchable` capability.

### Git Adapter

Uses **git worktrees** for concurrent branch access. Each branch gets its own working directory and index, enabling safe parallel operations across branches.

```clojure
(require '[yggdrasil.adapters.git :as git])

;; Initialize new repo
(def sys (git/init! "/path/to/repo" {:system-name "my-repo"}))

;; Or open existing repo
(def sys (git/create "/path/to/existing" {:system-name "my-repo"}))
```

**Architecture:**
- Main branch lives at `repo-path`
- Other branches live at `<repo-path>-worktrees/<branch-name>`
- Per-branch `ReentrantLock` serializes concurrent writes to the same branch
- Observer mode: poll function detects external `git checkout`, commits, and branch operations

### IPFS Adapter

P2P version control with content-addressed commits on IPFS. Uses IPNS for branch management and decentralized propagation.

```clojure
(require '[yggdrasil.adapters.ipfs :as ipfs])

;; Initialize system
(def sys (ipfs/init! {:system-name "dbpedia"}))

;; User adds data to IPFS
(shell "ipfs add -r dbpedia-jan/")  ; => QmXxx...

;; Yggdrasil tracks version
(p/commit! sys "DBpedia January 2024" {:root "QmXxx..."})

;; Branch and merge
(p/branch! sys :experimental)
(p/checkout sys :experimental)
(p/commit! sys "Experimental data" {:root "QmYyy..."})
(p/checkout sys :main)
(p/merge! sys :experimental {:root "QmMerged..." :message "Merge experimental"})

;; Cleanup
(ipfs/destroy! sys {:delete-state? true :delete-keys? false})
```

**Architecture:**
- Commits stored as DAG-JSON in IPFS (content-addressed)
- Branches are IPNS names (mutable pointers to commit CIDs)
- State file tracks branch metadata and cached CIDs
- IPNS publish: ~60s with `--allow-offline` (2-5 min for full DHT propagation)
- User manages data (Yggdrasil tracks versions only)
- Manual merge: user provides merged data root CID

**Requirements:** Running IPFS daemon (`ipfs daemon`)

Before repository GC, ensure that live and retained commit CIDs, their parent
commits, and their payload roots have recursive native pins. See [adapter GC behavior](docs/STORAGE_GC.md#adapter-behavior).

**Use cases:**
- Monthly dataset releases (DBpedia, Wikidata)
- Reproducible data science (content-addressed training data)
- Decentralized build artifacts

### Iceberg Adapter

Git-like version control for data lakes on object storage (S3, HDFS, etc.). Tracks table metadata and snapshots without moving data.

```clojure
(require '[yggdrasil.adapters.iceberg :as ice])

;; Initialize a new table (catalog namespace + table) against a REST catalog +
;; S3/MinIO; creates the first yggdrasil snapshot.
(def sys (ice/init! "db" "my_table"
                    {:rest-endpoint "http://localhost:8181"
                     :s3-endpoint   "http://localhost:9000"
                     :system-name   "warehouse"}))
;; (use `ice/create` instead of `ice/init!` to track an EXISTING table)

;; Write data with your own query engine (Spark, PyIceberg, …) against db.my_table;
;; yggdrasil tracks the resulting snapshots.
(p/commit! sys "Initial data load")

;; Branch for experimental schema changes
(p/branch! sys :schema-v2)
(p/checkout sys :schema-v2)
;; ... modify the table via your engine ...
(p/commit! sys "Add new columns")

;; Merge schema changes back
(p/checkout sys :main)
(p/merge! sys :schema-v2 {:message "Merge schema v2"})

;; Cleanup
(ice/destroy! sys)
```

**Architecture:**
- Metadata stored in Iceberg's JSON manifests (object storage)
- Branches tracked via Iceberg's branch management
- Manual merge: user resolves data/schema conflicts before merge
- Full integration with Spark, Flink, Trino, etc.

**Requirements:** Apache Spark with Iceberg runtime JAR

**Use cases:**
- Multi-tenant data lake branching
- Schema evolution with rollback
- Time-travel queries and compliance

### ZFS Adapter

Maps ZFS concepts to yggdrasil: datasets=branches, snapshots=commits, clones=branch creation. No merge support (ZFS lacks three-way merge).

```clojure
(require '[yggdrasil.adapters.zfs :as zfs])

;; Initialize workspace
(def sys (zfs/init! "rpool" "yggdrasil/my-project"))

;; Cleanup
(zfs/destroy! sys)
```

**Architecture:**
- Datasets mounted under `/tmp/yggdrasil/<prefix>/<branch>`
- Cross-branch ancestry via ZFS `origin` property tracking
- Per-branch locking for concurrent safety

#### ZFS Setup (Linux)

ZFS on Linux requires sudo for mount operations. Minimal sudoers configuration:

```
# /etc/sudoers.d/yggdrasil
username ALL=(ALL) NOPASSWD: /usr/sbin/zfs
username ALL=(ALL) NOPASSWD: /bin/chmod 777 /tmp/yggdrasil/*
```

Create the parent dataset with delegation:

```bash
sudo zfs create rpool/yggdrasil
sudo zfs allow -u $USER create,destroy,mount,snapshot,clone,promote,rollback rpool/yggdrasil
```

Override the test pool via environment variable:

```bash
ZFS_TEST_POOL=rpool/yggdrasil clj -M:test
```

**Dynamic vars:**
- `zfs/*use-sudo*` - prefix commands with sudo (default: `true`)
- `zfs/*mount-base*` - mount point root (default: `"/tmp/yggdrasil"`)

### Btrfs Adapter

True COW filesystem branching using Btrfs subvolumes. Lower memory overhead than ZFS (~512MB vs 8GB+), in-kernel (no DKMS module), writable snapshots natively. Supports merge via file-level copy.

```clojure
(require '[yggdrasil.adapters.btrfs :as btrfs])

;; Initialize workspace (path must be on a Btrfs filesystem)
(def sys (btrfs/init! "/path/on/btrfs" {:system-name "my-workspace"}))

;; Write/read files
(btrfs/write-file! sys "hello" "world")
(btrfs/read-file sys "hello")  ; => "world"
(p/commit! sys "First commit")

;; Cleanup
(btrfs/destroy! sys)
```

**Architecture:**
- Each branch is a writable Btrfs subvolume under `<base>/branches/<name>`
- Commits are read-only snapshots (`-r` flag) under `<base>/snapshots/<branch>/<uuid>`
- Commit metadata in `.yggdrasil/commits.edn` (EDN, since Btrfs has no user properties)
- Independent commit-time snapshot pruning when count exceeds `*max-snapshots*`
  (default 50). To use coordinated retention, set `:max-snapshots 0` to disable
  commit-time pruning. See [storage garbage collection](docs/STORAGE_GC.md).
- Per-branch locking for concurrent safety

**Key constraints:**
- Keep active snapshot count under ~100 (Btrfs degrades above this)
- Never enable qgroups on the filesystem
- Best on a dedicated partition/loop device for agent workspaces

#### Btrfs Setup (Linux)

Btrfs subvolume operations work without sudo when the filesystem is mounted with `user_subvol_rm_allowed`. However, creating and mounting the test filesystem requires sudo:

```
# /etc/sudoers.d/yggdrasil-btrfs
username ALL=(ALL) NOPASSWD: /usr/sbin/mkfs.btrfs -f /tmp/btrfs-test.img
username ALL=(ALL) NOPASSWD: /usr/bin/mount
username ALL=(ALL) NOPASSWD: /usr/bin/umount /tmp/btrfs-test
username ALL=(ALL) NOPASSWD: /usr/bin/chmod 777 /tmp/btrfs-test
```

Create and mount the test filesystem:

```bash
truncate -s 256M /tmp/btrfs-test.img
sudo mkfs.btrfs -f /tmp/btrfs-test.img
mkdir -p /tmp/btrfs-test
sudo mount -o loop,user_subvol_rm_allowed /tmp/btrfs-test.img /tmp/btrfs-test
sudo chmod 777 /tmp/btrfs-test
```

Run tests (auto-detects btrfs mounts, or set path explicitly):

```bash
clj -M:test -n yggdrasil.adapters.btrfs-test
# Or explicitly:
BTRFS_TEST_PATH=/tmp/btrfs-test clj -M:test -n yggdrasil.adapters.btrfs-test
```

**Dynamic vars:**
- `btrfs/*use-sudo*` - prefix btrfs commands with sudo (default: `false`)
- `btrfs/*btrfs-binary*` - path to btrfs binary (default: `"btrfs"`)
- `btrfs/*max-snapshots*` - max snapshots per branch before pruning (default: `50`)

### OverlayFS + Bubblewrap Adapter

Lightweight COW filesystem branching with optional process isolation via bubblewrap. Each branch gets a separate "upper" directory overlaid on a shared read-only base.

```clojure
(require '[yggdrasil.adapters.overlayfs :as ofs])

;; Initialize workspace
(def sys (ofs/init! "/path/to/base" "/path/to/workspace"))

;; Write/read files (overlayfs semantics: upper overrides base)
(ofs/write-file! sys "entries/hello" "world")
(ofs/read-file sys "entries/hello")  ; => "world"
(p/commit! sys "First commit")

;; Execute commands in bubblewrap sandbox
(ofs/exec! sys ["ls" "/entries"])  ; network-isolated by default

;; Cleanup
(ofs/destroy! sys)
```

**Architecture:**
- Base directory is the shared read-only lower layer
- Each branch has `upper/` (writable), `work/` (overlayfs workdir), `snapshots/` (archived commits)
- `exec!` runs commands via bubblewrap with PID/network namespace isolation
- Sub-millisecond sandbox creation, zero memory overhead

### Podman Adapter

Container-based isolation using Podman (rootless, daemonless). Each branch is a running container with its own overlay filesystem layer.

```clojure
(require '[yggdrasil.adapters.podman :as pm])

;; Initialize (pulls base image, starts main container)
(def sys (pm/init! "/path/to/workspace" {:base-image "ubuntu:24.04"}))

;; Write/read files inside container
(pm/write-file! sys "entries/hello" "world")
(pm/read-file sys "entries/hello")  ; => "world"
(p/commit! sys "First commit")

;; Execute commands inside container
(pm/exec! sys "ls /entries")

;; Cleanup (stops containers, removes images)
(pm/destroy! sys)
```

**Architecture:**
- Each branch has a running container (named `ygg-<id>-<branch>`)
- Commits create new image layers via `podman commit`
- Branches fork from committed images
- Full process/network/filesystem isolation per branch
- Rootless operation (no daemon, no root required)

### Datahike Adapter

Wraps a Datahike connection, using its internal versioning system. Uses `d/listen` for native commit hooks (no polling needed).

```clojure
(require '[yggdrasil.adapters.datahike :as dh])

(def sys (dh/create conn {:system-name "my-db"}))
```

Requires Datahike on the classpath.

Storage GC defaults to an epoch cutoff to preserve history. The adapter pins
externally retained commits during native collection, which is still subject to
the writer's age floor. See [adapter GC behavior](docs/STORAGE_GC.md#adapter-behavior).

### Geschichte Adapter

Requires Geschichte and Datahike on the classpath. Logical Git refs and commits
live inside an isolated, structurally shared Datahike workspace branch.
The adapter requires Geschichte's checkpoint workspace API from commit
`c3c8239f048b30e4cb56dbadf5d078999aba2de3` ([Geschichte #21](https://github.com/replikativ/geschichte/pull/21))
or a release containing it. The test and Node aliases pin that public source
revision until the corresponding release is available.

```clojure
(require '[yggdrasil.adapters.geschichte :as geschichte]
         '[yggdrasil.protocols :as p])

(def sys (geschichte/create conn {:system-name "knowledge"}))

;; A logical Git commit: reconstruct its files/index in a private workspace.
(def historical (p/overlay-at sys logical-commit-id))

;; An exact physical checkpoint: includes dirty files, stage, refs, schema,
;; history and other repository attributes as captured at that Datahike commit.
(def exact
  (p/overlay-at-checkpoint
   sys {:version 1 :kind :datahike :commit datahike-commit-id
        :source {:store store-uuid :repository repository-uuid}}))

(geschichte/connection exact) ; private child connection
(p/discard! exact)            ; release only its owned resources
(p/discard! historical)
```

These origins are distinct. A logical commit overlay may retain other current
database state; it does not promise a complete historical database. A checkpoint
overlay starts a new physical branch directly from the exact stored Datahike
record, without resetting or reconnecting the parent. No file bodies are copied
up front. The new branch configuration is intentional; connections must preserve
the checkpoint's source identity, schema, transaction counters and immutable
secondary-generation addresses. Checkpoints with building secondary indices are
refused, because Datahike deliberately drops their unfinished generations when
branching. Missing or mismatched checkpoints never fall back to current state.

Repository checkpoint resolution, named branch allocation and connected-child
verification live in `geschichte.workspace`. The adapter delegates those steps
and retains its existing native acquisition/cleanup owner. It records allocation
ACK before connecting or verifying the child. Generic Yggdrasil dispatch checks
capabilities, execution mode and bounded portable descriptor data; each adapter
interprets its own descriptor fields. The Datahike/store/repository descriptor
above belongs to Geschichte and is not required of other Yggdrasil systems.

The closed descriptor is an identity assertion, not authorization or a GC lease.
The caller must retain the source checkpoint before construction and retain the
historical bytes for any promised execution/evidence lifetime. Keeping its UUID
after discarding a workspace does not by itself preserve that evidence.

`:checkpoint-overlay true` is a separate positive capability, accompanied by
`:checkpoint-overlay-modes` (`#{:sync}` on JVM, `#{:async}` on CLJS for this
adapter). Absent `:sync?` follows the platform default; an explicit unsupported
or non-boolean mode refuses before source IO or allocation. Use the guarded
`overlay-at-checkpoint` constructor rather than assuming every overlay adapter
understands `:checkpoint`. It cannot be combined with `:snapshot`. Failed native
allocation/connect acknowledgements retain the exact existing cleanup owner;
callers must not guess-delete or automatically replay uncertain construction.

For whole-plan preflight before allocating any child, use
`supports-checkpoint-validation?` followed by `validate-checkpoint-origin!`.
The support predicate checks only capabilities and the optional
`CheckpointOriginValidator` protocol. The validator reads and verifies the
source checkpoint and returns the original descriptor, directly on JVM or as
CPS on CLJS, without allocating a branch, connection, cleanup owner or GC lease.
Geschichte uses the same source checks for validation and construction, and
construction repeats them: successful preflight is not a promise that a later
unretained checkpoint will remain available. A capability advertisement without
the validator protocol cannot satisfy this preflight.

Child verification compares the constant number of primary index root addresses
(or shared immutable root identity for an in-memory store), plus source metadata
and secondary generations. It does not scan the whole database or read file
bodies to establish the copied root.

This fixes the **initial repository state**, not every input to a computation.
Attached/global code roots, network access and remote workers need their own
declared policies. The child remains writable. Merge still uses the checkpoint's
logical Git HEAD as its base, not its Datahike commit ID; inherited dirty changes
can enter a later child commit. Existing conflict handling and dirty-parent
refusal remain in force, and dirty changes made in the child refuse the merge.
A checkpoint is not a claim that only post-checkpoint edits will be published,
nor proof of which files an agent actually read.

`merge-down!` takes the overlay's commits. Changes made in the overlay and not
committed, staged or not, new untracked files included, refuse it with
`:type :geschichte/uncommitted-changes` and their `:paths`, also under `:force?`
and `:commit`; the parent is unchanged, and the overlay merges once they are
committed or undone. Two kinds of files do not refuse it and are not merged:
ignored untracked files, and files that were already uncommitted when the overlay
was created and have not been touched in it. The latter are the parent's, or those
of the checkpoint the overlay was created from. `discard!` drops uncommitted files.

Geschichte storage GC preserves logical history and accepts only the epoch as
`:remove-before`. It pins checkpoints for retained logical commits and reports
reclaimed storage keys. See [adapter GC behavior](docs/STORAGE_GC.md#adapter-behavior).

### LakeFS Adapter

Git-like versioning for object storage (S3, GCS, Azure). Each branch is a separate namespace in the object store with full merge support.

```clojure
(require '[yggdrasil.adapters.lakefs :as lfs])

;; Initialize new repository
(def sys (lfs/init! "my-repo" {:endpoint "http://localhost:8000"
                               :access-key "..."
                               :secret-key "..."
                               :storage-namespace "s3://bucket/prefix"}))

;; Write/read entries
(lfs/write-entry! sys "key" "value")
(lfs/read-entry sys "key")  ; => "value"
(p/commit! sys "First commit")

;; Cleanup
(lfs/destroy! sys)
```

**Requirements:** `lakectl` CLI and running LakeFS server.

**Dynamic vars:**
- `lakefs/*lakectl-binary*` - path to lakectl (default: `"lakectl"`)
- `lakefs/*lakectl-config*` - config file path (default: `nil`, uses `~/.lakectl.yaml`)

### Dolt Adapter

Git-like versioning for SQL databases. Each branch is a separate database state with full merge support via SQL semantics.

```clojure
(require '[yggdrasil.adapters.dolt :as dolt])

;; Initialize new repository (creates entries table)
(def sys (dolt/init! "/path/to/dolt-repo"))

;; Write/read entries via SQL
(dolt/write-entry! sys "key" "value")
(dolt/read-entry sys "key")  ; => "value"
(p/commit! sys "First commit")

;; Cleanup
(dolt/destroy! sys)
```

**Requirements:** `dolt` CLI installed.

**Dynamic vars:**
- `dolt/*dolt-binary*` - path to dolt (default: `"dolt"`)
- `dolt/*author*` - commit author (default: `"yggdrasil <yggdrasil@local>"`)

## Compliance Test Suite

The `yggdrasil.compliance` namespace provides protocol-agnostic tests for adapter implementations. Adapters provide a fixture map and the test suite validates correct behavior.

### Fixture Map

```clojure
{:create-system  (fn [] system)              ; create fresh system
 :mutate         (fn [sys] sys')             ; make observable change, return system
 :commit         (fn [sys msg] sys')         ; persist and return system
 :close!         (fn [sys] ...)              ; cleanup
 :write-entry    (fn [sys key value] sys')   ; write key-value, return system
 :read-entry     (fn [sys key] value-or-nil) ; read value
 :count-entries  (fn [sys] n)                ; count entries
 :delete-entry   (fn [sys key] sys')         ; delete key, return system (optional)
 :supports-concurrent? false}                ; optional, default true
```

### Running Tests

```clojure
(require '[yggdrasil.compliance :as compliance])

;; Run full suite
(compliance/run-compliance-tests fixture-map)

;; Or individual test groups
(compliance/test-system-identity fixture-map)
(compliance/test-snapshot-id-after-commit fixture-map)
(compliance/test-create-branch fixture-map)
(compliance/test-history fixture-map)
(compliance/test-merge fixture-map)
```

Tests automatically skip based on system capabilities (e.g., merge tests skip for ZFS).

## Types

### SnapshotRef

Universal reference to a point-in-time snapshot:

```clojure
(require '[yggdrasil.types :as t])

(t/->SnapshotRef "system-id" "snap-id" #{"parent"} (t/hlc-now) nil)
```

### HLC (Hybrid Logical Clock)

Each HLC has a `physical` (millis since epoch) and a `logical` counter. The physical component tracks `max(wall-clock, previous-physical)` — it never goes backward. When multiple events occur within the same millisecond, the logical counter increments to maintain strict ordering. This gives causal ordering without synchronized clocks across heterogeneous systems.

```clojure
(t/hlc-now)                        ; create from current time
(t/hlc-tick hlc)                   ; advance for local event
(t/hlc-receive local-hlc remote)   ; update on message receipt
(t/hlc-compare a b)                ; ordering comparison
(t/->HLC-ceil millis)              ; upper bound for wall-clock queries
```

### Capabilities

```clojure
(t/->Capabilities true true true false false true true true true)
;; snapshotable, branchable, graphable, mergeable, overlayable, watchable,
;; garbage-collectable, addressable, committable
```

## Convergent CRDTs

Yggdrasil ships a catalog of **conflict-free replicated data types** as first-class
systems — durable on the same persistent-sorted-set + konserve substrate as the
snapshot registry, and cross-platform (JVM + ClojureScript). Each is a value with a
commutative/associative/idempotent join (`-join`); a replica is a copy held in a cell,
and convergence is the join. They are **read on the fly**: the value is never fully
materialized — a key-scoped read pulls only the B-tree nodes it touches, through an
in-memory node cache (a key read is an O(log n) range slice). Constructing one without
a `:store-config` defaults to a fresh in-memory konserve store.

| CRDT | namespace | use it for |
|---|---|---|
| G-Set | `convergent.gset` | a set that only grows |
| OR-Set | `convergent.orset` | convergent removal, re-add allowed (add-wins) |
| 2P-Set | `convergent.twopset` | a set where removal is final |
| OR-Map | `convergent.ormap` | a keyed map, concurrent writes surfaced |
| Merging-OR-Map | `convergent.ormap` (`merging-ormap`) | a keyed map, concurrent writes auto-merged by a lattice fn |
| LWW-Register | `convergent.lwwr` | last-writer-wins single value (in-memory) |
| CDVCS | `convergent.cdvcs` | versioned history with explicit conflict resolution |

```clojure
(require '[yggdrasil.convergent.ormap :as om])

(let [m (-> (om/ormap "kb") (om/assoc :k 1) (om/assoc :k 2))]
  (om/get m :k))                                   ;; => #{1 2}  (concurrent writes surfaced)

(let [m (-> (om/merging-ormap "kb" max) (om/assoc :k 1) (om/assoc :k 9))]
  (om/get m :k))                                   ;; => 9       (folded by the merge-fn)
```

The collection verbs are bare Clojure collection names — alias the namespace so they
read like `(om/get m k)`. `:sync? true` works on the JVM and on cljs over a synchronous
konserve backend (memory or node filestore); only a browser IndexedDB store requires
`:sync? false` + `await`. See **[doc/crdts.md](doc/crdts.md)** for the full
catalog, storage layout, and sync, and **[doc/cdvcs-convergent-system.md](doc/cdvcs-convergent-system.md)**
for CDVCS.

## Multi-System Coordination

Yggdrasil provides two mechanisms for working with multiple systems together. They solve different problems at different levels:

| | **Workspace** | **Composite** |
|---|---|---|
| **What it is** | Coordination layer — observes independent systems | A system itself — implements all protocols |
| **Systems aware of each other?** | No — each evolves independently | No — but constrained to move together |
| **Tracks time?** | Yes — HLC-indexed registry | No — only its own DAG |
| **Tracks DAG?** | No — only a temporal log | Yes — composite parent chain |
| **Branch model** | Each system branches independently | All sub-systems branch/checkout together |
| **Commit model** | `coordinated-commit!` with per-system fns | `(p/commit! composite)` delegates to all |
| **Query model** | `as-of-world(T)` — world state at time T | `(p/history composite)` — DAG walk |
| **Use case** | Loose coordination, temporal queries, GC | Tight coupling, N systems as one unit |

**Use a workspace** when systems evolve somewhat independently but you need temporal correlation — "show me the git state and database state as they were last Tuesday." Systems can be on different branches. Commits can happen at different times.

**Use a composite** when N systems should behave as a single logical unit — "this database and this file store are always branched/committed/merged together." One call to `commit!` commits all sub-systems. One call to `branch!` branches all of them.

They compose naturally: you can `manage!` a composite inside a workspace. The workspace then tracks the composite's commits in its registry alongside other independent systems.

### Composite Systems (Pullback)

The `yggdrasil.composite` namespace provides a `CompositeSystem` that wraps N sub-systems into a single logical unit. Categorically, this is a **fiber product (pullback)** over the shared branch space — all protocol operations are applied componentwise, constrained to preserve the fiber condition.

```clojure
(require '[yggdrasil.composite :as composite])
(require '[yggdrasil.protocols :as p])

;; Strict: all sub-systems must be on the same branch.
;; `config` is a MAP (2nd positional arg), `opts` an optional 3rd: (subs config opts).
(def sys (composite/pullback [git-sys db-sys]
           {:name "my-workspace"}))

;; Lenient: sub-systems may have different native branch names
;; (e.g. datahike defaults to :db, scriptum to "main")
(def sys (composite/composite [dh-sys sc-sys]
           {:name "briefkasten"
            :branch :main}))

;; All protocol operations coordinate across sub-systems
(p/system-id sys)        ;; => "my-workspace"
(p/snapshot-id sys)      ;; => deterministic UUID from sub-system states
(p/branches sys)         ;; => intersection of sub-system branches
(p/current-branch sys)   ;; => :main

;; Branch, commit, merge — all applied to every sub-system
(def branched (p/branch! sys :experiment))
(def committed (p/commit! sys "checkpoint"))
(p/parent-ids committed)  ;; => #{<previous-composite-id>}

;; History walks the composite parent chain
(p/history committed)     ;; => [current-id parent-id ...]

;; Access individual sub-systems
(composite/get-subsystem sys "my-repo")  ;; => the git system
```

### Persistent History

By default, composite history is ephemeral (in-memory only). Pass `:store-config` to persist the history index across restarts using a PSS (persistent sorted set) backed by konserve — the same pattern used by the snapshot registry. Any konserve backend works (file, memory, S3, LMDB, etc.).

```clojure
;; Create a persistent composite — history survives process restarts
(def sys (composite/composite [dh-sys sc-sys]
           {:name "briefkasten"
            :branch :main
            :store-config {:backend :file
                           :id #uuid "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
                           :path "/var/lib/myapp/composite"}}))

;; Commit as usual — index is persisted on every commit
(def c1 (p/commit! sys "sync checkpoint"))
(def c2 (p/commit! c1 "second sync"))

;; Close when done (flushes index to disk)
(composite/close! sys)

;; On restart: reopen sub-systems, create composite with same :store-config
;; History, commit-graph, commit-info all restored from disk
(def sys2 (composite/composite [dh-sys2 sc-sys2]
            {:name "briefkasten"
             :branch :main
             :store-config {:backend :file
                            :id #uuid "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
                            :path "/var/lib/myapp/composite"}}))
(p/history sys2)  ;; => full history chain including c1, c2
```

The PSS index stores entries sorted by composite snapshot ID with lazy-loading from konserve. This scales to thousands of commits without loading the entire history into memory. Without `:store-config`, a plain in-memory sorted set is used instead.

### Constructors

Both take `(subs config opts)` — `config` is a MAP (`{:name :branch :store-config}`), `opts` an optional `{:sync?}`.

| Function | Branch check | Use case |
|----------|-------------|----------|
| `pullback` | Strict — all sub-systems must report same `current-branch`, or pass `{:branch …}` to override | Systems with matching branch names |
| `composite` | None — accepts `{:branch …}` in config (default `:main`) | Systems with different branch naming conventions |

Both constructors accept `{:store-config …}` in their config map for persistent history (any konserve backend).

### Aggregation strategies

| Protocol operation | Strategy |
|-------------------|----------|
| `branches` | Intersection (only branches valid in ALL sub-systems) |
| `gc-roots` | The current composite snapshot ID. The sweep resolves retained composite IDs to each child's snapshot IDs. |
| `conflicts` | Union (any sub-system conflict is a composite conflict) |
| `snapshot-id` | Deterministic UUID from sorted `[system-id snapshot-id]` pairs |

### Categorical note

The construction is monoidal: `pullback(pullback(A,B), C) ≅ pullback(A,B,C)`. See [CATEGORICAL_SEMANTICS.md](docs/CATEGORICAL_SEMANTICS.md) for the formal treatment of pullbacks and their relationship to pushout-based merge.

### Overlay Composition

The `yggdrasil.compose` namespace provides overlay-based multi-system transactions (prepare/commit/discard):

```clojure
(require '[yggdrasil.compose :as compose])

;; Create overlays on multiple systems
(def overlays (compose/prepare-all [sys-a sys-b] {:mode :gated}))

;; Commit all overlays in order
(compose/commit-seq! (vals overlays))

;; Or discard all
(compose/discard-all! (vals overlays))

;; Collect current snapshot refs
(compose/snapshot-refs [sys-a sys-b])
```

### Workspace

The workspace is the **temporal coordination layer**. It doesn't compose systems into one — it *observes* them independently, assigning shared HLC timestamps and recording snapshots in a registry. This lets you answer "what was the state of all my systems at time T?" without the systems knowing about each other.

Workspaces require an explicit persistence choice — there is no silent default. This ensures users are aware whether their cross-system temporal data survives restarts.

```clojure
(require '[yggdrasil.workspace :as ws])
(require '[yggdrasil.protocols :as p])

;; Persistent registry backed by any konserve store (file, S3, LMDB, ...)
(def w (ws/create-workspace {:store-config {:backend :file
                                            :id #uuid "f47ac10b-58cc-4372-a567-0e02b2c3d479"
                                            :path "/var/lib/yggdrasil/registry"}}))

;; Or explicit ephemeral (in-memory only, data lost on close)
(def w (ws/create-workspace {:ephemeral true}))

;; Add systems with auto-registration of commits
(def git-sys (git/create "/path/to/repo" {:system-name "my-repo"}))
(ws/manage! w git-sys)   ; installs commit hooks for auto-registration

;; Coordinated multi-system commit with shared HLC
(let [result (ws/coordinated-commit! w
               {"my-repo"  (fn [sys] (p/snapshot-id (p/commit! sys "sync point")))
                "my-db"    (fn [sys] (p/snapshot-id sys))})]
  ;; result: {:results {system-id -> RegistryEntry}
  ;;          :errors  {system-id -> Exception}
  ;;          :hlc     <pinned HLC>}
  (when (seq (:errors result))
    (println "Partial failure:" (keys (:errors result)))))

;; Temporal query: world state at time T (by HLC)
(let [world (ws/as-of-world w some-hlc)]
  ;; world: {["my-repo" "main"] -> RegistryEntry
  ;;         ["my-db" "main"]   -> RegistryEntry}
  (doseq [[[sys-id branch] entry] world]
    (println sys-id branch "was at" (:snapshot-id entry))))

;; Temporal query: world state at a wall-clock time
(let [world (ws/as-of-time w (.getTime some-date))]
  ;; Joint query: get Datahike db at the same point as a Git commit
  (let [db-entry (get world ["my-db" "main"])
        db       (p/as-of (ws/get-system w "my-db")
                           (:snapshot-id db-entry))]
    (d/q '[:find ?e ?v :where [?e :attr ?v]] db)))

;; Hold a snapshot for a reader, then release it when finished
(ws/hold-ref! w "my-repo/:feature" feature-sys)
(ws/release-ref! w "my-repo/:feature")

;; Clean up
(ws/unmanage! w "my-repo")
(ws/close! w)
```

### Snapshot Registry

The `yggdrasil.registry` namespace maintains a persistent sorted-set (PSS) index over `RegistryEntry` records, sorted by `[hlc system-id branch-name snapshot-id]`. Backed by any konserve store for durable, lazy-loading from disk.

```clojure
(require '[yggdrasil.registry :as reg])

;; Create a persistent registry (usually done via workspace)
(def r (reg/create-registry {:store-config {:backend :file
                                            :id (java.util.UUID/randomUUID)
                                            :path "/tmp/my-registry"}}))

;; Or ephemeral
(def r (reg/create-registry {:ephemeral true}))

;; Query: all entries for a system/branch
(reg/system-history r "my-repo" "main" {:limit 10})

;; Query: who references a snapshot?
(reg/snapshot-refs r "abc123")

;; Query: temporal range
(reg/entries-in-range r from-hlc to-hlc)

;; Query: max HLC in registry (for clock restoration)
(reg/max-hlc r)
```

**HLC monotonicity**: On restart, the workspace restores its HLC clock from the maximum persisted HLC in the registry. This ensures new entries are always strictly ordered after existing ones, even if the wall clock has regressed (NTP step-back, VM migration).

The workspace flushes registry updates from system addition, coordinated
commits, and managed hooks. Active workspace holds live in the registry instance
and must be reacquired after restart if still needed.

### Garbage Collection

On the JVM, use `ws/gc!` to coordinate reclamation through a workspace registry
or `gc/gc-sweep!` with an explicit registry and systems. The coordinator protects
native roots, current holds, and recent observations. It waits for each adapter
and retires registry entries after confirmed deletion or absence. For a system whose
native roots cover all live references, use `gc/gc-system!`.

Consume the returned CPS computation before closing any stores. The protocol's
`p/gc-sweep!` takes additional snapshot IDs to retain. See the
[storage garbage collection guide](docs/STORAGE_GC.md) for a dry-run example,
adapter behavior, and report fields.

### Hooks

The `yggdrasil.hooks` namespace provides an extension point for adapter-specific commit notification. Adapters extend the `install-commit-hook!` multimethod dispatched on `system-type`. Commit events are self-contained: they identify the system, mutable ref, immutable snapshot and that snapshot's exact parents. Hooks reduce notification latency but are not a durable queue: callback failure, process exit, or a remote writer may lose a notification. `workspace/manage!` subscribes before reading state and then reconciles a Graphable system's durable commit DAG; `workspace/sync-registry!` repeats that recovery explicitly. The registry deduplicates `[system-id ref snapshot-id]`, including observations joined from different replicas. An optional opaque `:ordering` map can carry an external coordinator fence without coupling Yggdrasil to that coordinator.

- **Datahike**: Uses `d/listen-commits` at the durable writer-batch boundary
- **Default (Watchable)**: Falls back to `p/watch!` polling

## Consistency Model

Yggdrasil provides **Parallel Snapshot Isolation (PSI)** semantics across all adapters:

- **Snapshot reads**: All reads within a transaction see a consistent snapshot
- **Causal ordering**: Commits form a DAG with HLC timestamps for cross-system ordering
- **Write-conflict detection**: `Mergeable.conflicts` detects concurrent modifications

For Spindel forks, see the 0.5 [checkpoint contract](docs/WORLD_VERSIONS.md) and [adapter audit](docs/WORLD_ADAPTERS.md).

See [CONSISTENCY.md](docs/CONSISTENCY.md) for detailed semantics, adapter-specific guarantees, and academic references.

## Categorical Semantics

For users interested in the formal mathematical foundations, Yggdrasil's protocols can be understood through category theory as a **snapshot-first model** where version control operations correspond to categorical constructions (pushouts, coinitial morphisms, etc.).

See [CATEGORICAL_SEMANTICS.md](docs/CATEGORICAL_SEMANTICS.md) for the formal treatment, comparison with patch-based systems (Darcs, Pijul), and theoretical justification of design decisions. This is optional reading and not required to use the library.

## Development

```bash
# Run all tests
clj -M:test

# Run only git adapter tests
clj -M:test -n yggdrasil.adapters.git-test

# Run IPFS tests (requires IPFS daemon running)
clj -M:test -n yggdrasil.adapters.ipfs-test

# Run Iceberg tests (requires Spark with Iceberg)
clj -M:test -n yggdrasil.adapters.iceberg-test

# Run ZFS tests (requires ZFS + sudo setup)
ZFS_TEST_POOL=rpool/yggdrasil clj -M:test -n yggdrasil.adapters.zfs-test

# Run Btrfs tests (requires Btrfs mount, see Btrfs Setup)
BTRFS_TEST_PATH=/tmp/btrfs-test clj -M:test -n yggdrasil.adapters.btrfs-test

# Start nREPL
clj -M:dev
```

## Project Structure

```
src/yggdrasil/
  protocols.cljc       # Protocol definitions (layers 0-7 + Addressable, Committable)
  types.cljc           # Core data types (SnapshotRef, HLC, Capabilities, RegistryEntry)
  watcher.clj          # Polling watcher infrastructure
  compose.cljc         # Multi-system overlay lifecycle
  compliance.clj       # Protocol compliance test suite
  workspace.cljc       # Multi-system workspace with HLC coordination
  registry.cljc        # Snapshot registry (PSS index in konserve)
  storage.cljc         # IStorage for PSS B-tree nodes (any konserve backend)
  gc.cljc              # Coordinated and single-system garbage collection
  hooks.cljc           # Extension point for adapter-specific commit hooks
  composite.cljc       # CompositeSystem — pullback over shared branch space
  adapters/
    git.clj            # Git adapter (worktree-based)
    ipfs.clj           # IPFS adapter (P2P content-addressed)
    iceberg.clj        # Iceberg adapter (data lake versioning)
    zfs.clj            # ZFS adapter
    btrfs.clj          # Btrfs adapter
    overlayfs.clj      # OverlayFS + Bubblewrap adapter
    podman.clj         # Podman container adapter
    datahike.cljc      # Datahike adapter (with native commit hooks)
    lakefs.clj         # LakeFS adapter (object storage)
    dolt.clj           # Dolt adapter (SQL versioning)
test/yggdrasil/
  workspace_test.clj   # Workspace coordination tests
  registry_test.clj    # Registry index tests
  gc_test.cljc         # GC integration tests
  composite_test.clj   # CompositeSystem tests
  adapters/
    git_test.clj       # Git compliance tests
    ipfs_test.clj      # IPFS compliance tests
    iceberg_test.clj   # Iceberg compliance tests
    zfs_test.clj       # ZFS compliance tests
    btrfs_test.clj     # Btrfs compliance tests
    overlayfs_test.clj # OverlayFS compliance tests
    podman_test.clj    # Podman compliance tests
    lakefs_test.clj    # LakeFS compliance tests
    dolt_test.clj      # Dolt compliance tests
```

## License

Copyright © 2026 Christian Weilbach

Licensed under the Apache License 2.0, see [LICENSE](LICENSE).
