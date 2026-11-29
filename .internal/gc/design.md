# Coordinated snapshot reclamation

The protocol argument names additional snapshots to retain. Native branch heads, other native pins and their required storage remain roots. In coordinated mode a separate bounded list of eligible registry IDs limits explicit snapshot-deletion APIs and lets adapters report which observations can be retired. Native single-system GC receives nil. A successful GC invocation, loose-object delta, or age-eligible registry entry alone does not establish that a snapshot was deleted.

On 282eb4b gc.cljc:151 passed eligible IDs while gset.cljc:195 marked them. The file-store probe checked three actual snapshot keys. The current unregistered GSet handle also needs marking because a head cell contains an embedded node and may not keep its separately materialized snapshot address.

Registry admission and marking must be ordered. Registering an old ID changes no storage timestamps. A cutoff taken before marking protects recently written keys, and Datahike's shared-writer floor may conservatively delay native deletion. Neither protects a newly published reference to old content. During physical reclamation a coordinator needs exclusive admission for affected systems, with a retryable rejection before an unsafe pin is acknowledged. Distinct registries/replicas cannot supply this guarantee for a common physical store. Such a deployment needs native pins or external exclusion. Native multi-key deletion is not transactional. A rejection must preserve registry observations and must never permit deleting retained roots, but cannot roll back already deleted garbage.

## Inventory at 282eb4b

| Entry | Previous meaning |
|---|---|
| Btrfs, OverlayFS, Podman, ZFS (JVM) | Explicit candidates, often swallowing deletion failures |
| IPFS (JVM) | Candidate CIDs to unpin, then repository-wide GC |
| Iceberg, lakeFS (JVM) | Candidate filter without an expiration operation, or server-managed no-op |
| Git, Dolt (JVM) | Ignore set, native ref-based GC |
| Datahike, Geschichte (JVM/CLJS) | Ignore set, native Datahike GC. Geschichte rejects non-epoch history truncation |
| datahike_cleanup.cljc | Resource cleanup, no GC protocol implementation |
| GSet, ORSet, TwoPSet, ORMap, CDVCS (JVM/CLJS) | Retained roots, interpreted in each adapter's snapshot namespace |
| Composite (JVM/CLJS) | Independent stores forward IDs without translating them. Shared store ignores IDs and marks the union of live native roots |
| Registry | Its own durable TwoPSet uses single-system GC |
| Workspace | JVM workspace/gc! delegates to gc/gc-sweep!. CLJS workspace rejects coordinated GC |
| Direct callers | yggdrasil gc-test uses the coordinator. dvergr rooms.clj:1295,1741 and Spindel's legacy yggdrasil wrapper use gc-system! only. Spindel v2.yggdrasil has no coordinated GC call. dvergr's storage investigation calls the coordinator in crdt-gc-probe.clj |

## Decisions

A registry observation is eligible for expiration only when no current branch, explicit workspace hold, or younger observation protects that snapshot. Native marks are additional to registry retention. The plan includes age-eligible live observations and durable registry tombstones. Tombstones let a later sweep reclaim a snapshot explicitly released before collection. Repeated scans can revisit an absent candidate without counting another deletion. Under the registration lock the coordinator intersects its plan with the current observations and retains everything else for that system. This second read covers a pin of a previously unobserved old key during planning. Registrations on other systems and registrations of already marked snapshots can succeed during adapter IO. An attempted new, unmarked pin on the active system receives a retryable sweep-in-progress error before insertion. An application that retries a historical pin must still own a valid handle. Registry-node collection uses the same admission boundary for the registry's own storage.

Explicit deletion backends intersect the named candidates with the complement of native and external roots. Git and Dolt install temporary native refs during GC. Datahike copies each held commit record into its native GC-root registry for the duration of the sweep. Its 15-minute default shared-writer floor applies independently of the requested history cutoff. A zero-key pass cannot retire a registry entry. Geschichte resolves a retained logical Git commit to its Datahike checkpoint, pins it through the same implementation and enforces its epoch-only rule. A process crash can leave temporary native refs or pins for operator cleanup. IPFS commit parents and payloads are CID strings, so IPFS must verify recursive native pins on those CIDs before invoking repository GC. The adapter has no ownership record for native pins. Iceberg and lakeFS report zero local expirations.

CRDTs mark the public snapshot handle as well as embedded head nodes. GSet handles name PSS roots, two-half CRDT handles name records with two roots, and CDVCS handles name a frozen graph record. Graphable history observations can instead name commit DAG records. Their parent chains and state roots are marked in the same snapshot namespace. The physical cutoff cannot exceed the Konserve clock at mark start. The composite translates each retained composite handle through its history index. Each co-located child contributes its actual native mark to one shared sweep, including snapshot records, commit chains, nodes and pointer cells. Independent children receive only IDs in their own namespace.

An adapter's successful completion can reclaim zero or many unrelated storage objects. Only its confirmed deleted snapshot IDs retire registry observations. The coordinator reports live observations retired during this pass in :swept. The :snapshots-deleted count also covers actually reclaimed IDs which were already deregistered. Node reclamation in the registry remains a separate count.
