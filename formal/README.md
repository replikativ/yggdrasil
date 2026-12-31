# Root handover during collection

Run `clojure -M:check` in this directory. Loading
[`yggdrasil.handover`](src/yggdrasil/handover.clj) checks all three theorems
with the Ansatz kernel. The dependency is confined to the formal project.

The [retention law](../docs/WORLD_VERSIONS.md) requires the destination to
protect the version before the source releases it. A collector can still lose
the version if it reads those roots at different times.

| Event | Source | Destination | Collector |
|---|---|---|---|
| Read destination | held | absent | caches absent |
| Acquire destination | held | held | |
| Release source | absent | held | |
| Read source | absent | held | marks neither |
| Sweep | absent | held | deletes a protected version |

`mixed-scan-loses-version` constructs that history. At least one root protects
the version at every step, and both protect it between acquisition and release.

`handover-invariant` proves by induction over arbitrary finite histories that
a consistent observation keeps the version present. It also covers reading
the source first in this one-way transfer. If that read finds the source
absent, the destination already protects the version and remains held. This
strengthening makes the induction work even when the collector pauses between
reads or delays a sweep. `handover-completes` constructs a successful transfer
with two sweeps, one while both roots are held and one after release.

The JVM test [transfer-held-version-across-the-mark-boundary](../test/yggdrasil/coordinated_gc_test.clj)
transfers a real durable GSet snapshot just before or just after the registry
freezes its retained set. It checks the observed mark, reads the old payload,
then releases the final hold and checks reclamation.

## Scope

Each root bit models reachability of one version. The model starts with the
version present and marked, allows one acquire followed by one release, and
ends before the destination drops its obligation. A sweep can remove an
unmarked version and cannot restore it. Each transition takes effect atomically.

A real collector needs a consistent root snapshot, equivalent coordination,
or exclusion. A fixed enumeration order cannot be assumed to read the source
first for every transfer. The proof does not establish that any adapter
implements these steps, that a root reaches every payload block, or that
recovery, eventual collection or concurrent multi-hop transfers are safe.

## Installation of an isolated write

The same command checks five additional theorems in
[installation.clj](src/yggdrasil/installation.clj). Entries have distinct
natural number identities, even when two entries name the same content.
An atomic decision observes the current entry and the two conditions that
the result is complete and independently protected.

- `install-requires-exact-base` derives all three conditions from acceptance.
- `refused-install-preserves-current` shows that refusal leaves the observed
  entry intact, for any proposed result.
- `install-completes` shows that a complete protected result installs on a
  matching base.
- `intervening-ancestor` constructs a linear three-entry history where a
  fast-forward allows a stale approval that the exact comparison rejects.

- `install-after-transfer` combines the handover invariant with exact
  installation. A destination holding a protected result can install it
  at a matching entry when the attempt has completed.

These results assume one atomic comparison and installation. They neither
supply backend atomicity nor verify a complete multi-store implementation.

## Landing a pair in a private world

The [pair model](src/yggdrasil/private_landing.clj) assumes two distinct
existing registrations and one atomic comparison and replacement in a
derived world. Each entry has its own expected incarnation, completion
flag, destination hold and payload presence. Acceptance requires all four
conditions on both entries. Refusal leaves both current IDs intact. Two
valid handovers with destination holds imply presence, so completed
results on exact bases install together.

For example, a reviewer approves `[0 1] → [3 4]`. Someone moves only the
second entry to 2. The first change alone would pass, but the shared
decision preserves `[0 2]`. The kernel checks this schedule and the three
general laws. The same `clojure -M:check` command tests all 256 combinations
of the eight conditions against the executable definitions.

For a separate [Spindel replay](../integration/spindel-gset/src/landing.clj)
use JDK 21 or later and run `clojure -Srepro -M:landing` in `integration/spindel-gset`. It moves
each side in turn, compares the model with the actual decision and entry
IDs, then prepares against the moved target and lands both changes.
It checks both managed GSet payloads after closing review holders and
collecting. The replay assumes successful holds in the model. Spindel
can reject a stale pair before acquiring them. This bounded check does
not prove the runtime or atomic publication to external stores.

## Replay against the implementation

From the repository root, run the executable definitions with the adapters.

```sh
clojure -M:test:world-versions:oracle -d test -d formal/test \
  -n yggdrasil.checkpoint-oracle-test -n yggdrasil.version-contract-test
```

The [oracle](test/yggdrasil/checkpoint_oracle_test.clj) uses the same
`mark-roots` and `sweep-mark` definitions that occur in the inductive
transitions. It checks private root ownership and reads native payloads
before, during and after transfer. The disk-backed GSet test runs a real
collector when the source alone, both owners or the destination alone hold
the version. It inspects the frozen mark and the stored object. The Spindel
integration uses `install-held` with actual entry IDs and compares the
decision, resulting map, payload and cleanup. These are bounded executions.
No runtime dependency on Ansatz is required.

The durable directory test moves a CRDT root after the actual mark and
before Konserve sweeps. It also observes reclamation after the final
release. To exercise `install-held` and `installable` on a real Datahike
writer, add `:guarded-writer` after `:world-versions` in the command above.
Prepare the pinned Datahike revision first with
`clojure -X:deps prep :aliases '[:test :world-versions :guarded-writer :oracle]'`.
The test maps the actual commit UUIDs to 0, 1 and 2 and checks both the
acknowledgment and the visible database after each decision. It includes
an intervening ancestor and a stale request already at its desired result.

## Permanent removal in a managed TwoPSet

The [single-element model](src/yggdrasil/twopset.clj) records addition and
removal independently. The visible value requires an addition and no
removal. Joining a reviewed change takes the union of each field, including
a tombstone for an element never seen in the additions. `removal-wins`
proves persistence through one join. `reviewed-removal-persists` composes
that law with the existing installation guard. It assumes a valid monotone
candidate and an atomic comparison.

The [managed TwoPSet tests](../integration/managed-gset/yggdrasil/convergent/managed_twopset_test.clj)
compare both stored fields and visible membership for all 16 combinations
of two one-element states. They also exercise accepted and stale decisions
on the native store. See the [test command](../docs/WORLD_ADAPTERS.md#managed-set-checks).

## Observed removal and concurrent additions

The [two-tag model](src/yggdrasil/observed.clj) applies the TwoPSet law
to each tag separately. Both replicas saw the first tag. The peer adds
a second tag that the target has never observed. Retiring the first tag
keeps the second visible until it too is retired. The [executable tests](../integration/managed-gset/yggdrasil/convergent/managed_observed_test.clj)
replay the cases with real ORSet and plain ORMap histories, including
equal map keys and values that carry different UUIDs. The model assumes
fresh unique tags. It addresses membership and leaves storage failure and
serialization to the adapter tests.

## Incremental reachability in a single-parent history

[Reachability](src/yggdrasil/reachability.clj) models one node and its
outgoing edge to the parent. Its incoming count is the number of directory
slots pointing to it plus the number of distinct live children. A child
contributes exactly one edge while its count is positive. The other
incoming edges to the parent are arbitrary. The acquire and release laws
prove that propagating only at zero crossings gives the same parent count
as recomputing from the live child. Installing the new edge before dropping
the prior name prevents a false zero during a handover. Two further laws
require the same revision and uninvalidated evidence before reuse.

The [implementation test](../integration/managed-gset/yggdrasil/convergent/reachability_test.clj)
executes the definitions on overlapping name and child counts. It also
compares the full incremental maps with an independent recomputation after
2,000 generated changes and checks propagation along 20,000 parent edges.
The proofs are local laws. Acyclic immutable single-parent histories, stable
storage under an exclusive lease and a revision-fenced directory are
premises. The JVM tests cover recovery and storage faults separately.
