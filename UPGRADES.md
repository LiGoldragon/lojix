# 0.30.8 to 0.30.9 — a set-aside row takes the smallest free number

The store format is unchanged; 0.30.9 opens a 0.30.8 store as it is, and no
record layout or contract type changes.

- A row set aside at open is numbered with the smallest number from 1 that no
  set-aside row takes for its source table and key, by its physical key
  `{table}/{key}/{number}` or by its value. The key it is stored under is free,
  as in 0.30.8, and no stored number can leave none.
- Before, 0.30.8 took one past the largest such number. A single set-aside row
  numbered `18446744073709551615`, under the source's key or in its value, left
  no number past it, and the open was refused with lower numbers free.
- The 0.30.7 limit names every reader of the set-aside family: an undecodable
  `quarantined-row` row refuses a cold open when the open reads that family,
  which it does when it rebuilds the allocator, sets a row aside, or seeds a
  missing Nexus configuration or target-tools row.

# 0.30.7 to 0.30.8 — a set-aside row takes a free number

The store format is unchanged; 0.30.8 opens a 0.30.7 store as it is, and no
record layout or contract type changes.

- A row set aside at open is numbered one past every number already taken for
  its source table and key, whether a set-aside row's physical key
  `{table}/{key}/{number}` or its value names them. The key the row is stored
  under is therefore free.
- Before, only the values were counted. A set-aside row stored under a key its
  value does not give could take the number, and the open was refused: an
  undecodable receipt at `deploy-job/701`, with
  `hardware-library-receipt/deploy-job/701/1` already taken by a row whose
  value names `deployment-record/1/1`, was numbered 1, and Matrix refused the
  duplicate key.
- This held for every family. 0.30.7 brought receipts into the pass.

# 0.30.6 to 0.30.7 — a rebuild reads unreadable receipts and set-aside keys

The store format is unchanged; 0.30.7 opens a 0.30.6 store as it is, and no
record layout or contract type changes.

- A hardware interpretation receipt that no schema reads is set aside at open
  like any other undecodable row. It keeps its source key
  `deploy-job/<n>` in the set-aside row, and the rebuild of an absent or
  unreadable identifier allocator holds the deployment that key encodes.
  Before, the receipt family was the one family the set-aside pass did not
  cover, so the cold open with an absent allocator failed on the unreadable
  receipt with `StoreMaintenance` before the physical key was counted.
- A set-aside row's physical key `{table}/{key}/{number}` is read for its
  source family and source key apart from the row's value, through that
  family's own key parse; a receipt's source key, which holds a `/`, is read
  whole. A row stored under `deployment-record/2/1` whose value names
  `deployment-record/1/1` holds both deployment 1 and deployment 2. Before,
  only deployment 1 was held, and deployment 2 could be issued again.
- One limit stands: the set-aside family is not itself set aside. An
  undecodable `quarantined-row` row, which no schema change has made since the
  family began, refuses a cold open only when the open reads that family: when
  it rebuilds the allocator, sets a row aside, or seeds a missing Nexus
  configuration or target-tools row (corrected in 0.30.9).

# 0.30.5 to 0.30.6 — the rebuild counts hardware receipts and physical keys

The store format is unchanged; 0.30.6 opens a 0.30.5 store as it is, and no
record layout or contract type changes. The defect predates 0.30.

- When the identifier allocator row is absent or unreadable and rebuilt on
  open, a hardware interpretation receipt counts. A receipt whose source
  family is the deploy job holds the deployment identifier its key encodes,
  through the deploy job's own key parse; a configuration receipt holds none.
  Before, a receipt could be the only reference left to a deployment whose job
  was retracted, and the next admission was issued that deployment again. A
  receipt marks nothing unrecovered: its interpreted row carries its own
  identifiers.
- Every row is read with its physical key as well as its value. The rebuild
  holds the identifiers the value holds and also the identifiers the physical
  key encodes, in each family through that family's key parse; the physical
  key marks nothing unrecovered. Before, a readable row stored under a key
  other than the one its value gives (key `deployment-record/2` holding
  deployment 1) left the key's identifier uncounted, and the next admissions
  failed at `assert key already exists: deployment-record/2`.
- The open reports each such row with one line, `IdentifierKeyDisagrees.{
  <table> <physical key> <value's key> }`, beside the other rebuild lines. It
  does not judge which key is right, and goes on.
- 0.30.5 also counted whole archives awaiting interpretation. That is removed:
  the serving daemon refuses a store with a nonempty `horizon-interpretation`
  archive (`Requires028Interpreter`) before the rebuild, and no other open
  path reaches the rebuild with one, so the count could never run.
- The VM checks wait for Lojix through systemd's readiness protocol. The
  daemon already sends `READY=1` once both listeners serve; the checks'
  `lojix.service` is now `Type=notify`, so `systemctl restart` and
  `wait_for_unit` return only when Lojix answers, and the inotify probe, which
  could miss the change it waited for, is gone.

# 0.30.4 to 0.30.5 — a rebuilt allocator counts every retained identifier

The store format is unchanged; 0.30.5 opens a 0.30.4 store as it is, and no
record layout or contract type changes. The defect predates 0.30.

- When the identifier allocator row is absent or unreadable and rebuilt on
  open, each of the three counters (deployment identifier, generation
  identifier, event-log position) is kept above every identifier any retained
  row holds in its own namespace. Besides the live generations, deploy jobs,
  deployment records and activated Home identifiers counted before, the rebuild
  now counts user-environment retirement jobs, the journal's deployment and
  cache-retention events and container rows, the deployment outbox, every
  transition intent in any state (an intent's reserved position counts before
  it is journalled), GC roots, deploy-job phase receipts, and a Homes report's
  owning deployment. Before, a retirement in flight whose public record was
  gone made the next admission on another node fail at
  `assert key already exists: pending-transition-intent/1:0`, and an
  interrupted admission whose position was reserved but not journalled had its
  position issued again: the second admission was committed and then refused
  with `transition intent journal position has a mismatched payload`, and the
  next cold open failed the same way.
- A row set aside at open (a quarantined row) and a whole archive awaiting
  interpretation keep what their source key encodes: a deployment record's or
  a deploy job's key holds its deployment identifier, a GC root's or live
  generation's key its generation identifier, a journal row's key its
  position. What the key does not encode is unknown, not guessed.
- The open reports the rebuild. One line gives the three next values,
  `IdentifierAllocationRebuilt.{ <deployment> <generation> <position> }`, and
  one line per row whose identifiers could not be fully recovered names its
  table, its key and the namespaces whose historical maximum is unknown,
  `IdentifierMaximumUnknown.{ deployment-record 41 [generation] }`. The open
  goes on; nothing is refused. When no row holds an identifier, as in a store
  created new, the allocator starts at `{ 1 1 0 }` and the open says nothing.

# 0.30.3 to 0.30.4 — a rebuilt allocator counts retained deployment records

The store format is unchanged; 0.30.4 opens a 0.30.3 store as it is, and no
record layout or contract type changes. The defect predates 0.30.

- When the identifier allocator row is absent or unreadable and rebuilt on
  open, the next deployment identifier and the next generation identifier are
  kept above every retained deployment record's deployment and generation
  identifiers, besides the live generations, jobs and reserved Home
  identifiers already counted. A completed Host Evaluate leaves a Succeeded
  record with no live generation or job; before this fix the next admission
  after a rebuild reused its identifier and failed with
  `DurableWriteFailed` (`assert key already exists: deployment-record/1`).

# 0.30.2 to 0.30.3 — recovery without a supporting row

The store format is unchanged; 0.30.3 opens a 0.30.2 store as it is, and no
record layout or contract type changes.

- Admission decides whether a surviving deploy job is an activating one from
  the job's own stored request (its cluster, its node and its host or
  user-environment action), not from its public deployment record. A job
  whose record is missing or quarantined still excludes a second activation of
  its node with `DeploymentInFlight`; a job whose request cannot be read
  excludes too, since Lojix cannot tell it is safe. The activating set is
  unchanged.
- When the identifier allocator row is unreadable and rebuilt on open, the
  next generation identifier is also kept above every Home generation
  identifier reserved in a deployment's Homes report, so a Home reserved at an
  Activated acknowledgement but not yet recorded is never issued again.

# 0.30.1 to 0.30.2 — one activation of a node at a time

The store format is unchanged; 0.30.2 opens a 0.30.1 store as it is, and no
record layout or contract type changes.

- While one activating deployment to a node is in flight, a second is refused
  at admission with `DeploymentInFlight`, and Lojix does not queue it: whoever
  deploys decides whether to wait and send again. A host deployment with
  `TestActivation`, `ScheduleBootOnce`, `SetBootProfile` or `ActivateNow`, and
  a user-environment deployment with `SetProfile` or `ActivateNow`, activate;
  one is in flight while its deploy job exists. `Realize` and `Evaluate`
  never conflict and are never refused for this. Before, two activations of
  one node could both succeed with the installed host, the profile and the
  recorded Current Home from different deployments.
- The Home steps of a switch are kept in the same commit that first makes the
  job durable as Activated (the transition intent), so a daemon that stops
  between that commit and its acknowledgement resumes with every outcome and
  generation identifier.
- A switched remote job resumed after a restart with no kept roster ends at
  `ReadHomes` with `HomeActivationsUnreadable`, not as a success.

# 0.30.0 to 0.30.1 — Home activation audit fixes

The store format is unchanged; 0.30.1 opens a 0.30.0 store as it is.

- The Home steps of a switch are kept with its Activated phase, in the same
  commit, each activated Home under its generation identifier. A daemon that
  stops after the switch resumes the missing record and terminal from the
  store; it never repeats the switch or a Home step. A self-target successor
  does not start a Home that already has an outcome.
- A host read always keeps its roster, an empty one included. An
  `ActivateNow` with no kept roster fails at `ReadHomes` with
  `HomeActivationsUnreadable`, before the switch, or, on a self-target, after
  recording the host.
- A roster naming one user twice, or a Home that is not a canonical store
  item, is refused at `ReadHomes`, before any switch.
- A pinned generation keeps its pin when a new Current displaces it.
- The Homes of a self-target switch run over the deployment's root SSH
  destination through the configured runuser, as a remote switch's do.
- `ByGeneration` of a Home and `ByNode` with `Some.UserEnvironment` answer
  with the producing deployment, its source revision and its Home report.

# 0.29.0 to 0.30.0 — Home activation and configured target tools

Lojix 0.30 activates the Homes a system closure embeds on a CompleteHost
`ActivateNow` (j24k part 2), and runs systemctl, runuser and nix-env on a
target only at the paths the owner configures. The daemon and both clients
move together: they pin signal-lojix 0.17.0
(`dc3b2d5813b32f055ba33ca768cb264bc117d7cd`) and meta-signal-lojix 0.18.0
(`ab8b5ae2014e977a19208b2a04ae26922430d095`), whose wire layouts change.

The store format changes, so this is a subversion; the 0.29 store is carried
on open, with no offline step:

- The `target-tools` row moves from family hash [15;32] to [22;32] by the
  engine's table upgrade. Loginctl, systemd-run and bash are carried as they
  were; systemctl, runuser and nix-env open unset.
- Two families are registered empty: `target-layout` [23;32], the owner's
  `TargetLayout`, and `deployment-homes` [24;32], one row per deployment that
  read a closure's Homes.
- The opening report says whether the target-tools row was carried.

Before the first host deployment after the upgrade, the owner sets the three
new tools and the layout, for example:

    lojix-meta 'SetTargetTool.Systemctl./run/current-system/sw/bin/systemctl'
    lojix-meta 'SetTargetTool.Runuser./run/current-system/sw/bin/runuser'
    lojix-meta 'SetTargetTool.NixEnv./run/current-system/sw/bin/nix-env'
    lojix-meta 'SetTargetLayout.{ Some.home-activations.datom }'

Until then a `SetBootProfile`, `ActivateNow` or `ScheduleBootOnce` fails with
`NixEnvUnset`, a Home profile set with `NixEnvUnset`, and a root-mediated user
command with `RunuserUnset`, each before its effect runs any command. A host
`Realize` or `ActivateNow` with the layout path unset fails at `ReadHomes` with
`HomeActivationsPathUnset`: after evaluation and build, before any switch.

A host `Realize` or `ActivateNow` reads `<toplevel>/<path>` with the daemon's
`nix store ls --recursive --json` and `nix store cat` over the deployment's
store URI. An absent file means no Home step; a file that is not a regular
file, does not decode as `HomeActivations`, names one user twice, or names a
package that is not a canonical immutable store-item root, fails the
deployment at the new stage `ReadHomes` with `HomeActivationsUnreadable`, its
evidence naming the entry, before any switch. The report compares each
Home with the user's Current Home, `Same` or `Differs`; `ActivateNow`
activates what the closure embeds either way. After the switch each Home's
unit is started as root, its journal kept on failure, and the user's Home
profile set; a failing Home does not stop the others, and the deployment
ends `Failed` at `Activate` with `HomeActivationFailed` if any Home failed.
A queried `Generation` now names its `DeploymentEnvironment`, and a listing
carries its deployments' Home reports.

# 0.28.0 to 0.29.0 — hardware-bound Horizon rows

Lojix 0.29 changes both affected whole-row layouts to family hashes [19;32]
and [20;32], and adds the durable library-receipt family [21;32].  The .29
reader freezes the released .28 layout as its only predecessor; it does not
attempt a raw 0.21→0.29 interpretation.  A store carrying the older
0.27→0.28 edge must first be interpreted by the released 0.28 executable.
The old `InspectHorizon` and `InterpretHorizon` spellings remain
parser-compatible, but answer `HardwareOutcome.Refused.Requires028Interpreter`
and never run the retired interpreter.

The 0.28→0.29 edge is an offline, stopped-writer operation.  First run
`InspectHardware` against a fresh cold copy and supply the positive writer
provenance (`Released028`, `Preview025`, `Preview026`, or `Unknown`).  The
inventory reports every affected row by embedded family, stored key, and
SHA-256 of its complete archived row.  A Horizon-bearing row needs an
explicit, nonempty named hardware library; a row without Horizon carries
without one.  No hardware is inferred from the row, and a successful decode
is not writer evidence.

For example, the read-only observation is:

    lojix-inspect-store 'InspectHardware.{ /review/stopped.matrix Released028 }'

and the complete-copy interpretation is:

    lojix-inspect-store 'InterpretHardware.{ /review/stopped.matrix /review/interpreted.matrix Released028 [ { { DeployJob 701 <whole-row-sha256> } WithLibrary.{ chosen /review/chosen.datom <library-sha256> } } ] }'

Run `InterpretHardware` only with a new destination path, while the source
writer remains stopped.  Supply one decision for every inventoried row and
bind each decision to the inventory's family, key, and whole-row digest.  A
library decision also names the library file and its SHA-256.  The tool
refuses a held writer, changed or undecidable row, malformed archive or
library, key/digest mismatch, an occupied destination, and unsupported
previews or writer provenance.  It writes a complete new store and leaves
the source untouched; interruption never publishes a partial destination.
Before writing receipts the tool composes each carried definition with its
chosen library using Horizon's resolver. A duplicate model, a hardware
conflict, or an already unresolvable predecessor definition produces
`UnresolvableHorizon` with the exact row and reason. A refusal is not an
instruction to invent policy or modify an archived row; keep the source and
resolve the case before handoff.

The resulting `HardwareInventory` includes durable library receipts in the
`hardware-library-receipt` family.  Inspect and reset recognise that family
as part of the .29 catalogue.  Keep the source copy, inventory, decisions,
the exact `chosen.datom` library and its `library.sha256` receipt (or the
corresponding named library and digest files), and the durable receipt rows
with the handoff.  After a read-only cold re-inventory of the finished current
file reports no pending rows, it can be trial-opened by the matching .29
writer.  The supplied provenance selects a supported predecessor; it is not
inferred from a successful decode.  The immediate predecessor is Lojix 0.28.0
(`ea66740a871bbc89755e02b0888eac9553f3352d`, Horizon 0.24.0). This
0.29.0 reader, daemon and clients pin Horizon 0.27.2
(`ebc68d4a0865bd35b68267b1a8868bb311022dac`), signal-lojix 0.16.2
(`1a259fa2feb5edf07c388dd9bffcfeed75c61bdf`) and meta-signal-lojix
0.17.2 (`c12364a0b92c3aaef63b932577d3231ac627158c`). No Home
activation operation is added. Production counts for both edges are
**unknown** until their respective stopped inventories.

# 0.27.3 to 0.28.0 — embedded Horizon rows

Lojix moves from the Horizon 0.23.1 layout to 0.24.0. This changes the
stored layout of a deploy job and of desired Nexus configuration, not the
Matrix engine's store version. The new family hashes are [16;32] and
[17;32], respectively. Keep the stopped predecessor backup for rollback:
opening the new families with the old executable is not a downgrade.

The ordinary contract is signal-lojix 0.14.2 (`f61fdace`); the owner
contract is meta-signal-lojix 0.15.2 (`23cc45d3`). Both pin Horizon
0.24.0. They carry 0.27.3's distinction between a refusal with a real
database marker and a refusal when the sequence cannot be read. An applied
write still returns the sequence of its own commit. Upgrade the two clients
and the daemon together.

**A family tag is not a writer.** Multiple releases wrote different archive
layouts under the same deploy-job [5;32] and nexus-configuration [12;32]
identities. The six reference rows written by 0.27.1 (`3fa6ca28`) were
also generated byte for byte by 0.27.3 (`31231e42`); this confirms the
reference layout, not the provenance of any other row. Neither successful
deserialization, an absent nested Horizon definition, nor the presence of the target-tools table identifies a row's
writer. An ordinary predecessor store can arrive with both families wholly
uncarried.

Only a row independently identified as writer 021 (whole row, stored key
and family) takes the explicit field-wise conversion. An unknown deploy job
is not run: retain its original archive for interpretation and report its
key. If any configuration row needs interpretation, report
`InterpretationRequired` before starting the Nexus. Do not seed a default,
open the ordinary configuration authority, or resume jobs. Inspection must
account for every affected row, not just the first undecodable record.

Horizon 0.24 retires the motherboard slot: neither `None` nor
`Some.Undefined` has a destination field. These two predecessor spellings
intentionally have one successor; neither is treated as a known board.
All other hardware positions retain their meaning.

On the writer-stopped file, `lojix-inspect-store 'InspectHorizon.{ <path> }'`
reads only the catalogue, the two affected families, and retained evidence.
An unreadable source is an error, not a zero. `TrialOpen` independently
runs the real migration on a private copy. On ambiguous configuration its
stderr lists **every** interpretation case; on success, the final field of
`TrialOpened` lists any pending cases. Neither observation runs a job.
Raw jobs set aside in `horizon-interpretation` are not in the active queue.
Opening a current store reports them again and does not write them again.
For an explicitly identified row, the Matrix lands its converted family
and new marker atomically; a retry accepts a family already current.

Before the .28 handoff, rehearse on a stopped copy. Record each decision
with its family, physical key and SHA-256 of the **whole row**, the independent
writer evidence (or the independently reconstructed whole replacement), and
the original archive. At handoff stop the immediate predecessor's writer,
take a **fresh cold copy**, record its digest, and leave the writer stopped.
Re-inventory the affected rows. Match every decision to the final family,
key and whole-archive digest; do not apply rehearsal decisions by key alone.
Recheck provenance independently. The h19y step 5a backup is rehearsal and
h19y rollback material only, not this handoff's store, writer or count.

Stop the handoff if any row is changed or undecided, any operation refuses,
or any unresolved count is nonzero. Resume the predecessor on its untouched
store rather than opening the successor on an incomplete result. Otherwise
inspect and trial-open the separate, finished successor store before letting
its live writer open it. The predecessor stays stopped throughout. Do not
infer a live count from these tests. Repeat this rehearsal and final-copy
procedure for .28 → .29. **Only that second edge** requires an explicitly
named nonempty hardware library per Horizon-bearing .28 row; .28 has no
such field.

To apply interpretation, give the offline tool the cold input, a **new**
output file, and one decision for each row you have resolved. For example:

    lojix-inspect-store 'InterpretHorizon.{ /review/stopped.matrix /review/interpreted.matrix [ { NexusConfiguration desired /review/original-config.rkyv Interpreted./review/replacement-config.rkyv } { DeployJob 701 /review/original-701.rkyv IdentifiedWriter021 } ] }'

Each original artifact is the exact whole archived value at that family and
key, not the nested Horizon or a release label. Use `IdentifiedWriter021`
only when independent evidence identifies the whole row as that writer.
For another writer, `Interpreted` supplies the independently reconstructed
**current** whole row: `lojix::runtime_model::DeployJob` or
`lojix::NexusConfigurationRecord`, including desired configuration *and* its
original `meta_configure_occurred` authority. Keep the originals, evidence,
and decisions with the handoff. An unrelated current key is never overwritten.

Only a finished new copy is published; the source and any existing destination
are never replaced. Unresolved desired configuration stops the copy. Remaining
unresolved jobs are retained and listed, not run. Inspect the output and
trial-open it; resolve any remaining case on a new copy before go-live.
For automatic startup, the configuration family changes identity **before**
any job leaves the old queue, so the predecessor cannot open a thinned queue
at an interruption. Rollback uses the untouched stopped predecessor.

# 0.27.2 to 0.27.3

A write that lands answers with the sequence its own commit landed at, taken
from the engine's commit receipt, and no longer reads the commit sequence
again after the write (2ggf). In 0.27.2, an activation, a test-run record, a
Pin, an Unpin, a Retire or a container transition that had committed still
read the marker afterwards. If that read failed, the reply was the write's
failure, so an applied write panicked with `persist …`, or, for the
activation, was refused `DurableWriteFailed`. Now no reply reads the commit
sequence after its write. A query or a refusal still reads it where it is
made, and answers the refusal that names no state when it cannot.

| Reply | 0.27.2, commit sequence unreadable after the write | 0.27.3 |
|---|---|---|
| `GenerationActivated` | refused `DurableWriteFailed`, though the activation landed | the activation's own commit |
| `TestRunRecorded` | panic: `persist durable test-run record` | the record's own commit |
| `GenerationPinned`, `GenerationUnpinned`, `GenerationRetired` | panic: `persist generation …` | the transition's own commit |
| `ContainerRecorded` | panic: `persist container transition` | the transition's own commit |

When its read worked, 0.27.2 answered the sequence current just after the
write. That is the same number, unless a later commit came first, as the event
history maintenance after a container transition may. The wire, the contracts and the Matrix are unchanged:
0.27.2 and 0.27.3 open the same store and speak the same frames.

# 0.27.1 to 0.27.2

A refusal or query answer that carries a marker no longer panics, or carries a
marker of 0, when the store cannot read its commit sequence (fzvh, with
Direction's ruling f1ng).
Ordinary Signal moves to 0.13.5 (`35ded8e`) and owner Signal to 0.14.5 (`561cccb`): each refusal that
carried a reason and a marker is now two shapes, the marked refusal and the
refusal that names no state.

| Refusal | At the marker | Commit sequence unreadable |
|---|---|---|
| `QueryRejected` | `QueryRejected.Marked.{ StoreUnreadable { 9 9 } }` | `QueryRejected.CommitSequenceUnreadable` |
| `PinRejected` | `PinRejected.Marked.{ GenerationUnknown { 9 9 } }` | `PinRejected.CommitSequenceUnreadable` |
| `UnpinRejected` | `UnpinRejected.Marked.{ … }` | `UnpinRejected.CommitSequenceUnreadable` |
| `RetireRejected` | `RetireRejected.Marked.{ … }` | `RetireRejected.CommitSequenceUnreadable` |
| `TestRejected` | `TestRejected.Marked.{ … }` | `TestRejected.CommitSequenceUnreadable` |
| `DeployRefused` | `DeployRefused.Marked.{ … }` | `DeployRefused.CommitSequenceUnreadable` |

What changes in the Nexus:

- A query whose rows read but whose commit sequence does not is refused
  `QueryRejected.CommitSequenceUnreadable`; 0.27.1 panicked. So is a row that
  cannot be read when the marker cannot be read either.
- A Pin, Unpin, Retire or Test refusal, the test substrate refusal and a
  deploy refusal read the marker where the reply is made. 0.27.1 read it with
  a panic on failure for Pin, Unpin, Retire, Test and the substrate refusal,
  and answered marker 0 for the four deploy refusals that name no deployment.
  A write refusal no longer holds a marker of its own.
- The daemon journals the commit-sequence error and the refused reason.

A reply that follows a write it has made (`Pinned`, `Unpinned`, `Retired`,
`Tested`, an activation, a container transition) still reads the marker after
the write, and its failure is still that write's failure; 0.27.3 ends this.

The wire changes shape, so `lojix`, `lojix-meta` and the Nexus move together,
and every text that reads a refusal moves: `QueryRejected.{ StoreUnreadable …
}` is now `QueryRejected.Marked.{ StoreUnreadable … }`. No family, record or
schema hash changes: 0.27.1 and 0.27.2 open the same store.

# 0.27.0 to 0.27.1

Ordinary Signal moves to 0.13.4 (`a81decf`) and owner Signal to 0.14.4
(`4d229e4`), which only follows it. The ordinary Signal pairs each input with
its own answer: `Query`, which had three success shapes, is split into three
inputs, and each watch opens with a reply of its own. The Nexus answers each
input with its pair:

| Input | Its answer |
|---|---|
| `QueryGenerations.GenerationSelection` | `GenerationsQueried.GenerationListing` |
| `QueryTestRuns.TestRunLookup` | `TestRunsQueried.TestRunListing` |
| `QueryEventLog.EventLogRange` | `EventLogQueried.EventLogPage` |
| `WatchDeployments.DeploymentWatch` | `DeploymentsWatched.SubscriptionOpened` |
| `WatchCacheRetention.CacheRetentionWatch` | `CacheRetentionWatched.SubscriptionOpened` |

A refused query is still `QueryRejected`, a refused watch `WatchRejected`.
The text an operator types to `lojix`, and the reply lines a script greps,
change:

| Before | Now |
|---|---|
| `Query.ByNode.{ c n None }` | `QueryGenerations.ByNode.{ c n None }` |
| `Query.ByDeployment.{ 13 }` | `QueryGenerations.ByDeployment.{ 13 }` |
| `Query.ByGeneration.{ 42 }` | `QueryGenerations.ByGeneration.{ 42 }` |
| `Query.ByTestRun.{ c n None }` | `QueryTestRuns.{ c n None }` |
| `Query.ByEventLog.{ 0 0 }` | `QueryEventLog.{ 0 0 }` |
| `Queried.` | `GenerationsQueried.` |
| `DeploymentEventsQueried.` | `EventLogQueried.` |
| `Watching.` (deployment watch) | `DeploymentsWatched.` |
| `Watching.` (cache-retention watch) | `CacheRetentionWatched.` |

`TestRunsQueried.` is unchanged. The input and output discriminants change, so
this is a wire change: `lojix`, `lojix-meta` and the Nexus move together, and
a 0.27.0 client cannot talk to a 0.27.1 Nexus.

A query whose store read fails is refused `QueryRejected.{ StoreUnreadable
<marker> }`, never answered as an empty listing: the event-log read
(`QueryEventLog`), which 0.26.3 to 0.27.0 refused as
`EventLogPositionOutOfRange`, and the generation and test-run reads
(`QueryGenerations`, `QueryTestRuns`), which panicked instead of answering.
The Nexus logs `lojix-nexus: query refused, <table> rows unreadable: <error>`.
An empty, reversed or beyond-the-end event-log range is still an empty page.

The store format does not change: no Matrix family, record or schema hash
moves, so 0.27.0 and 0.27.1 open the same store, and rolling back is replacing
the binaries.

# 0.26.4 to 0.27.0

Lojix runs three programs on the hosts it deploys by paths the owner
configures, rather than by paths and names written in its code: loginctl,
systemd-run and bash. They are kept in a new Matrix family, `target-tools`
(`TargetToolsFamily`), one row holding `TargetTools.{ Option<LoginctlPath>
Option<SystemdRunPath> Option<BashPath> }`. A new Matrix family is a Matrix
format change; the Nexus configuration and its `nexus-configuration` row do
not change. Owner Signal moves to 0.14.3 (`5ab9414`) and ordinary Signal to
0.13.3 (`82aad2a`).

The first open of a store that existed before 0.27, including one migrated
from Memory, asserts the row with the values the code held until now:
loginctl `/run/current-system/sw/bin/loginctl`, systemd-run
`/run/current-system/sw/bin/systemd-run`, and bash unset, since the code ran
a bare `bash` found through PATH, not a path. Startup logs
`TargetToolsUpgraded.{ /run/current-system/sw/bin/loginctl
/run/current-system/sw/bin/systemd-run None }`. A store is taken as existing
when it has its configuration row, had one set aside, or holds earlier state.
A store this Lojix creates opens with all three unset and logs nothing about
them. Later opens leave the row as it is. A 0.27 store whose `target-tools`
row was set aside because it no longer decodes has lost its selection: with no
row, and the set-aside row in quarantine, it opens with all three unset, never
the old values, even though its configuration row exists. The open writes the
`target-tools` row before the configuration row, so an open that stops between
the two leaves a tools row and no configuration, and the next open keeps the
tools and seeds the configuration as for a new store.

The owner sets one tool at a time and reads them back:

```sh
lojix-meta 'SetTargetTool.Bash./run/current-system/sw/bin/bash'
lojix-meta 'SetTargetTool.Loginctl./run/current-system/sw/bin/loginctl'
lojix-meta 'SetTargetTool.SystemdRun./run/current-system/sw/bin/systemd-run'
lojix-meta ReadTargetTools
```

`SetTargetTool` answers `TargetToolSet` with all three as stored after the
write; `ReadTargetTools` answers `TargetToolsRead` and writes nothing. A store
that cannot be written or read answers `TargetToolsRejected.StoreUnwritable`
or `TargetToolsRejected.StoreUnreadable`. The path is stored as given; nothing
checks it. An activation or retirement that runs a tool reads the tools from the
store when it is built, so a tool set while the Nexus runs is used by the next
one, with no restart; an effect that runs none reads nothing, and a store that
cannot be read fails only the effects that run one.

Which effect runs which tool:

- a Home profile set (`SetProfile`): bash, which takes the profile lock;
- a Home activation (`ActivateNow`): loginctl, systemd-run and bash;
- a Home retirement: bash, for both its scripts;
- a host `ScheduleBootOnce`, and a host `ActivateNow` or `TestActivation`
  of the daemon's own node: systemd-run.

Nothing else runs one. An effect whose tool is unset fails before it runs
any command, with no evidence: `Failed.{ Activate LoginctlUnset None }`,
`SystemdRunUnset` or `BashUnset` for an activation or profile set, and the
same reasons at the `Daemon` stage a retirement already fails in. When several
are unset the first in the order loginctl, systemd-run, bash is named. There
is no fallback to PATH or to the old paths. Left as they were: `/bin/sh`
and the other programs run by name (`nix-env`, `flock`, `runuser` and the
like), the test VM bring-up, the bootstrap tool, and the `systemd-run` name
in the evidence of a failed detached activation, which names the dispatch
mechanism PID 1 reports on, not a program this observation ran.

The Nexus also speaks systemd's readiness protocol: once both listeners are
bound, after the persisted jobs are reconciled, it sends `READY=1` to
`NOTIFY_SOCKET` when that is set, so a seeder ordered after a `Type=notify`
service finds the owner socket answering. A failed notice is logged
`ServiceManagerNoticeFailed` and the Nexus serves on.

Operational gate: recovery is unchanged. A Home profile set or Home activation
left nonterminal in a 0.26 store is re-driven on 0.27's first start, which can
reach its activation before anything has set bash; it then fails with
`BashUnset`. (A Home retirement left nonterminal is failed on start, as
before, without being run.) Put 0.27 in at a cold boundary, with no such job
in the store.

Rolling back. Before the upgrade, take a cold copy of the store. To roll back,
stop Lojix and restore that copy; never open the only newer store with 0.26.4.
Measured: the published 0.26.4's `TrialOpen` of a cold 0.27.0 copy answers
`TrialOpened.{ None [] False 0 }` while no new failure reason is stored. Once
one Home has ended `Failed Activate BashUnset`, the same trial quarantines that
deployment's outbox, record, event-log and pending-intent rows: 0.26.4 cannot
decode the reasons 0.27 adds.

# 0.26.3 to 0.26.4

A Home activation runs on the session of the account it activates. The
activation reads that account's runtime directory from the target system's
logind (`loginctl show-user <uid> --property=RuntimePath`), and sets
`XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS` from it before starting its
transient unit in the account's user manager. Before, both were inherited, and
neither the daemon's service environment nor a root-mediated login carries
them, so `systemd-run --user` found no user bus and the activation failed.
An account with no runtime directory, one with no session and no lingering,
now fails at activation with that reason, and its profile is not set.

The transient unit's sandboxing is unchanged: it still takes no namespacing
property. A new VM check, `user-activation-session`, activates as the account
itself, through root, and for an account with no session. No wire, Matrix or
configuration change.

# 0.26.2 to 0.26.3

An ordinary query the Nexus refuses now carries the refusal reason its reader
gave, with its state marker; before, every refused read was answered
`GenerationUnknown`. The only reader that refuses is the event-log read, and it
refuses only when the store cannot be read, which it reports as
`EventLogPositionOutOfRange`. An empty, reversed or beyond-the-end range is
still an empty `DeploymentEventsQueried` page, not a refusal. The store format
and both Signal contracts are unchanged.

# 0.26.1 to 0.26.2

Rehearse the Matrix open on an explicit cold file with
`lojix-inspect-store 'TrialOpen.{ /path/to/cold/lojix.memory }'`.
For a cold Matrix file use its existing path instead. Trial and startup now
use one private-copy open; the trial reports what it actually recovered and
never runs the jobs. See README for receipt fields. Allow scratch space for
the source copy and, when upgrading, its Matrix sibling. Secure the original
backup separately.

The zero-argument Nexus, store format and both Signal contracts are
unchanged. To have CriomOS name the same store for reset and ownership as the
Nexus opens, use the joined package's `storeFileName` under the state
directory instead of repeating its basename.

# 0.26.0 to 0.26.1

The flake moves onto build-base, inputs are bare; nothing changes for operators.

# 0.25.0 to 0.26.0

The Nexus, both clients, the offline tools and the composed Horizon fixture
move together to Horizon 0.23.1 (`86bbd21`), ordinary Signal 0.13.2
(`e6c6f8b`) and owner Signal 0.14.2 (`173e9cd`). A proposal can declare a
node's `MemoryCeiling.{ UserShare SystemShare }`, `BatteryCare.{ Resume Limit
FullEvery }` and `MediaCenter.{ AtBoot | ByHand }`, and a user's
`NexusDevelopment`. The generated Horizon JSON carries `node.memoryCeiling`,
`node.batteryCare`, a boolean per capability in `node.behavesAs`,
`user.hasEnabled` and `sizeAtLeast`. Lojix itself reads none of them.

The stored deploy submission carries the authored Horizon definition, whose
enums gained appended variants within the same archive footprint. Every row
an earlier Lojix wrote still decodes, so the store opens in place, upgraded
from `lojix.memory` if 0.24.0 or earlier wrote it, as 0.25.0 describes. A row
that uses a new variant does not decode in 0.25.0 or earlier: do not roll back
past this release once such a definition has been submitted.

The tests' shared Horizon fixtures and the pre-Nexus store now live in the
`lojix-fixtures` workspace crate, so no test reads a file outside its own
crate. The two offline-tool tests that migrate the pre-Nexus store are
ignored, with the reason given: that fixture holds `__sema_meta` beside
`__memory_engine_catalog`, a layout that no engine has opened since
memory-engine 0.19.0. Lojix 0.24.0 already failed them, outside its gate. The
flake's `horizon` input follows Horizon's move onto build-base.

# 0.24.0 to 0.25.0

The store moves from memory-engine to matrix-engine 0.20.1 (5cae50a), and its
file from `lojix.memory` to `lojix.matrix`. The first open of a state
directory holding `lojix.memory` and no `lojix.matrix` upgrades it: matrix-engine
copies the file under an exclusive lock and every row is kept, the schema stays
v5 and no row is rewritten. Startup logs `StoreUpgraded.{ <old> <new> <bytes> }`.
`lojix.memory` is left as it was, locked while the Nexus runs, for rollback
without the writes made since; whoever deploys removes it once the upgrade has
proved itself. A stale `lojix.sema` beside `lojix.memory` is no longer
converted; it is converted only when neither newer store is there. The startup
probe copies `lojix.memory` when it is the store the open would read.

0.25.0 starts on the store 0.10.11 and 0.24.0 wrote: it needs no empty state
path, and the 0.24.0 instruction below to start on one is withdrawn. A copy of
the production store 0.10.11 wrote (Horizon 0.19.0) decodes whole under 0.24.0
(no undecodable row in any family) and opens under 0.25.0 through the upgrade
with no row quarantined and its five in-flight deploy jobs read. The frozen
Horizon 0.17 and 0.18 job fixtures now open through the same upgrade.

CriomOS restates the store path for its reset unit and ownership check:
`services.lojix.storePath` defaults to `lojix.memory` and moves to
`lojix.matrix` with the pin to this release. The Signal contracts and Horizon
are unchanged.

# 0.10.12 to 0.24.0

The Nexus, both clients, offline tools and composed Horizon fixture move
together to Horizon 0.22.0, ordinary Signal 0.13.1 and owner Signal 0.14.1.
A proposal can declare `Headroom.{ Low High }` in GiB. The selected node's
generated Horizon JSON includes `node.headroom` only when declared. No
watermarks or collection behavior are supplied by Lojix itself.

The persisted deploy submission carries the authored Horizon definition,
whose capability enum now includes Headroom. Projected Horizon JSON is
generated from that definition, not used as a Matrix row format. The new
build is a subversion for the stored type change, not a migration of the
unknown production rows. Start it on a separate empty state path. Leave
the old store whole and unopened. Configure the new instance with current
desired configuration. After the old in-flight job and any partial effects
have settled, deliberately submit the work again if it is still wanted;
the new store does not inherit its prior admission or phase.

# 0.10.11 to 0.10.12

A standalone user environment's activation runs in a transient unit of the
user's manager with no sandboxing property; `PrivateTmp=yes` is gone. In a user
manager a namespacing property maps only the user, so root-owned `/home` and
`/run/user` read as owned by nobody and `systemd-tmpfiles`, run by Home Manager
when a user tmpfiles.d file changes, refused the transition and exited 73.
Signal contracts, Horizon and the stored record format are unchanged relative
to 0.10.11.

# 0.10.8 to 0.10.11

Forward-port the canonical ordinary and owner contracts with the paired Horizon
0.19.0 release. Horizon adds the append-only `RouterUsbParentPowerOn` and
`PreferredWiredInternet` capabilities; standalone user-environment retirement
and same-host activation recovery remain intact. Frozen v5 deploy jobs written
against Horizon 0.17.2 and 0.18.0 decode without quarantine, proving the
complete stored deployment envelope across both additions.

# 0.10.7 to 0.10.8

Host activation clears EFI boot-entry overrides only when the target boot
exposes LoaderInfo. With no Boot Loader Interface the clears are inapplicable;
on an applicable boot a failed clear still fails the deployment.

A same-host switch settles from the retained systemd unit's final process
outcome. A matching live system profile can establish the generation, but is
not a success receipt. The successor daemon resumes observation after a restart.
The Horizon and Unison producer pins, Signal contracts, and stored record
format are unchanged relative to 0.10.7.

# 0.10.6 to 0.10.7

Pin Horizon 0.17.2 plus matching ordinary0.11.1 and meta0.12.1 dependencies. Replica authorization validates the emitted account keys against the master identity without selecting a replica Home. Lojix behavior and contract schemas are unchanged by this dependency child. The typed Unison user-schema quarantine and resubmission transition below still applies relative to the adopted pre-Unison closure.

# User synchronization Horizon archive boundary

The Unison user-schema closure adds a final synchronization vector to every
Horizon UserDefinition. Every authored user record carries the new vector,
including an empty one, and the Nexus plus both clients move together. There
is no old-form decoder or stored-row conversion in this release.

Use the existing quarantine-on-open policy. At the first start of the new
closure, the self-target activation that starts it may be the one job in
flight. The new closure running witnesses the switch; it does not turn the
old deployment record into a terminal result. No other deployment job may
be in flight at that boundary.

First close a dead deployment by a supported terminal step where one exists.
This release provides no operation to terminalize an individual dead job. For
deployment 664, Field verifies that no process is working on it and identifies
its durable row as stale. The store is left for the supported reader startup;
no manual store edits or fabricated outcome are performed. The missing
terminal step is tracked separately as primary-k27t.

Preserve unreadable rows in the on-disk `quarantined-row` family. The rollout
receipt records the actual count and absolute store location and names both
the self-activation row that made the switch and any stale row, including 664
if present. Previous history in quarantined rows may stop being served.
Resubmit configuration formerly served from those rows in the new layout
before its first dependent deployment. The package, daemon and both clients
move together. A source package or test pass does not establish these runtime
conditions.

# Upgrades

# 0.10.5 to 0.10.6

A revision: the memory format is unchanged and the store stays readable;
nothing stored is touched. `signal-lojix` moves from 0.10.1
(ba4d4ac9fa0d189e78c912be8bb188b3b529c071) to 0.11.0
(bd5d250f6923c85ee785f0e9bb4b4b8320a67c11), whose `Response` gains
`DeploymentPhaseObserved.DeploymentPhaseEvent`, and `meta-signal-lojix` from
0.11.1 (97ae0c7e9dc48b4e9ecf87c3138095fae8c3800a) to 0.12.0
(1b0aaeb70c9c8ee1bcd782b1ed4c4b0e98486cd4).

A deployment watch now streams. After `Watching`, the daemon keeps the
connection of a `WatchDeployments` and writes each committed phase event its
`DeploymentWatch` matches as `DeploymentPhaseObserved`, until the client
closes or an `Unwatch` of its token ends it. An ordinary input still closes
after its one reply. `Unwatch` of an issued token no longer live is now
rejected `SubscriptionAlreadyClosed`, and of a token never issued
`SubscriptionTokenUnknown`; it was answered `Unwatched` for any token.
`lojix` and `lojix-meta` print each reply as one flushed Datom line until the
daemon closes, then exit 0. Clients and daemon move together, since an older
client cannot decode `DeploymentPhaseObserved`. Every crate of the workspace
is 0.10.6.

# 0.10.4 to 0.10.5

A revision: the memory format is unchanged and the store stays readable.
`horizon-lib` moves from 0.17.0 (187b028a1c1ec6c8926a618a3ca435440d077ae7)
to 0.17.1 (e723ce117104557a6eb88555008a68627adae313), `signal-lojix` from
0.10.0 (a6ccf3f4e125f9651bc17b2f54ca8135a8aadbfd) to 0.10.1
(ba4d4ac9fa0d189e78c912be8bb188b3b529c071), and `meta-signal-lojix` from
0.11.0 (ffb1d796c262aa3be9a61f689acbaf493aafacd2) to 0.11.1
(97ae0c7e9dc48b4e9ecf87c3138095fae8c3800a). None changes a type: the
`isGitServer` gate no longer requires the node's base public keys, so a
`GitServer` node holding only its SSH key projects as the Git server.
`flake.nix` and `flake.lock` pin the same Horizon revision, so the VM fixture
is composed by 0.17.1. Every crate of the workspace is 0.10.5.

# 0.10.3 to 0.10.4

A revision: the memory format is unchanged and the store stays readable.
`NodeCapability::GitServer` is appended last, so every existing variant keeps
its discriminant, and no existing variant's payload changed. Nothing in Lojix
matched on `NodeCapability`.

`horizon-lib` moves from 0.16.0 (bd52627b24bf553de45eb639571c1127e44e7f1d)
to 0.17.0 (187b028a1c1ec6c8926a618a3ca435440d077ae7), `signal-lojix` from
0.9.0 (e192aea5955692946e9bf7643f41be9fb5db15e7) to 0.10.0
(a6ccf3f4e125f9651bc17b2f54ca8135a8aadbfd), and `meta-signal-lojix` from
0.10.0 (49f405c99b7fdd49006929111852032d184195f6) to 0.11.0
(ffb1d796c262aa3be9a61f689acbaf493aafacd2). `flake.nix` and `flake.lock`
pin the same Horizon revision, so the VM fixture is composed by 0.17.0.

A cluster definition naming `GitServer` can now be submitted and stored. Every
crate of the workspace is 0.10.4.

# 0.10.2 to 0.10.3

A revision: the memory format is unchanged and the store stays readable. The
contracts and Horizon move one subversion each, and nothing in Lojix matched on
the changed payload.

`horizon-lib` moves from 0.15.0 (`91abfd754fe09e296bb4de074204885b1e209b0d`)
to 0.16.0 (`bd52627b24bf553de45eb639571c1127e44e7f1d`), `signal-lojix` from
0.8.0 (`a55516571f7fa58aca92c973738d1788b6bd3604`) to 0.9.0
(`e192aea5955692946e9bf7643f41be9fb5db15e7`), and `meta-signal-lojix` from
0.9.0 (`a26bd30a6acce7520f1681bb7746cc518a07cb59`) to 0.10.0
(`49f405c99b7fdd49006929111852032d184195f6`). `flake.nix` and `flake.lock`
pin the same Horizon revision, so the VM fixture is composed by 0.16.0.

In Horizon 0.16.0 `NodeCapability::OpenCodeTesting` carries a `UserName`, the
server's owner, where it carried `NoSettings`, and `UserCapability` gains
`StableCodex`. A `HorizonDefinition` crossing the wire changes archive layout,
so clients and Nexus move together. Every crate of the workspace is 0.10.3.

# 0.10.1 to 0.10.2

A revision: the memory format is unchanged, and so is every contract. A
failed deployment's `FailureEvidence` keeps its fields; what fills them
changes.

What was empty: a failed command kept only its stderr. Home Manager's
`errorEcho` writes to stdout, so an activation that stopped on, for one,
`checkLinkTargets` (a file in the way, then `exit 1`) left the detail empty
beside exit code 1. A process killed by a signal left no exit code and no
statement. An activation handed to its own `systemd-run --wait` unit (a
self-switch, a boot-once) printed into that unit's journal, so the record held
only `systemd-run`'s summary. A detached test activation PID 1 no longer held
was recorded with no evidence at all. A tail cut inside a multibyte character
panicked the deploy task, which then wrote no terminal.

Now `failure_detail` opens with how the process ended (`exited with status
N`, or `killed by signal N`), then holds the tail of each stream under a
heading: `--- stdout ---`, `--- stderr ---`, and, for an activation run in a
transient unit, `--- journal of <unit> ---`, read with `journalctl
--unit=<unit> --lines=200 --no-pager --output=cat` over the route that
started the unit. A stream that printed nothing shows as `--- stdout: empty
---`; a cut stream as `--- stdout (tail) ---`. The streams share the 4096-byte
bound, a short one leaving its room to the others; each tail starts on a
character and, where one is in reach, a line boundary. `detail_truncated` is
set when any part is cut or a credential line dropped. A journal that cannot
be read shows as `--- journal of <unit> unavailable ---` with what the read
reported. A detached test failure names `--unit=<unit>` in its command, and
its exit code is present only when PID 1 reports that the main process
exited; a killed main process is named by its signal.

Records written before 0.10.2 keep the detail they were written with. Every
crate in the workspace is 0.10.2. Deploy by switching the package and
restarting; no store step.

# 0.10.0 to 0.10.1

A revision: the memory format is unchanged, and so is every contract. The
startup conversion now repairs its own copy. A `lojix.sema` that was not
closed cleanly (copied while its writer held it open, or left by a crash)
carries redb's needs-repair flag, and memory's read-only open refused its
copy with `RepairAborted`. After copying `lojix.sema` and before converting,
the Nexus opens the copy read-write with redb once, so redb repairs it, and
closes it; the conversion follows. `lojix.sema` itself is still never opened
for writing. Every crate in the workspace is 0.10.1. Deploy by switching the
package and restarting; no store step.

# 9.0.2 to 0.10.0

## Numbering

The major number is only for a full rewrite; the past majors 7, 8 and 9 were
wrong. A store format change is a subversion. This release is 0.10.0,
revisions after it are 0.10.x, and the next full rewrite is 1.0.0. Every
crate in the workspace is 0.10.0.

## The store moves from sema to memory

Lojix up to 9.0.2 kept its state in `lojix.sema`, written by sema-engine.
0.10.0 keeps it in `lojix.memory`, written by memory-engine 0.19.0
(`27f256c39de975e6c1b5533506a926cdb51a288c`, over memory 0.2.0,
`e78519c2fc8f213246328bf28f9e38f9a216f76e`). The two formats differ in table
names and in the labels mixed into the store schema hash, the entry digests
and the checkpoint digests, so a `lojix.sema` does not open as memory.

On startup, when the state directory holds `lojix.sema` and no
`lojix.memory`, the Nexus:

1. copies `lojix.sema` to a new file beside it, owned like `lojix.sema`,
   mode 0600;
2. converts the copy with memory-engine's `LegacySemaStore::convert`;
3. opens the converted copy as it opens any store (rows that no longer
   decode are quarantined, as before);
4. renames the copy to `lojix.memory`, refusing to replace a file already
   there, and logs
   `lojix-nexus: LegacyStoreConverted.{ <lojix.sema> <lojix.memory> <entries> <checkpoints> <segments> <kept-digests> }`.

`lojix.sema` is only read and stays in place: it is the rollback store, and
Lojix 8.1.0 reads `lojix.sema`. A failure at any step removes the copy,
leaves `lojix.sema` as it was, creates no `lojix.memory`, and stops startup
with `LegacyStoreConversion`, naming the stage that failed (copying,
converting, opening the copy, renaming it into place) and its cause. Once
`lojix.memory` exists it is the store and `lojix.sema` beside it is ignored;
9.0.2 refused a directory holding both.

The NixOS module that names the store path must move from `lojix.sema` to
`lojix.memory`.

## Horizon 0.15 and the new signal pair

Pins, in the root and in every member that names them:

- `horizon-lib` 0.14.0 (`2e09ebbd…`) to 0.15.0 (`91abfd754fe09e296bb4de074204885b1e209b0d`),
  also as the `horizon` flake input that composes the fixture;
- `signal-lojix` 7.0.0 (`0a83f2d6…`) to 0.8.0 (`a55516571f7fa58aca92c973738d1788b6bd3604`);
- `meta-signal-lojix` 8.0.0 (`25f7f220…`) to 0.9.0 (`a26bd30a6acce7520f1681bb7746cc518a07cb59`);
- `sema-engine` 0.18.0 (`9884905f…`) is replaced by `memory-engine` 0.19.0
  (`27f256c39de975e6c1b5533506a926cdb51a288c`).

`signal`, `protos`, `datom-codec`, `ethos-zero` and `triad-runtime` are
unchanged.

Horizon 0.15 gives `UserPubKey` a fourth position, the user's capabilities
on that node: `UserPubKey.{ NodeName SshPubKey Keygrip Vector<UserCapability> }`
with `UserCapability.[ AgentStack CodexCandidate ]`. Every message that holds a
`HorizonDefinition` changes archive layout, so the wire changes: the Nexus and
both clients move together, from one revision. A cluster definition submitted
to 0.10.0 writes every `UserPubKey` with its fourth position (`[]` when
empty). A stored row archived with a `HorizonDefinition` holding a
`UserPubKey` in the 0.14 layout no longer decodes and is quarantined on open.

Deploy: build `lojix` 0.10.0, stop `lojix-nexus`, switch the package (and the
store path the module names), start it. The first start converts the store.
Rolling back to 8.1.0 means running it on the untouched `lojix.sema`; what
0.10.0 wrote into `lojix.memory` is not carried back.

# 9.0.1 to 9.0.2

`UserEnvironment` `ActivateNow` runs the Home Manager activation first, as
`<generation>/activate --driver-version 1`, and sets
`~/.local/state/nix/profiles/home-manager` to the generation only after the
activation succeeds. At driver version 1 the activation script leaves the
profile to its caller. A refused activation leaves the profile on the
generation it named before the deploy. `SetProfile` is unchanged. No store
or contract change.

# 8.1.0 to 9.0.0

A dependency step onto ethos-zero 16.0.0 and the 0.32.2 substrate, with no
store change and no change to the archived layout of either contract: the
store schema stays v5, no migration runs, and `DeployResumeStage` is
unchanged.

Pins, in the root and in every member that names them:

- `signal` 3.0.2 (`8f9a0deb…`) to 8.0.0 (`f35460de930943ea1a8a972453ccf3a092a655b5`);
- `signal-lojix` 6.0.0 (`cd164896…`) to 7.0.0 (`0a83f2d6d89b473ce63ff10bf05982df314894ad`);
- `meta-signal-lojix` 7.0.0 (`c0f883c5…`) to 8.0.0 (`25f7f220e47f703f4c262b1df84d06ad2bd61197`);
- `horizon-lib` 0.13.0 (`a3ddaf86…`) to 0.14.0 (`2e09ebbdc725f64fd9ee102b5758bab85be217e1`),
  also as the `horizon` flake input that composes the fixture;
- `datom-codec` 0.31.0 (`09e2a9d5…`) to 0.32.2 (`4dff16b4f7412febc3b71aac8b49680cd20988cb`);
- `protos` 0.31.0 (`1febca78…`) to 0.32.2 (`15b41da8f2579e73ead59bc0c2b97529b8ac32d3`);
- `ethos-zero` 10.0.0 (`4bf73cae…`) to 16.0.0 (`c2653dd82adbdb1f1f2f654405c6620e0d06fd58`).

`src/ingress.rs` is regenerated from `ethos/ingress.ethos`. Its types now
derive rkyv always and their datom kinds under a new `datom` feature, which
`tools` (the default) enables; the Nexus builds with neither, as before.
`sema-engine`, `triad-runtime` and `nexus` are unchanged; the store stays
`lojix.sema`, written by sema-engine. memory-engine first ships in 0.10.0.

protos 0.32 prints vertically through `Textualizable::textualize`; `lojix`
and `lojix-meta` now print their replies through `Compactable::compact`, so a
reply stays on one line, as it was.

signal 8.0.0 bounds archive validation at a depth of 64; the frame bytes are
unchanged. Deploy the Nexus and both clients from one revision, together:
build `lojix` 9.0.0, stop `lojix-nexus`, switch the package, start it. The
store resumes as it is.

# 8.0.0 to 8.1.0

A deploy behaviour change with no wire change and no store change: the
signal-lojix and meta-signal-lojix contracts, the store schema (v5) and the
`DeployResumeStage` set are unchanged, and no migration runs.

## A node other than the daemon host realizes in its own store

Before 8.1.0 every deployment evaluated and built on the daemon host and then
copied the closure to the target, so every Realize or activating deploy of a
remote node staged the whole closure (model weights included) in the daemon
host's store, and nothing rooted it there.

Now, when the deployed node is not the daemon host, the Build step does three
things, in order, all idempotent:

1. `nix copy --derivation --to <nix_store_uri> <drv>` — the locally evaluated
   derivation closure goes to the target.
2. `nix build --no-link --print-out-paths --store <nix_store_uri> <drv>^*` —
   the target's daemon builds or substitutes the outputs with its own
   settings and caches.
3. `ssh <ssh_destination> nix-store --add-root <root> --realise <out>` — a GC
   root on the target at
   `/nix/var/nix/gcroots/lojix/<daemon-host>/generation-<id>` for a `root`
   login, or `$HOME/.local/state/lojix/gcroots/<daemon-host>/generation-<id>`
   (an indirect root) for any other login.

Evaluation stays on the daemon host: it never runs against an ssh-ng store
(the 0.3.9 deadlock). The closure path Lojix records (job cursor, live
generation, GC root row) is the output as it exists in the target's store.

The copy stage stays in the pipeline but becomes
`nix path-info --store <nix_store_uri> <out>`: a presence check, not a
transfer. A missing output fails the copy stage with that command as evidence.

A resume from `NixBuild` reruns the whole triple.

When the deployed node is the daemon host, nothing changes.

## The builder field applies only to the daemon host

`optional_nix_builder_spec` (for example `Some.@/etc/nix/machines`) still
offloads a daemon-host build through `--builders`. For any other node it is
ignored, because the target daemon builds with its own settings. Each such
build logs one line on standard error:

```
lojix-nexus: BuilderIgnored.{ <node> TargetStore «<builder-spec>» }
```

and each successful target-store build logs:

```
lojix-nexus: TargetStoreRealized.{ <node> <nix_store_uri> <output> <gc-root> }
```

## What the operator needs

- The SSH login in `ssh_destination` must be able to run `nix-store` on the
  target (a NixOS target has it on the login PATH). The ssh-ng login in
  `nix_store_uri` must be a trusted user of the target daemon for
  `nix copy --derivation` and for forwarded substituter options.
- Retiring a generation does not yet remove its target-side root; remove
  `/nix/var/nix/gcroots/lojix/<daemon-host>/generation-<id>` by hand when the
  closure should become collectable.

## Library consumers

`BuildTarget` gained `TargetStore(TargetStoreBuild)`. `CopyClosureCommand`
gained `closure_origin: ClosureOrigin`. `DaemonRuntime` gained
`with_daemon_host`. The pipeline's `build_target`, `nix_eval_command`,
`nix_build_command` and `copy_closure_command` take the daemon host.


# 7.0.0 to 8.0.0

This major version rides the horizon-rs 0.12.0 → 0.13.0 bump, which changes the
archived layout of `HorizonDefinition`. The repin itself (horizon-rs,
signal-lojix, meta-signal-lojix and the wire break it carries) lands in its own
commit on top of this entry and extends it. The store schema stays v5.

## Rows that no longer decode are quarantined, never served

Two families can hold a `HorizonDefinition`: `deploy-job` (inside
`optional_deploy_submission`) and `nexus-configuration` (inside the test
defaults). Before this release the startup gate decoded every row of every
family and refused the whole store on the first failure, so one in-flight
deploy-job row archived by 7.0.0 would have left Nexus 8 crash-looping on a v5
store that `lojix-reset-store` does not reset.

Now each open reads every family row by row, before anything reads a family
whole. A row that decodes stays. Any other row is moved, in one atomic commit
with its retraction, into the new `quarantined-row` family
(`QuarantinedRowFamily`, schema hash `[13; 32]`) as a `QuarantinedRow` holding
its table, its stored key, its original archive bytes and the decode error. No
earlier layout is carried forward: a quarantined row is evidence only. The
Nexus logs one line per row, on standard error, from the open that moved it:

```
lojix-nexus: RowQuarantined.{ deploy-job 19 «<decode error>» }
```

**The configuration row is rebuilt.** When the `nexus-configuration` row is the
one set aside, the Nexus seeds the row again from its built-in configuration —
the same value a fresh store receives — and logs
`lojix-nexus: NexusConfigurationRebuilt.{ nexus-configuration BuiltIn }`. The
Nexus reads no startup archive (the `lojix-write-configuration` archive belongs
only to the reset unit), so the built-in configuration is the one source it
has. A layer that an ordinary or meta `Configure` had added is lost with the
row; its bytes stay in quarantine, and ordinary `Configure` is open again on the
rebuilt row.

**What a quarantined deploy job means.** The deployment it tracked does not
resume. Its deployment record and events stay as they were.

**Inspection.** `lojix-inspect-store` now covers every family, including
`deployment-outbox`, `pending-transition-intent`, `nexus-configuration` and
`quarantined-row`. A family with undecodable rows reports
`decode-failed undecodable_row_count=<n> row_count=<m> [<first error>]` rather
than stopping at the first, and the report ends with
`Quarantine quarantined_row_count=<n> undecodable_row_count=<m>`: the rows
already set aside, and the rows the next open will set aside. Run it on a copy
of the live store before the Nexus 8 restart to know both in advance.

**Consumers.** `TableInspectionStatus::DecodeFailed` gained
`undecodable_row_count` and `row_count`. `Store` now reports its opening through
`lojix::quarantine::OpenedStore`, and the quarantine through
`lojix::quarantine::RowQuarantine`.

## The Horizon 0.13.0 repin and its wire break

This release consumes `horizon-rs` 0.13.0 at
`a3ddaf8685b920093a2328b85ba350a04e11477a`, `signal-lojix` 6.0.0 at
`cd164896311af9849e2ddf1cdbdd35b5feedcdd1`, and `meta-signal-lojix` 7.0.0 at
`c0f883c5cc428ce94ffa109fa20a5a28f7902481`, in the root and in every member
manifest; `flake.nix` pins the same `horizon-rs` revision for the fixture
composer. `ethos-zero` and `datom-codec` are unchanged.

Horizon 0.13.0 changes the archived layout of `HorizonDefinition`:
`NodeCapability::TailnetClient` carries a `SecretReference`,
`NodeCapability::TailnetController` carries the certificate authority and the
TLS certificate and key references, `NodeCapability` gains `UsbDownlink`, and
`RouterInterfaces` gains an eighth field, `country_code`. Both socket contracts
embed the definition, so a 7.0.0 client and an 8.0.0 Nexus (or the reverse)
cannot talk: the clients, the Nexus and both Signal contracts deploy together.
The store schema stays v5. A `deploy-job` row archived by 7.0.0 with a Horizon
definition no longer decodes and is quarantined on the first open;
`tests/horizon_layout_fixture.rs` proves it on a store written at the 0.12
layout.

# 6.0.0 to 7.0.0

This release consumes `horizon-rs` `ee8d6f8d27eb6e200504807971ffdd26aaca7ed1`,
`signal-lojix` 5.0.0 at `f7866bf013499503d21491bcdaadaf88ea6c810c`, and
`meta-signal-lojix` 6.0.0 at `b500561f0ce813917366997581412b7a79aebc99`.
Those two Signal revisions change the socket request contract and must be
deployed together with Lojix 7.0.0. A mixed producer/consumer pair is
incompatible. This major version records that wire incompatibility. It is not
evidence for a deployed socket round trip, Realize, or activation.

# 5.0.0 to 6.0.0

**Every method lojix calls now lives in a trait, and `checks/no-inherent-methods.sh`
is a Nix check.** The wire is unchanged: `signal-lojix` 5.0.0 and
`meta-signal-lojix` 6.0.0 are the same pins, the store schema is still v4, and
no request or reply gained or lost a word. What changed is the Rust surface.

## The Nexus announces its readiness

After both listeners are bound and started and before anything is accepted, the
Nexus now writes one line to its standard output:

```
(LojixNexusReady /run/lojix/ordinary.sock /run/lojix/meta.sock)
```

`daemon::NexusReadiness` owns it: `READY` is the head a waiter matches on, and
the two bound socket paths follow. Nothing else about startup changed, and the
line goes to standard output, never to a socket — the wire is still pure signal.

**Why.** `nexus/tests/daemon_configuration.rs` waited on a clock: a five-second
deadline polled every ten milliseconds until a connect succeeded. That deadline
holds on a developer's machine and lies on a loaded remote builder, where the
same test failed while passing locally. The test now waits on the announcement,
and on the child's standard output closing — which is what a Nexus that dies
before readiness does, so a real startup failure is reported at once instead of
after a deadline. The only clock left is a 300-second backstop that exists so a
wedged Nexus cannot take the harness down, and the success path never reaches
it: the same test went from timing out at 300.00s to passing in 0.26s.

**A supervisor should use it.** A systemd unit for `lojix-nexus` can treat this
line as the readiness event rather than assuming the socket appears at some
point after the process starts.

## Bring the traits into scope

Nothing was renamed and no signature moved except where this file says so, but
a trait method needs its trait in scope. A consumer of `lojix` adds the traits
it uses:

```rust
use lojix::{DurableStore, DeploymentLedger, GenerationLedger, EventHistory,
            IdentifierAllocating, TransitionJournal, TestRunLedger,
            NexusPersistable, Payload, Named};
use lojix::schema_runtime::{RuntimeCore, DeployDriving, TestDriving};
use lojix::client::NexusSocket;
use lojix::daemon::NexusReadiness;
```

## The store is read by record kind, not by method name

Eleven readers — `live_generations`, `gc_roots`, `event_log_entries`,
`container_lifecycle_records`, `deployment_records`, `identifier_allocations`,
`deployment_outbox`, `pending_transition_intents`, `test_runs`,
`nexus_configuration_records` and their private twins — were eleven spellings
of one question. They are replaced by one generic reader on `DurableStore`:

```rust
store.records::<LiveGeneration>()?      // was store.live_generations()
store.records::<GcRoot>()?              // was store.gc_roots()
store.records::<DeploymentRecord>()?    // was store.deployment_records()
store.records::<StoredTestRun>()?       // was store.test_runs()
```

`deploy_jobs()` remains its own verb on `DeploymentLedger`, because reading a
deploy job validates its persisted closure path.

The same trait, `LojixRecord`, now carries each family's table name, family
name, schema hash and operator-facing role. The thirty-three module constants
that used to spell those three lists in parallel are gone, and so are the
eleven `register_table` blocks, the eleven startup validators and the eight
`TableInspectionTarget` constants in `inspection.rs`.

One message changed with it: the startup-gate stage for a single-row family is
now `validating identifier-allocation rows` and `validating nexus-configuration
rows`, plural like every other family. `Error::StoreStartupCompatibility`'s
`stage` field is a `String` rather than a `&'static str`.

## Newtypes answer `Payload`

Every `flow_newtype!`, `flow_text!`, `runtime_newtype!` and `runtime_text!`
type — and `OriginRoute` and `EventLogRetention` — implements
`lojix::Payload` instead of carrying its own `new`/`payload`/`into_payload`
triple. `new` now takes the carried value exactly; a text newtype built from a
`&str` uses `From`:

```rust
ClusterName::from("alpha")             // was ClusterName::new("alpha")
ClusterName::new(name_string)          // unchanged, with `Payload` in scope
```

`EventLogRetention::default_policy()` becomes `EventLogRetention::default()`
and `maximum_entries()` becomes `*retention.payload()`.

## Inspection reports are data

`StoreInspection` and `TableInspection` expose their fields directly; their
accessor methods are gone. `inspection.path()` becomes `inspection.path`,
`table.status()` becomes `table.status`, and so on. `table_named` remains, on
`InspectedTables`. `StoreInspector::new(path)` becomes
`StoreInspector { path }`, and `inspect()` is on `StoreInspecting`.

`StoreInspectionCommand` and `StoreResetCommand` are two shapes of one kind and
now share `lojix::OfflineCommand` (`from_environment`, `from_arguments`, `run`).
`StoreResetCommand::from_arguments_with_configuration` moved to
`reconstruction::StoreResetting`.

## What was deleted as dead

- **The effect barrier.** `EffectBarrier`, `RuntimeConfiguration::test_with_effect_barrier`
  and the `await` in front of the pipeline's first effect were the up9b
  decoupling witness. Nothing constructed a barrier any more — the test that
  did is gone — so production carried an always-`None` option and a branch that
  was never taken. All of it is removed.
- `impl NexusPersistable for Store` was five methods that forwarded to five
  identically named inherent methods. The bodies moved into the trait impl.
- `Nexus::root()`, `StoreInspection::catalog()`, `StoreInspection::tables()`
  and `TableInspection::role()` had no callers.
- `NexusWork::memory_write_completed`, `memory_read_completed`, `effect_completed`
  and `NexusAction::reply_to_signal` wrapped one enum variant each; the variant
  is the constructor.

## Conversions are conversions

`JournalStage::from_effect`/`effect`, `EffectResult::flake_resolved` and its
three siblings, `SchemaRuntime::marker`/`memory_marker`,
`SchemaRuntime::configuration_receipt`/`configuration_rejection` and
`SchemaRuntime::reply_meta` are `From` impls now.

## Nexus Core is seven questions, not ninety-seven methods

`impl SchemaRuntime` held 101 methods. Twenty-four of them were verbs of their
arguments and moved there: `RejectionVocabulary` on `RejectionReason`,
`TerminalReason` on `DeployRejectionReason`, `FailureStaging` on `EffectStage`,
`PhaseLifecycle` on `DeploymentPhase`, `ActivationSlot` on `ActivationEffect`,
`TestRunSelecting` on `TestRunLookup`, `GenerationSelecting` on `Selection`,
and `DeployAdmission` on `DeployRequest` — a deploy request now judges itself.
The rest are `RuntimeCore`, `SignalDeciding`, `DeployDriving`, `TestDriving`,
`MemoryApplying`, `MemoryObserving` and `EffectRunning`.

Seven effect types — `NixCommand`, `ClosureCopy`, `Activation`,
`HostActivation`, `UserEnvironmentActivation`, `HermeticCheck` and
`HorizonMaterialization` — share one `Effect` trait. `HorizonMaterialization::run`
takes the `EffectExecution` explicitly like every other effect rather than
reaching into its own configuration for one.

# 4.0.1 to 5.0.0

Repins `signal-lojix` 5.0.0 (`4271b5ced31ea02f11f29b602301832e83cfe6c2`) and
`meta-signal-lojix` 6.0.0 (`35deec4ef0a6d023f2f49464515075779cbb4973`). Both
are wire-breaking; see their UPGRADES.md.

**No production `unreachable!()` remains in the crate.** There were fourteen
(`src/lib.rs` 1, `src/schema_runtime.rs` 13); six more sit in `#[cfg(test)]`
modules and are left, because a test that reaches an impossible branch aborts
one test. Each was decided from the code: either the state it asserted was genuinely
unrepresentable, in which case the types were changed so the site had nothing
left to say, or it was reachable, in which case it now answers the peer.

*Made unrepresentable, site removed.*

- `Store::terminalize_deployment` and `Store::begin_terminal_transition` no
  longer take a `DeploymentLifecycle`. Every caller passed the one that agrees
  with the `DeploymentTerminal` beside it; the new `TerminalOutcome` trait
  reads the lifecycle, the deployment phase and the deploy-job phase from the
  terminal itself. A terminal and a lifecycle that disagree is now
  inexpressible, and `Store::terminal_phase`/`terminal_job_phase` are gone
  with it. **Consumers drop the middle argument.**
- `DeployResumeStage` bears `ResumePoint`: `recorded_phase()` and
  `deploy_stage()`. The resume path had a `matches!` guard and a match that
  had to agree about which three stages have a phase receipt; now it reads the
  one answer.
- `HostActivation::runs_detached_self_activation() -> bool` becomes
  `detached_self_activation() -> Option<DetachedSelfActivation>`. The handoff
  script is total over that type, so there is no action left without one.
- `DetachedActivationOutcome::PendingRegistration` is deleted. `classify`
  never produced it; only the pre-GetUnit lookup did, so
  `DetachedActivationObserver::initial_outcome` now returns
  `Option<DetachedActivationOutcome>` and the registration window is the
  absence of an outcome rather than one of its values.
- `drive_submitted_deploy` folds its `FinishDeployment` special case into the
  one match over the resume stage, dropping a duplicated cursor lookup.
- `SchemaRuntime::fail_pipeline` and `finish_deploy_pipeline` take the deploy
  cursor from their caller, which already holds it.
- `SchemaRuntime::deploy_rejection` takes the `DeploymentIdentifier` its
  caller holds, so a rejection with no deployment to name cannot be written.

*Reachable, now answered.*

- `meta-signal-lojix` gains `DeployRefused.RefusedDeploy`. Three refusals
  name no deployment — the continuation budget exhausted, a completion
  arriving with no correlated cursor, a durable write failing before the
  record exists. Each previously aborted the daemon or fabricated a record.
- Every durable-write failure inside a memory-apply handler now returns
  `WriteRejected(DurableWriteFailed)` instead of aborting; the cause goes to
  the daemon journal.
- `DeploySubmissionOutcome` and `DeployAdmission` each gain a third variant,
  `Refused`, carrying `RefusedDeploy`. Allocating a rejection is itself a
  durable write, and `reject_submission` ended in an `expect`: any deploy
  submitted while the store was unwritable aborted the daemon on the most
  ordinary path a peer has. **Consumers matching either enum add the arm.**
- `SchemaRuntime::reject_active_or_meta` reads the deploy cursor **before**
  clearing it. Clearing first meant every write rejection during a deploy
  aborted the daemon on the following `expect`.
- The four deploy preflights in the engine's own meta routing allocated no
  correlation record and then tried to terminalize one; they now go through
  `reject_submission`, as the synchronous submit already did. The four checks
  live in one `submission_rejection`, so the two paths cannot drift.

**`DeploymentTerminalReason::ClosureCopyFailed`** replaces
`BuilderUnreachable` for a failed closure copy. `nix copy` engages no builder.
`BuilderUnreachable` is no longer produced anywhere; it stays on the wire for
a build-stage failure that is one day classified that way.

**`DeploymentPhaseEvent` is unchanged, deliberately.** The discarded
`_detail: Option<String>` on `DeployPipeline::phase_event` is removed rather
than carried onto the wire: all four callers of `record_phase` passed `None`,
so there was no detail to lose. What would have been phase detail — a stage's
stderr, the command it ran — already rides the terminal record's
`FailureEvidence`, which the event log carries through
`optional_deployment_terminal`. Widening the event would have added an
always-absent field to every phase event in the durable log.

## 4.0.1 — the producer chain settles, and the VM fixture is produced not written

### The repin

Every workspace manifest moves to the final producer heads: `protos` 0.30.1
(`171b21f65337983ab624b7b906397a4f1f92c5a3`), `datom-codec` 0.26.3
(`627db67f2655efd9f786864009955005fd8ab2ad`), `ethos-zero` 8.0.1
(`de3d9928b156f2e1a92d060b7817af201abfdbef`), `signal` 3.0.2
(`8f9a0deb701cebbea518679548df4a795affc918`), `horizon-lib` 0.10.1
(`40d04d2504fee619e9b2b2564b8a769a3a9d6049`), `signal-lojix` 4.1.1
(`5c94485c84d20d5b1496d867a2b40f2d908a02e3`), `meta-signal-lojix` 5.1.1
(`2fdc7742eef200ac3ac3057792f2fa4f4bad9f39`). No wire type and no Rust surface
changed. `Cargo.lock` carries exactly one revision of each of our crates.

### The VM fixture no longer restates the Horizon schema

`checks.same-host-test-activation` carried its Horizon definition as a literal
string in `flake.nix`. That string had gone stale against the `horizon-lib`
this workspace itself pins: its `NodeDefinition` had ten fields where eleven
are required, and `HorizonDefinition::decode` refuses it with
`Arity { expected: 11, found: 10 }`. The check stayed green regardless,
because the deployment it drives selects `Direct` input mode, and a `Direct`
deployment never reads its proposal source — `actualize_horizon` returns
`None` for it in the meta client, and `proposal_source_rejection` requires
exactly that. The fixture proved nothing and said it proved something.

It is now produced by the real producer. `checks/horizon/` holds an authored
`HorizonConfiguration` and `ClusterDefinition`; the pinned horizon-rs
`horizon-compose` turns them into `horizon-definition.datom` while the check
builds, and the test script reads that file back through lojix's own Horizon
reader (`lojix-write-configuration` with a `TestDefaults` naming it) before
the deployment runs. A fixture that has drifted from the pinned schema now
fails at build time, named, instead of booting a guest that ignores it.

Nothing in the package changed. A consumer repins the revision.


## 4.0.0 — behavior is homed on the thing it belongs to

### What changed

lojix enforced neither of the two trait laws. `checks/no-free-functions.sh`
now does, as a Nix check: production Rust carries no module-level free
function except `fn main`. It scans the library and all four workspace
members with each file's `#[cfg(test)]` items removed, so the large
in-file test modules in `src/lib.rs` and `src/schema_runtime.rs` are not
production source and are not read as such.

One hundred and ten free functions were rehomed to get there. Most were
private, and this entry lists only what a consumer outside this workspace
can see: the public Rust surface of the `lojix` library, its two client
crates, and the offline tools. No wire contract changed — `signal-lojix`
and `meta-signal-lojix` are untouched, and a 3.0.0 client talks to a 4.0.0
Nexus unchanged.

Two duplications were the reason for two of the new types. The predicate
"is this a canonical `/nix/store` item root?" had three identical copies,
and "does this text name credential material?" had four. They are now
`NixStorePath`, `InspectedText` and `PercentEncodedText` in
`src/inspected_text.rs`, with the verbs on `StoreItemShape` and
`CredentialBearing`. And `mod ordinary`/`mod meta` in the schema runtime
held eighteen zero-sized `pub struct X; impl X { pub fn new(p: P) -> P { p } }`
shims — a namespace pretending to be a thing, whose every one of forty-two
call sites was the identity function. They are gone.

### The moves a consumer applies

Each is mechanical. Import the named trait (`use lojix::…Trait as _;`) and
rewrite the call.

| Was | Is | Trait to import |
| --- | --- | --- |
| `lojix::single_inline_datom_argument(arguments)` | `arguments.single_inline_datom()` | `lojix::InlineDatomArguments` |
| `lojix::bootstrap::run_from_environment()` | `BootstrapRun::run_from_environment()` | `lojix::bootstrap::BootstrapInvocation` |
| `lojix::bootstrap::decode_single_inline(arguments)` | `BootstrapRun::decode_single_inline(arguments)` | `lojix::bootstrap::BootstrapInvocation` |
| `lojix::bootstrap::run_with_executor(request, &mut executor)` | `request.run_with_executor(&mut executor)` | `lojix::bootstrap::BootstrapInvocation` |
| `lojix::bootstrap::run_with_executor_and_crash(request, &mut executor, &mut crash)` | `request.run_with_executor_and_crash(&mut executor, &mut crash)` | `lojix::bootstrap::BootstrapInvocation` |

`InlineDatomArguments` has a blanket implementation for every
`IntoIterator<Item = OsString>`, so the receiver is whatever the argument
expression already was.

### Additions, which break nothing

- `lojix::LojixNexusConfigurable` gains a provided `runtime_directory()`.
  Existing implementations compile unchanged.
- `lojix_client::Invocable` and `meta_lojix_client::Invocable` gain a
  provided `budget() -> Budget`. Existing implementations compile
  unchanged.
- `impl From<u64> for lojix::runtime_model::StateMarker`: a commit sequence
  is the whole of a state marker, since the digest is derived from it.
- `impl From<nexus::AsyncMultiListenerDaemonError<lojix::Error>> for lojix::Error`.
- `lojix::adapters::Raisable` is now implemented for
  `ConfigurationReceipt` and `ConfigurationRejection`.

### What is not done

`checks/no-inherent-methods.sh` is written and runnable but is **not**
wired into `flake.nix`, because it does not pass. See the check's own
output for the current sites.

## 3.0.0 — a failed deployment says what failed

### What changed

A `DeploymentFailure` now carries `Option<FailureEvidence>`: the bounded,
redacted text the failing stage printed and, when a subprocess ran, that
process's program, arguments and exit code. It reaches an operator three
ways — the `DeployTerminal` reply, `Query.ByDeployment`, and
`Query.ByEventLog`, which carries the same terminal in its journalled
transition.

Until now every stage failure collapsed into one of eleven generic reasons and
the captured stderr was printed to the journal and dropped. `Eval` and `Build`
both reported `FlakeReferenceMalformed`, which was true of neither; both now
have their own reason, `EvaluationFailed` and `BuildFailed`.

The detail is redacted at the producer: any line containing a credential term
is dropped, and `detail_truncated` says so. Only the last 4 KiB survive — a
Nexus keeps the evidence a retry needs, not a log stream.

`Query.ByDeployment` also answers with the generation that deployment
produced. It previously matched deployment records but no generation at all,
so the question an operator asks after a deployment — what did it put on the
node — had no answer.

`CheckHostKeyMaterial` is gone from the ordinary contract, with its whole
vocabulary. It was a stub reporting an empty mismatch vector for every node,
with no effect behind it and an adapter that discarded the vector regardless.
A security check that always answers "no mismatch" can only mislead. If it is
wanted it returns as an effect-backed verb with its own pipeline stage,
comparing Horizon's published `ssh_public_key` and Yggdrasil key view against
the live host.

### Reconciling a partial failure before a retry

This is the point of the evidence, so read it before retrying anything.

A Lojix terminal is a statement about the **ledger**, not about the target. A
`Failed` at `Activate` means the activation step reported failure; it does not
mean the target is unchanged. The user-environment pipeline sets the profile
before it activates, so a deployment that fails at `Activate` has already
advanced the target's Home Manager profile generation. A host deployment that
fails after `SetBootProfile` has already written a boot entry. The failed
deployment does not enter the live set, so Lojix's live-set query and the
target's actual state disagree — correctly, and on purpose.

Before retrying:

1. Read the evidence. `Query.ByDeployment` on the failed identifier gives the
   command and exit status. The named command tells you which step ran last.
2. Establish the target's real state independently — `readlink -f` the profile
   or `/run/current-system` on the node. Lojix's ledger cannot tell you this
   and does not claim to.
3. If the profile advanced but activation failed, the target holds a generation
   Lojix does not list as live. Either activate that generation on the target,
   or roll the profile back, before submitting a new deployment. Submitting on
   top of an unreconciled partial advance means the next failure has two causes
   and the evidence cannot separate them.
4. Only then resubmit. Lojix allocates a new deployment identifier; the failed
   one stays failed, with its evidence, permanently.

## Horizon 0.9 fixed location

Lojix now decodes Horizon 0.9 definitions, whose nodes end with an optional
declared fixed location. Deployment continues to accept only the composed
`horizon-definition.datom` artifact. A fixed location is authored cluster data
and does not represent a device-derived position measurement.

## 1.0.1 — trait-borne runtime operations

The Nexus runner, peer authority, request worker, deploy/test actors, historical
archive access, and configuration-writer CLI expose their operational methods
through qualifier-named traits. Nexus startup failures are plain diagnostics.
Package and wire behavior are unchanged from 1.0.0.

## 1.0.0 — zero-argument Nexus and separate clients

Lojix now ships `lojix-nexus`, `lojix`, and `lojix-meta` from separate Nexus,
ordinary-client, and meta-client packages. The Nexus discovers its stable Memory,
persists desired configuration plus the meta-Configure marker, and has no Datom
dependency in its package dependency graph; Datom-enabled maintenance programs
live in the separate `lojix-offline-tools` package. Its old startup archive is accepted
only by `lojix-migrate-configuration`, which migrates an exact pre-Nexus v5
store on a byte copy and leaves the source unchanged.

The older upgrade notes below describe their named historical releases. Their
startup-archive instructions do not apply to 1.0.0.

## 0.22.0 — final Protos and Datom composition chain

Lojix 0.22.0 regenerates its private ingress schema as an Ethos Library over
the final `String` and `Integer` data model. Every inline maintenance and
bootstrap request now traverses the bounded Protos → Datom → corporate-value
chain, including canonical bare dotted paths and colon URLs.

## 0.21.0 — generated Datom and materialized Horizon definition

Lojix 0.21.0 replaces the retired text/DOTOS ingress and legacy schema roots
with generated current Datom contracts. Ordinary and owner requests now travel
only in bounded binary Signal frames; the private inspect, reset, bootstrap,
and configuration-writer commands accept their generated typed Datom roots.

For Horizon deployment, provide the externally composed public
`horizon-definition.datom` rather than a `ClusterProposal` document. The
definition must contain the selected cluster node and is projected by Lojix;
the public artifact contains no secret values or secret paths. Every deploy
also supplies `SecretsInput`: use `NoSecrets` for no secret authority, or an
existing absolute non-symlink `SecretsDirectory` owned by the caller. Lojix no
longer derives a sibling secrets directory from the public artifact.


### Durable-store cutover

The generated `SecretsInput` is persisted in each in-flight `DeployJob`, so
0.21.0 opens a v5 store and deliberately refuses a v4 store before any job is
decoded or resumed. It does not migrate historical deploy jobs, event history,
or secret authority. In particular, it never substitutes `NoSecrets` for a
v4 job and never resumes that job under changed meaning.

For a non-destructive cutover, stop `lojix-nexus`; retain its v4 primary store
at its existing configured absolute path; then generate the next daemon startup
archive with a distinct, new absolute `store_path` (for example, a `.v5`
sibling). The typed production writer form is:

```text
lojix-write-configuration 'ConfigurationWriteRequest.{ <ordinary-socket> <ordinary-mode> <owner-socket> <owner-mode> <state-directory> <new-v5-store-path> <daemon-host> NoTestDefaults <new-startup-archive> }'
```

Update the service to use that new generated archive, then start the daemon
only with it. The fresh path is initialized as v5 while the v4 store remains
unchanged. Inspect that retained v4 path read-only with the compatible Lojix
0.20.3 inspector at `46585a2c8303bffe885b1722bfebd97d5353ca17`, which uses its
legacy Dotos ingress:

```text
lojix-inspect-store '(InspectStore <absolute-v4-store-path>)'
```

The v5 `lojix-inspect-store` uses `InspectStore.{ <path> }` and decodes v5
record types; it is not the compatible reader for retained v4 jobs/history. Do
not copy a v4 database into the new v5 path and do not point the v5 daemon at
the old path.

`lojix-reset-store` remains a separate, explicit discard option for a stopped
daemon: it may replace a recognized v2/v3/v4 Lojix store with an empty v5
store. That action discards the old store's jobs and history; archive or retain
the original v4 path first if those records are needed for inspection.

## 0.20.1 — query lookup wire shape

Lojix 0.20.1 preserves the public one-field product shape of
`Query.ByDeployment` and `Query.ByGeneration` while decoding both selectors
into the runtime model. Querying an unknown identifier now completes with the
ordinary typed empty `Queried` reply instead of ending the client exchange at
the wire boundary.

## 0.20.0 — canonical ClusterProposal artifact

Lojix 0.20.0 accepts a Horizon proposal only from a direct regular
`proposal.datom` artifact, whose content is embodied through
`Text<ClusterProposal>`. It no longer accepts a legacy `.dotos` proposal
source. Deploy the matching `goldragon/proposal.datom` and the Horizon 0.5
dependency together, then submit the normal immutable Lojix deployment request
with that exact canonical source path. Observe the returned deployment through
the ordinary Lojix client until its terminal record is `Succeeded`; admission
does not establish the upgrade.

# 1.0.1 to 2.0.0

Lojix takes its wire framing and its Signal kinds from the `signal`
repository. Nothing on the Lojix wire changed: `triad-runtime`'s
`LengthPrefixedCodec` and `signal`'s frame both write a four-byte
big-endian length prefix, so a 1.0.1 client and a 2.0.0 Nexus still
understand each other's bytes.

Three things do change for a consumer of the `lojix` library:

1. `lojix::Error::SignalFrame` now wraps `signal::FrameError` instead of
   `triad_runtime::FrameError`.
2. `lojix::client::SocketExchange` caps a response body at 8 MiB. It
   previously accepted `LengthPrefixedCodec::default()`, which admits a
   `u32::MAX` prefix — the daemon already capped requests at 8 MiB, and the
   client now matches it.
3. `Signal<T>`, `Signalizable`, `ByteViewable`, and `Restorable` come from
   `signal`, not from `signal-lojix` or `meta-signal-lojix`:

   ```rust
   -use signal_lojix::{ByteViewable, Restorable, Signal, Signalizable};
   +use signal::{ByteViewable, Restorable, Signal, Signalizable};
   ```

Deploy by rebuilding; the Nexus and both CLIs may be rolled independently
because the wire is unchanged.

Pins moved to `signal-lojix` 2.0.0, `meta-signal-lojix` 3.0.1, and
`signal` 2.0.0.

`triad-runtime` is still a dependency for the actor listener runtime; only
its frame codec is no longer used here. Its streaming path is untouched.
