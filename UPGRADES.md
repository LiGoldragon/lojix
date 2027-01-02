# 0.34.0 — Owner tools and event-driven recovery

Renew the owner client and daemon together on meta-signal-lojix 0.15.16.
Systemctl, Runuser and NixEnv follow SystemdRun and Bash. Setting one path
retains all the others. The old startup pair can still set just its two
paths. Until explicitly selected, the three additional commands use the
same target lookup as in 0.33.3. There is no Home layout setting. The
[earlier declaration](https://github.com/LiGoldragon/meta-signal-lojix/commit/b2ade8d)
remains in the owner history. Ordinary Signal is unchanged.

The Matrix keeps the existing target-tools bytes. The first additional
selection writes a separate host-tools family. Open only with the daemon
stopped and after the offline trial on a cold copy. Never put an earlier
snapshot back to roll back: an exited unit can still occupy a reused name.
Try the previous reader on a copy of the *current* store before any return.

A retained unit whose Description does not name the recorded closure cannot
settle this deployment. Re-read the node evidence behind the reservation.
A route change starts one coalescing interval; it cannot cancel unit setup
or the first read. After the finite 1, 2, 4, 8, 15 and 30 second delays
there is no retry timer. A local network event, owner wake, or a request
for the held node, deployment or generation starts a fresh observation.
The request waits for that observation, including a status query. A silent
remote return without a corresponding local event and with nobody asking
stays open until such an event occurs. No return sender or new permission
is installed on the target.

# 0.33.3 — Resume observation when a retained unit disappears

A vanished unit sends the job back through the existing fenced evidence
read. Absence does not establish a terminal and no activation is reissued.
For both local and remote held jobs the reconnect pauses are 1, 2, 4, 8,
15 and then 30 seconds, repeating the last pause until settlement or
retraction. The SSH receipt bridge asks for a reply every 15 seconds of
silence and allows three missed replies. Route changes wake an attached
watch but do not abort an in-flight setup or receipt read.

A target shell that finds the configured systemd-run missing or not
executable reports a pre-launch failure. Loss of its reply still calls
for observation. BootOnce failure text drops an accidental plus sign
and spacing.

Horizon 0.28.0 carries optional work memory budgets alongside hardware.
The matched owner client and daemon use meta-signal-lojix 0.15.15. A prior
owner greeting is refused before the changed boxed proposal is read. Renew
both together while idle. Ordinary TestDefaults stays on Horizon 0.27.5.
Its configuration reader uses the unchanged base fields after decoding the
authored proposal. The ordinary contract and Matrix layout stay the same.
Fresh proposals with hardware or budgets store the projected JSON. Existing
jobs retain their recorded inputs.

Before renewal, wait for all jobs to settle. Keep a verified cold copy for
offline trials. Check the new reader on a copy before switching. Publish
budget data only after the new reader serves.

To return to 0.33.2, withdraw the new proposal data, wait for settlement,
and try the 0.33.2 reader on a cold copy of the current store. Switch the
client and daemon back together from outside Lojix, **leaving the current
store in place**. Do not restore the earlier snapshot: it can reuse job
numbers whose exited units still exist and report success without a switch.

# 0.33.2 — Settle a BootOnce that was cut before its unit

Without an exit receipt, Lojix first reserves the exact unit name and
reads PID 1 again to rule out a working activation. A fresh readable
profile that differs from the target only proves failure if the readable
one-shot selection does not point to the target. The failure names the
profile, selection and missing retained receipt; it says nothing about
whether a one-shot was previously armed. An unreadable profile or
selection, or a still-armed target that does not meet the success row, is
held. A matching profile alone is not an end.

# 0.33.1 — Lojix carries the programs its local scripts call (unpublished)

The daemon and bootstrap launchers use paths supplied by their package,
not the service unit's PATH. This includes GNU awk and the other utilities
that read the local loader order and firmware, the systemd journal tools,
and Nix and OpenSSH. The target still runs its own systemd and its own
activation commands. CriomOS needs only the systemd-journal supplementary
group for the new recovery reads; it need not supply these programs to
the Lojix unit. The owner greeting and the Matrix format are unchanged
from the unpublished 0.33.0 candidate.

# 0.33.0 — Host activation keeps its exact exit on the target (unpublished)

ActivateNow, TestActivation, SetBootProfile and ScheduleBootOnce now run
in one PID-1-owned retained target unit per deployment, on the daemon host
and on other hosts. SSH asks PID 1 to launch the unit; its exit does not
stand in for the activation's exit. The target keeps the unit and its main
process result until Lojix has committed the end. A dropped connection
does not stop the unit or cause a second launch. The target needs the
configured systemd-run and its systemd-stdio-bridge on the SSH login's PATH.
Neither changes the request's transport or grants another authority.

The observer uses the local system bus on its own host and that deployment's
explicit SSH route on another host. When a remote receipt channel drops,
it makes a bounded set of reconnect attempts with increasing pauses, then
waits for a local route/link change or owner activity. These events can
reconnect a stale stream as well. Setup is bounded by the existing
reservation deadline. No deployment status is polled, and none of this
waits before daemon readiness. A retained unit that is still active
stays held and Archive says ActivationUnitHeld when that is known. If the
target receipt bus cannot be reached, Archive says NodeUnreachable and
wakes observation; it does not end the deployment. Only that node is
held, not another node or a global pipeline slot. A node that never comes
back remains held. Releasing such a hold is not designed in this release.

An exact exit is preferred to every fallback. When there is no exit to
read, these are the required observations:

| Action | What is read before inferring a successful end |
|---|---|
| TestActivation | The running system is the target; none of NixOS's start, restart or reload work lists remain. The profile is not set. |
| ActivateNow | The running system, persistent profile and persistent loader selection are the target; firmware overrides are clear where applicable, and no NixOS service work list remains. |
| SetBootProfile | The profile and persistent loader selection are the target; firmware overrides are clear where applicable. The running system need not change. |
| ScheduleBootOnce, still armed | Its exact unit is no longer working; the profile and armed one-shot are the target; the booted system is still selected as the distinct persistent fallback. |
| ScheduleBootOnce, spent | Its exact unit is no longer working; its arming receipt is from another kernel boot, no one-shot remains, and the booted system and profile are the target. If a different system booted, the evidence says which one. |

The daemon host reads all its fallback observations locally, even without
SSH. An absent unit alone is not a failure. A confirmed name reservation
and a repeated definite mismatch can end a missing activation; inability
to read does not. Until an ongoing BootOnce unit finishes, Lojix does not
infer that the selector it is still writing failed. Failed observations
name the action without storing its inline shell reader. If the activation
journal cannot be read, the evidence says it is unavailable, not that
there was no output. CriomOS must declare the systemd-journal supplementary
group on the Lojix service for own-unit failure journals.

The default replay limit stays 2,048; independent socket admission is
included. LOJIX_RAW_HISTORY_RETENTION_FILE and
LOJIX_ACTIVATION_RESERVATION_SECONDS_FILE remain unchanged and are noted
for design. Renew the owner client with the daemon: the owner greeting
adds NodeUnreachable to Archive. The ordinary greeting, launch Datom
and Matrix layout are unchanged.
Never return an unsettled store to an older daemon; the settled-copy and
exact return-executable procedure still applies.

# 0.32.8 — Settle interrupted activations by what their own action changed

An ended, retained activation unit still supplies its own exit. Without
that receipt, the recovery reads are action-specific:

| Action | What proves the end without an exit receipt |
|---|---|
| TestActivation | The running system is the target. It does not set a profile. |
| ActivateNow | Both the running system and the persistent system profile are the target. |
| SetBootProfile | The profile and persistent boot selection are the target, with firmware overrides cleared where they apply. The running system need not change. |
| ScheduleBootOnce, still armed | The profile and armed one-shot resolve to the target, and the booted system remains selected as the distinct persistent fallback. |
| ScheduleBootOnce, spent | The exact scheduling unit recorded arming in a different kernel boot, no one-shot remains, and the booted system and profile are the target. If the fallback booted instead, the recorded evidence says what booted; it does not mark success. |

A remote activation reads its evidence in one exchange over the deployment's
recorded route. A same-host switch or test reads the required links locally,
without SSH credentials. After both listeners are ready, when the links
are readable but disagree and the unit is absent, recovery tries to reserve
the exact unit name. A genuine unit that took the name first is followed.
A retained reservation and a second definite link mismatch are required
before ending an absent own activation as interrupted. Unreadable evidence
or an unconfirmed reservation leaves the own job held and logs why. The
next owner deployment for that node or Archive of the held job retries;
query the original deployment for its end.

Only the name reservation needs SSH for own recovery. Its complete attempt
is bounded to 10 seconds by default, also used for SSH ConnectTimeout. An
owner can point LOJIX_ACTIVATION_RESERVATION_SECONDS_FILE at an absolute
file containing one positive decimal number of seconds; it is read on each
attempt. No launch, Signal or Matrix shape changed. Keep the settled-store
and exact-return-executable procedure below before returning to an older
reader.

# 0.32.6

0.32.6 was never fit for use.

# 0.32.5 — Resume the newest phase and prove an own activation's end

After repeated interruptions, resume takes the newest acknowledged intent
for the needed phase by its ordinal. Saved build and copy cursors resume
there rather than repeating evaluation. A reconstruction that cannot
resume is reported and kept; the owner may Archive that job, but not a
running pipeline or a job merely waiting for capacity.

On a same-host restart, a missing unit is not a verdict. If the running
closure matches, the deployment succeeds. Otherwise the exact unit name
must be held by the retained no-op reservation before a different
running closure can support a failure. If the real activation registered
first, follow it. An unreadable lookup or running closure leaves the job
held and reports why. The reservation is not an activation receipt and is
not released by settlement.

No wire, launch Datom or Matrix format changes. The default raw limit
remains 2,048. Return only after settling and with the earlier reader's
actual proposal and separate-store trial.

# 0.32.4 — Complete the audited restart paths

The shipped raw replay limit is now 2,048 entries; no launcher setting is
needed. This keeps the default well below the former reader's automatic
trim cutoff for a same-store return. Keep the settled-store, no-table and
exact return-executable `TrialOpen` procedure below.

Each listener keeps its own accept task, so arrival on one socket does not
cancel an admission on the other. On restart, an Activated job finishes the
generation record and marked terminal from its saved cursor without calling
activation again. If the generation was already written, only the terminal
remains. For a same-host Activating job, PID 1's confirmed absence of the
retained unit produces an interrupted terminal; an unreadable lookup is not
absence.

There is no wire, startup Datom or Matrix format change from 0.32.3.

# 0.32.3 — Keep a transition's source until it is bound

Matrix 0.20.2 lets Lojix own raw replay retention without changing the
stored Matrix policy or format. Under the write gate, Lojix binds each
pending transition to its exact source before advancing the raw history
floor. Public event retirement leaves events that still need acknowledgement.
This covers refused requests that reach the daemon and write a terminal event,
not just admitted deployments.

The shipped raw limit is 4,096 entries. To set it separately, supply an
absolute owner-controlled file path in `LOJIX_RAW_HISTORY_RETENTION_FILE`.
The file holds one positive decimal count. Lojix rereads it at the write
boundary, so replace its content atomically. Use the same setting for
`TrialOpen` as for the daemon. The launch Datom and Signals are unchanged
from 0.32.2.

For a same-store return, first let the candidate recover and settle every
transition. Try the settled store on a **separate copy** with the exact
return executable and its launch settings. Do not start the old reader
directly on a store just left by an abrupt stop: it can prune raw history
during startup before binding pending transitions, especially if the new
limit was raised. Keep the verified pre-renewal copy. A store that already
lost an unbound transition's exact source still refuses to open; there is
no verified repair from that copy alone. Restore a known-good copy and
reconcile effects that happened after it rather than inventing markers.

For a return from the shipped 0.32.3 to 0.32.0, a successful `TrialOpen`
alone is not enough near the shared 4,096-entry cutoff. In the audited
renewal starting with an empty raw log, the return window is the first
3,900 commits from the renewed service's marker.

# 0.32.2 — Restore the six-field Horizon refusal

Horizon 0.27.5 refuses an explicitly written `None` in an appended hardware
position; omit the position when it is absent. Old six-field lines can
no longer be actualized one place off. The ordinary greeting is unchanged.
Use the 0.15.13 owner contract in both the daemon and owner client. The
0.32.0 and 0.32.1 owner clients receive `ContractMismatch`; a 0.32.2 owner
client also cannot talk to either earlier daemon. The proposal is read by
the owner client before sending, so an older owner client is not a substitute.

Until the store repair is in use, send the next deployment or other writing
request only when the previous deployment shows a terminal result **and its
marker**. A request that the daemon refuses can still write. Before stopping,
keep a separate store copy for which the exact renewal executable returns
`TrialOpened`. Launch and Matrix format do not change.

# 0.32.1 — Read authored Horizon hardware

Horizon 0.27.4 reads the optional authored hardware annex and projects the
hardware capabilities without changing the Matrix format or the launch
Datom. The owner greeting moves to 0.15.12; the ordinary greeting is
unchanged. Renew the owner client with the daemon. For a return to 0.32.0,
withdraw authored proposals carrying the hardware extensions before using
the former client and daemon; try the return reader on a separate copy.
Use 0.32.2 instead of this reader: 0.32.1 can accept an old six-field
hardware line with its fields shifted.

# 0.32.0 — Carry the serving LocalMounts shape on the matched branch

Horizon 0.27.0 carries the cluster's optional HomeRoot and each user's
LocalMounts alongside the microphone list. Matrix 31 carries the deploy-job
and desired-configuration families to [32]/[33]. Select `Some.Writer0301`
for an independently identified 0.30.1 store. Its users keep their ordered
microphone lists, its catalog keeps its HomeRoot, and the fields which did
not exist in that archive are empty LocalMounts and an absent cluster root.
Already admitted jobs keep the projection made by their own writer.

0.26.23 uses Horizon 0.23.3 for the embedded archive and Horizon 0.23.4 for
retained proposal snapshots. The latter is a proposal reader, not a second
registered archive writer; the retained Datom stays unchanged.

Use the matched ordinary and owner contracts with the daemon and both
clients. Launch fields are unchanged apart from the added writer choice.
Keep a separate cold state copy and the old closure for rollback.

# 0.30.1 — Format the qualification captures

Format the source of the two exact-writer fixture captures. Their archives
and the Matrix, launch, and Signal contracts are unchanged.

# 0.30.0 — Declare the serving writer and carry microphone permissions

Select `Some.Writer02623` only for a store independently identified as
Lojix 0.26.23 (`6efc9671`). It shares the frozen embedded-Horizon reader
with 0.26.20, not the writer's identity. A checked archive or the shared
family registration is not evidence of which process wrote it. For
published main 0.29.12 (`5ea36ca`), declare `Some.Writer02912`. Trial both
with the same `StoreStartup` that will be passed to the daemon.

Matrix 30 carries the deploy-job and desired-configuration families to
[30]/[31], including main's Matrix 29 [27]/[28]. The physical database
schema does not change. In carried configuration, old users acquire an
empty microphone permission list; a previously admitted job retains its
original projected Horizon and every other field in its cursor. The new
Horizon 0.26.0 producer appends `MicrophoneVolumeSetters` to its authored
user records; new projections include each user's list. USB Wi-Fi is not
part of this revision.

The matched ordinary and owner contracts carry that Horizon definition and
have distinct greetings from their predecessors. Move the daemon and both
clients together; the inline launch structure and authored timeout are
unchanged. Keep the old unit, binaries and a separate cold copy of the
entire state for rollback. After the successful open, remove the writer
declaration on the next startup, keeping the explicit tools. Rolling back
restores the backup, not writes made after it.

When 7wjg resumes, take the common Horizon producer into both contract
mains and upgrade from this Matrix 30 as well as published main's Matrix 29;
carry both user permissions and the unchanged deployment history.

# 0.29.12 — Hold the running system before staging BootOnce

Daemon BootOnce and bootstrap verify that the running systemd-boot supports
`LoaderEntryPreferred` and hold the running entry before changing the
system profile or running the boot writer. A refused hold leaves both
unchanged. The preferred hold works with either generated boot layout,
including a transition from one to the other; a legacy firmware default
cannot override a counted layout's preferred entry. BootOnce requires
the preferred-entry support in systemd-boot 262. The reader still accepts
both boot layouts. Systemd runs the BootOnce shell program without expanding
its arguments, so the shell receives its parameter expressions intact.

No wire, Matrix, launcher, or Horizon change from 0.29.10.

# 0.29.10 — Read counted systemd-boot entries

Reconciliation reads the next system from the old literal boot order or the
new preferred entry and NixOS fallback. It resolves counted files by stable
ID and reads the fallback generation order from the entry contents.
BootOnce and bootstrap use that same reader. On counted layouts, BootOnce
holds the running entry via the preferred EFI setting; ordinary boot/switch
clears that override when present.

No wire, Matrix, launcher, or Horizon change from 0.29.9. Move the daemon and
both clients together.

# 0.29.9 — Declare Nexus startup in one argument

Move the daemon and both clients together. Replace the daemon's zero-argument
invocation and environment-fed startup with one inline Datom:

    { { /run/lojix /var/lib/lojix } <readiness-option> { 30000 } <store-startup-option> }

The directories are absolute, final paths. The launch state directory
selects the store; persisted desired configuration supplies the socket paths
and modes. For a new store, the launch paths seed those defaults. The
external launcher translates systemd's address into `Some.UnixPath.<path>`
or `Some.Abstract.<name>` (without the leading `@`), or passes `None`.
The Nexus does not read the old startup environment. Each client keeps
its own socket variable and one request argument; supply
`LOJIX_EXCHANGE_STARTUP='{ 30000 }'` to both from the same authored number.

The fourth field is `None` or `Some.{ <writer-option> { <systemd-run> <bash> } }`.
For the exact 0.26.20 writer, declare `Some.Writer02620` in the writer
position; for the exact 0.28.3 writer, declare
`Some.Writer0283.NoRetainedJobs` or `Some.Writer0283.Writer02620` as
described under 0.29.6. For a current store, the writer position is `None`;
keep the explicit tools if they are still to be reasserted. Both tool paths
are stored before outbox reconciliation, job resumption, socket binding and
readiness. There is no per-row offline upgrade route.

Stop and independently identify the old writer and keep its executable and
cold backup before opening the store. Rehearse on that cold store with the
exact fourth field of the launch datum:

    lojix-inspect-store 'TrialOpen.{ /review/stopped.matrix Some.{ Some.Writer02620 { /absolute/bin/systemd-run /absolute/bin/bash } } }'

Trial exercises the complete store open, including tool installation, but
does not run a job or change the original. `InspectHorizon` now repairs an
unclean copy before inventorying it. The Matrix 29 [27]/[28] layout and
the Signal request and response positions do not change. The Horizon
architecture is typed in memory and retains the same archived string
representation.

The daemon and both contracts use Horizon 0.25.2. Its user capability is
`UsageBeat`, not `FlowHeartbeat`, and projects as `hasEnabled.usageBeat`.
One node per user may carry it, and that key must carry `AgentStack`.
This release adds no per-user Home activation.

# 0.29.8 — Greet the ordinary and owner contracts

Move `lojix-nexus`, `lojix`, and `lojix-meta` together. Both listeners use
the async Nexus exchange at `192f8398f64157b80bf3c5cdb341b1f5e9d87a33`.
The daemon checks peer authority on the owner socket before greeting.
Each listener accepts only its own authored contract greeting and has no
fallback to raw frames. Both clients require explicit completion; a watch
completes on `Unwatch` and is dropped when its peer departs.

Supply `LOJIX_EXCHANGE_STARTUP='{ <positive-frame-progress-ms> }'` to
the daemon and both clients from one authored CriomOS value, separately
from the predecessor-writer datum and the client socket paths. The old
fixed 10-second whole-request timer is removed: the shared exchange
bounds writes and begun read frames, not the idle wait before a frame.
There is no literal default. The Matrix format and the 0.29.6 writer and
target-tool startup procedure do not change.

# 0.29.6 — Upgrade the declared writer on open

CriomOS declares the stopped store's writer in the launcher environment.
The daemon owns the checked readers and upgrades the store on open, before
reading or seeding current records, recovering jobs or announcing readiness.
There is no offline row-claim, original-bytes, or replacement-blob request
in this release. The procedures in older sections describe those releases;
do not run them on a 0.29.6 cutover.

Identify the predecessor independently from its published writer and
provenance. A family hash or a successful decode is not a writer identity.
Retain the exact old executable and an untouched cold backup for rollback;
the store opened by the successor is upgraded in place. Rehearse first:

    lojix-inspect-store 'TrialOpen.{ /review/stopped.matrix Some.Writer02620 }'

The startup declaration for the running 0.26.20 writer
(`b432377d5ce462fca5c00cef390536ed9b4a84e8`; [5]/[12]) is:

    LOJIX_STORE_STARTUP='{ Some.Writer02620 { /absolute/bin/systemd-run /absolute/bin/bash } }'

Use the host's real, explicitly chosen tool paths. They are stored before
the job runner starts and reasserted idempotently on restart. For the exact
0.28.3 writer (`4ba657a4fb837db40c1c09529561b37422fca0d2`; [16]/[17]), use
`Some.Writer0283.NoRetainedJobs`. If that store contains [18] jobs known to
have been written by 0.26.20 and retained by 0.28.3, declare
`Some.Writer0283.Writer02620` in trial and startup; those jobs use the same
0.26.20 reader as active jobs of that writer. Other old writers, an
unidentified retained job, or a collision are not carried. Once the cutover
has succeeded, switch the writer position to `None` (keep the tool paths).

Upgrade preserves the configuration authority, the whole deployment cursor,
and the exact historical projection and architecture. In 0.28.3 configured
defaults, `AtBoot` becomes `Resident` and `ByHand` becomes `Auxiliary`.
An interrupted open can resume: each active family's rows and new identity
commit together, and restored jobs and their [18] retractions commit together.
The trial receipt no longer has an empty interpretation-list position.
The wire contracts and Matrix format do not change.

**Matrix 29 on main is [27]/[28].** The held `hrtm-029-f28d9e` 0.29.0
line also called its format “Matrix 29”, but it has [19]/[20] and is not
this format. When the 0.31 port is taken up, it must read main's [27]/[28]
Matrix 29, not assume hrtm's other Matrix 29 is main's predecessor.

# 0.29.4 — Keep one handle on the private cold copy

The offline carry inspects its snapshot through the same Matrix handle
that performs the carry. It no longer drops a read-only handle and then
reopens the same inode for writing: a child between fork and exec may
still hold the shared lock. The carry and startup trial both explicitly
unlock the source after capturing its bytes. They keep the source read-only,
and the carry publishes no output until it succeeds. No Matrix format or
wire changes.

# 0.29.3 — Qualify the host-only wire in the recovery VM

The recovery VM checks the typed running-system, system-profile and
selected-system evidence in both the refusal and the successful
reconciliation. No runtime or Matrix behavior changes from the 0.29.2
candidate, which was not landed.

# 0.29.2 — Host-only deploy wire and explicit target tools

The owner wire and Datom now use `Deploy.{ host fields }`, not
`Deploy.Host.{ ... }`. Omit the backend position. There is no standalone
Home deployment or backend reservation; historical receipts remain readable,
and historical pending standalone jobs settle without performing the old
actions. `Retire.UserEnvironment` remains available for cleanup. Owner
`Reconcile` distinguishes `RunningSystem`, `SystemProfile`, and
`SelectedSystem`. Do not mix daemon and client versions across this wire
break.

Matrix family identities and the engine format are unchanged. The private
target-tools row retains the former optional slot's layout. Reads ignore it
and an unset selection never infers a program path. `SetTargetTool` and
`ReadTargetTools` carry only SystemdRun and Bash. A CriomOS qualification
must drop its Loginctl setting and pass these same two authored paths both
to the offline carry and in its restart reassertion.

For this release the offline copy request in the next section takes the
required `{ <systemd-run> <bash> }` selection directly after the destination,
before the row decisions. It stores those paths before making the copy
available to the successor. The restart seeder is not the first writer of
the paths on a carried store: recovered jobs may resume before READY.

Launcher startup still uses Signal 13 without the shared startup readiness
seam. The launcher supplies startup directories and an optional readiness
endpoint as data. The Nexus notifies after both sockets are bound and
started; launches without an endpoint use the same controller.

# 0.26.20 and 0.28.3 to 0.29.1 — media-center 0.7

Lojix uses Horizon 0.25.0 (`cd345a7e`), ordinary Signal 0.14.5
(`6cbed3dc`) and owner Signal 0.15.4 (`f6777fa6`). The composer and the VM
fixture use `MediaCenter.Auxiliary` and the typed session and HomeRoot
positions. Move the daemon and both clients together. Fresh ingress accepts
only current typed proposals; no historical proposal reader is linked into
the Nexus. Do not use 0.28.3 as an intermediate production writer.

Only the deploy-job and desired-configuration families change, to [27;32]
and [28;32]. StoredTestRun and the Matrix engine version do not change.
Both [16;32] writers used by 0.28 qualification had different layouts;
**[16;32] is not a writer** and 0.28.0/0.28.1 are not the 0.28.3
predecessor. Historical [5;32]/[12;32] likewise do not identify 0.26.20.

Inspect a writer-stopped cold copy. Independently identify every affected
row by the running executable's exact source, the family, the physical key
and the full original archive. Retain the old binary and cold source for
rollback, rehearse separately, and recheck those facts on the final copy.
Do not infer provenance from a successful decode, a missing proposal, a
family tag or a version in the filename. A cold store with questionable
provenance or any undecided row is not ready to open.

For the actual supported old writer, Lojix 0.26.20
(`b432377d5ce462fca5c00cef390536ed9b4a84e8` with its Horizon `983976d`),
the offline interpreter takes the original whole archives and a writer claim.
It constructs the new rows itself; do not hand-assemble replacement bytes:

    lojix-inspect-store 'InterpretHorizon.{ /review/stopped.matrix /review/carried.matrix { <systemd-run> <bash> } [ { DeployJob 1 /review/original-job.rkyv IdentifiedWriter02620 } { NexusConfiguration desired /review/original-config.rkyv IdentifiedWriter02620 } ] }'

Use `IdentifiedWriter0283` only for rows independently identified as
`4ba657a4fb837db40c1c09529561b37422fca0d2`, in the [16]/[17] store.
Each writer has a separate checked archive layout and its own pinned
Horizon projector. The tool compares each supplied original to the bytes
in the store before reading it. It preserves the original selected immutable
revision, continuation, receipts, transport and already materialized
references. When a job still needs its Horizon input, the old projector
produces its original JSON and architecture. The successor writes those
bytes as stored; it does not translate the old proposal to Horizon 0.25.
Keep the original archives as part of the migration evidence.

Desired configuration retains its authority bit, socket settings and typed
defaults. The predecessor defaults had no authored session settings or
HomeRoot; the new positions are absent, not guessed. An older media-center
default therefore requires explicit owner configuration before it can be
used for a fresh media-center run. The previous motherboard field has no
destination in the current defaults.

Inspection and trial-open report unresolved rows in both families. The
interpreter publishes neither a partial result nor an overwrite, and
starting the successor does not project, park, or forget unresolved old
jobs. Only after inspection of the finished copy reports
`NoInterpretationRequired` and trial-open agrees should an authorized
operator consider a live handoff. Earlier writer 021 has its historical
interpreter in 0.28.3; the procedure below documents that release, not a
second active ingress schema. No part of this upgrade authorizes a pin,
daemon cutover or deployment.

# 0.26.20 to 0.28.3 — the paired transport line on main

Signal Lojix 0.14.4 (`37d67a00`) and Meta Signal Lojix 0.15.3 (`f11e51ab`)
move with the daemon, clients, tools and fixtures. The wire and printed query
heads change. Use `QueryGenerations.ByDeployment` (or `ByNode` or
`ByGeneration`), `QueryEventLog`, and `QueryTestRuns`, with their own reply
heads. Move the producer and consumers together; do not send old wire frames
to the new peer. The owner can set and read the target tools separately
without changing configuration authority.

This port keeps Archive, same-node activation serialization, the PID 1 reload
watcher and durable settlements. Reconcile keeps the original failed terminal
and records the live system, profile and next-boot evidence separately.
Archive and Reconcile report their own commit, and their refusals report
`CommitSequenceUnreadable` without an invented marker. The launcher retains
its declared PATH. Retired standalone Home deployment inputs are not admitted;
standalone Home retirement remains separate and runs its configured Bash.

The Matrix engine version does not change. The old deploy-job and desired
configuration families at [5] and [12] are replaced by [16] and [17].
The running 0.26.20 writer embeds Horizon 0.23.3 (`983976d`); do not treat it as
the 0.27 reference writer. Review the whole rows on a cold copy and carry them
by explicit interpretation, preserving the continuation and configuration
authority. A pre-materialization job whose old projection differs must carry
the exact predecessor-produced Horizon JSON and architecture in its
interpreted row. Use `DeploymentHorizon::Interpreted` for that input; the
successor writes that JSON verbatim rather than reprojecting it. Jobs that
already hold materialized flake overrides keep their persisted references and
hashes. Fresh requests still supply only a current typed Horizon definition.
The published 0.28.1 port was a qualification candidate, not an upgrade
source; its [16] deploy-job archive is superseded by this one.

Do not start the successor writer with unresolved jobs or desired
configuration. The detailed reference procedure follows; none of it grants a
writer cutover or deployment.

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

# 0.26.19 to 0.26.20

Removes standalone user-environment deployment and its Home Manager activation backend.
Host requests keep their wire layout. Old standalone deploy archives and host requests
with the retired backend receive an unsupported-action refusal before admission; stale
forward-operation cursors settle locally as interrupted without target probes. Historical
records and separate user-environment retirement are retained. No data migration.

# 0.26.18 to 0.26.19

A same-node Home activation finds the shell its launcher runs. The daemon's
PATH carries the programs Lojix's own launchers run by name, ahead of the
host's service PATH. The store format, the Matrix format, both Signal
contracts, both clients, the daemon binary's code and the owner configuration
are unchanged from 0.26.18. Only the package changes: `lojix-nexus` is now a
wrapper that execs the same binary.

The anatomy: the launcher is Lojix's, so the programs it runs are Lojix's to
declare. A host declares only its own tools: Nix, SSH, Git, `hostname`.

- The fault. When the daemon runs as the activated account on its own node,
  the Home profile lock runs as `bash -c "mkdir … && flock … bash -c …"`, and
  every one of these programs is named bare. The CriomOS service PATH named
  no Bash, so the outer spawn failed before the lock with `failed to spawn
  session for bash: No such file or directory`. This is Ouranos deployment
  1104. The remote branch never met it, since its shell is the target login's.
- The flake declares `launcherPrograms`: Bash, coreutils for `mkdir` and
  util-linux for `flock`. `packages.lojix-nexus` and the `lojix-nexus` of
  `packages.default` are a `makeWrapper` of the member's binary with these
  directories prefixed to `PATH`. The binary is the 0.26.18 code, and its
  process name and main PID are unchanged, since the wrapper execs it.
- `checks.user-activation-session` gains a node, atlas, where the daemon runs
  as alpha, the account it activates. Its service PATH holds fake Nix,
  `hostname`, Nix and the NixOS defaults. It has no Bash, like CriomOS's, and
  no `flock`, unlike CriomOS's, so that Lojix's declaration must supply both.
  The check asserts this before it activates. The deployment ends
  `Succeeded`, the activation runs as uid 1201, and the profile names the
  candidate. On 0.26.18, atlas fails with the 1104 message. The first node
  activates other accounts, which takes the remote branch, so it never ran
  the same-node launcher.

# 0.26.17 to 0.26.18

A detached self-switch that fails late leaves a true failed receipt and a node
that runs the new closure; and a generation staged for the next boot stays
BootPending after a later activation took the profile and the boot loader. The
owner's `Reconcile` brings the live set to what the node runs, reading each
place on its own, and takes a closure only as Lojix's own records bind it to
the deployment; an activation seen to take the profile ends the BootPendings
staged before it; and the firmware variables are cleared after a switch that
failed once it had activated. The store format and the Matrix format are
unchanged from 0.26.17: no stored family, row or variant is new. The owner
contract moves to meta-signal-lojix 0.14.9, which appends `Reconcile` and its
two replies; the ordinary contract and the owner configuration are unchanged.
Move the daemon and both clients together before sending `Reconcile`.

The anatomy: the receipt says how the activation ended; the live set says what
the node runs. The two are separate facts, and a late failure is where they
part. Reconcile joins the live set to the node without touching the receipt.

- `Reconcile.{ cluster node deployment closure transport places }`, on the
  owner socket, served on the connection's own task: its node read waits on
  the node, and no launch, completion or Archive waits on it. The places are
  the request's, never derived: the running-system link, the system profile,
  the systemd-boot directory holding `loader.conf` and `entries/`, the
  firmware variable directory, and one Home link per named user.
- Refused before any read, writing nothing: `NodeUnknown`,
  `DeploymentUnknown`, `NodeMismatch`, as Archive; `NotLiveActivation` unless
  the record is a host `ActivateNow` with effect `LiveActivation` that ended
  `Failed` at stage `Activate` or `Succeeded`; `ClosureUnbound` unless Lojix's
  own record binds the closure to it, the failed receipt naming
  `<closure>/bin/switch-to-configuration switch` in its failed command or in
  the journal of the unit that ran it, or the deployment's recorded generation
  being that closure; `GenerationRecorded` when the deployment's generation is
  recorded otherwise than as the Current of the closure;
  `DeploymentSuperseded` when a later deployment of the node activates, ended
  or not; `DeploymentInFlight` while a job holds the node;
  `ObservationSourceInvalid` for a closure that is not a canonical store-item
  root, a place that is not absolute or holds a `..` step or a control
  character, or an unusable route.
- The node is read once, over the request's SSH destination, by one POSIX
  shell script that writes nothing. Each observation is its own line, and one
  that fails is reported while the others go on: the running system and the
  system profile (`Closure`, `Other.path` or `Unreadable.reason`); the boot
  selection, the `loader.conf` default, the firmware default and one-shot
  entries, and the system the selected entry boots, the one-shot entry when
  set, else the firmware default, else `loader.conf`'s last default, as
  systemd-boot takes it, read from that entry's `init=<system>/init`; and
  each Home, the link's target and whether the
  closure's requisites hold it (`Embedded`, `NotEmbedded` or `Unreadable`). A
  selected entry that is a pattern, a saved choice or no file, a firmware
  variable that cannot be read, a firmware directory where the boot loader's
  `LoaderInfo` is not visible, or an `init=` that names no system's init is
  reported unreadable, never resolved to another entry. Each key is printed
  once; a report with a line of no known form or a key twice is malformed,
  since a value read on the node may hold a line break, and is answered as a
  node that could not be read. A node that cannot be reached is
  `NodeUnreadable`, every reading saying what the read reported.
- The generation is recorded Current only when the node runs the closure and
  the system profile holds it, the two facts an ended `ActivateNow` leaves
  that the live set's slots mean; otherwise `ClosureNotLive`, with the
  observation. It takes the deployment's own identifiers, the record's
  artifact, effect and revision, and the request's closure, with its GC root,
  unless it is recorded already as the Current of the closure, when nothing of
  it is written. Every other Current of its node and environment is demoted to
  Recent; the BootPendings staged before it are demoted too only when the
  selected boot entry starts the closure, since a one-shot or a default that
  starts another system is still the next boot. The Homes are reported and
  decide nothing. The write gate checks again, in the commit, that the
  generation is not recorded otherwise, that no later deployment of the node
  activates, which would have been admitted during the read, and that no job
  holds the node. The record keeps no flake reference, so a generation it
  records names none. The reply is `Reconciled` with the record exactly as it
  was, its terminal and both markers unchanged, the generation, the
  observation and the demoted generations, none when there was nothing to
  end; the daemon logs `lojix-nexus: Reconciled.{ cluster node deployment
  closure [ demoted ] }`.
- An activation seen to take the profile ends the BootPendings staged before
  it. A generation whose effect leaves its closure on the profile
  (`LiveActivation`, `BootProfile`, `BootOnceProfile`, `ProfileOnly`),
  recorded from an end this daemon saw, demotes to Recent, with their GC
  roots, every BootPending of its cluster, node and environment with an older
  generation, in the commit that records it. A BootPending is the closure on
  the profile not yet running, and the profile holds one. An end the daemon's
  start or an Archive found, a `TestActivation`, and a BootPending newer than
  the generation demote none. In 0.26.17 every staged generation stayed
  BootPending, on Ouranos 1008, 1010, 1033, 1066 and 1072 at once.
- A pinned GC root keeps its pin when its generation is demoted, from Current
  as from BootPending: only retiring the pin releases it. In 0.26.17 a
  demotion rewrote a pinned root to Recent.
- The firmware variables are cleared after a switch that failed once it had
  activated. The detached self-switch reads the running system before it,
  keeps `switch-to-configuration switch`'s failure in `switch_status`, and,
  when the switch failed, runs the boot-loader variable step only if the
  running system was not the closure before and is the closure after: a switch
  writes the boot entries before it activates, so it has written them, and an
  override left in a firmware variable would compete with them. One that
  failed before that leaves the overrides, and logs the step not applicable.
  The unit exits with the switch's status when it failed, else the step's. In
  0.26.17 any failed switch ended the script before the step.
- The fixture `same-host-activation-recovery` qualifies it: a BootPending
  generation; stale firmware overrides naming an entry that exists; then a
  self-switch whose candidate writes its boot entry and its Home, makes itself
  the running system and then fails with exit 4, the daemon killed and
  replaced while it runs; the receipt `Failed.Activate` with exit 4; both
  overrides gone; Reconcile refused `NotLiveActivation` for the staging,
  `ClosureUnbound` for a closure the receipt does not name and for another
  deployment's closure, `DeploymentSuperseded` for the earlier activation,
  and `ClosureNotLive` while the running system is another; then `Reconciled`
  with each reading `Closure`, the Home `Embedded`, the earlier Current and the
  BootPending demoted; asked again, `Reconciled` with nothing demoted; the
  receipt unchanged, markers included, before and after a successor.

What is left:

- A foreground Boot or Switch on another node still ends before the firmware
  step when its switch fails; its ssh call joins the profile and the switch
  with `&&`, so a late failure is not told from an early one there.
- A node read waits on the node with no deadline of its own, holding one of
  the owner connections until the node answers or its SSH session ends.
- A detached unit an Archive ended before PID 1 held it can still switch
  later; a read made at that moment may see either system.
- The route and the places are the owner's: Lojix reads the node and the
  paths it is sent to, and does not prove they are the named node's.
- A receipt binds its closure only while its evidence still carries the
  switch line; a 0.26.17 receipt whose journal tail lost it, or a failure an
  Archive settled with no journal, answers `ClosureUnbound`.
- The self-switch leaves the firmware overrides after a failed switch to the
  closure already running, and after a switch that wrote its boot entries and
  exited 100 without activating, as 0.26.17 did after every failure.
- The boot read takes an entry that names the closure's `init` as the next
  boot without checking that its kernel and initrd load.

# 0.26.16 to 0.26.17

A node's resumed jobs wait for its node read, every node read ends with its
job, and Archive settles a held unit that has ended. The store format, the
Matrix format, both Signal contracts, both clients and the owner configuration
are unchanged from 0.26.16.

The anatomy: at the start, a node's node read comes before its resumed
pipelines, and any node read ends when its job does. Archive settles whatever
it can read as ended.

- The start goes in two passes over the jobs, both in deployment order. The
  first pass handles the same-host units, as before, and starts every
  node-read settlement, recording in the `DeployJobs` actor that a node read
  is in flight for that job's cluster and node, one count per read since a
  node can have more than one. The second pass handles the pre-activation
  jobs and the terminal rows: a pre-activation job waits in the actor's queue
  if its cluster and node has a node read in flight, or if the cap is full.
  In 0.26.16 a node's resumed pipeline could run beside its node read, and the
  read could return after the pipeline switched and record the older
  generation `Found`, promoting it over the generation the node ran.
- The launch rule. When a settlement task ends, whether it committed, found a
  terminal, was retracted or failed, it tells the actor with a message naming
  its cluster and node; the actor lowers the count and launches the waiting
  jobs. In deployment order, a waiting job is launched when the cap has room
  and no node read of its cluster and node is in flight. A job that cannot
  launch keeps its place, and a later job may launch past it. The same rule,
  `launch_waiting`, runs on `DeployCompleted` and on the settlement's message.
- Every node read ends when its job ends. Both node reads, `/run/current-system`
  and the Home profile, are raced against the retraction of their job, as the
  journal read is. A job retracted before the read returns commits nothing:
  the settlement ends as `JobRetracted` and tells the actor. The read's
  process is killed when the read is dropped, by the command's own
  `Abandonment::Kill`. In 0.26.16 Archive could free a job in the store while
  its read, holding the Home profile lock, still blocked the next
  deployment.
- The Home profile is read without the lock. The read takes no profile lock,
  local or remote: a symlink is read whole, since `nix-env --set` replaces it
  by a rename. The remote command is the mediation by authority alone, run
  directly for the user's own login and through `runuser --login` for a root
  login, and the local command is the bare `readlink -e`. The profile and
  activation commands keep the lock. This corrects the 0.26.16 section, which
  says the Home read runs with its lock.
- Archive settles a held unit that has ended. Archive asks PID 1 what it
  holds of the unit, not only whether it holds it, over the system bus and
  through the proxies the observer classifies a unit with. A unit PID 1 does
  not hold gets the vanished terminal, as before. A held unit that ended
  `Succeeded` is settled by its result: the terminal is `Succeeded`, and for a
  persisted host `ActivateNow` the generation is recorded `Found`, by
  generation order. A held unit that ended `Failed` gets the `Failed` terminal
  of that failure, with no journal read, since Archive reads no journal. The
  commit takes the settlement gate after checking the record for a terminal,
  and shares its recording with the observer's and the start's settlement:
  the generation under its witness, then the terminal. Afterwards PID 1's
  receipt is released, as the observer releases it, spawned and not awaited,
  over the connection that read the unit. A unit that runs, is missing or is
  unreadable is refused `ActivationUnitHeld`, and a unit PID 1 could not be
  asked about `ActivationUnitUnreadable`, as before. The reply is `Archived`
  with the record as it now stands. This is the way out of a bus outage: once
  the bus is back and the unit has ended, the operator's Archive settles a job
  whose observer could not be set up or replaced; in 0.26.16 the job waited
  for the next start.

What is left:

- An observer that could not be set up or replaced leaves its job until
  Archive, once the unit has ended and the bus is back, or until the next
  start; the job holds its node until then.
- The start's node read and its journal read have no deadline, and a deadline
  would be owner configuration. A resumed job of a node waits while that
  node's read is in flight, so the wait has no deadline either; Archive of the
  interrupted job ends the read and launches the waiting job.
- `/run/current-system` and the Home profile path are fixed in code, as the
  line's other target paths are; in the 0.31 line they would be owner
  configuration.
- Two activations of one node admitted by 0.26.8 and overlapping are recorded
  by what each witness knows, as in 0.26.8.
- The two store defects named under 0.26.14 are their own fault.
- Archive racing a registration still outstanding is the owner's word.

# 0.26.15 to 0.26.16

What the start finds, what it cannot follow, and what an observer is waiting
on. The store format, the Matrix format, both Signal contracts, both clients
and the owner configuration are unchanged from 0.26.15. Interrupted is no new
wire word: it is a `Failed` terminal, stage `Activate`, reason
`ActivationFailed`, whose evidence detail begins `interrupted:`.

The anatomy: what the daemon sees end is recorded as it saw it; what the start
finds is recorded by generation order. The start settles every activation it
cannot follow by reading the node, and a job it cannot resume for capacity
waits its turn. An observer ends exactly when its job ends, whatever it is
waiting on.

- Two ways an end is known. `record_activation` takes an `ActivationWitness`.
  `Seen`: this daemon saw the end, because its pipeline ran the activation or
  an observer followed the unit and read its end, an observer attached at
  dispatch whatever its first read finds and one attached at the start from
  its second read on. A `Seen` Current takes its slot and demotes every other
  Current of its cluster, node and environment, whatever their generation.
  `Found`: the start found the end already there, either a same-host unit it
  read ended or the node read below. A `Found` generation is recorded by
  generation order: older than a Current of its node and environment it is
  Recent, its GC root too, and demotes nothing; otherwise it is Current and
  the older Currents are demoted. This corrects the 0.26.15 section, which
  recorded every activation by generation order: the ordinary pipeline and a
  followed unit are `Seen` again, as in 0.26.14 and earlier. A pre-upgrade
  job resumed by the start whose pipeline switches last, though it is the
  older generation, is Current. The planned upgrade is as audited: 1042,
  found ended at the start, is newer than 1040 and becomes Current, and the
  upgrade's own deployment, followed by its observer, then becomes Current.
- The start settles every activation it cannot follow by reading the node.
  An Activating job that is not a same-host detached unit is read in a task
  of its own, over its own stored transport and never a derived route; the
  start never waits on the read, and the job holds its node until its
  settlement commits. A host `ActivateNow` or `TestActivation` runs
  `readlink -e /run/current-system` through the job's SSH destination. A
  user-environment `ActivateNow` or `SetProfile` runs
  `readlink -e "$HOME/.local/state/nix/profiles/home-manager"` as the job's
  profile command runs, local or remote, with its mediation and its lock. A
  host `SetBootProfile` or `ScheduleBootOnce` never makes the node run the
  generation, so it is not read. The node runs the generation when the
  read's trimmed output equals the job's closure path. If it does, the
  generation is recorded `Found`, with the slot of the job's action
  (`ActivateNow` and the user actions Current, `TestActivation` Recent), and
  the terminal is `Succeeded`. Otherwise the job is Interrupted: the terminal
  is `Failed.{ Activate ActivationFailed Some.evidence }`, the evidence names
  the read's command and the exit code if any, and its detail begins
  `interrupted:` and says that the node runs another path (naming it, the
  generation and its closure), that the node could not be read (with what the
  read reported), that nothing on the node shows the action's end (the boot
  actions), or that the job records no closure path to compare with. A failed
  read is Interrupted too. The commit takes the store's settlement gate,
  checks that the deployment record holds no terminal, and then records the
  generation, if any, and the terminal; with the terminal recorded the node is
  free. One line is logged per settlement.
- Archive accepts an Interrupted job. An Activating job that is not a
  same-host detached unit, and that no pipeline of this daemon runs, is ended
  as the operator's word, with no read of anything: its terminal is the
  Interrupted one, with the detail `interrupted: archived by the owner` and no
  command. A same-host detached unit is as before: PID 1 must not hold it, and
  it gets the vanished terminal. Unchanged: `DeploymentPipelineRunning` for a
  job a pipeline of this daemon runs, and `NotSameHostActivation`, the
  contract's existing word, for a job not in its Activating phase. Archive's
  terminal write takes the settlement gate and checks the record again for a
  terminal, as the start's settlement does, so Archive and a settlement still
  in flight commit one at a time and the second commits nothing.
- A job the start cannot launch for capacity waits its turn. A pre-activation
  job that the start cannot launch because the cap is full waits in the
  `DeployJobs` actor, in deployment order, and keeps holding its node: it is
  admitted work. When a pipeline ends, the actor launches waiting jobs while
  it is under the cap, exactly as the start does, through `resume_deploy_job`.
  In 0.26.15 such a job stayed unlaunched for the whole daemon run.
- A read that fails is made again at once. A read, lookup or properties,
  that fails on an asking connection drops that connection. If the connection
  was not opened for this read, the read is made again at once on a fresh
  connection; only a read that fails on a connection opened for it waits for
  the next wake. It is one immediate retry, not polling. When the listening
  streams end and the observer listens afresh, it drops the asking connection
  too, and the read that follows opens a fresh one.
- An observer ends when its job ends, even in a journal read. The observer's
  read of a failed unit's journal before settlement is raced against the
  store's retraction signal, registered before the job was last read. If the
  job is retracted and a read then finds it gone before the journal read
  returns, the observer ends without settling and drops its connections. The
  journal read's process is killed when the read is dropped; no other command
  is, so a dropped remote switch is not killed. The terminal commit itself is
  not raced: the observer's own commit retracts the job. The start's
  found-ended settlement takes the same race.
- Every attempt to retract a deploy-job row is signalled, whether its commit
  returns `Ok` or `Err`, since Matrix can commit and then fail in its history
  maintenance. A woken observer reads its job and ends only if it is gone, so
  a spurious signal costs one read.

What is left:

- With the system bus unreachable when an observer must connect, its job waits
  for the next start and holds its node until then.
- The start's node read and its journal read have no deadline, and a deadline
  would be owner configuration. Archive accepts a job whose node read has not
  returned; a same-host unit PID 1 still holds is refused, as before.
- `/run/current-system` and the Home profile path are fixed in code, as the
  line's other target paths are; in the 0.31 line they would be owner
  configuration.
- Two activations of one node admitted by 0.26.8 and overlapping are recorded
  by what each witness knows, as in 0.26.8.
- The two store defects named under 0.26.14 are their own fault.
- Archive racing a registration still outstanding is the owner's word.

# 0.26.14 to 0.26.15

One activation per node, and what follows from it. The store format, the
Matrix format, both Signal contracts, both clients and the owner configuration
are unchanged from 0.26.14.

The anatomy: an activation holds its node from admission until its terminal is
recorded. Under that rule generation order is switch order, so every end is
recorded by generation order and the observer's watch is gone. The start of
the daemon follows every unit it does not find ended, and an observer ends
exactly when its job ends.

- One activation per node. An activating request, a host `TestActivation`,
  `ScheduleBootOnce`, `SetBootProfile` or `ActivateNow`, or a user-environment
  `SetProfile` or `ActivateNow`, is refused with `DeploymentInFlight` while any
  deploy job of the same cluster and node that activates has no terminal in
  its deployment record. A host activation and a user-environment activation of
  one node exclude each other. Each job is classified from its own stored
  request; a job whose stored request is missing counts as activating.
  Realize and Evaluate never conflict and are never refused by it. The
  refusal is the existing `DeploymentInFlight` rejection, and the existing
  refusal while a retirement job of the node exists stays. The rule is the
  0.30 line's.
- What holds a node is one rule: a deploy job of the node whose deployment
  record holds no terminal. The activating admission counts the activating
  jobs among them; the Home-retirement admission counts every one. This
  changes retirement: a request reads the store and nothing else, and a deploy
  job holds a Home retirement until its terminal is recorded, whatever PID 1
  says of its unit. A stuck job holds its node until Archive or the next
  daemon start settles it, as in the 0.30 line. The admission's read of PID 1,
  `ended_jobs`, is removed.
- Recording is by generation order. The Live and Retained distinction, the
  observer's watch, and every place that set or broke it are removed. A
  generation older than a Current of its cluster, node and environment is
  recorded Recent, its GC root too, and demotes nothing; any other becomes
  Current and the older Currents are demoted. One rule applies to every
  activation, whether its observer read the end, the start found it, or the
  pipeline ran it. Under one activation per node an activation's generation is
  newer than every Current of its node when it ends. For jobs admitted before
  0.26.15 this is 0.26.14's Retained rule, which settles the planned
  upgrade's handoff, deployment 1042 and then the upgrade's own deployment, in
  deployment order. A change of PID 1's bus name still wakes an observer to
  read again, and means nothing more.
- The start follows every unit it does not find ended. `RetainedRead::Leave`
  is gone: a unit PID 1 does not hold is followed, as in 0.26.8, because the
  command that registers it may still be outstanding. The observer's
  name-filtered `UnitNew` and its property subscription on the computed path
  are in place before its first lookup, so it hears the registration.
- An observer's lifetime. The store signals the retraction of any deploy-job
  row, a terminal acknowledgement, Archive or any other, and an observer waits
  on that signal beside its announcements; it reads its job and ends when the
  job is gone, with no polling and no timer. The signal is registered before
  the observer reads its job, so a retraction between the read and the wait is
  not missed. A failed read, lookup or properties, drops the asking
  connection; the next read opens a fresh one, and there is one asking
  connection at a time. When the listening connection's streams end the
  observer opens a fresh listening connection, subscribes again on the
  computed path and to owner changes, and then reads; if it cannot connect or
  subscribe it logs one line and ends, and its job waits for the next start.
  An observer holds at most two connections. A unit PID 1 reports gone after
  it was found is waited for again, as an absent one is. Archive is unchanged:
  it is the owner's word that a job is gone, and its retraction ends the
  job's observer.

What is left:

- With the system bus unreachable when an observer must connect, its job waits
  for the next start and holds its node until then.
- The start's read of a failure's journal has no deadline. A deadline would be
  owner configuration.
- The two store defects named under 0.26.14 are their own fault.
- Archive racing a registration still outstanding is the owner's word.

# 0.26.13 to 0.26.14

Three corrections to what 0.26.13 left. The store format, the Matrix format,
both Signal contracts, both clients and the owner configuration are unchanged
from 0.26.13. The anatomy of 0.26.13 stays: a deployment's end is settled by
one owner, its observer or the start of the daemon for a unit already ended,
and a request settles nothing, starts no observer and only reads.

- Live is an unbroken watch. An observer records its generation Live only
  when it reads the end within a watch of the unit that nothing interrupted.
  A watch starts at a sighting: the pipeline's dispatch of the unit, or any
  successful read that classifies the unit running, including the start's
  first read, which is now carried into the observer the start hands on (0.26.13
  dropped it). A watch is broken by a read that is unreadable, by a lookup
  that fails and by PID 1's bus name changing hands; a later running read
  starts a new watch. Every other end is recorded Retained, and a Retained
  generation never replaces a newer Current. This replaces the one-time
  `saw_running` mark, which an interruption did not clear.
- A recorded terminal does not hold the node. A deploy job whose deployment
  record already holds its terminal, bound by a commit whose acknowledgement
  did not follow, does not refuse a Home retirement, as a job whose unit has
  ended does not. This is a read under the store's write gate; nothing is
  written about the job.
- An observer neither misses its end nor outlives its job. It subscribes to
  the unit's property changes, at the object path systemd computes from the
  unit's name, before its first lookup, so a lookup that fails still hears a
  completion announced as a property change alone (a different path from
  GetUnit is logged). It reads its job before its first lookup and after every
  wake, and ends when the job is gone. The start of the daemon attaches no
  observer to a unit PID 1 does not hold (`NoSuchUnit`): the process that
  dispatched it is gone, and the job is left to Archive. It does attach one
  when its first lookup fails; the observer waits on its wakes and asks again.
  A process has at most one observer per deploy job, and every observer ends
  when its job ends.

What is left:

- A misrecord is possible only when two switches of one node overlap in time
  and one of them was interrupted: an interrupted watch reads its end late,
  and it is then ordered by generation identifier, not by when it ended.
- An observer whose final read fails while PID 1 stays on the bus, and that
  has no announcement after it, waits until the next daemon start. Its job
  does not hold the node once the unit has ended.
- No deadlines: a Home-retirement request's reads of PID 1 and the start's
  journal read have none.

Two store defects, older than this line, are their own fault and are not
addressed here: a retirement's recovery of pending transitions can reverse
another deployment's acknowledgement, and compaction of the commit log can
stop a terminal from binding.

# 0.26.12 to 0.26.13

One settler per deployment. The store format, the Matrix format, both Signal
contracts, both clients and the owner configuration are unchanged from
0.26.12.

Every finding that held 0.26.10, 0.26.11 and 0.26.12 lay in one mechanism
0.26.9 added: a request settled ended activations itself, racing the
observer, and each revision that guarded that race added another. This
revision removes the mechanism.

- A deployment's end is settled by one owner: its observer, which the
  pipeline starts when it dispatches the unit, or which the start of the
  daemon starts when the unit is still running. When the start finds the unit
  already ended, the start settles it. A request settles nothing, starts no
  observer and writes nothing about another deployment.
- Live is the settler's own knowledge. An observer records its generation
  Live only when one of its own successful reads found the unit running
  before the read that found the end. Every other end is recorded Retained:
  an end found on an observer's first successful read, an end read after an
  unreadable first read, and an end the start read on a unit already ended.
  A Retained generation never replaces a newer Current.
- A Home-retirement request reads PID 1 once for the deploy jobs of its node
  that no pipeline of this process drives. A job whose unit has ended, or
  which PID 1 no longer holds, does not hold the node, and the retirement is
  admitted past it; a job whose unit is running or could not be read still
  holds it. Nothing is written about the job: its record waits for its own
  settler. A deploy request reads nothing, and a deploy job does not refuse
  a deploy.

Removed, because nothing needs it once a request settles nothing: the
settlement at admission of both requests, admission's recovery of a pending
terminal, the registry of observers (with its replacement of an observer, its
seen-running evidence, and the abort on archive and on admission), the choice
to settle without reading a failure's journal, and the killing of the
journal's SSH child with its observer.

Kept: the watcher of 0.26.9 to 0.26.12 (exact `UnitNew` filtering, separate
listening and asking connections, uncached reads, every stream read while
waiting, the wake on a change of PID 1's bus name, subscribing before the
first lookup, waiting through a failed lookup and an unreadable read), the
settlement gate and its typed `Settlement`, the finishing of the settler's own
half-written terminal, the observer's exit when its job is gone, and the
release of PID 1's receipt over the connection that read the end.

What is left:

- An observer that dies, with its bus connection, leaves its deployment for
  the next start of the daemon. It no longer holds a Home retirement once
  PID 1's unit has ended.
- Two concurrent host deployments of one node whose ends are both read late
  are ordered by generation identifier, not by when they ended.
- A Home-retirement request's reads of PID 1 and the start's journal read
  have no deadline.

# 0.26.11 to 0.26.12

Four corrections to what 0.26.11 added. The store format, the Matrix format,
both Signal contracts, both clients and the owner configuration are unchanged
from 0.26.11.

- A settlement is Live only when this process saw the unit running. The
  in-memory registry that holds the observers also holds, per deployment, the
  evidence that this process saw its unit running: it is set when the pipeline
  dispatches the unit and whenever a read (an observer's, the start of the
  daemon's, an admission's) finds it running. A read that was interrupted, a
  unit not yet registered and an end already there set nothing. A settlement
  records Live when that evidence is held and Retained otherwise, whichever
  path settles, so an old receipt found by an observer after an unreadable
  first read no longer demotes a newer Current, and a unit this process saw
  running is Live when an admission reads its end first. The evidence is
  dropped when the settlement is Committed or AlreadyTerminal, and when the
  deployment is archived.
- An admission finishes a pending terminal whatever the job's phase. Binding
  a terminal moves the job out of Activating, so an admission that looked a
  unit up only for Activating jobs skipped a deployment whose settlement had
  failed after binding. For each job of the node, an admission now first
  finishes any terminal transition not acknowledged, with no D-Bus involved,
  and only then reads the unit.
- A healthy observer replaces the one registered. An observer is offered only
  after a successful read of the unit, so the newest is the one known to
  follow it: a stalled lookup, a failed `Manager.Subscribe` at dispatch, an
  unreadable final announcement or a dead asking connection is repaired by
  the next admission's fresh read. The pipeline's dispatch and the start of
  the daemon use the same replacement.
- An observer does not outlive its deployment. Before its first lookup it
  reads the store, and ends at once when its deployment's job is gone. The
  SSH command that reads a failed end's journal is killed when its future is
  dropped, so an aborted observer leaves no child behind.

What is left:

- Two concurrent host deployments of one node whose ends are read late are
  ordered by generation identifier, not by when they ended.
- The D-Bus reads at admission have no deadline. A timeout would be
  configuration, and PID 1 reexecuting fails a call rather than hanging it.
  Admission's D-Bus reads (connection, subscription, lookup and property
  reads) still run inside the `DeployJobs` actor, one admission at a time,
  so a manager or broker that does not answer stalls the admissions, archives
  and pipeline completions behind it. This is accepted for this line.
- The journal read of a failure at the start of the daemon has no deadline.

# 0.26.10 to 0.26.11

Five corrections to what 0.26.10 added. The store format, the Matrix format,
both Signal contracts, both clients and the owner configuration are unchanged
from 0.26.10.

- A live end is recorded Live, and only a late read is Retained. 0.26.10
  recorded every settlement as Retained, the observer's too, so an older
  pipeline that switched after a newer one was recorded Recent while it was
  what ran. The observer's end, read after it attached, is Live: that
  generation is Current and the newer one is demoted. An end already there
  when PID 1's receipt is first read, at the start of the daemon or at a
  request's admission, is Retained, and a newer Current outranks it.
- A terminal that is bound and not acknowledged is finished, not taken as
  settled. Binding writes the terminal's marker before dispatch, journal and
  acknowledgement, and only the acknowledgement retracts the job. A
  settlement that finds the terminal with its transition intent not
  acknowledged now finishes that transition, which is idempotent over every
  crash boundary, and is Committed. It is AlreadyTerminal only when no such
  intent remains and the deployment's job is retracted; a terminal with no
  intent and its job still present is Retained with an invariant error, and
  nothing is cleaned.
- The observer is subscribed before it first asks. Its `UnitNew` and the
  ownership of `org.freedesktop.systemd1` are listened to before the first
  `GetUnit`. A `GetUnit` that fails for any reason but `NoSuchUnit` no longer
  ends the observer: it waits for the next announcement and asks again. The
  unit's property changes are subscribed once its path is known and are read
  with the other two. A stream that ends still ends the observer, which logs
  that it did; the next admission that finds the unit running attaches a new
  one.
- A deployment has one observer. The daemon keeps the running observers by
  deployment identifier. The pipeline's dispatch, the start of the daemon and
  an admission that finds the unit running each start an observer only when
  the deployment has none unfinished. A request that settles a deployment
  from PID 1's receipt ends the observer registered for it, and archiving a
  deployment ends its observer.
- A request does not wait for the release of PID 1's receipt. The release
  after a settlement (`StopUnit`, then `ResetFailed`) is spawned, so neither a
  request nor the actor serving requests waits on it.

What is left:

- Two concurrent host deployments of one node whose ends are read late are
  ordered by generation identifier, not by when they ended.
- The D-Bus reads at admission have no deadline. A timeout would be
  configuration, and PID 1 reexecuting fails a call rather than hanging it.
- The journal read of a failure at the start of the daemon has no deadline.

# 0.26.9 to 0.26.10

Six corrections to what 0.26.9 added. The store format, the Matrix format, both
Signal contracts, both clients and the owner configuration are unchanged from
0.26.9.

- Current never goes back to an older generation. An activation read late
  from PID 1's receipt is recorded Current only if no Current generation of
  the same cluster, node and deployment environment has a higher generation
  identifier; otherwise it is recorded Recent, its GC root with it, and
  nothing is demoted. The check and the commit are made under one write gate.
  A deploy or Home-retirement request, and the start of the daemon, read the
  retained activations of a node in ascending numeric deployment identifier;
  the store lists them by decimal key, which put 10 before 9.
- Settlement is serialized and reports what it did. The observer and every
  request that reads the same ended unit settle one at a time, from the
  terminal check through the terminal's acknowledgement. A settlement is
  Committed, AlreadyTerminal, NotTerminal or Retained with its error. The
  receipt is released only after Committed or AlreadyTerminal, and a request
  counts an activation as settled only on one of those two.
- A request does no remote work it cannot bound. A failed end read when a
  request is admitted is committed with PID 1's witness alone, and its
  reported output says the journal of the unit was not read at admission. The
  observer and the start of the daemon still read the journal.
- The receipt is released over the connection that read the end. The
  observation carries the observer's asking connection, and cleanup opens no
  system bus of its own. `StopUnit` is decoded as the job path it answers with,
  so an accepted stop is no longer logged as `activation receipt kept`.
- The observer survives interruptions. A property read that fails is
  Unreadable, which is neither Running nor Missing: the observer waits for the
  next announcement and reads again. Missing is only PID 1 no longer holding
  the unit. The observer also reads PID 1's bus name changing hands, which is
  PID 1 reexecuting, and reads the unit afresh on it. A request that finds a
  unit still running attaches an observer to it again.
- The tests no longer touch the host's system bus, and the double-settlement
  test now settles concurrently. The VM check waits for the observer of
  deployment 4 to attach before it reloads PID 1, and asserts that the
  deployment's generation is Current.

# 0.26.8 to 0.26.9

A same-host activation is followed to its end through the reloads a switch
makes, and an ended one no longer waits for a restart to be recorded. The
store format, the Matrix format, both Signal contracts, both clients and the
owner configuration are unchanged from 0.26.8.

The daemon that dispatches a same-host activation watches its unit over
D-Bus. In 0.26.8 that watch kept a subscription to every `UnitNew`
announcement and stopped reading it once the unit was found. A switch reloads
PID 1, and after a reload PID 1 announces every unit anew; once 64
announcements were queued, zbus stopped reading the connection, and the
unit's end was never read. Ouranos deployment 1042 stayed at Copying with no
terminal, and Current kept naming 1040, after its switch exited 0. A restart
of the daemon recorded such an activation from PID 1's retained receipt;
nothing else did.

- The watch hears only its own unit's announcements, reads them while it
  waits, and reads the unit afresh on each one, with no cached state: after a
  reload PID 1 announces a unit's first change as the unit anew, without a
  property change.
- It hears on one connection and asks on another, so a reply never waits
  behind an announcement not yet read.
- A deploy or Home-retirement request for a node first reads PID 1's receipt
  of each same-host activation retained for that node and records the ones
  that ended, before deciding the request. A missed end no longer holds the
  node, and an older activation is never recorded as Current after a newer
  one.
- An outcome read twice, by the watch and by a request, is recorded once.

Moving to 0.26.9 restarts the daemon, and the new daemon records, on start,
every retained same-host activation whose unit has ended.

# 0.26.7 to 0.26.8

0.26.8 joins the two 0.26 lines. It is 0.26.7, the Archive request with
Meta Lojix 0.14.7, carrying the two changes released on main as 0.26.3 and
0.26.4 (their sections follow 0.26.5 below): an ordinary query refused by the
event-log reader carries its reason, and a Home activation runs on the
session of the account it activates. They are merged from 0.26.2, the base
both lines share, and touch no line 0.26.5 to 0.26.7 changed. The store format,
the Matrix format, both Signal contracts and the owner configuration are
unchanged from 0.26.7. The new VM check `user-activation-session` joins the
gate.

# 0.26.6 to 0.26.7

The owner contract is Meta Lojix 0.14.7; the store format, the Matrix
format and the ordinary contract are unchanged. The new owner request
archives a same-host activation whose unit PID 1 no longer holds:

```
lojix-meta 'Archive.{ goldragon ouranos 779 }'
```

It is refused, changing nothing, unless the node is known
(`NodeUnknown`), the deployment's record exists (`DeploymentUnknown`) and
names that cluster and node (`NodeMismatch`), the record has no terminal
(`AlreadyTerminal`), a durable deploy job exists for it (`NoDurableJob`),
the job is a same-host `ActivateNow` or `TestActivation` on
`NixosSystemdBootV1` at Activating on the daemon's own node
(`NotSameHostActivation`), and PID 1 answers that it does not hold
`lojix-self-switch-deploy-<id>.service` (`ActivationUnitHeld`, or
`ActivationUnitUnreadable` when PID 1 cannot be asked); before that lookup, it is
also refused `DeploymentPipelineRunning` while a pipeline this daemon
launched, or resumed at start, for that deployment has not reported
completion, because such a pipeline persists Activating before its unit is
registered with PID 1. The daemon's deploy-job actor, which launches those
pipelines, answers the request, so the guards run serialized with the
launches. Otherwise the store
writes, through its ordinary terminal transition, the terminal already
defined for a vanished unit, `Failed.{ Activate ActivationFailed
Some.<the vanished witness> }`; the job row is retracted, watchers and the
event log see the terminal phase, and the reply is `Archived.{ <record>
<marker> }`. Nothing is run: no activation, copy, build, cleanup, journal
read or SSH. Move the daemon and `lojix-meta` together before sending it.

# 0.26.6 — exercise the new typed proposal in the VM

The exact Horizon fixture declares MediaCenter.Auxiliary. The
materializer, clients, and runtime behavior are unchanged from 0.26.5.

# 0.26.5 — project auxiliary MediaCenter on the 0.26.2 tool line

The daemon and both clients share one Horizon 0.23.3 source. The
Horizon producer, ordinary contract, and owner contract use that
same typed definition. The newer 0.24 hardware layout is not used.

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
