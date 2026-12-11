# lojix

Daemon-based deploy stack for CriomOS hosts and user environments. This
crate ships the long-lived orchestrator plus thin CLI clients for the two
authority surfaces.

- **`lojix-nexus`** — owns durable deploy state, the live generation
  set, GC roots, deployment event log, test-run state, and activation
  pipeline. It binds ordinary and owner/meta Unix sockets.
- **`lojix`** — ordinary socket client for typed queries, watches,
  unwatch requests, and host-key-material checks.
- **`lojix-meta`** — owner/meta socket client for typed deploy, pin,
  unpin, retire, and test requests. A `DeployAccepted` reply is an
  admission handle, not proof that build/copy/activation finished. Use
  the ordinary `QueryEventLog` or `QueryGenerations` reads for status.

Storage lives in `matrix-engine`; transport length-prefixes portable rkyv
`Signal<Input>` and `Signal<Output>` bytes directly. The
ordinary contract repo is `signal-lojix`; the owner/meta contract repo is
`meta-signal-lojix`. Version 0.30.1 uses signal-lojix 0.17.0 and
meta-signal-lojix 0.18.0, both on Horizon 0.27.2. Upgrade the daemon
and both clients together: decoding a frame does not prove that the
sender and receiver agree about its variant.

## Deploy and input boundaries

Every accepted deploy phase is a durable correlation record plus a pending
transition intent. Its public event receives the marker of that exact source
commit, is journalled through the local outbox, and is acknowledged before a
later effect is eligible. Restart completes unacknowledged intents; compacted
acknowledged history is never replayed.

Deploy admission reads a proposal only from an existing, non-symlink absolute
regular canonical artifact named `horizon-definition.datom`, embodied as
`HorizonDefinition`. Resolver output,
effect output, persisted resume cursors, live generations, and GC roots may
use a closure only when it is a canonical immutable `/nix/store/<hash>-<name>`
root. Public replies expose no raw proposal source, flake reference, local
error text, or noncanonical path.

## Target tools and Homes

Every program Lojix runs on a target, loginctl, systemd-run, bash,
systemctl, runuser and nix-env, runs at the one path the owner configures
with `SetTargetTool`, read back with `ReadTargetTools`. A new store has none;
an effect whose tool is unset fails before any command runs, naming it.

A host `Realize` or `ActivateNow` reads the system closure's
`home-activations.datom`, at the path `SetTargetLayout` configures relative to
the toplevel, with the daemon's `nix store ls` and `nix store cat` over the
deployment's store URI. An unset path fails the deployment at `ReadHomes`
(`HomeActivationsPathUnset`), after evaluation and build and before any
switch; so does a file that names one user twice or a package that is not a
canonical store-item root (`HomeActivationsUnreadable`). A closure without the
file, as a BaseHost closure is, has no Home step.
Each Home is reported as `Same` as the user's Current Home or `Differs`. On
`ActivateNow`, after the switch, each Home in order has its unit started as
root with systemctl and its user's Home profile set; one failing Home does
not stop the others. The host and every activated Home are recorded Current
in one commit, and the deployment fails with `HomeActivationFailed` if any
Home failed. A self-targeting switch runs its Homes when the successor
daemon records it, each over the deployment's root SSH destination as a
remote switch's are. A new Current Home or host generation moves the
displaced Current root to Recent, except a pinned root, which stays pinned. No other action activates a Home.

## Store reset

Lojix v5 deliberately refuses older Lojix schemas. There is no row migration
or legacy resume path. An existing v4 store must never be pointed at a v5
daemon for resume: old deploy jobs and history remain inspectable at their
original path, but are not mapped to `NoSecrets` and are not resumed. For a
non-destructive cutover, stop `lojix-nexus`, retain the v4 primary unchanged,
and generate the next daemon configuration with a new absolute store path
(such as a distinct `.v5` file). Starting the daemon with that configuration
creates an empty v5 store; keep the v4 path available to `lojix-inspect-store`
from Lojix 0.20.3 (`46585a2c8303bffe885b1722bfebd97d5353ca17`) for offline
inspection with its legacy inline request
`'(InspectStore <absolute-v4-store-path>)'`. The current v5 inspector uses a
different decoded record layout and is not the compatible v4 job/history
reader. After stopping `lojix-nexus`, CriomOS may instead
manually start its dedicated reset unit:

```sh
systemctl start lojix-reset-store.service
```

The unit supplies its generated startup archive through
`LOJIX_CONFIGURATION`; the binary accepts exactly one pathless inline
`ResetStore` Datom word and never accepts a store path, file, or flag form. The
archive must be a regular non-symlink file and its configured store must be an
existing, absolute, traversal-free regular non-symlink file. `ResetStore` is an
opt-in destructive operation: a recognised v2, v3, or v4 Lojix catalog is
removed and recreated as v5; it does not migrate jobs or history. An
already-current v5 store returns `AlreadyCurrent` without deleting any data.
Only then are the pre-v4 protocol sidecars
(`.schema-pre-v3.backup`, `.schema-v3.pending`, and
`.schema-v3.pending.owner`) mechanically derived and removed. It never
selects, follows, or modifies a Spirit database.

## Nexus configuration

`lojix-nexus` takes zero arguments. It discovers `lojix/lojix.matrix` below
`XDG_STATE_HOME` when set, otherwise `/var/lib/lojix/lojix.matrix`, and seeds a
fresh Matrix with its executable default. Ordinary `Configure` remains available
until a successful meta `Configure`; only `lojix-meta` can reverse that marker.
The desired configuration persists beside domain state and applies on the next
restart, while the Matrix path itself remains stable. The store basename is shared with
CriomOS as package data (the Nix package exposes `storeFileName`).

A state directory holding `lojix.memory`, the store Lojix 0.10.0 to 0.24.0
wrote with memory-engine, and no `lojix.matrix` is upgraded on the first open:
matrix-engine copies `lojix.memory` to `lojix.matrix` under an exclusive lock
on the old file, and every row is kept. Startup logs
`StoreUpgraded.{ <old> <new> <bytes> }`. `lojix.memory` is only read; it stays
as it was, locked while the Nexus runs, and is the store an earlier Lojix reads
back if this one is rolled back, without the writes made since. Whoever deploys
removes it once the upgrade has proved itself. A stale `lojix.sema` beside
`lojix.memory` is not converted.

A state directory holding only `lojix.sema`, the store Lojix up to 9.0.2
wrote with sema-engine, is converted on startup: the Nexus copies it beside
itself (same owner, mode 0600), converts the copy with matrix-engine's
`LegacySemaStore`, opens the copy as it opens any store, and renames it to
`lojix.matrix`. `lojix.sema` is never written; it stays as the rollback store.
A failed conversion removes the copy and stops startup with
`LegacyStoreConversion`, naming the stage. Once `lojix.matrix` exists it is
the store, and `lojix.memory` or `lojix.sema` beside it is ignored.

`lojix-write-configuration` and the exact legacy startup archive remain only
for an offline one-shot cutover. `lojix-migrate-configuration <archive>
<new-store>` copies the archive-selected pre-Nexus v5 Memory, adds the desired
configuration record to the copy, and validates it. It never opens or mutates
the source Memory and is not a daemon compatibility path.

`lojix-inspect-store` takes one inline request. `InspectStore.{ <file> }`
reads the catalog and rows directly. `TrialOpen.{ <cold-file> }` instead
rehearses startup on a disposable copy, using the same Matrix open as the
daemon. For a retained `.memory` it exercises the suffix upgrade too. No
daemon starts, no job executes, and no sibling is used or replaced. A
`TrialOpened` receipt gives the optional upgrade (source, target, bytes),
counts of newly quarantined rows by table, whether configuration was rebuilt,
and the surviving deploy-job count. Its historical pending-case vector is
empty on a successful 0.29 open: startup refuses a 0.28 store instead of
silently resuming its jobs.
Use the released 0.28 interpreter for older stores and for its parked rows.
Use `InspectHardware` and `InterpretHardware` at the 0.28 → 0.29 handoff.
The former inventories whole archives; the latter verifies the operator’s
row decisions and publishes a complete separate store without running jobs.
See [UPGRADES.md](UPGRADES.md) for the datoms, evidence and rollback procedure.

## Maintained bootstrap app

`lojix-bootstrap` is the v0.17.2 flake-owned, daemon-free bootstrap surface. It
does not open a Lojix socket, read daemon configuration, reuse a Lojix store,
or derive a target route. The package wrapper carries Nix and systemd tooling
in its closure; the built system closure receives a caller-selected durable GC
root before any activation.

Run it through the maintained Lojix app, or the exact re-export in the
maintained CriomOS/Home flakes, with exactly one inline Datom object and no
flags or request files:

```text
nix run github:LiGoldragon/lojix/<rev>#lojix-bootstrap -- 'BootstrapRun.{<request-id> <mode>}'
```

The complete shape is positional and explicit:

```text
BootstrapRun.{
  <request-id>
  BuildOnly.{
    Direct.{<immutable-github-flake-ref> <nix-system> <output-selector>}
    | Horizon.{<horizon-definition.datom> <cluster> <node> <CompleteHost-or-BaseHost> <NoSecrets-or-SecretsDirectory.{<directory>}> <immutable-github-flake-ref> <nix-system> <output-selector>}
    <NoBuilder-or-NixBuilder.{<builder-spec>}>
    <journal-parent> <new-gc-root-path> <new-terminal-evidence-path>
  }
  | BootOnce.{
    <same-input> <same-builder>
    <NoTest-or-RunHermeticTest.{<immutable-github-flake-ref> <nix-system> <output-selector>}>
    <RemoteNixosSystemdBootV1.{<nix-store-uri> <ssh-destination> SshPolicy.{<private-identity-file> <private-known-hosts-file> RequireKnownHost} <system-profile-path> <boot-entries-directory>}
      | LocalBootstrapV1.{<system-profile-path> <boot-entries-directory>}>
    <journal-parent> <new-gc-root-path> <new-terminal-evidence-path>
  }
}
```

An immutable flake reference is exactly
`github:<owner>/<repo>/<40-lowercase-hex-revision>`; query, branch, tag, and
other mutable forms are rejected. The Remote backend requires a matching,
explicit pair: `ssh-ng://<user>@<lowercase-host>[:port]` and
`<user>@<lowercase-host>[:port]`. Both user and host are canonical, no SSH
options/config defaults or passwords can be embedded, and an explicit port is
passed as an SSH argument rather than folded into a host name. The required
`SshPolicy` supplies caller-owned-private `0600` identity and known-hosts
files plus `RequireKnownHost`; it forces identities-only, no agent, no proxy,
no multiplexing, and generates the same private OpenSSH config for direct SSH
and `nix copy`. The flake wrapper resolves OpenSSH from its own closure rather
than ambient `PATH`.

`BuildOnly` is the exact no-activation variant: it materializes, builds, and
creates the requested durable GC root, then writes terminal evidence. It has
no transport or backend field. `RemoteNixosSystemdBootV1` requires and uses the
exact paired identity, dispatches a request-hash-derived no-block transient
oneshot unit on the target, and reconciles that exact unit after interruption.
`LocalBootstrapV1` is a separate audited systemd-boot path with an explicit
backend PATH and never substitutes self-SSH or `nix copy`. Journal, GC-root,
and evidence parents must be caller-owned `0700` directories; evidence is
created `0600`. Roots and evidence use no-replace receipts, and the journal
records intent, receipt, and outcome before moving to each next stage. On a
crash, re-running the exact same inline request resumes from that receipt; it
does not repeat a rooted closure, copied closure, or dispatched unit. Terminal
evidence contains only a request hash, mode, status, and effect outcomes—never
proposal text, flake reference, transport identity, raw paths, or command
output—and is fsynced with its parent. Finalized private journals are retained
as the durable receipt/audit record: path-based recursive cleanup is forbidden
until every deletion can be made inode-handle-bound.

## Related

- `signal-lojix` — ordinary peer-callable wire contract.
- `meta-signal-lojix` — owner/meta policy wire contract.
- `nexus` — universal persisted configuration lifecycle ontology.
- `matrix-engine` — typed database engine library used for durable state.
- `horizon-rs` — cluster-proposal projection (read-only per request).
- a deployment-specific cluster proposal source, supplied by each request.
- `clavifaber` — per-host key material (separate component).

## License

License of Non-Authority.
