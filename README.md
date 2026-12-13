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
  ordinary event-log or generation queries for status.

Storage lives in `memory-engine`; transport length-prefixes portable rkyv
`Signal<Query>` and `Signal<Response>` bytes directly. The
ordinary contract repo is `signal-lojix`; the owner/meta contract repo is
`meta-signal-lojix`.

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

`lojix-nexus` takes zero arguments. It discovers `lojix/lojix.memory` below
`XDG_STATE_HOME` when set, otherwise `/var/lib/lojix/lojix.memory`, and seeds a
fresh Memory with its executable default. Ordinary `Configure` remains available
until a successful meta `Configure`; only `lojix-meta` can reverse that marker.
The desired configuration persists beside domain state and applies on the next
restart, while the Memory path itself remains stable and is never configurable.

A state directory holding only `lojix.sema`, the store Lojix up to 9.0.2
wrote with sema-engine, is converted on startup: the Nexus copies it beside
itself (same owner, mode 0600), converts the copy with memory-engine's
`LegacySemaStore`, opens the copy as it opens any store, and renames it to
`lojix.memory`. `lojix.sema` is never written; it stays as the rollback store.
A failed conversion removes the copy and stops startup with
`LegacyStoreConversion`, naming the stage. Once `lojix.memory` exists it is
the store, and `lojix.sema` beside it is ignored.

`lojix-write-configuration` and the exact legacy startup archive remain only
for an offline one-shot cutover. `lojix-migrate-configuration <archive>
<new-store>` copies the archive-selected pre-Nexus v5 Memory, adds the desired
configuration record to the copy, and validates it. It never opens or mutates
the source Memory and is not a daemon compatibility path.

`lojix-inspect-store` is read-only and likewise accepts exactly one inline
`InspectionRequest.InspectStore` Datom object, never a raw path, file, flag, or extra
argument. For a Field-owned frozen copy only, the old-cohort tool also accepts
`InspectDeployJobKeys.{ /absolute/path-to-frozen-copy.memory }`. Its output is
three space-separated fields per line: `deploy-job`, a canonical numeric
key or `-`, and status. `Decoded` means the key matches the decoded
deployment identifier; `deploy-job - Empty` means the registered family has
no rows. Any other status leaves the inventory unresolved. An invalid
nonnumeric key is suppressed. No archive body, path, or decoder error detail
is printed in this mode. Field attests the input is a quiesced copy and
correlates the IDs with its admission ledger; the tool does not classify
jobs as live or stale.

`InspectDeployJobs.{ /absolute/path-to-frozen-copy.memory }` reads the same
frozen copy read-only and decodes each deploy-job row with this release's own
types and the store's own decode call (`rkyv::from_bytes` on the bare row
archive, as `memory::Table` does). A tool built from one Lojix release reads
the rows that release wrote: the jobs embed the pinned Horizon types, so an
older tool cannot read a newer writer's rows. Per job it prints one
`deploy-job <key> Decoded cluster=… node=… generation=… artifact=… user=…
action=… input=… phase=… resume=… done=[…] closure=… slot=… flake=… resolved=…
receipt=<event-position>@<commit-sequence>` line, or `deploy-job <key>
<status> [<decoder error>]`, then the deployment record stored under the same
key: `deployment-record <key> Decoded cluster=… node=… generation=…
artifact=… action=… lifecycle=… terminal=<None|Succeeded|Rejected.Reason|Failed.Stage.Reason>
revision=… admitted=<commit-sequence> terminated=<commit-sequence>`, or
`deployment-record <key> Absent`. `done` is read off the job's resume cursor.
No secrets input, failure evidence or archive body is printed.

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
- `memory-engine` — typed database engine library used for durable state.
- `horizon-rs` — cluster-proposal projection (read-only per request).
- a deployment-specific cluster proposal source, supplied by each request.
- `clavifaber` — per-host key material (separate component).

## License

License of Non-Authority.
