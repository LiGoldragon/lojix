# lojix — architecture

`lojix` is the deploy stack: a workspace with the long-lived
`lojix-nexus`, the ordinary `lojix` client, and the privileged `lojix-meta`
client. Both clients speak portable typed Signals over Unix sockets.

> **Status (2026-08-04):** implemented Rust crate at the repo root.
> The daemon uses the actor-native `triad-runtime` multi-listener for
> two authority-tiered sockets and awaits the handwritten async Nexus
> runner directly; child-process effects use `tokio::process`. Production
> host build requests select their materialization mode
> explicitly. `Horizon` enters a materialization effect that projects the proposal with
> `horizon-rs`, writes generated `horizon` / `system` / `deployment`
> flake inputs under daemon state, and passes content-addressed
> `--override-input` values into `nix eval`. Activating deploys use an
> NixOS systemd activation for hosts and request-owned transport.

> **Request-owned deployment routing (v4).** Every request carries the exact
> `nix_store_uri`, exact `ssh_destination`, output selector, input mode,
> and optional Nix builder specification. Lojix validates
> and snapshots those private values before admission; it never forms a domain,
> login, output attribute, builder-file location, or target route from cluster
> and node names. Nix copy uses `nix_store_uri` verbatim; remote activation uses
> `ssh_destination` verbatim, including an explicitly requested `root` login.
> The daemon always evaluates locally (never over an ssh-ng evaluation store).
> When the deployed node is the daemon host, it builds locally and a supplied
> builder specification is passed to Nix verbatim through `--builders`; it does
> not use `/etc/nix/machines`. When the deployed node is any other node, the
> closure is realized in `nix_store_uri`: the derivation closure is copied
> there (`nix copy --derivation`), the target's daemon builds it
> (`nix build --store`), a GC root is written on the target over
> `ssh_destination`, and the copy stage only checks the output is present.
> The builder specification is ignored for such a build, and the daemon logs
> `BuilderIgnored` once per build.
> The durable cursor names the target PID-1 unit for each host activation.
> The SSH handoff is not the exit receipt. Lojix follows the exact unit on
> the local bus or through SSH's system-bus bridge, and it can reconnect
> without re-running an activation. The unit is released after the marked
> terminal is durable. If no exit can be read, recovery uses the action's
> local or remote evidence. A spent BootOnce also requires the exact unit's
> arming receipt from another boot and reads the booted system, not the
> running link.

> **Scope (today vs eventually).** This stack sits on today's
> substrate — Rust on Linux, `signal-core` over a Unix socket,
> `matrix-engine` for durable state, direct nix invocations. It is a
> realization step toward the Memory-on-Memory future per
> the workspace architecture's "Workspace vision and intent" section.

## 0.6 · Direction

`lojix` is the production deploy stack: a daemon-based orchestrator with direct typed ordinary and owner/meta contracts. The active goalpost is production cutover so the cluster runs on `lojix-nexus` and all consumers use the direct contracts without compatibility translation layers or aliases.

The production cutover bar is specific: complete-host deploys (not eval/build only), deploys that survive SSH disconnect (job actor decoupled from the request stream so a dropped client does not abort the deploy), every operation described in schema types with no untyped escape hatch, durable-first state built and self-resuming before the first cutover, and end-to-end validation against a full routed microVM with its own Criome domain and reachable IP (Spirit `se72`).

This stack sits on today's substrate as a realization step toward the Memory-on-Memory future — "Today, not eventually." See §7 for the detailed direction bullets governing testing/deployment discipline, typed Nix interface, ergonomic test authoring, credential custody, and GitHub-auth.

## 0 · Crate shape

Five packages separate the Datom-free Nexus, two Datom clients, the shared
runtime library, and Datom-enabled offline tools:

```
Cargo.toml:
  [lib] name = "lojix"
nexus/Cargo.toml:
  [[bin]] name = "lojix-nexus"   # long-lived orchestrator
clients/ordinary/Cargo.toml:
  [[bin]] name = "lojix"          # ordinary CLI client
clients/meta/Cargo.toml:
  [[bin]] name = "lojix-meta"      # privileged CLI client
tools/Cargo.toml:
  [[bin]] name = "lojix-bootstrap" # daemon-free, explicit bootstrap
  # configuration, inspection, migration, and reset tools live here too
```

The library half (`lojix`) holds the shared types, the daemon's
actor implementations, and the CLI's request/reply plumbing. The
daemon/client binaries are thin entry points: `lojix-nexus` brings up the
actor supervisor and binds both sockets; `lojix` greets the ordinary
contract, sends one query, and prints each answer as one Datom line
until the exchange explicitly completes.

## 1 · Owned surface

- **Ordinary Unix socket** — peer-callable `signal-lojix` reads,
  watches, and unwatch calls.
- **Owner/meta Unix socket** — `meta-signal-lojix` deploy and
  retention mutations. Owner socket modes granting any "other" access
  are refused at startup, and each owner connection must present
  kernel-vouched peer credentials matching the daemon process uid/gid
  before the owner greeting is read or written.
  The two-contract authority split places `Deploy`/`Pin`/`Unpin`/`Retire`
  as owner-only policy in `meta-signal-lojix` — a deploy mutates the live
  cluster and can break the router, the strongest owner-socket case —
  while the `QueryGenerations`, `QueryTestRuns` and `QueryEventLog` reads,
  the `WatchDeployments`/`WatchCacheRetention` subscriptions, and `Unwatch`
  are peer-callable on the ordinary `signal-lojix`. The policy contract is born `meta-signal-lojix`, never
  `owner-signal-lojix` (Spirit `vudl`). `meta-signal-lojix` is the maintained
  standalone dependency; Lojix does not carry a local compatibility contract.
- **Live generation set** — `BTreeMap<(ClusterName, NodeName, Kind),
  Generation>` persisted via `matrix-engine`. Source of truth for
  "what's running on every node right now."
  An activation seen to take the profile ends the BootPendings of its node
  and environment staged before it. A failed activation whose node runs its
  closure all the same, a switch failing late, keeps its failed receipt; its
  generation is recorded only by the owner's `Reconcile`, which takes the
  closure only as the receipt names its switch, reads the running system, the
  system profile, the boot selection and each Home on the node on its own,
  records the generation Current when the node runs the closure and the
  profile holds it, and ends the BootPendings staged before it when the boot
  loader starts it next. Sent for a succeeded activation whose generation is
  the Current of the closure, it ends those BootPendings alone.
- **GC roots tree** —
  `/nix/var/nix/gcroots/criomos/<cluster>/<node>/<kind>/<generation>` →
  `<store-path>` symlinks. Per-`<kind>` slots: `current` (active
  top-level), `boot-pending` (closure on `system.profile` not yet
  activated), `rollback/<n>` (last N rolled-back generations,
  default 4), `pinned/<label>` (operator-pinned releases),
  `recent/<timestamp>` (short-grace builds protecting freshly-built
  closures from cache eviction). Closure introspection via
  `nix path-info -r`; do not reimplement Nix's reachability graph.
  Two-phase deletion respecting narinfo TTL.
- **Deploy event log** — typed historical events
  (`BuildRealized`, `CachePublished`, `ActivationSucceeded`,
  `GenerationRetired`, `ContainerStarted`, `ContainerStopped`). A failed
  terminal carries the command that failed, how it ended (exit status or
  signal), and the bounded, redacted tail of its stdout, its stderr and, for
  an activation run in its own transient unit, that unit's journal. An explicit
  `EventLogRetention` policy bounds retained event and matching container
  rows without touching live generations, GC roots, or deploy-resume jobs. The
  event-retention commit leaves any event whose transition still needs local
  acknowledgement. Separately, Lojix owns a finite raw replay budget.
  Before crossing it, the write gate binds every unbound transition to its
  durable source commit and then advances the raw history floor behind a
  verified local checkpoint. An admitted job can remain unfinished without
  pinning raw history. The persisted Matrix policy is unchanged.
  A `WatchDeployments` subscriber receives each phase event the store
  commits to the log as `DeploymentPhaseObserved` (see §5, subscriptions).
  `WatchCacheRetention` issues a token, answered `CacheRetentionWatched`, and
  streams nothing yet.
- **Container lifecycle observation** — systemd dbus subscriptions
  for `containers.<name>.service` transitions; mirrors into the
  event log.
- **Thin CLIs** — `lojix` and `lojix-meta` each read exactly one inline
  generated Datom object per the one-record operator-surface discipline; they reject
  raw paths, request files, signal files, and flags. Each greets and sends
  its typed query through the shared Nexus exchange, then prints each
  answer as one flushed Datom line. Explicit completion exits 0; a
  connection closing before completion is an error. The CLIs
  hold no knowledge of how many replies an input has; the daemon decides.
- **Maintained bootstrap app** — `lojix-bootstrap` is a flake package/app,
  not a daemon client. It accepts exactly one inline private `BootstrapRun`
  Datom object. The request explicitly supplies input mode, builder, optional
  hermetic test, local-or-remote BootOnce backend, journal parent, GC-root
  path, and terminal-evidence path. It creates a private v5 journal and
  configuration beneath that journal parent. The journal binds a request hash,
  immutable flake reference, closure, root receipt, and ordered intent/receipt/
  outcome records; an interrupted invocation reconciles the exact next stage.
  Remote BootOnce launches a deterministic target transient systemd unit with
  no-block dispatch and polls that exact unit, so losing the initiating SSH
  connection cannot interrupt profile or EFI work. Evidence is private and
  atomic; finalized journals are retained until cleanup can be proven through
  inode-bound directory handles. Remote policy supplies private identity and
  known-host files, strict host checking, and an OpenSSH closure path shared
  with Nix copy, with no ambient SSH config or agent. `BuildOnly` has no activation or transport field and
  therefore cannot activate. No daemon socket, daemon configuration, old
  journal/store, route, host, user, or path default participates.
  This is the explicitly authorized daemon-free crossing for incompatible
  daemon/client protocol or persisted schema generations: it does not assume
  compatibility or invent a migration path. A run is complete only when its
  durable terminal-evidence record is persisted alongside its journal; request
  admission, build completion, or a disconnected client is not terminal truth.

## 2 · Not owned

- **Wire vocabulary** — `signal-lojix` owns the typed records, generated
  from its Ethos source: the `Query` and `Response` roots, the
  `DeploymentPhaseObserved` event a watch streams included. This crate
  consumes the generated types.
- **Wire kernel** — `signal` owns the length-prefixed frame and the
  `Signal<T>` portable archive. Every reply, a streamed event included, is
  one such frame; this crate does not invent parallel framing.
- **Storage kernel** — `matrix-engine` owns table registration, Signal
  verb execution (`assert`, `mutate`, `retract`, `commit`, `match`,
  `validate`, `subscribe`), the commit log, snapshot identity, and
  the subscription-delivery primitive. `matrix` (the storage kernel
  beneath it) owns redb/rkyv mechanics. This crate consumes both
  through `matrix-engine`'s public surface.
- **Cluster proposal source** — a request-supplied, validated `.datomic` path
  (read only for an explicitly selected Horizon materialization).
- **Per-host key material** — `clavifaber` (this stack is
  cluster-side, not per-host).
- **Cluster trust runtime** — separate component (today missing).
  Horizon carries policy and fingerprints; ClaviFaber emits local
  public material; a separate runtime distributes that public
  material across the cluster.

## 3 · Code map

```
src/
  lib.rs                # shared state, configuration, error type
  daemon.rs             # actor-native two-socket daemon shell
  client.rs             # thin CLI socket exchange
  bootstrap.rs          # daemon-free explicit resumable v5 bootstrap pipeline
  runtime_model.rs      # hand-written durable and operational nouns
  runtime_flow.rs       # hand-written Nexus effects, work, and runner logic
  schema_runtime.rs     # async hand-written Nexus decision engine
nexus/src/main.rs             # typed launcher input, then daemon entry
clients/ordinary/src/main.rs  # ordinary CLI entry
clients/meta/src/main.rs      # privileged CLI entry
tools/src/                    # explicit offline maintenance entries
```

Each daemon actor is a Kameo actor per
the workspace actor-systems doctrine. No zero-state holders.

## 4 · Storage and wire

- **Storage:** handwritten runtime nouns in MEMORY tables over a durable `matrix-engine`
  store — one exact configured absolute file shared by daemon startup and the
  reset service. The ten
  record families (live set, gc-roots, event log, container lifecycle,
  deploy job, test run, deployment record, identifier allocation, deployment
  outbox, pending transition intent, and legacy-event quarantine) are keyed
  rows, one per element; `Engine::open`
  resumes the persisted catalog, commit sequence, and records on restart, so
  daemon state survives a process stop with no replay code. The identifier
  counters (generation, deployment, event-log position) derive from the
  persisted rows, so they no longer reset to zero on restart. Storage schema 4
  adds the exact private deployment-routing snapshot and refuses every earlier
  schema. Each deploy admission, phase, and
  terminal update atomically writes its durable record/job mutation plus an
  intent; its marker is bound from that exact versioned commit, then
  dispatch/journal/local acknowledgement proceeds in order. The runtime never
  advances to a later effect before acknowledgement. Retention can compact an
  acknowledged event and outbox together, while the acknowledged intent keeps
  restart from reconstructing or re-delivering that historical transition.
  Two store upgrades run at startup, each leaving the old file untouched as
  the rollback store: matrix-engine's copy of a memory-engine `lojix.memory`
  into `lojix.matrix`, every row kept, and the conversion of a sema-engine
  `lojix.sema` into `lojix.matrix` on a copy, when no `lojix.memory` is there;
  there is no legacy resume path. Separately, embedded Horizon families are
  upgraded on open from the writer declared by the launcher. Each active
  family's new rows and catalog identity commit together; carried [18] jobs
  enter the deploy-job family in the same commit that removes their retained
  copies. Startup rehearses on a disposable snapshot first and will not infer
  a predecessor writer from available bytes. The same `StoreStartup` drives
  trial and startup. The store persists the supplied tools before outbox
  reconciliation. Only after the Horizon upgrade do
  current-family readers quarantine undecodable rows. Each open moves such a row,
  with its retraction in one commit, into the `quarantined-row` family
  (table, key, original bytes, decode error), logging
  `lojix-nexus: RowQuarantined.{ <table> <key> «<error>» }`. A quarantined
  configuration row is rebuilt from the Nexus's built-in configuration and
  logged `NexusConfigurationRebuilt`. `lojix-inspect-store` reports both the
  quarantined rows and the rows the next open will set aside. With the daemon stopped, the
  manually started `lojix-reset-store` accepts only the inline `ResetStore` Datom word. Its
  service-owned `LOJIX_CONFIGURATION` archive supplies the exact store path;
  an existing archive and primary must be absolute, regular, and non-symlinked.
  A recognised v2/v3 Lojix catalog is removed and recreated as v4, while a v4
  catalog returns `AlreadyCurrent` without any data deletion. Protocol
  sidecars are derived only from a proven pre-v4 primary; the reset never
  selects a Spirit store.
- **Wire:** length-prefixed Signal carries the ordinary and owner contract
  in the shared Nexus async `Dispatch` and `Delivery` exchange. A peer must
  greet with the digest of the authored Ethos before the daemon can receive
  its query. The daemon receives the frame-progress datum in its launch
  argument; clients receive the same datum in `LOJIX_EXCHANGE_STARTUP`;
  there is no raw fallback. An admission, a terminal and a transition each carries its own
  marker, preserving both its sequence and its state digest.
- **Generated Nix inputs:** production deploys materialize projected
  Horizon data into tiny flake inputs under
  `<state-directory>/generated-inputs/<cluster>/<node>/<shape>/`.
  `nix hash path --type sha256 --sri` supplies the narHash for each
  override.
- **Substituter resolution (provisional):** for the cutover, resolving
  a node name to its Yggdrasil cache URL and public key moves into the
  daemon — the daemon gains horizon-read for substituters and the wire
  reverts to carrying bare node names instead of pre-resolved
  url/public-key pairs. This is a provisional for-now choice; the code
  must be marked must-be-replaced-by-better-design (Spirit `lc28`).

## 5 · Constraints

- The Nexus accepts one typed launch argument: runtime and state directories,
  optional readiness endpoint, frame-progress deadline, and optional store
  cutover declaration. No environment supplies launch settings. The launch
  state directory selects the stable Matrix file. The stored desired
  configuration controls the ordinary and owner/meta Unix sockets; the owner/meta socket refuses any mode with
  "other" access and admits only same-uid/gid owner peers.
- `lojix-write-configuration` is an offline migration input tool: it accepts
  exactly one inline `ConfigurationWriteRequest` object (never a file, raw
  path, or flag) and writes the rkyv signal file from the ordered socket/mode, state-directory,
  daemon-host, test-default, and output-path request. Test defaults
  include their exact Nix system and output selector. Production
  writes `NoTestDefaults`; only `lojix-migrate-configuration` consumes the
  resulting legacy archive while migrating a copied pre-Nexus store.
- A deploy proposal source, when `DeploymentInputMode::Horizon` requires one,
  is an existing, direct, regular absolute canonical artifact named
  `horizon-definition.datom`, with no traversal, symlink, control, or credential-shaped
  path and content embodied as `Text<ClusterProposal>`. A closure is usable by an effect or a fresh
  durable v4 row only as a canonical immutable Nix store-item root. Public
  adapters redact every other path and never project raw proposal sources,
  flake references, or daemon error text.
- The persisted Nexus configuration carries optional typed test defaults.
  Production starts from `NoTestDefaults`; tests may Configure explicit typed
  defaults through the ordinary or meta Signal surface.
- Each public CLI sends one inline generated Datom object for its own contract per
  invocation, never reads a caller-selected request file, and prints each
  reply as one canonical Datom line until explicit exchange completion:
  one line for an ordinary input; `DeploymentsWatched` and then each matching
  event for a deployment watch.
- `lojix-inspect-store` accepts exactly one inline `InspectionRequest`.
  It explicitly releases the original's shared lock after taking a cold
  snapshot. `InspectStore` opens its copy read-only; `InspectHorizon` opens
  its copy once, repairing it if it was not closed cleanly. `TrialOpen`
  rehearses startup on its copy. None changes the original.
- Every external operation is a typed `signal-lojix` variant;
  there is no untyped escape hatch on the wire.
- The daemon never initiates deploys on its own — every deploy
  starts from a received `DeploymentSubmission`.
- The daemon serves connections concurrently, bounded by a permit
  cap, and never blocks on in-progress nix builds. Deploy state is
  per-request: each connection owns its own pipeline cursor. The
  durable `matrix-engine` Store is the only shared point and is locked
  only briefly per memory op; long nix effects hold no global lock
  (Spirit `2alg`).
- The daemon's shared store uses `matrix-engine` multi-table atomic commits for
  activation (live generation, GC root, and allocation) and for every deploy
  transition (correlation state/job plus intent, then acknowledgement and any
  terminal job retraction). A crash therefore cannot expose one half of those
  coupled facts; reopen finishes only pending intent delivery.
- After greeting, each ordinary query is answered
  by its own reply (`QueryGenerations` by `GenerationsQueried`, `QueryTestRuns`
  by `TestRunsQueried`, `QueryEventLog` by `EventLogQueried`,
  `WatchCacheRetention` by `CacheRetentionWatched`) or refused; the daemon then
  completes the exchange unless the query opened a watch. A read whose store cannot be read is refused
  `QueryRejected` with `StoreUnreadable`, never answered empty. Every answer
  and refusal that carries a marker reads it where it is made; a store that
  cannot read its commit sequence is answered by the refusal that names no
  state (`QueryRejected.CommitSequenceUnreadable`, and the same on each marked
  meta refusal), never a made-up marker and never a panic. A write that lands
  (an activation, a test-run record, a Pin, Unpin or Retire, a container
  transition) answers with the sequence its own commit landed at, from the
  engine's commit receipt, and never reads the commit sequence again. A `WatchDeployments` keeps its connection: the
  engine registers a watcher under the new subscription token with its
  `DeploymentWatch` filter before it reads the commit sequence it replies in
  `DeploymentsWatched`, and the connection claims the watcher's stream.
  Watchers are held in memory beside the token counter and never survive a
  restart.
- The subscription bridge is downstream of the commit: the store announces a
  phase event to the watchers only after the commit that journals it, while
  the write gate is held, so each watcher receives events in commit order and
  nothing announced can be rolled back. Each event a watcher's filter matches
  (every named deployment, cluster and node equal) is written to its
  connection as one `DeploymentPhaseObserved` frame.
- When the peer departs, the daemon drops the watcher. An `Unwatch` of a
  live token on a separate exchange ends the watcher and completes its
  exchange explicitly. Either end is logged as
  `DeploymentWatchEnded.{ <token> PeerClosed|Unwatched }`. An `Unwatch` of an
  issued token no longer live is rejected `SubscriptionAlreadyClosed`; of any
  other token, `SubscriptionTokenUnknown`. A live watch holds one of the
  ordinary listener's request permits for as long as it is open.
- Daemon-internal actor messages stay inside the crate; only
  `signal-lojix` records cross the socket.

## 6 · Invariants

- Push, never poll. Subscribers register; the daemon pushes
  `DeploymentPhaseObserved` events as they commit. See the workspace push-not-pull doctrine.
- The daemon is cluster-operator-owned, not per-host. A single
  instance per operator workstation (or per shared deploy host);
  not running on every cluster node.
- Operator intent is sovereign — the daemon records what happens
  in response to typed requests; it does not invent its own
  schedule.

## 7 · Direction

- **Testing and deployment are one function.** Both build an OS or
  cluster closure and bring it up on a target; they differ only in
  containment. The triad exposes both faces: ordinary non-meta signal
  targets contained throwaway resources (hermetic VMs, sandboxes,
  on-demand `VmHost` guests, ephemeral cloud droplets it provisions
  and reaps) so a broken run kills only the contained target, while
  meta signal is privileged production deploy to real nodes. The
  ordinary-vs-meta split is the safety boundary, enforced by typed
  contained-vs-production targets, not a runtime flag (Spirit `mq5s`).
- **Safe typed interface is the default for nix work.** Practical
  build, test, and deploy invocations describe the intended operation,
  required capabilities, containment level, and builder policy in
  Lojix language rather than hand-writing raw nix commands. Lojix
  verifies an eligible remote worker exists, schedules jobs across
  builder capabilities, and emits the corresponding nix invocation
  only once the safety and placement constraints are satisfied
  (Spirit `75pw`).
- **Ergonomic test authoring is first-class.** The public
  test-authoring interface carries schema shorthands and
  well-developed option setting and querying so authoring a cluster
  test — for example a criome, spirit, and router cluster test on the
  ordinary contained-testing interface — is ergonomic rather than
  verbose. Ease of use is a requirement of the interface, not an
  afterthought (Spirit `vfgk`).
- **Production credentials custodied through criome.** As part of
  production cutover, the deploy daemon's operational credentials and
  unattended machine identity are custodied and authenticated through
  criome rather than borrowing the operator's logged-in session
  (GPG/SSH agent). This builds on agents holding cryptographic
  identity via criome (Spirit `h03z`).
- **`lojix-nexus` owns GitHub-authenticated flake input resolution.**
  The GitHub API rate-limit stale-activation failure is a deploy-path
  problem owned by `lojix-nexus`, not a package problem: an
  authenticated execution environment for the nix invocation fetches the GitHub
  API key from the secret store and injects it into the nix call
  (via `NIX_CONFIG` access-tokens). A small Rust library encapsulates
  the secret-fetch and auth-injection so the rest of `lojix-nexus`
  never handles the token directly. The credential value and its
  store path stay out of source, logs, and the nix store (Spirit
  `2qhw`).

## 8 · Cross-cutting context

- The workspace architecture's "Workspace vision and intent" section is upstream of every rule.
- `signal-lojix` at `github:LiGoldragon/signal-lojix` is the wire
  vocabulary; the daemon's external boundary is exactly that
  channel.
- `signal` provides the wire kernel; Nexus provides the shared serving and
  querying exchanges.
- `matrix-engine` at `github:LiGoldragon/matrix-engine` is the typed
  database engine.
- `matrix` at `github:LiGoldragon/matrix` is the storage kernel beneath
  `matrix-engine`; this crate depends on it only transitively.
- `horizon-rs` at `github:LiGoldragon/horizon-rs` is the projection
  of cluster proposals; this stack reads horizon per request, never
  edits it.
- Deploy clients use direct typed `signal-lojix` and
  `meta-signal-lojix` records. Schema changes update consumers rather
  than adding compatibility translation.
