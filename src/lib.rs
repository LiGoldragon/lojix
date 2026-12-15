//! lojix deploy orchestrator runtime.
//!
//! The daemon owns the live generation set, the GC-roots retention tree, the
//! append-only event log, and the container-lifecycle mirror. It drives the
//! handwritten Nexus runner: each wire frame becomes a `NexusWork::SignalArrived`
//! tagged by listener role, the engine decides the next step, and the deploy
//! pipeline runs as a chain of effect continuations. The CLI is only a
//! text-to-Signal adapter for this daemon.
//!
//! Durable `matrix-engine`-backed state backs the handwritten runtime model,
//! while the daemon socket shell is actor-native. Daemon state — the live
//! generation set, GC-roots, the append-only event log, and the container
//! mirror — persists to a `*.matrix` file and self-resumes on restart: opening
//! the engine reads the persisted catalog, commit counter, and records straight
//! back, so the daemon recovers without replay code (Spirit oh9l durable-first,
//! fosp memory-engine-exclusive, ur16 self-resume).

use crate::deployment_watch::WatchesDeployments as _;
use crate::identifier_holding::{
    CanonicalIdentifier as _, FamilyHolding as _, HighWaterRecording as _, IdentifierHighWater,
    IdentifierNamespace, IdentifierRebuild, KeyIdentifiers, KeyIdentifying,
};
use crate::inspected_text::{NixStorePath, StoreItemShape};
use crate::legacy_store::LegacyStoreConverting as _;
use crate::quarantine::{OpeningReport as _, RowQuarantine as _};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use matrix_engine::{
    Assertion, Engine as MatrixDatabase, EngineOpen, EngineRecord, EngineStoredRecord,
    FamilyDirectory, FamilyName, LegacyStore, Mutation, QueryPlan, RecordKey, Retraction,
    RowMaterializer, SchemaHash, SchemaVersion, TableDescriptor, TableName, TableReference,
    VersionedHistoryAcknowledgement, VersionedHistoryRetention, VersionedStoreName,
    VersioningPolicy,
};
use rkyv::api::high::HighDeserializer;
use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::{self, Strategy};
use rkyv::validation::Validator;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::runtime_model::{
    AdmissionMarker, CommitSequence, ContainerLifecycleRecord, DeployJob, DeploymentLifecycle,
    DeploymentOutboxRecord, DeploymentRecord, DeploymentRequestIdentity, DeploymentTerminal,
    EventLogEntry, GcRoot, IdentifierAllocation, ImmutableRevision, LiveGeneration, MarkedRefusal,
    OutboxDeliveryState, OutboxRetryCount, PendingTransitionIntent, StateDigest, StateMarker,
    StoredTestRun, TerminalMarker, TransitionIntentState, TransitionMarker, TransitionOrdinal,
    UserEnvironmentRetirementJob,
};

/// A named wrapper around exactly one carried value. The wrapper exists to give
/// the value a contract and a name, never to add a second field, so the only
/// thing such a type is ever asked is what it carries. Every runtime and flow
/// newtype in lojix answers here rather than growing its own `new`/`payload`
/// pair.
pub trait Payload {
    type Carried;

    fn new(payload: Self::Carried) -> Self;

    fn payload(&self) -> &Self::Carried;

    fn into_payload(self) -> Self::Carried;
}

pub type NexusConfiguration = signal_lojix::LojixNexusConfiguration;
pub type NexusConfigurationState = nexus::ConfigurationState<NexusConfiguration>;
/// The paths of loginctl, systemd-run and bash as the host running a command
/// has them, each absent until the owner sets it.
pub type TargetTools = meta_signal_lojix::TargetTools;
/// One target tool's path, as the owner sets it.
pub type TargetToolSetting = meta_signal_lojix::TargetToolSetting;
/// Where a host closure keeps what Lojix reads from it, each part absent until
/// the owner sets it.
pub type TargetLayout = meta_signal_lojix::TargetLayout;
/// The Homes one host deployment found in its closure: each compared with its
/// user's Current Home, and, once the step ran, what activating it came to.
pub type DeploymentHomes = signal_lojix::DeploymentHomes;

pub mod adapters;
#[cfg(feature = "tools")]
pub mod bootstrap;
pub mod client;
pub mod daemon;
pub mod deployment_watch;
pub mod hardware_upgrade;
pub mod horizon_upgrade;
pub mod identifier_holding;
pub mod ingress;
mod inspected_text;
#[cfg(feature = "tools")]
pub mod inspection;
pub mod legacy_store;
pub mod quarantine;
mod store_trial;
use store_trial::{StoreTrial, TrialOpening as _};
#[cfg(feature = "tools")]
pub mod reconstruction;
pub mod runtime_flow;
pub mod runtime_model;
pub mod schema_runtime;
pub mod target_tools_upgrade;

/// An offline lojix tool: a request read from the process's one inline Datom
/// argument, and the thing it then does. The daemon is not involved and no
/// socket is opened — these are the two ways a store is examined or repaired
/// while nothing is serving it.
#[cfg(feature = "tools")]
pub trait OfflineCommand: Sized {
    /// What running the command answers with.
    type Outcome;

    /// The invocation the executable was started with.
    fn from_environment() -> Result<Self> {
        Self::from_arguments(std::env::args_os().skip(1))
    }

    fn from_arguments(arguments: impl IntoIterator<Item = OsString>) -> Result<Self>;

    fn run(&self) -> Self::Outcome;
}

#[cfg(feature = "tools")]
pub struct Ingress;

/// A value with exactly one text form it is known by — the name that appears
/// in a durable record, a generated attribute, or an operator's terminal.
pub trait Named {
    fn as_str(&self) -> &str;
}

/// Capability to create the bounded budget for one public Datom ingress.
#[cfg(feature = "tools")]
pub trait Budgeted {
    fn budget() -> datom_codec::Budget;
}

#[cfg(feature = "tools")]
impl Budgeted for Ingress {
    fn budget() -> datom_codec::Budget {
        datom_codec::Budget {
            remaining: 16_384,
            reader: protos::ReaderBudget::try_from(16_384).expect("bounded reader budget"),
            depth: 0,
            maximum_depth: 16_384,
        }
    }
}

/// A Horizon machine architecture, read as the Nix platform it means.
///
/// Horizon deliberately models hardware architecture without an operating
/// system suffix. Every materializer converts through this one table before it
/// compares or emits a Nix platform string.
pub(crate) trait HorizonArchitecture {
    /// The supported Nix platform for this architecture, or `None` when lojix
    /// does not build for it.
    fn nix_system(&self) -> Option<&'static str>;
}

impl HorizonArchitecture for str {
    fn nix_system(&self) -> Option<&'static str> {
        match self {
            "x86_64" => Some("x86_64-linux"),
            "aarch64" => Some("aarch64-linux"),
            _ => None,
        }
    }
}

/// The Lojix durable-store schema version. v5 adds the explicit `SecretsInput`
/// to the persisted deploy-submission snapshot, so it deliberately does not
/// decode or migrate v4 or earlier layouts. Use the path-scoped
/// `lojix-reset-store` primitive while the daemon is stopped.
const LOJIX_SCHEMA_VERSION: SchemaVersion = SchemaVersion::new(5);

/// A record kind the lojix store holds. Every family is one durable table
/// carrying one row per element — the matrix-engine model — and everything the
/// store, the startup gate and the read-only inspector need to know about a
/// family is stated once here rather than as a constant, a reader, a validator
/// and an inspection target spelled separately per kind.
///
/// The schema hash only has to be stable across reopens and distinct per
/// family; a schema change is a deliberate hard migration, so a fixed value is
/// correct until a version bump.
pub trait LojixRecord: EngineStoredRecord + Send + Sync + 'static
where
    Self::Archived: RkyvDeserialize<Self, HighDeserializer<rancor::Error>>
        + for<'validation> CheckBytes<
            Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
        >,
{
    const TABLE: &'static str;
    const FAMILY: &'static str;
    const SCHEMA_HASH: [u8; 32];
    /// What an operator reading an inspection report sees this family called.
    const ROLE: &'static str;

    /// Where this family's rows live in an opened store.
    fn table(directory: &LojixDirectory) -> TableReference<Self>;

    /// The table, family and schema-hash triple that identifies this family in
    /// a store catalog.
    fn family_identity() -> (String, String, [u8; 32]) {
        (
            Self::TABLE.to_string(),
            Self::FAMILY.to_string(),
            Self::SCHEMA_HASH,
        )
    }

    fn descriptor() -> TableDescriptor<Self> {
        TableDescriptor::new(
            TableName::new(Self::TABLE),
            FamilyName::new(Self::FAMILY),
            SchemaHash::new(Self::SCHEMA_HASH),
        )
    }

    fn register(database: &mut MatrixDatabase, path: &Path) -> Result<TableReference<Self>> {
        database
            .register_table(Self::descriptor())
            .map_err(|source| Error::StoreStartupCompatibility {
                path: path.to_path_buf(),
                stage: format!("registering {} table", Self::TABLE),
                source: Box::new(source),
            })
    }
}

/// A stored row says which identifiers it holds, in the allocator's three
/// namespaces: deployment, generation and event-log position. The allocator row
/// rebuilt on open stays above every identifier any retained row holds, so
/// every family that holds one implements this, nested identifiers included.
pub(crate) trait IdentifierHolding {
    /// Fold every identifier this row holds into `high_water`. Fails only on a
    /// stored identifier that cannot be one (a negative wire identifier).
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()>;
}

impl LojixRecord for LiveGeneration {
    const TABLE: &'static str = "live-set";
    const FAMILY: &'static str = "LiveSetFamily";
    const SCHEMA_HASH: [u8; 32] = [1; 32];
    const ROLE: &'static str = "current generation rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.live_set
    }
}

impl LojixRecord for GcRoot {
    const TABLE: &'static str = "gc-roots";
    const FAMILY: &'static str = "GcRootsFamily";
    const SCHEMA_HASH: [u8; 32] = [2; 32];
    const ROLE: &'static str = "gc root rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.gc_roots
    }
}

impl LojixRecord for EventLogEntry {
    const TABLE: &'static str = "event-log";
    const FAMILY: &'static str = "EventLogFamily";
    const SCHEMA_HASH: [u8; 32] = [3; 32];
    const ROLE: &'static str = "deployment event-log rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.event_log
    }
}

impl LojixRecord for ContainerLifecycleRecord {
    const TABLE: &'static str = "container-lifecycle";
    const FAMILY: &'static str = "ContainerLifecycleFamily";
    const SCHEMA_HASH: [u8; 32] = [4; 32];
    const ROLE: &'static str = "container lifecycle rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.containers
    }
}

/// The in-flight deploy-job mirror (up9q): one row per submitted deploy,
/// rewritten per phase transition, read on daemon start so an in-flight deploy
/// resumes rather than being lost with the connection that submitted it.
impl LojixRecord for DeployJob {
    const TABLE: &'static str = "deploy-job";
    const FAMILY: &'static str = "DeployJobFamily";
    const SCHEMA_HASH: [u8; 32] = [19; 32];
    const ROLE: &'static str = "in-flight deploy job rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.deploy_jobs
    }
}

impl LojixRecord for StoredTestRun {
    const TABLE: &'static str = "test-run";
    const FAMILY: &'static str = "TestRunFamily";
    const SCHEMA_HASH: [u8; 32] = [6; 32];
    const ROLE: &'static str = "test-run rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.test_runs
    }
}

impl LojixRecord for DeploymentRecord {
    const TABLE: &'static str = "deployment-record";
    const FAMILY: &'static str = "DeploymentRecordFamily";
    const SCHEMA_HASH: [u8; 32] = [7; 32];
    const ROLE: &'static str = "durable deployment correlation rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.deployment_records
    }
}

impl LojixRecord for IdentifierAllocation {
    const TABLE: &'static str = "identifier-allocation";
    const FAMILY: &'static str = "IdentifierAllocationFamily";
    const SCHEMA_HASH: [u8; 32] = [8; 32];
    const ROLE: &'static str = "global identifier high-water row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.identifier_allocation
    }
}

impl LojixRecord for DeploymentOutboxRecord {
    const TABLE: &'static str = "deployment-outbox";
    const FAMILY: &'static str = "DeploymentOutboxFamily";
    const SCHEMA_HASH: [u8; 32] = [9; 32];
    const ROLE: &'static str = "deployment outbox rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.deployment_outbox
    }
}

impl LojixRecord for PendingTransitionIntent {
    const TABLE: &'static str = "pending-transition-intent";
    const FAMILY: &'static str = "PendingTransitionIntentFamily";
    const SCHEMA_HASH: [u8; 32] = [11; 32];
    const ROLE: &'static str = "pending transition intent rows";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.pending_transition_intents
    }
}

impl LojixRecord for UserEnvironmentRetirementJob {
    const TABLE: &'static str = "user-environment-retirement-job";
    const FAMILY: &'static str = "UserEnvironmentRetirementJobFamily";
    const SCHEMA_HASH: [u8; 32] = [14; 32];
    const ROLE: &'static str = "in-flight user-environment retirement jobs";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.user_environment_retirement_jobs
    }
}

impl LojixRecord for NexusConfigurationRecord {
    const TABLE: &'static str = "nexus-configuration";
    const FAMILY: &'static str = "NexusConfigurationFamily";
    const SCHEMA_HASH: [u8; 32] = [20; 32];
    const ROLE: &'static str = "nexus configuration row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.nexus_configuration
    }
}

impl LojixRecord for TargetToolsRecord {
    const TABLE: &'static str = "target-tools";
    const FAMILY: &'static str = "TargetToolsFamily";
    /// 0.30 adds systemctl, runuser and nix-env; the three-tool row of 0.27 to
    /// 0.29, [15], is carried on open (`target_tools_upgrade`).
    const SCHEMA_HASH: [u8; 32] = [22; 32];
    const ROLE: &'static str = "target tools row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.target_tools
    }
}

impl LojixRecord for TargetLayoutRecord {
    const TABLE: &'static str = "target-layout";
    const FAMILY: &'static str = "TargetLayoutFamily";
    const SCHEMA_HASH: [u8; 32] = [23; 32];
    const ROLE: &'static str = "target layout row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.target_layout
    }
}

impl LojixRecord for DeploymentHomesRecord {
    const TABLE: &'static str = "deployment-homes";
    const FAMILY: &'static str = "DeploymentHomesFamily";
    const SCHEMA_HASH: [u8; 32] = [24; 32];
    const ROLE: &'static str = "Homes a host deployment reported and activated";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.deployment_homes
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("configuration archive decode error: {0}")]
    ConfigurationArchive(String),

    #[error("component argument error: {0}")]
    Argument(#[from] triad_runtime::ArgumentError),

    #[error("signal frame error: {0}")]
    SignalFrame(#[from] signal::FrameError),

    #[error("expected exactly one argument")]
    ExpectedSingleArgument,

    #[error("the Lojix Nexus starts with no arguments")]
    UnexpectedNexusArguments,

    #[error("configuration migration expects exactly a legacy archive and a new target path")]
    ExpectedMigrationArguments,

    #[error("flag-style arguments are not part of component binaries: {0}")]
    FlagArgument(String),

    #[error("this CLI accepts exactly one inline Datom object")]
    InlineDatomRequired,

    #[error("required runtime configuration environment variable is unset: {0}")]
    MissingRuntimeConfiguration(String),

    #[error("Datom request did not decode: {0}")]
    DatomRequestText(String),

    #[error("structural wire conversion failed: {0}")]
    Wire(String),

    #[error("ordinary Configure is closed after meta Configure")]
    OrdinaryConfigureClosed,

    #[error("invalid Nexus configuration: {0}")]
    InvalidNexusConfiguration(String),

    #[error(
        "owner socket mode {0:#o} grants other-access; refusing to expose the privileged surface"
    )]
    InsecureOwnerSocketMode(u32),

    #[error(
        "owner socket peer uid/gid mismatch: peer {peer_user_id}:{peer_group_id}, daemon {daemon_user_id}:{daemon_group_id}"
    )]
    UnauthorizedOwnerPeer {
        peer_user_id: u32,
        peer_group_id: u32,
        daemon_user_id: u32,
        daemon_group_id: u32,
    },

    #[error(
        "owner socket TCP peer {peer_address} has no Unix credentials; refusing the privileged surface"
    )]
    UnauthorizedOwnerTcpPeer { peer_address: String },

    #[error("unexpected signal frame for this socket")]
    UnexpectedFrame,

    #[error("runtime invariant failed: {0}")]
    Invariant(String),

    #[error("a Lojix-controlled operation is already in flight on this target")]
    DeploymentInFlight,

    #[error("connection closed before a complete frame arrived")]
    ConnectionClosed,

    #[error("request frame read timed out")]
    RequestReadTimedOut,

    #[error("signal request was rejected before execution")]
    SignalRequestRejected,

    #[error("memory database engine error: {0}")]
    Database(#[from] matrix_engine::Error),

    #[error("hardware interpretation required or refused: {0:?}")]
    HardwareInterpretation(ingress::HardwareRefusal),
    #[error("Horizon family upgrade failed: {0:?}")]
    HorizonFamilyUpgrade(matrix_engine::StorageFailure),
    #[error("target-tools family upgrade failed: {0:?}")]
    TargetToolsUpgrade(matrix_engine::StorageFailure),

    #[error("store maintenance rejected: {0}")]
    StoreMaintenance(String),

    #[error(
        "converting the legacy store {legacy:?} into {current:?} failed while {stage}; the legacy store is untouched, no converted store was installed, and daemon startup stopped: {source}"
    )]
    LegacyStoreConversion {
        legacy: PathBuf,
        current: PathBuf,
        stage: legacy_store::LegacyConversionStage,
        #[source]
        source: Box<Error>,
    },

    #[error(
        "lojix store at {path:?} cannot be used by this daemon's startup schema/layout gate while {stage}; daemon startup stopped before serving requests; inspect it with an inline `lojix-inspect-store 'InspectStore.{{ <path> }}'` request: {source}"
    )]
    StoreStartupCompatibility {
        path: PathBuf,
        stage: String,
        #[source]
        source: Box<matrix_engine::Error>,
    },

    #[error("horizon projection error: {0}")]
    Horizon(#[from] horizon_lib::Error),
    #[error("horizon json encode error: {0}")]
    HorizonJson(#[from] serde_json::Error),

    #[error("cluster secret file name is not valid UTF-8: {0}")]
    SecretFileNameNotUtf8(std::path::PathBuf),

    #[error(
        "two cluster secret files map to the same sopsFiles attribute name {attribute_name:?}: {first} and {second}"
    )]
    SecretAttributeCollision {
        attribute_name: String,
        first: String,
        second: String,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Selecting one inline Datom operand from a process's arguments without
/// classifying filesystem paths. Component operator surfaces use this instead
/// of `ComponentCommand`: that helper intentionally recognises request files,
/// whereas these bounded CLIs must never read a caller-selected path.
pub trait InlineDatomArguments {
    /// The single inline Datom operand, or `ExpectedSingleArgument`.
    fn single_inline_datom(self) -> Result<String>;
}

impl<Arguments: IntoIterator<Item = OsString>> InlineDatomArguments for Arguments {
    fn single_inline_datom(self) -> Result<String> {
        let arguments = self;
        let mut arguments = arguments.into_iter();
        let Some(argument) = arguments.next() else {
            return Err(Error::ExpectedSingleArgument);
        };
        if arguments.next().is_some() {
            return Err(Error::ExpectedSingleArgument);
        }
        let argument = argument
            .into_string()
            .map_err(|_| Error::InlineDatomRequired)?;
        if argument.starts_with('-') {
            return Err(Error::FlagArgument(argument));
        }
        Ok(argument)
    }
}

/// Daemon configuration: the two authority-tiered socket paths and their unix
/// permission modes. Decoded only from the single rkyv startup file the daemon
/// binary receives. Mirrors the `cloud` `LegacyStartupConfiguration` shape.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, PartialEq)]
pub struct LegacyStartupConfiguration {
    pub ordinary_socket_path: String,
    pub ordinary_socket_mode: u32,
    pub owner_socket_path: String,
    pub owner_socket_mode: u32,
    pub state_directory_path: String,
    /// Exact configured durable Lojix store path. This is intentionally
    /// independent from the state directory so the daemon and reset primitive
    /// share one explicit target rather than deriving a `lojix.matrix` basename.
    pub store_path: String,
    /// The node name of the host this daemon runs on. It is
    /// retained as deployment identity, while every immutable generation is
    /// evaluated and built locally, copied to its target, then activated there.
    /// Decoded from the same rkyv startup file — not a flag, not a runtime
    /// `Configure`.
    pub daemon_host: String,
    /// The test-op defaults the daemon fills into a `(Check …)` shorthand at
    /// lowering (report 54). `None` when the daemon was started without a baked
    /// fixture — the production posture: a bare `(Check …)`/`(Run …)` then
    /// rejects with `NoTestDefaults` rather than resolving against a per-node
    /// baked test cluster (the workspace deployment-independence discipline;
    /// test fixtures live only in test code). Decoded from the same rkyv startup
    /// file as the rest of the configuration — NOT a runtime `Configure` op, NOT
    /// a flag, consistent with the daemons-take-binary-config-only override.
    pub test_defaults: Option<TestDefaults>,
}

/// The config-default test-op selection a `(Check <node>)` shorthand expands
/// into (report 54 decision D — cluster, host, and mode all default from
/// config, so `(Check mercury)` is the routine form). `default_vm_host` is the
/// host the test VM is brought up on when the request says `DefaultHost`;
/// `default_mode` is the everyday dispatch mode (`Hermetic`). `TestMode` is the
/// shared signal type, so the wire op, the durable record, and this config
/// default all name one type.
///
/// `test_flake`, `test_nix_system`, and `test_output_selector` make the
/// shorthand's hermetic execution profile fully explicit in startup
/// configuration. `horizon_definition` is actualized by the configuration
/// writer before the binary startup archive crosses into the daemon.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, PartialEq)]
pub struct TestDefaults {
    pub cluster: String,
    pub default_vm_host: String,
    pub default_mode: TestMode,
    pub test_flake: String,
    pub test_nix_system: String,
    pub test_output_selector: String,
    pub horizon_definition: Option<horizon_lib::HorizonDefinition>,
}

/// The rkyv-stored test mode. A daemon-local mirror of the shared
/// `signal-lojix` `TestMode`, so the binary startup configuration archives
/// without depending on the wire crate's rkyv layout. Converts to/from the
/// encoded Interface type at the structural adapter boundary.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestMode {
    Hermetic,
    Live,
}

/// No other account may traverse a directory holding a private store copy.
const PRIVATE_DIRECTORY_MODE: u32 = 0o700;

const DEFAULT_RUNTIME_DIRECTORY: &str = "/run/lojix";
const DEFAULT_STATE_DIRECTORY: &str = "/var/lib/lojix";
/// The built-in store's file in the state directory. Its `.matrix` ending is
/// what lets matrix-engine upgrade the `lojix.memory` store of 0.24.0 and
/// earlier on the first open.
const STORE_FILE_NAME: &str = include_str!("../data/store-file-name").trim_ascii_end();

/// Capability supplied by Lojix's generated Nexus configuration.
pub trait LojixNexusConfigurable {
    fn built_in() -> Self;

    /// Where the Nexus opens its sockets: the caller's `XDG_RUNTIME_DIR`
    /// subdirectory when one is set, else the system default.
    fn runtime_directory() -> PathBuf
    where
        Self: Sized,
    {
        std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .map(|path| path.join("lojix"))
            .unwrap_or_else(|| PathBuf::from(DEFAULT_RUNTIME_DIRECTORY))
    }

    fn state_directory() -> PathBuf;
    fn store_path() -> PathBuf;
    fn discover_default_store_path(state: PathBuf) -> Result<PathBuf>;
    /// Select the default durable Matrix path, `lojix.matrix`. When it does
    /// not exist and `lojix.memory` does, matrix-engine upgrades that store
    /// into `lojix.matrix` on open and leaves `lojix.memory` as it was. Only
    /// when neither exists and a legacy `lojix.sema` does is a converted copy
    /// of it installed as `lojix.matrix` first, with `lojix.sema` untouched as
    /// the rollback store.
    fn discover_store_path() -> Result<PathBuf>;
    fn validate(&self) -> Result<()>;
}

impl LojixNexusConfigurable for NexusConfiguration {
    fn built_in() -> Self {
        let runtime = Self::runtime_directory();
        let state = Self::state_directory();
        Self {
            ordinary_socket_path: signal_lojix::OrdinarySocketPath(
                runtime.join("ordinary.sock").to_string_lossy().into_owned(),
            ),
            ordinary_socket_mode: signal_lojix::OrdinarySocketMode(0o660),
            owner_socket_path: signal_lojix::OwnerSocketPath(
                runtime.join("meta.sock").to_string_lossy().into_owned(),
            ),
            owner_socket_mode: signal_lojix::OwnerSocketMode(0o600),
            state_directory_path: signal_lojix::StateDirectoryPath(
                state.to_string_lossy().into_owned(),
            ),
            daemon_host: signal_lojix::DaemonHost(String::from("localhost")),
            test_defaults_choice: signal_lojix::TestDefaultsChoice::NoTestDefaults,
        }
    }

    fn state_directory() -> PathBuf {
        std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .map(|path| path.join("lojix"))
            .unwrap_or_else(|| PathBuf::from(DEFAULT_STATE_DIRECTORY))
    }

    fn store_path() -> PathBuf {
        Self::state_directory().join(STORE_FILE_NAME)
    }

    fn discover_default_store_path(state: PathBuf) -> Result<PathBuf> {
        let current = state.join(STORE_FILE_NAME);
        let upgradable =
            LegacyStore::beside(&current).is_some_and(|memory_store| memory_store.path().exists());
        let legacy = state.join("lojix.sema");
        if !current.exists() && !upgradable && legacy.exists() {
            let conversion = legacy_store::LegacyStoreConversion {
                legacy,
                current: current.clone(),
            };
            let receipt = conversion.convert()?;
            eprintln!(
                "lojix-nexus: {}",
                legacy_store::LegacyStoreConverted {
                    conversion: &conversion,
                    receipt: &receipt,
                }
            );
        }
        Ok(current)
    }

    fn discover_store_path() -> Result<PathBuf> {
        Self::discover_default_store_path(Self::state_directory())
    }

    fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("ordinary socket path", self.ordinary_socket_path.0.as_str()),
            ("meta socket path", self.owner_socket_path.0.as_str()),
            ("state directory path", self.state_directory_path.0.as_str()),
            ("daemon host", self.daemon_host.0.as_str()),
        ] {
            if value.is_empty() {
                return Err(Error::InvalidNexusConfiguration(format!("{name} is empty")));
            }
        }
        if self.ordinary_socket_path.0 == self.owner_socket_path.0 {
            return Err(Error::InvalidNexusConfiguration(
                "ordinary and meta socket paths are identical".to_string(),
            ));
        }
        let owner_mode = u32::try_from(self.owner_socket_mode.0).map_err(|_| {
            Error::InvalidNexusConfiguration("meta socket mode is outside u32".to_string())
        })?;
        let _ordinary_mode = u32::try_from(self.ordinary_socket_mode.0).map_err(|_| {
            Error::InvalidNexusConfiguration("ordinary socket mode is outside u32".to_string())
        })?;
        if owner_mode & 0o007 != 0 {
            return Err(Error::InsecureOwnerSocketMode(owner_mode));
        }
        Ok(())
    }
}

/// Capability to read and write the exact historical startup archive offline.
pub trait LegacyConfigurationArchivable {
    fn from_rkyv_file(path: &Path) -> Result<Self>
    where
        Self: Sized;
    fn write_rkyv_file(&self, path: &Path) -> Result<()>;
}

impl LegacyConfigurationArchivable for LegacyStartupConfiguration {
    fn from_rkyv_file(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path)?;
        rkyv::from_bytes::<Self, rkyv::rancor::Error>(&bytes)
            .map_err(|error| Error::ConfigurationArchive(error.to_string()))
    }

    fn write_rkyv_file(&self, path: &Path) -> Result<()> {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(self)
            .map_err(|error| Error::ConfigurationArchive(error.to_string()))?;
        std::fs::write(path, bytes)?;
        Ok(())
    }
}

impl From<&LegacyStartupConfiguration> for NexusConfiguration {
    fn from(configuration: &LegacyStartupConfiguration) -> Self {
        Self {
            ordinary_socket_path: signal_lojix::OrdinarySocketPath(
                configuration.ordinary_socket_path.clone(),
            ),
            ordinary_socket_mode: signal_lojix::OrdinarySocketMode(i64::from(
                configuration.ordinary_socket_mode,
            )),
            owner_socket_path: signal_lojix::OwnerSocketPath(
                configuration.owner_socket_path.clone(),
            ),
            owner_socket_mode: signal_lojix::OwnerSocketMode(i64::from(
                configuration.owner_socket_mode,
            )),
            state_directory_path: signal_lojix::StateDirectoryPath(
                configuration.state_directory_path.clone(),
            ),
            daemon_host: signal_lojix::DaemonHost(configuration.daemon_host.clone()),
            test_defaults_choice: configuration.test_defaults.as_ref().map_or(
                signal_lojix::TestDefaultsChoice::NoTestDefaults,
                |defaults| {
                    signal_lojix::TestDefaultsChoice::TestDefaults(signal_lojix::TestDefaults {
                        cluster_name: signal_lojix::ClusterName(defaults.cluster.clone()),
                        node_name: signal_lojix::NodeName(defaults.default_vm_host.clone()),
                        test_mode: match defaults.default_mode {
                            TestMode::Hermetic => signal_lojix::TestMode::Hermetic,
                            TestMode::Live => signal_lojix::TestMode::Live,
                        },
                        flake_reference: signal_lojix::FlakeReference(defaults.test_flake.clone()),
                        nix_system: signal_lojix::NixSystem(defaults.test_nix_system.clone()),
                        deployment_output_selector: signal_lojix::DeploymentOutputSelector {
                            flake_attribute: signal_lojix::FlakeAttribute(
                                defaults.test_output_selector.clone(),
                            ),
                        },
                        horizon_definition_option: defaults.horizon_definition.clone(),
                    })
                },
            ),
        }
    }
}

/// Capability to add the Nexus configuration record to a copied legacy Memory.
///
/// The source is only read as bytes. All matrix-engine discovery and mutation
/// occurs on `target`, so an incompatible source cannot be changed by probing.
pub trait LegacyConfigurationMigratable {
    fn migrate_configuration_copy(
        source: &Path,
        target: &Path,
        configuration: &LegacyStartupConfiguration,
    ) -> Result<Self>
    where
        Self: Sized;
}

/// Capability to persist and transition the standard Nexus configuration.
/// What a deployment terminal says about the deployment that reached it. The
/// terminal names the outcome, so the lifecycle and the phases it implies are
/// read from it rather than carried alongside it — a terminal and a lifecycle
/// that disagree is a state no caller can now express.
pub trait TerminalOutcome {
    fn deployment_lifecycle(&self) -> DeploymentLifecycle;
    fn deployment_phase(&self) -> crate::runtime_model::DeploymentPhase;
    fn deploy_job_phase(&self) -> crate::runtime_model::DeployJobPhase;
}

impl TerminalOutcome for DeploymentTerminal {
    fn deployment_lifecycle(&self) -> DeploymentLifecycle {
        match self {
            Self::Succeeded => DeploymentLifecycle::Completed,
            Self::Failed(_) => DeploymentLifecycle::Failed,
            Self::Rejected(_) => DeploymentLifecycle::Rejected,
        }
    }

    fn deployment_phase(&self) -> crate::runtime_model::DeploymentPhase {
        match self {
            Self::Succeeded => crate::runtime_model::DeploymentPhase::Completed,
            Self::Failed(_) => crate::runtime_model::DeploymentPhase::Failed,
            Self::Rejected(_) => crate::runtime_model::DeploymentPhase::Rejected,
        }
    }

    fn deploy_job_phase(&self) -> crate::runtime_model::DeployJobPhase {
        match self {
            Self::Succeeded => crate::runtime_model::DeployJobPhase::Activated,
            Self::Failed(_) | Self::Rejected(_) => crate::runtime_model::DeployJobPhase::Failed,
        }
    }
}

/// The explicit bounded-history policy for deployment and container events.
/// Current generations, GC roots, and active deploy jobs are independent keyed
/// state and are never selected by this policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventLogRetention {
    maximum_entries: u64,
}

impl Default for EventLogRetention {
    /// Four thousand and ninety-six entries: enough history for an operator to
    /// reconstruct a deployment, bounded enough that the store cannot grow
    /// without limit.
    fn default() -> Self {
        Self::new(4_096)
    }
}

impl Payload for EventLogRetention {
    type Carried = u64;

    fn new(maximum_entries: u64) -> Self {
        Self { maximum_entries }
    }

    fn payload(&self) -> &u64 {
        &self.maximum_entries
    }

    fn into_payload(self) -> u64 {
        self.maximum_entries
    }
}

/// The durable lojix daemon state plane: a `matrix-engine` keyed table store
/// written to a `*.matrix` file, mirroring the spirit `Store` shape. MEMORY means
/// database work. `Store` maps the six schema-emitted record families onto
/// matrix-engine operations — one row per element, not one blob per table — and
/// matrix-engine owns the database handle, the durable commit sequence, and typed
/// rkyv table access. A process-local write gate serializes Lojix mutations
/// before they reach redb. This is stricter than redb's transaction lock: the
/// admission and terminal markers embedded in durable deployment records name
/// the exact commit that creates the row, and therefore cannot be based on an
/// optimistic sequence read that another local writer might overtake.
///
/// `Engine::open` IS the self-resume: a fresh file stamps empty counters; a
/// populated file reads the persisted catalog, commit sequence, and records
/// straight back, so the daemon recovers without replay code (ur16). The
/// restart-safe identifier counters (`next_generation_identifier`,
/// `next_deployment_identifier`, `next_event_log_position`) live in a durable
/// high-water row rather than in RAM or a scan of retained history.
pub struct Store {
    database: MatrixDatabase,
    directory: LojixDirectory,
    path: PathBuf,
    write_gate: Mutex<()>,
    /// The ephemeral subscription-token counter. Subscriptions are connection
    /// state, not durable state — they do NOT persist across restart — so an
    /// in-memory atomic is the correct issuer (decision 5).
    subscription_sequence: AtomicU64,
    /// The live deployment watchers, fed at each committed phase event.
    /// Connection state like the token counter, so held in memory only.
    deployment_watchers: deployment_watch::DeploymentWatchers,
    /// What this open set aside or rebuilt; empty on a store that needed
    /// neither.
    opening: quarantine::StoreOpening,
}

pub struct LojixDirectory {
    live_set: TableReference<LiveGeneration>,
    gc_roots: TableReference<GcRoot>,
    event_log: TableReference<EventLogEntry>,
    containers: TableReference<ContainerLifecycleRecord>,
    deploy_jobs: TableReference<DeployJob>,
    test_runs: TableReference<StoredTestRun>,
    deployment_records: TableReference<DeploymentRecord>,
    identifier_allocation: TableReference<IdentifierAllocation>,
    deployment_outbox: TableReference<DeploymentOutboxRecord>,
    user_environment_retirement_jobs: TableReference<UserEnvironmentRetirementJob>,
    pending_transition_intents: TableReference<PendingTransitionIntent>,
    nexus_configuration: TableReference<NexusConfigurationRecord>,
    target_tools: TableReference<TargetToolsRecord>,
    target_layout: TableReference<TargetLayoutRecord>,
    deployment_homes: TableReference<DeploymentHomesRecord>,
    quarantined_rows: TableReference<quarantine::QuarantinedRow>,
    uncarried_archives: TableReference<horizon_upgrade::UncarriedArchive>,
    hardware_library_receipts: TableReference<hardware_upgrade::LibraryReceipt>,
}

/// The one place that says which families a lojix store holds. Registration is
/// idempotent, so building the directory doubles as the resume.
trait LojixTables: Sized {
    fn register(database: &mut MatrixDatabase, path: &Path) -> Result<Self>;
}

impl LojixTables for LojixDirectory {
    fn register(database: &mut MatrixDatabase, path: &Path) -> Result<Self> {
        Ok(Self {
            live_set: LiveGeneration::register(database, path)?,
            gc_roots: GcRoot::register(database, path)?,
            event_log: EventLogEntry::register(database, path)?,
            containers: ContainerLifecycleRecord::register(database, path)?,
            deploy_jobs: DeployJob::register(database, path)?,
            test_runs: StoredTestRun::register(database, path)?,
            deployment_records: DeploymentRecord::register(database, path)?,
            identifier_allocation: IdentifierAllocation::register(database, path)?,
            deployment_outbox: DeploymentOutboxRecord::register(database, path)?,
            user_environment_retirement_jobs: UserEnvironmentRetirementJob::register(
                database, path,
            )?,
            pending_transition_intents: PendingTransitionIntent::register(database, path)?,
            nexus_configuration: NexusConfigurationRecord::register(database, path)?,
            target_tools: TargetToolsRecord::register(database, path)?,
            target_layout: TargetLayoutRecord::register(database, path)?,
            deployment_homes: DeploymentHomesRecord::register(database, path)?,
            quarantined_rows: quarantine::QuarantinedRow::register(database, path)?,
            uncarried_archives: horizon_upgrade::UncarriedArchive::register(database, path)?,
            hardware_library_receipts: hardware_upgrade::LibraryReceipt::register(database, path)?,
        })
    }
}

/// The complete desired-configuration archive, including the authority bit.
/// Offline interpreters supply this type, never the configuration alone.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
pub struct NexusConfigurationRecord {
    pub state: NexusConfigurationState,
}

/// The one row of target tools: the paths the effects that run loginctl,
/// systemd-run, bash, systemctl, runuser or nix-env are built with. Read
/// whenever such an effect is built, so a tool set while the Nexus runs is used
/// by the next one.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
struct TargetToolsRecord {
    tools: TargetTools,
}

/// The one row of the target layout, absent until the owner first sets it.
/// Read whenever a host deployment reads the Homes its closure embeds.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
struct TargetLayoutRecord {
    layout: TargetLayout,
}

/// One host deployment's Homes, keyed by its deployment identifier. Written
/// when the closure is read, before any switch, and rewritten with each Home's
/// outcome in the commit that records the host's activation.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
pub(crate) struct DeploymentHomesRecord {
    homes: DeploymentHomes,
}

/// The target tools the code held before 0.27, when loginctl and systemd-run
/// were literal paths and bash a bare name found through PATH. A store from
/// before 0.27 opens with these, bash unset, since a bare name is not a path.
/// They are this upgrade's alone; nothing else reads them.
struct TargetToolsHeldBefore027;

impl From<TargetToolsHeldBefore027> for TargetTools {
    fn from(_: TargetToolsHeldBefore027) -> Self {
        Self {
            loginctl_path_option: Some(meta_signal_lojix::LoginctlPath(
                "/run/current-system/sw/bin/loginctl".to_string(),
            )),
            systemd_run_path_option: Some(meta_signal_lojix::SystemdRunPath(
                "/run/current-system/sw/bin/systemd-run".to_string(),
            )),
            bash_path_option: None,
            systemctl_path_option: None,
            runuser_path_option: None,
            nix_env_path_option: None,
        }
    }
}

/// Every target tool unset: what a store this Lojix creates opens with, and
/// what an effect is first built with before it is known to need a tool.
struct TargetToolsUnset;

impl From<TargetToolsUnset> for TargetTools {
    fn from(_: TargetToolsUnset) -> Self {
        Self {
            loginctl_path_option: None,
            systemd_run_path_option: None,
            bash_path_option: None,
            systemctl_path_option: None,
            runuser_path_option: None,
            nix_env_path_option: None,
        }
    }
}

/// Which tools a store without its target-tools row is given.
enum TargetToolsSeed {
    /// The store is created by this open: every tool unset.
    New,
    /// The store existed before 0.27 and never had a tools row: the tools the
    /// code held then.
    HeldBefore027,
    /// A 0.27 store whose tools row was set aside because it no longer
    /// decodes: every tool unset, never the old values.
    LostSelection,
}

impl From<TargetToolsSeed> for TargetTools {
    fn from(seed: TargetToolsSeed) -> Self {
        match seed {
            TargetToolsSeed::New | TargetToolsSeed::LostSelection => Self::from(TargetToolsUnset),
            TargetToolsSeed::HeldBefore027 => Self::from(TargetToolsHeldBefore027),
        }
    }
}

impl FamilyDirectory for LojixDirectory {
    fn materialize(&self, row: RowMaterializer<'_>) -> matrix_engine::Result<()> {
        match row.family().table_name() {
            LiveGeneration::TABLE => row.apply(self.live_set),
            GcRoot::TABLE => row.apply(self.gc_roots),
            EventLogEntry::TABLE => row.apply(self.event_log),
            ContainerLifecycleRecord::TABLE => row.apply(self.containers),
            DeployJob::TABLE => row.apply(self.deploy_jobs),
            StoredTestRun::TABLE => row.apply(self.test_runs),
            DeploymentRecord::TABLE => row.apply(self.deployment_records),
            IdentifierAllocation::TABLE => row.apply(self.identifier_allocation),
            DeploymentOutboxRecord::TABLE => row.apply(self.deployment_outbox),
            UserEnvironmentRetirementJob::TABLE => row.apply(self.user_environment_retirement_jobs),
            PendingTransitionIntent::TABLE => row.apply(self.pending_transition_intents),
            NexusConfigurationRecord::TABLE => row.apply(self.nexus_configuration),
            TargetToolsRecord::TABLE => row.apply(self.target_tools),
            TargetLayoutRecord::TABLE => row.apply(self.target_layout),
            DeploymentHomesRecord::TABLE => row.apply(self.deployment_homes),
            quarantine::QuarantinedRow::TABLE => row.apply(self.quarantined_rows),
            hardware_upgrade::LibraryReceipt::TABLE => row.apply(self.hardware_library_receipts),
            horizon_upgrade::UncarriedArchive::TABLE => row.apply(self.uncarried_archives),
            table => Err(matrix_engine::Error::TableNotRegistered {
                table: table.to_owned(),
            }),
        }
    }
}

impl std::fmt::Debug for Store {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Store")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// A durable counter that must never wrap: allocating past its end is a store
/// fault, not a silent reuse of an identifier already spent.
pub(crate) trait IdentifierSpace {
    fn next_identifier(self) -> Result<u64>;
}

impl IdentifierSpace for u64 {
    fn next_identifier(self) -> Result<u64> {
        self.checked_add(1)
            .ok_or_else(|| Error::StoreMaintenance("identifier space exhausted".to_string()))
    }
}

impl From<u64> for StateMarker {
    /// A commit sequence is the whole of a state marker: the digest is derived
    /// from it, so the two never disagree.
    fn from(commit_sequence: u64) -> Self {
        Self {
            commit_sequence: CommitSequence::new(commit_sequence),
            state_digest: StateDigest::new(commit_sequence),
        }
    }
}

/// Reading raw text as the source identity it may carry.
pub(crate) trait SourceRevisionText {
    /// The only representation lojix treats as a publicly truthful immutable
    /// source revision: a complete 40-hex Git commit. Nix metadata can contain
    /// nar hashes and other opaque values, which must remain private rather
    /// than being projected as a source revision.
    fn immutable_revision(&self) -> Option<ImmutableRevision>;

    /// Admit this text as a durable record's closure path, or say which kind of
    /// record rejected it.
    fn validate_as_closure_path(&self, record_kind: &str) -> Result<()>;
}

impl SourceRevisionText for str {
    fn immutable_revision(&self) -> Option<ImmutableRevision> {
        (self.len() == 40 && self.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| ImmutableRevision::from(self))
    }

    fn validate_as_closure_path(&self, record_kind: &str) -> Result<()> {
        if NixStorePath::from(self).is_canonical_item_root() {
            Ok(())
        } else {
            Err(Error::Invariant(format!(
                "fresh {record_kind} requires a canonical immutable store-item root"
            )))
        }
    }
}

/// Records whose closure path must name a canonical immutable store item
/// before the store will hold them.
pub(crate) trait ClosureRecord {
    /// The kind name this record uses when it rejects a closure path.
    const RECORD_KIND: &'static str;

    fn validate_fresh(&self) -> Result<()>;

    /// A record already on disk is held to the same contract as a fresh one:
    /// a store that acquired an uncanonical closure path is a store fault.
    fn validate_persisted(&self) -> Result<()> {
        self.validate_fresh()
    }
}

impl ClosureRecord for DeployJob {
    const RECORD_KIND: &'static str = "deploy job";

    fn validate_fresh(&self) -> Result<()> {
        match self.optional_closure_path.as_ref() {
            Some(closure_path) => closure_path
                .payload()
                .validate_as_closure_path(Self::RECORD_KIND),
            None => Ok(()),
        }
    }
}

impl ClosureRecord for GcRoot {
    const RECORD_KIND: &'static str = "GC root";

    fn validate_fresh(&self) -> Result<()> {
        self.closure_path
            .payload()
            .validate_as_closure_path(Self::RECORD_KIND)
    }
}

/// The durable lojix state plane itself: where it lives, how far its write
/// counter has run, and every row of one record family read back. The record
/// kind is the parameter here — a family is not a method.
pub trait DurableStore {
    /// Open or create the durable MEMORY database at `path`. A fresh file is
    /// created with empty engine counters; an existing file resumes its
    /// persisted commit sequence and records straight back through matrix-engine.
    /// Building the family directory registers every table, and registration is
    /// idempotent, so opening doubles as the resume — there is no separate load
    /// path (ur16).
    fn open(path: impl Into<PathBuf>) -> Result<Self>
    where
        Self: Sized;

    fn path(&self) -> &Path;

    /// The persisted commit sequence — matrix-engine's durable write counter,
    /// read back after a write for the reply marker. Survives restart because
    /// the engine owns it (it just deletes from RAM here). `state_digest`
    /// remains the commit-sequence stand-in (decision 6).
    fn commit_sequence(&self) -> Result<u64>;

    /// The next subscription token: an in-memory atomic fetch-add. Subscriptions
    /// do not survive restart, so an ephemeral counter is correct (decision 5).
    fn next_subscription_token(&self) -> u64;

    /// Whether `token` was issued by this open of the store. A token that was
    /// issued and is no longer watched names a subscription already closed.
    fn subscription_token_issued(&self, token: u64) -> bool;

    /// The live deployment watchers this store announces each committed phase
    /// event to.
    fn deployment_watchers(&self) -> &deployment_watch::DeploymentWatchers;

    /// Every persisted row of one record family.
    fn records<Record>(&self) -> Result<Vec<Record>>
    where
        Record: LojixRecord,
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >;
}

// A test's stand-in for a store whose commit sequence cannot be read: the
// engine offers no way to break that one read while the rest still reads. It
// holds for the setting test's own thread only.
#[cfg(test)]
thread_local! {
    static COMMIT_SEQUENCE_UNREADABLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// While it lives, no store read on the test's thread can read its commit
/// sequence.
#[cfg(test)]
pub(crate) struct UnreadableCommitSequence;

#[cfg(test)]
impl UnreadableCommitSequence {
    pub(crate) fn begin() -> Self {
        COMMIT_SEQUENCE_UNREADABLE.with(|unreadable| unreadable.set(true));
        Self
    }
}

#[cfg(test)]
impl Drop for UnreadableCommitSequence {
    fn drop(&mut self) {
        COMMIT_SEQUENCE_UNREADABLE.with(|unreadable| unreadable.set(false));
    }
}

/// Answering at the store's current state. The commit-sequence marker is read
/// where an answer or a refusal is made, once; when it cannot be read, the
/// answer is the refusal that names no state, and the daemon goes on (fzvh).
pub trait StateMarking {
    /// The marker to answer at, or the refusal `R` that names no marker.
    fn state_marker_or_refusal<R: MarkedRefusal>(&self) -> std::result::Result<StateMarker, R>;

    /// A refusal for `reason`, at the store's marker when it can be read.
    fn refuse<R: MarkedRefusal>(&self, reason: R::Reason) -> R;
}

impl StateMarking for Store {
    fn state_marker_or_refusal<R: MarkedRefusal>(&self) -> std::result::Result<StateMarker, R> {
        self.commit_sequence()
            .map(StateMarker::from)
            .map_err(|error| {
                eprintln!(
                    "lojix-nexus: commit sequence unreadable, answered without a marker: {error}"
                );
                R::commit_sequence_unreadable()
            })
    }

    fn refuse<R: MarkedRefusal>(&self, reason: R::Reason) -> R {
        match self.state_marker_or_refusal::<R>() {
            Ok(state_marker) => R::marked(reason, state_marker),
            Err(unmarked) => {
                eprintln!("lojix-nexus: refused {reason:?} without a marker");
                unmarked
            }
        }
    }
}

/// What the store does to itself at startup and between commits: take the
/// process-local write gate, prove every persisted family still decodes, and
/// resume an interrupted compaction. None of this is domain vocabulary, so
/// none of it leaves the crate.
pub(crate) trait StoreIntegrity {
    fn lock_write(&self) -> Result<MutexGuard<'_, ()>>;

    /// Read every durable table once during store construction. The daemon must
    /// fail at the storage boundary when an older row layout no longer decodes;
    /// otherwise startup succeeds and the first query reports a misleading
    /// domain miss such as `GenerationUnknown`.
    fn validate_startup_compatibility(&self) -> Result<()>;

    fn startup_compatibility_error(&self, stage: &str, error: Error) -> Error;

    /// Compact only the historical event and container-observation rows. The
    /// caller supplies the query window explicitly; live deploy state and
    /// restart-resume jobs stay outside this historical plane.
    fn resume_compaction(&self) -> Result<()>;
}

/// A Nexus's durable configuration: the built-in defaults a new store is
/// seeded with, the state a populated one resumes, and the two socket-scoped
/// mutations that change it.
pub trait NexusPersistable {
    fn open_with_default_configuration(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
    ) -> Result<Self>
    where
        Self: Sized;

    fn open_unchecked(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
        seed_existing_state: bool,
    ) -> Result<Self>
    where
        Self: Sized;

    /// Seed the configuration row when it is absent. Answers true when the
    /// row was rebuilt because the stored one had been quarantined.
    fn ensure_nexus_configuration(
        &self,
        default_configuration: NexusConfiguration,
        seed_existing_state: bool,
    ) -> Result<bool>;

    fn nexus_configuration_state(&self) -> Result<NexusConfigurationState>;

    fn ordinary_configure(
        &self,
        configuration: NexusConfiguration,
    ) -> Result<NexusConfigurationState>;

    fn meta_configure(&self, configuration: NexusConfiguration) -> Result<NexusConfigurationState>;

    fn reverse_meta_configuration(&self) -> Result<NexusConfigurationState>;
}

/// The durable high-water row. Identifiers are handed out from persisted
/// counters rather than from RAM or a scan of retained history, so a restart
/// never reissues one that has been spent.
pub trait IdentifierAllocating {
    /// Initialize the one global high-water record once from the durable v5
    /// records that can issue identities. Answers with what it rebuilt when
    /// the row was absent, `None` when it was present.
    fn ensure_identifier_allocation(&self) -> Result<Option<IdentifierRebuild>>;

    /// The private write-ahead transition records. Public queries never expose
    /// these rows; they exist solely to bridge a committed state transition to
    /// its exactly-once public event/outbox delivery.
    fn identifier_allocation(&self) -> Result<IdentifierAllocation>;

    /// The next generation identifier comes from the durable global allocator,
    /// never a scan of currently retained rows.
    fn next_generation_identifier(&self) -> Result<u64>;

    /// The next deployment identifier comes from the durable global allocator,
    /// never a scan of currently retained rows.
    fn next_deployment_identifier(&self) -> Result<u64>;

    /// The next event-log position comes from the durable global allocator, so
    /// retention cannot cause an event position to be reused.
    fn next_event_log_position(&self) -> Result<u64>;

    /// Reserve an event-log position before constructing its record. The
    /// reservation itself is durable, so a crash can introduce only a gap;
    /// it can never lead to a reused position.
    fn allocate_event_log_position(&self) -> Result<u64>;

    /// The persisted test-run rows — read by the ordinary `QueryTestRuns`
    /// query and on daemon start so an in-flight test reconciles rather than
    /// being lost (report 54 §5.3). A row is keyed by its `TestRunIdentifier`.
    /// The next test-run identifier: one past the maximum persisted, or 1 when
    /// empty. Restart-safe — derived from the durable rows, not a RAM counter,
    /// mirroring `next_deployment_identifier`.
    fn next_test_run_identifier(&self) -> Result<u64>;
}

/// Exactly-once delivery of a durable transition. An intent is bound to the
/// commit that created it, dispatched, acknowledged, and reconciled on
/// restart; the outbox is the private delivery ledger behind it.
pub trait TransitionJournal {
    /// The private delivery ledger. A record is uniquely keyed by the durable
    /// deployment identity and the exact transition marker that created its
    /// event; an effect replay therefore cannot create a second delivery for
    /// the same transition.
    fn outbox_key(
        deployment_identifier: &crate::runtime_model::DeploymentIdentifier,
        transition_marker: &TransitionMarker,
    ) -> RecordKey;

    fn transition_intent_key(intent: &PendingTransitionIntent) -> RecordKey;

    fn transition_intent_event(
        intent: &PendingTransitionIntent,
    ) -> Result<crate::runtime_model::DeploymentPhaseEvent>;

    /// Find the exact durable transaction that created `intent`.  The
    /// write-ahead row is not allowed to borrow the current database head: a
    /// later unrelated commit would otherwise forge the public marker.  The
    /// versioned MEMORY log names both keyed rows written together, so matching
    /// the intent key and its deployment-record key proves the atomic source.
    fn initial_intent_marker(&self, intent: &PendingTransitionIntent) -> Result<TransitionMarker>;

    fn intent_from_key(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
    ) -> Result<PendingTransitionIntent>;

    /// Bind one freshly committed write-ahead intent to the receipt of its own
    /// durable transaction and create its private delivery row.  This is a
    /// separate commit by design: the marker is learned only from the durable
    /// commit log, never predicted before the initial transaction.
    fn bind_transition_intent(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
    ) -> Result<PendingTransitionIntent>;

    /// Persist `Pending -> Dispatched` before touching the local journal.  A
    /// restart deliberately requeues this durable state, so a crash cannot
    /// skip the exact-payload journal check.
    fn dispatch_transition_intent(
        &self,
        intent: &PendingTransitionIntent,
    ) -> Result<PendingTransitionIntent>;

    /// Append (or prove an exact existing copy of) the public journal event.
    /// An outbox row never counts as delivery: the local journal is checked at
    /// its full typed payload boundary on every recovery attempt.
    fn append_transition_intent_journal(
        &self,
        intent: &PendingTransitionIntent,
    ) -> Result<PendingTransitionIntent>;

    /// The terminal local acknowledgement is atomic across the private intent
    /// and its outbox row, and is permitted only after the exact journal event
    /// has been proven present.
    fn acknowledge_transition_intent(&self, intent: &PendingTransitionIntent) -> Result<()>;

    /// A phase acknowledgement may also rewrite its resume job in the same
    /// Memory transaction as the intent and outbox acknowledgement.
    fn acknowledge_transition_intent_with_job(
        &self,
        intent: &PendingTransitionIntent,
        job: DeployJob,
    ) -> Result<()>;

    fn acknowledge_transition_intent_with_optional_job(
        &self,
        intent: &PendingTransitionIntent,
        job: Option<DeployJob>,
    ) -> Result<()>;

    /// Drive one durable transition all the way to a locally-acknowledged
    /// journal record.  It is idempotent over every crash boundary above.
    fn complete_pending_transition_intent(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
    ) -> Result<()>;

    fn complete_pending_transition_intent_with_job(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
        job: DeployJob,
    ) -> Result<()>;

    fn complete_pending_transition_intent_with_optional_job(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
        job: Option<DeployJob>,
    ) -> Result<()>;

    /// Finish a committed write-ahead transition after restart. This runs
    /// before pipelines are reconstructed, so a later phase can never leap an
    /// earlier record mutation whose public transition was not delivered.
    fn reconcile_pending_transition_intents(&self) -> Result<()>;

    fn outbox_record_for_event(
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> DeploymentOutboxRecord;

    /// Reopen recovery makes any unacknowledged dispatch available again. An
    /// acknowledged transition is never re-delivered; a dispatched-but-unacked
    /// transition is retried with its original composite key and payload.
    fn requeue_dispatched_outbox(&self) -> Result<()>;

    /// Reconstruct delivery rows from already-durable deployment events. Equal
    /// payloads deduplicate; any attempt to reuse a composite key for a
    /// different payload stops recovery.
    fn reconcile_deployment_outbox(&self) -> Result<()>;
}

/// The bounded historical plane: the append-only event log, the container
/// observation mirror, and the retention policy that retires them. Live deploy
/// state and resume jobs are keyed state and never selected by it.
pub trait EventHistory {
    /// Append one non-deployment event-log entry, keyed by its position.
    ///
    /// Deployment events are deliberately excluded: they must originate from
    /// a `PendingTransitionIntent`, acquire their marker from that exact
    /// commit, and be locally acknowledged through the durable outbox before
    /// a caller can continue the deployment pipeline.
    fn append_event_log_entry(&self, entry: EventLogEntry) -> Result<()>;

    /// The persisted event-log entries in the half-open position range
    /// `[from, until)`.
    fn event_log_in_range(&self, from: u64, until: u64) -> Result<Vec<EventLogEntry>>;

    fn compact_event_history(&self, retention: EventLogRetention) -> Result<u64>;

    fn maintain_event_history(&self) -> Result<()>;

    /// The persisted GC-roots — the retention tree the pin/unpin/retire verbs
    /// search and rewrite.
    /// Record a container observation and its matching event in one durable
    /// commit, answering the sequence that commit landed at.
    fn record_container_transition(
        &self,
        record: ContainerLifecycleRecord,
        entry: EventLogEntry,
    ) -> Result<matrix_engine::CommitSequence>;
}

/// The durable life of one deployment — admitted, phased, terminalized or
/// rejected — together with the in-flight job row that lets it resume when the
/// connection that submitted it is gone.
pub trait DeploymentLedger {
    /// Atomically create the admission correlation record *and* the durable
    /// write-ahead intent.  The public receipt is intentionally absent here:
    /// it is bound only after this transaction is visible in matrix-engine's
    /// versioned commit log.
    fn begin_admission_transition(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deploy_job: DeployJob,
    ) -> Result<DeploymentRecord>;

    /// The synchronous admission helper used by the runtime.  It makes a
    /// submitted record visible only after its initial transition has reached
    /// the locally acknowledged journal protocol.
    fn allocate_deployment_record(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deploy_job: DeployJob,
    ) -> Result<DeploymentRecord>;

    /// Atomically admit a standalone user-environment retirement with its
    /// exact target route. The typed identity stays in the ordinary
    /// DeploymentRecord; the separate job carries only the route needed to
    /// recheck and remove that profile.
    fn allocate_user_environment_retirement(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        job: UserEnvironmentRetirementJob,
    ) -> Result<DeploymentRecord>;

    /// The in-flight retirement rows that hold the node/user exclusion until
    /// their terminal record is acknowledged.
    fn user_environment_retirement_jobs(&self) -> Result<Vec<UserEnvironmentRetirementJob>>;

    fn retract_user_environment_retirement_job(&self, deployment_identifier: u64) -> Result<()>;

    /// Atomically retract all identity-matched Lojix roots and live-set rows,
    /// write the successful terminal intent, and remove the resume job.
    fn finish_user_environment_retirement(
        &self,
        deployment_identifier: u64,
    ) -> Result<DeploymentRecord>;

    /// Atomically persist the terminal correlation state and its write-ahead
    /// intent.  The job remains durable through dispatch/journal delivery and
    /// is retracted only in the same acknowledgement commit as the intent and
    /// outbox, so a crash cannot turn an unreported terminal into an orphan.
    fn begin_terminal_transition(
        &self,
        deployment_identifier: u64,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<u64>;

    /// Complete a terminal transition and return the record only after its
    /// terminal journal/outbox acknowledgement has committed.
    fn terminalize_deployment(
        &self,
        deployment_identifier: u64,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<DeploymentRecord>;

    /// Preflight/policy rejection creates the correlation record and terminal
    /// intent in one transaction.  Unlike an accepted deployment it has no
    /// restart job, but its terminal journal is still locally acknowledged
    /// before a rejection handle can leave the daemon.
    fn begin_rejected_deployment_request(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<DeploymentRecord>;

    fn reject_deployment_request(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<DeploymentRecord>;

    /// Every admitted, rejected, or failed deployment is retained here for
    /// correlation queries; in-flight job rows are a separate resume
    /// convenience and may be retired at terminal state.
    /// Persist the safe immutable revision once flake resolution supplies it.
    /// This updates the correlation record before subsequent generation and
    /// terminal projections consume the same value.
    fn set_deployment_immutable_revision(
        &self,
        deployment_identifier: u64,
        immutable_revision: crate::runtime_model::ImmutableRevision,
    ) -> Result<()>;

    /// Persist the resolved immutable identity and the exact restart cursor in
    /// one commit before the pipeline advances. A crash cannot leave a record
    /// pinned to one revision while its job replays a different mutable ref.
    fn record_resolved_source(
        &self,
        deployment_identifier: u64,
        immutable_revision: crate::runtime_model::ImmutableRevision,
        deploy_job: DeployJob,
    ) -> Result<()>;

    /// Atomically persist one intermediate record/job transition together with
    /// its write-ahead intent.  The public event is deliberately absent from
    /// this commit: its marker is bound from this exact logged transaction and
    /// delivery is acknowledged before this method returns to the runtime.
    fn begin_deployment_phase_transition(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> Result<u64>;

    /// As above, and the same commit also writes what the Home step came to
    /// into the deployment's Homes, with the generation identifiers reserved
    /// from the allocation: the Activated phase is durable from this commit,
    /// so its Home outcomes are too, at every later crash cut.
    fn begin_deployment_phase_transition_with_home_steps(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
    ) -> Result<u64>;

    /// Complete the acknowledged delivery half of one intermediate phase.  No
    /// caller receives a phase receipt, and therefore no next effect becomes
    /// eligible, until this returns the exact marker from the durable intent.
    fn advance_deployment_phase(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> Result<StateMarker>;

    /// As above, with the phase receipt folded into the final acknowledgement
    /// transaction that rewrites the resume job.
    fn advance_deployment_phase_with_job(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> Result<StateMarker>;

    /// As above, the transition-intent commit (the first that makes the
    /// Activated job durable) also writes what the Home step came to into the
    /// deployment's Homes: the Activated phase makes the host's switch
    /// durable, and the Home outcomes with it.
    fn advance_deployment_phase_with_job_and_home_steps(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
    ) -> Result<StateMarker>;

    fn advance_deployment_phase_with_optional_job(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
        acknowledgement_job: Option<DeployJob>,
    ) -> Result<StateMarker>;

    fn record_deployment_phase(
        &self,
        entry: EventLogEntry,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
    ) -> Result<EventLogEntry>;

    /// The persisted in-flight deploy-job rows — read on daemon start so an
    /// in-flight deploy resumes from its recorded phase rather than being lost
    /// with the connection that submitted it (up9q). A finished or failed job
    /// is retracted on completion, so a steady-state store reads back empty.
    fn deploy_jobs(&self) -> Result<Vec<DeployJob>>;

    /// Write or rewrite one deploy-job row, keyed by its deployment identifier.
    /// `assert` on the first (submit) write, `mutate` to overwrite the existing
    /// row on each phase transition — so the persisted phase cursor always
    /// reflects the latest committed step (up9q durable resume).
    fn upsert_deploy_job(&self, job: DeployJob) -> Result<()>;

    /// Drop one deploy-job row by its deployment identifier — called when the
    /// deploy reaches a terminal phase (Activated or Failed), so the in-flight
    /// mirror tracks only deploys that still need resuming. A no-op when the
    /// row is already absent.
    fn retract_deploy_job(&self, deployment_identifier: u64) -> Result<()>;
}

/// What is installed on a node and what keeps it alive: the live generation
/// set and the GC-root retention tree the pin, unpin and retire verbs search
/// and rewrite.
pub trait GenerationLedger {
    /// The live generations matching a predicate, projected by the caller.
    fn matching_live_generations(
        &self,
        keep: impl Fn(&LiveGeneration) -> bool,
    ) -> Result<Vec<LiveGeneration>>;

    /// Append one live generation, keyed by its generation identifier
    /// (decision 4).
    fn append_live_generation(&self, generation: LiveGeneration) -> Result<()>;

    /// Record the live generation and its GC root as one durable commit,
    /// answering the sequence that commit landed at. The deployment's Homes
    /// say what its Home step came to: in the same commit each Home that
    /// activated becomes a Current generation of its user on the node, under
    /// the identifier its outcome holds, demoting that user's earlier
    /// Current. It is idempotent: a generation that already has its live row
    /// is not created again, and a rerun with nothing left to create commits
    /// nothing.
    fn record_activation(
        &self,
        generation: LiveGeneration,
        root: GcRoot,
    ) -> Result<matrix_engine::CommitSequence>;

    /// Append one GC-root, keyed by its generation identifier (decision 4).
    fn append_gc_root(&self, root: GcRoot) -> Result<()>;

    /// Overwrite one GC-root in place (a slot/label change), keyed by its
    /// generation identifier.
    fn mutate_gc_root(&self, root: GcRoot) -> Result<GenerationMutationOutcome>;

    /// Drop one GC-root by its generation identifier.
    fn retract_gc_root(&self, generation_identifier: u64) -> Result<GenerationMutationOutcome>;
}

/// What a generation mutation did. An applied one names the sequence its
/// own commit landed at, so its reply never reads the marker again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationMutationOutcome {
    Applied(matrix_engine::CommitSequence),
    EnvironmentRetirementInFlight,
}

/// The durable record of a test run, rewritten through its phases to a
/// terminal verdict.
pub trait TestRunLedger {
    /// Write or rewrite one test-run row, keyed by its run identifier. `assert`
    /// on the first (accept) write, `mutate` to overwrite the existing row at
    /// each later phase transition (Unit 2b), so the persisted outcome always
    /// reflects the latest committed step. Mirrors `upsert_deploy_job`.
    /// Answers the sequence the write's own commit landed at.
    fn upsert_test_run(&self, run: StoredTestRun) -> Result<matrix_engine::CommitSequence>;
}

impl DurableStore for Store {
    fn open(path: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with_default_configuration(path, NexusConfiguration::built_in())
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn commit_sequence(&self) -> Result<u64> {
        #[cfg(test)]
        if COMMIT_SEQUENCE_UNREADABLE.with(std::cell::Cell::get) {
            return Err(Error::Io(std::io::Error::other(
                "commit sequence made unreadable by a test",
            )));
        }
        Ok(self.database.current_commit_sequence()?.value())
    }

    fn next_subscription_token(&self) -> u64 {
        self.subscription_sequence.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn subscription_token_issued(&self, token: u64) -> bool {
        token != 0 && token <= self.subscription_sequence.load(Ordering::SeqCst)
    }

    fn deployment_watchers(&self) -> &deployment_watch::DeploymentWatchers {
        &self.deployment_watchers
    }

    fn records<Record>(&self) -> Result<Vec<Record>>
    where
        Record: LojixRecord,
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >,
    {
        Ok(self
            .database
            .match_records(QueryPlan::all(Record::table(&self.directory)))?
            .records()
            .to_vec())
    }
}

impl StoreIntegrity for Store {
    fn lock_write(&self) -> Result<MutexGuard<'_, ()>> {
        self.write_gate
            .lock()
            .map_err(|_| Error::Invariant("lojix store write gate is poisoned".to_string()))
    }

    fn validate_startup_compatibility(&self) -> Result<()> {
        self.records::<LiveGeneration>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating live-set rows", source)
            })?;
        self.records::<GcRoot>().map(|_| ()).map_err(|source| {
            self.startup_compatibility_error("validating gc-roots rows", source)
        })?;
        self.records::<EventLogEntry>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating event-log rows", source)
            })?;
        self.records::<ContainerLifecycleRecord>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating container-lifecycle rows", source)
            })?;
        self.deploy_jobs().map(|_| ()).map_err(|source| {
            self.startup_compatibility_error("validating deploy-job rows", source)
        })?;
        self.records::<StoredTestRun>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating test-run rows", source)
            })?;
        self.records::<DeploymentRecord>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating deployment-record rows", source)
            })?;
        self.records::<IdentifierAllocation>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating identifier-allocation row", source)
            })?;
        self.records::<DeploymentOutboxRecord>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error("validating deployment-outbox rows", source)
            })?;
        self.records::<PendingTransitionIntent>()
            .map(|_| ())
            .map_err(|source| {
                self.startup_compatibility_error(
                    "validating pending-transition-intent rows",
                    source,
                )
            })?;
        self.nexus_configuration_state()
            .and_then(|state| state.desired_configuration.validate())
            .map_err(|source| match source {
                Error::Database(error) => self.startup_compatibility_error(
                    "validating nexus-configuration row",
                    Error::Database(error),
                ),
                other => other,
            })?;
        Ok(())
    }

    fn startup_compatibility_error(&self, stage: &str, error: Error) -> Error {
        match error {
            Error::Database(source) => Error::StoreStartupCompatibility {
                path: self.path.clone(),
                stage: stage.to_string(),
                source: Box::new(source),
            },
            other => other,
        }
    }

    fn resume_compaction(&self) -> Result<()> {
        self.database.resume_compaction(&LojixDirectory {
            live_set: self.directory.live_set,
            gc_roots: self.directory.gc_roots,
            event_log: self.directory.event_log,
            containers: self.directory.containers,
            deploy_jobs: self.directory.deploy_jobs,
            test_runs: self.directory.test_runs,
            deployment_records: self.directory.deployment_records,
            identifier_allocation: self.directory.identifier_allocation,
            deployment_outbox: self.directory.deployment_outbox,
            user_environment_retirement_jobs: self.directory.user_environment_retirement_jobs,
            pending_transition_intents: self.directory.pending_transition_intents,
            nexus_configuration: self.directory.nexus_configuration,
            target_tools: self.directory.target_tools,
            target_layout: self.directory.target_layout,
            deployment_homes: self.directory.deployment_homes,
            quarantined_rows: self.directory.quarantined_rows,
            uncarried_archives: self.directory.uncarried_archives,
            hardware_library_receipts: self.directory.hardware_library_receipts,
        })?;
        Ok(())
    }
}

trait OpeningLojixMatrix: Sized {
    fn open_lojix(path: &Path) -> Result<Self>;
}
impl OpeningLojixMatrix for MatrixDatabase {
    fn open_lojix(path: &Path) -> Result<Self> {
        Self::open(
            EngineOpen::new(path, LOJIX_SCHEMA_VERSION).with_versioning(
                VersioningPolicy::new(VersionedStoreName::new("lojix"))
                    .with_retention(VersionedHistoryRetention::new(4_096)),
            ),
        )
        .map_err(|source| Error::StoreStartupCompatibility {
            path: path.to_owned(),
            stage: "opening matrix-engine".to_string(),
            source: Box::new(source),
        })
    }
}

impl NexusPersistable for Store {
    fn open_with_default_configuration(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
    ) -> Result<Self> {
        let path = path.into();
        if let Some(trial) = StoreTrial::for_open(&path)? {
            trial.on_copy(default_configuration.clone(), |_| Ok(()))?;
        }
        let store = Self::open_unchecked(path, default_configuration, false)?;
        for line in store.opening.report_lines() {
            eprintln!("lojix-nexus: {line}");
        }
        Ok(store)
    }

    fn open_unchecked(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
        seed_existing_state: bool,
    ) -> Result<Self> {
        let path = path.into();
        let mut database = MatrixDatabase::open_lojix(&path)?;
        let suffix_upgrade = database.suffix_upgrade().cloned();
        use hardware_upgrade::AdmittingHardwareStore as _;
        database.admit_hardware_store()?;
        use target_tools_upgrade::TargetToolsUpgrading as _;
        let target_tools_carrying = database.carry_target_tools()?;
        let directory = LojixDirectory::register(&mut database, &path)?;
        let mut store = Self {
            database,
            directory,
            path,
            write_gate: Mutex::new(()),
            subscription_sequence: AtomicU64::new(0),
            deployment_watchers: deployment_watch::DeploymentWatchers::default(),
            opening: quarantine::StoreOpening {
                suffix_upgrade,
                target_tools_carrying,
                ..quarantine::StoreOpening::default()
            },
        };
        // Rows the current schema does not read are set aside before anything
        // reads a family whole, so no such row can refuse the store.
        store.opening.quarantined_rows = store.quarantine_undecodable_rows()?;
        // The tools row is written before the configuration row, the crash
        // boundary: an open that stops between them leaves a tools row and no
        // configuration, which the next open seeds as for a new store. Written
        // the other way, it would leave a configuration and no tools row, which
        // reads as a store from before 0.27 and is given the old tools.
        store.opening.target_tools_upgrade = store.ensure_target_tools()?;
        store.opening.configuration_rebuilt =
            store.ensure_nexus_configuration(default_configuration, seed_existing_state)?;
        store.opening.identifier_rebuild = store.ensure_identifier_allocation()?;
        store.resume_compaction()?;
        store.validate_startup_compatibility()?;
        store.requeue_dispatched_outbox()?;
        store.reconcile_pending_transition_intents()?;
        store.reconcile_deployment_outbox()?;
        Ok(store)
    }

    fn ensure_nexus_configuration(
        &self,
        default_configuration: NexusConfiguration,
        seed_existing_state: bool,
    ) -> Result<bool> {
        use nexus::Configurable as _;

        match self.records::<NexusConfigurationRecord>()?.as_slice() {
            [] => {
                // A configuration row set aside because it no longer decodes is
                // rebuilt from the configuration this Nexus seeds a fresh store
                // with. The Nexus reads no startup archive, so its built-in
                // configuration is the one source it has; the set-aside bytes
                // stay in quarantine for an operator to read.
                let configuration_quarantined = self.configuration_quarantined()?;
                if self.legacy_state_exists()? && !seed_existing_state && !configuration_quarantined
                {
                    return Err(Error::StoreMaintenance(
                        "existing Lojix Memory has no Nexus configuration; migrate its legacy startup archive into a validated copy before opening it"
                            .to_string(),
                    ));
                }
                default_configuration.validate()?;
                self.database.assert(Assertion::new(
                    self.directory.nexus_configuration,
                    NexusConfigurationRecord {
                        state: NexusConfigurationState::from_default(default_configuration),
                    },
                ))?;
                Ok(configuration_quarantined)
            }
            [_] => Ok(false),
            _ => Err(Error::StoreMaintenance(
                "nexus configuration table contains more than one row".to_string(),
            )),
        }
    }

    fn nexus_configuration_state(&self) -> Result<NexusConfigurationState> {
        match self.records::<NexusConfigurationRecord>()?.as_slice() {
            [record] => Ok(record.state.clone()),
            [] => Err(Error::StoreMaintenance(
                "nexus configuration row is missing after store initialization".to_string(),
            )),
            _ => Err(Error::StoreMaintenance(
                "nexus configuration table contains more than one row".to_string(),
            )),
        }
    }

    fn ordinary_configure(
        &self,
        configuration: NexusConfiguration,
    ) -> Result<NexusConfigurationState> {
        use nexus::Configurable as _;
        configuration.validate()?;
        let _write = self.lock_write()?;
        let mut state = self.nexus_configuration_state()?;
        state
            .ordinary_configure_if_unset(configuration)
            .map_err(|_| Error::OrdinaryConfigureClosed)?;
        self.database.mutate(Mutation::new(
            self.directory.nexus_configuration,
            NexusConfigurationRecord {
                state: state.clone(),
            },
        ))?;
        Ok(state)
    }

    fn meta_configure(&self, configuration: NexusConfiguration) -> Result<NexusConfigurationState> {
        use nexus::Configurable as _;
        configuration.validate()?;
        let _write = self.lock_write()?;
        let mut state = self.nexus_configuration_state()?;
        state.meta_configure(configuration);
        self.database.mutate(Mutation::new(
            self.directory.nexus_configuration,
            NexusConfigurationRecord {
                state: state.clone(),
            },
        ))?;
        Ok(state)
    }

    fn reverse_meta_configuration(&self) -> Result<NexusConfigurationState> {
        use nexus::Configurable as _;
        let _write = self.lock_write()?;
        let mut state = self.nexus_configuration_state()?;
        state.meta_reverse();
        self.database.mutate(Mutation::new(
            self.directory.nexus_configuration,
            NexusConfigurationRecord {
                state: state.clone(),
            },
        ))?;
        Ok(state)
    }
}

/// Whether an open found a store or made one. Read once, before the open
/// seeds anything.
trait StoreFreshness {
    /// State an earlier Lojix left: any row of the families a store held
    /// before the Nexus configuration existed.
    fn legacy_state_exists(&self) -> Result<bool>;

    /// Whether a configuration row was set aside because it no longer decodes.
    fn configuration_quarantined(&self) -> Result<bool>;

    /// Whether a target-tools row was set aside because it no longer decodes.
    fn target_tools_quarantined(&self) -> Result<bool>;

    /// No configuration row, none set aside, and no earlier state: this open
    /// creates the store.
    fn fresh_at_open(&self) -> Result<bool>;

    /// The tools a store without a tools row is given: every tool unset when
    /// its selection was lost, or when this open creates the store; the old
    /// tools when the store existed before 0.27.
    fn target_tools_seed(&self) -> Result<TargetToolsSeed>;
}

impl StoreFreshness for Store {
    fn legacy_state_exists(&self) -> Result<bool> {
        Ok(!self.records::<LiveGeneration>()?.is_empty()
            || !self.records::<GcRoot>()?.is_empty()
            || !self.records::<EventLogEntry>()?.is_empty()
            || !self.records::<ContainerLifecycleRecord>()?.is_empty()
            || !self.deploy_jobs()?.is_empty()
            || !self.opening.interpretation_cases.is_empty()
            || !self.records::<StoredTestRun>()?.is_empty()
            || !self.records::<DeploymentRecord>()?.is_empty()
            || !self.records::<IdentifierAllocation>()?.is_empty()
            || !self.records::<DeploymentOutboxRecord>()?.is_empty()
            || !self.records::<PendingTransitionIntent>()?.is_empty())
    }

    fn configuration_quarantined(&self) -> Result<bool> {
        Ok(self
            .quarantined_rows()?
            .iter()
            .any(|row| row.table == NexusConfigurationRecord::TABLE))
    }

    fn target_tools_quarantined(&self) -> Result<bool> {
        Ok(self
            .quarantined_rows()?
            .iter()
            .any(|row| row.table == TargetToolsRecord::TABLE))
    }

    fn fresh_at_open(&self) -> Result<bool> {
        Ok(self.records::<NexusConfigurationRecord>()?.is_empty()
            && !self.configuration_quarantined()?
            && !self.legacy_state_exists()?)
    }

    fn target_tools_seed(&self) -> Result<TargetToolsSeed> {
        if self.target_tools_quarantined()? {
            Ok(TargetToolsSeed::LostSelection)
        } else if self.fresh_at_open()? {
            Ok(TargetToolsSeed::New)
        } else {
            Ok(TargetToolsSeed::HeldBefore027)
        }
    }
}

/// The target tools the store keeps: seeded when a store opens without them,
/// set by the owner one tool at a time, and read whenever an effect that runs
/// one is built.
pub trait TargetToolStoring {
    /// Assert the row when the store has none, as `target_tools_seed` says. A
    /// store this open creates, or one whose selection was lost, gets every
    /// tool unset; a store that existed before 0.27 gets the tools the code
    /// held then, answered so the open can report the upgrade.
    fn ensure_target_tools(&self) -> Result<Option<TargetTools>>;

    /// The tools as stored.
    fn target_tools(&self) -> Result<TargetTools>;

    /// Replace one tool's path with the one given, as given, and answer every
    /// tool as stored after the write.
    fn set_target_tool(
        &self,
        setting: TargetToolSetting,
    ) -> std::result::Result<TargetTools, TargetToolsFault>;
}

/// Why setting a target tool did not complete: the row could not be read,
/// or could not be written. The cause is kept for the daemon's journal.
#[derive(Debug)]
pub enum TargetToolsFault {
    Unreadable(Error),
    Unwritable(Error),
}

impl TargetToolStoring for Store {
    fn ensure_target_tools(&self) -> Result<Option<TargetTools>> {
        match self.records::<TargetToolsRecord>()?.as_slice() {
            [_] => Ok(None),
            [] => {
                let seed = self.target_tools_seed()?;
                let upgrade = matches!(seed, TargetToolsSeed::HeldBefore027);
                let tools = TargetTools::from(seed);
                let upgrade = upgrade.then(|| tools.clone());
                self.database.assert(Assertion::new(
                    self.directory.target_tools,
                    TargetToolsRecord { tools },
                ))?;
                Ok(upgrade)
            }
            _ => Err(Error::StoreMaintenance(
                "target tools table contains more than one row".to_string(),
            )),
        }
    }

    fn target_tools(&self) -> Result<TargetTools> {
        match self.records::<TargetToolsRecord>()?.as_slice() {
            [record] => Ok(record.tools.clone()),
            [] => Err(Error::StoreMaintenance(
                "target tools row is missing after store initialization".to_string(),
            )),
            _ => Err(Error::StoreMaintenance(
                "target tools table contains more than one row".to_string(),
            )),
        }
    }

    fn set_target_tool(
        &self,
        setting: TargetToolSetting,
    ) -> std::result::Result<TargetTools, TargetToolsFault> {
        let _write = self.lock_write().map_err(TargetToolsFault::Unwritable)?;
        let mut tools = self.target_tools().map_err(TargetToolsFault::Unreadable)?;
        match setting {
            TargetToolSetting::Loginctl(path) => tools.loginctl_path_option = Some(path),
            TargetToolSetting::SystemdRun(path) => tools.systemd_run_path_option = Some(path),
            TargetToolSetting::Bash(path) => tools.bash_path_option = Some(path),
            TargetToolSetting::Systemctl(path) => tools.systemctl_path_option = Some(path),
            TargetToolSetting::Runuser(path) => tools.runuser_path_option = Some(path),
            TargetToolSetting::NixEnv(path) => tools.nix_env_path_option = Some(path),
        }
        self.database
            .mutate(Mutation::new(
                self.directory.target_tools,
                TargetToolsRecord { tools },
            ))
            .map_err(|error| TargetToolsFault::Unwritable(Error::from(error)))?;
        self.target_tools().map_err(TargetToolsFault::Unreadable)
    }
}

/// Where the owner says a host closure keeps what Lojix reads from it. The
/// row is absent until the owner first sets it, and reads as every part
/// unset until then; it is read whenever a host deployment reads its Homes.
pub trait TargetLayoutStoring {
    /// The layout as stored.
    fn target_layout(&self) -> Result<TargetLayout>;

    /// Replace the layout with the one given, as given, and answer it as
    /// stored after the write.
    fn set_target_layout(
        &self,
        layout: TargetLayout,
    ) -> std::result::Result<TargetLayout, TargetLayoutFault>;
}

/// Why setting the target layout did not complete: the row could not be read,
/// or could not be written. The cause is kept for the daemon's journal.
#[derive(Debug)]
pub enum TargetLayoutFault {
    Unreadable(Error),
    Unwritable(Error),
}

impl TargetLayoutStoring for Store {
    fn target_layout(&self) -> Result<TargetLayout> {
        match self.records::<TargetLayoutRecord>()?.as_slice() {
            [record] => Ok(record.layout.clone()),
            [] => Ok(TargetLayout {
                home_activations_path_option: None,
            }),
            _ => Err(Error::StoreMaintenance(
                "target layout table contains more than one row".to_string(),
            )),
        }
    }

    fn set_target_layout(
        &self,
        layout: TargetLayout,
    ) -> std::result::Result<TargetLayout, TargetLayoutFault> {
        let _write = self.lock_write().map_err(TargetLayoutFault::Unwritable)?;
        let stored = self
            .records::<TargetLayoutRecord>()
            .map_err(TargetLayoutFault::Unreadable)?;
        let record = TargetLayoutRecord { layout };
        let written = if stored.is_empty() {
            self.database
                .assert(Assertion::new(self.directory.target_layout, record))
                .map(|_| ())
        } else {
            self.database
                .mutate(Mutation::new(self.directory.target_layout, record))
                .map(|_| ())
        };
        written.map_err(|error| TargetLayoutFault::Unwritable(Error::from(error)))?;
        self.target_layout().map_err(TargetLayoutFault::Unreadable)
    }
}

/// The Homes host deployments find in their closures: compared with each
/// user's Current Home before any switch, then given each Home's outcome in
/// the commit that records the host's activation.
pub trait DeploymentHomesStoring {
    /// The Homes one deployment reported, if its closure embedded any.
    fn deployment_homes(
        &self,
        deployment: &runtime_model::DeploymentIdentifier,
    ) -> Result<Option<DeploymentHomes>>;

    /// The Homes of each deployment named, in the order named; a deployment
    /// that reported none has no entry.
    fn homes_of_deployments<'deployment>(
        &self,
        deployments: impl IntoIterator<Item = &'deployment runtime_model::DeploymentIdentifier>,
    ) -> Result<Vec<DeploymentHomes>>;

    /// Compare each Home with its user's Current Home on the node and keep the
    /// report under the deployment, answering it. A roster with no Home is
    /// kept too: an empty report says the closure was read and names no Home.
    /// A deployment that reads its closure again replaces its earlier report
    /// whole, an empty one included, unless a Home in the earlier report
    /// already has an outcome: that report is kept as it is and answered.
    fn report_deployment_homes(&self, roster: runtime_model::HomeRoster)
    -> Result<DeploymentHomes>;

    /// Keep what the Home step came to in the deployment's Homes, in one
    /// commit: a failed step is a failed outcome, an activated one an outcome
    /// holding the generation identifier taken from the identifier
    /// allocation, which advances in the same commit.
    fn record_home_steps(
        &self,
        deployment: &runtime_model::DeploymentIdentifier,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
    ) -> Result<()>;
}

/// What a deployment's Homes say about its Home step.
pub trait HomeStepReading {
    /// The Homes whose step has not run yet, in order.
    fn unstepped_activations(&self) -> Vec<signal_lojix::HomeActivation>;

    /// The terminal of a host activation whose Home step ran: it succeeded
    /// when every Home activated. A Home that failed, or whose outcome was
    /// never recorded, fails it; each Home's stage and evidence stay in its
    /// report.
    fn home_step_terminal(&self) -> runtime_model::DeploymentTerminal;
}

impl HomeStepReading for DeploymentHomes {
    fn unstepped_activations(&self) -> Vec<signal_lojix::HomeActivation> {
        self.home_report_vector
            .iter()
            .filter(|report| report.home_outcome_option.is_none())
            .map(|report| report.home_activation.clone())
            .collect()
    }

    fn home_step_terminal(&self) -> runtime_model::DeploymentTerminal {
        if self.home_report_vector.iter().all(|report| {
            matches!(
                report.home_outcome_option,
                Some(signal_lojix::HomeOutcome::Activated(_))
            )
        }) {
            runtime_model::DeploymentTerminal::Succeeded
        } else {
            runtime_model::DeploymentTerminal::Failed(runtime_model::DeploymentFailure {
                deployment_failure_stage: runtime_model::DeploymentFailureStage::Activate,
                deployment_terminal_reason:
                    runtime_model::DeploymentTerminalReason::HomeActivationFailed,
                optional_failure_evidence: None,
            })
        }
    }
}

/// Whether a requested action switches, boots into or sets the profile of its
/// target: the actions that cannot run twice at once on one node.
trait ActivationConflicting {
    fn activates(&self) -> bool;
}

impl ActivationConflicting for runtime_model::RequestedDeploymentAction {
    fn activates(&self) -> bool {
        use runtime_model::{HostDeployAction, RequestedDeploymentAction, UserEnvironmentAction};
        match self {
            RequestedDeploymentAction::Host(action) => matches!(
                action,
                HostDeployAction::TestActivation
                    | HostDeployAction::ScheduleBootOnce
                    | HostDeployAction::SetBootProfile
                    | HostDeployAction::ActivateNow
            ),
            RequestedDeploymentAction::UserEnvironment(action) => matches!(
                action,
                UserEnvironmentAction::SetProfile | UserEnvironmentAction::ActivateNow
            ),
            RequestedDeploymentAction::UserEnvironmentRetirement => false,
        }
    }
}

impl ActivationConflicting for runtime_model::DeploySubmission {
    fn activates(&self) -> bool {
        match self {
            runtime_model::DeploySubmission::Host(host) => {
                runtime_model::RequestedDeploymentAction::Host(host.host_deploy_action).activates()
            }
            runtime_model::DeploySubmission::UserEnvironment(environment) => {
                runtime_model::RequestedDeploymentAction::UserEnvironment(
                    environment.user_environment_action,
                )
                .activates()
            }
        }
    }
}

/// A deploy job activates by its own stored request. A job whose request
/// cannot be read is one Lojix cannot tell is safe, so it counts as activating.
impl ActivationConflicting for runtime_model::DeployJob {
    fn activates(&self) -> bool {
        self.optional_deploy_submission
            .as_ref()
            .is_none_or(ActivationConflicting::activates)
    }
}

/// Whether a stored deploy job is aimed at one cluster and node, by its stored
/// request and by its own fields.
trait NodeTargeting {
    fn targets(
        &self,
        cluster_name: &runtime_model::ClusterName,
        node_name: &runtime_model::NodeName,
    ) -> bool;
}

impl NodeTargeting for runtime_model::DeployJob {
    fn targets(
        &self,
        cluster_name: &runtime_model::ClusterName,
        node_name: &runtime_model::NodeName,
    ) -> bool {
        let requested = match self.optional_deploy_submission.as_ref() {
            Some(runtime_model::DeploySubmission::Host(host)) => {
                Some((&host.cluster_name, &host.node_name))
            }
            Some(runtime_model::DeploySubmission::UserEnvironment(environment)) => {
                Some((&environment.cluster_name, &environment.node_name))
            }
            None => None,
        };
        (self.cluster_name == *cluster_name && self.node_name == *node_name)
            || requested == Some((cluster_name, node_name))
    }
}

/// The live generations a new Current displaces: those of the same node and
/// environment now in the Current slot.
trait CurrentDisplacing {
    fn displaced_by(&self, generation: &LiveGeneration) -> std::collections::BTreeSet<u64>;
}

impl CurrentDisplacing for [LiveGeneration] {
    fn displaced_by(&self, generation: &LiveGeneration) -> std::collections::BTreeSet<u64> {
        if !matches!(
            generation.generation_slot,
            runtime_model::GenerationSlot::Current
        ) {
            return std::collections::BTreeSet::new();
        }
        self.iter()
            .filter(|existing| {
                existing.cluster_name == generation.cluster_name
                    && existing.node_name == generation.node_name
                    && existing.deployment_environment == generation.deployment_environment
                    && matches!(
                        existing.generation_slot,
                        runtime_model::GenerationSlot::Current
                    )
            })
            .map(|existing| *existing.generation_identifier.payload())
            .collect()
    }
}

/// A user's Current Home on a node, as the live set holds it.
trait CurrentHomeReading {
    fn current_home(
        &self,
        cluster_name: &runtime_model::ClusterName,
        node_name: &runtime_model::NodeName,
        user_name: &str,
    ) -> Option<signal_lojix::ClosurePath>;
}

impl CurrentHomeReading for [LiveGeneration] {
    fn current_home(
        &self,
        cluster_name: &runtime_model::ClusterName,
        node_name: &runtime_model::NodeName,
        user_name: &str,
    ) -> Option<signal_lojix::ClosurePath> {
        self.iter()
            .find(|live| {
                &live.cluster_name == cluster_name
                    && &live.node_name == node_name
                    && matches!(
                        &live.deployment_environment,
                        runtime_model::DeploymentEnvironment::UserEnvironment(user)
                            if user.payload() == user_name
                    )
                    && matches!(
                        live.generation_artifact,
                        runtime_model::GenerationArtifact::UserEnvironment
                    )
                    && matches!(live.generation_slot, runtime_model::GenerationSlot::Current)
            })
            .map(|live| signal_lojix::ClosurePath(live.closure_path.payload().clone()))
    }
}

/// Store behavior that finishes one deployment phase's transition and writes
/// stepped Homes.
trait PhaseTransitionFinishing {
    /// Deliver and acknowledge the intent a phase began, answering its marker.
    fn finish_deployment_phase_transition(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
        acknowledgement_job: Option<DeployJob>,
    ) -> Result<StateMarker>;

    /// The deployment's Homes with each stepped Home's outcome written, and
    /// the identifier allocation advanced past each activated Home's
    /// generation identifier. The caller commits both together.
    fn stepped_homes(
        &self,
        deployment: &runtime_model::DeploymentIdentifier,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
        allocation: IdentifierAllocation,
    ) -> Result<(DeploymentHomes, IdentifierAllocation)>;
}

impl PhaseTransitionFinishing for Store {
    fn finish_deployment_phase_transition(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
        acknowledgement_job: Option<DeployJob>,
    ) -> Result<StateMarker> {
        self.complete_pending_transition_intent_with_optional_job(
            deployment_identifier,
            transition_ordinal,
            acknowledgement_job,
        )?;
        let intent = self.intent_from_key(deployment_identifier, transition_ordinal)?;
        if !matches!(
            intent.transition_intent_state,
            TransitionIntentState::Acknowledged
        ) {
            return Err(Error::Invariant(
                "deployment phase delivery returned without local acknowledgement".to_string(),
            ));
        }
        self.maintain_event_history()?;
        intent
            .optional_transition_marker
            .map(TransitionMarker::into_payload)
            .ok_or_else(|| Error::Invariant("acknowledged phase intent lacks a marker".to_string()))
    }

    fn stepped_homes(
        &self,
        deployment: &runtime_model::DeploymentIdentifier,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
        mut allocation: IdentifierAllocation,
    ) -> Result<(DeploymentHomes, IdentifierAllocation)> {
        let mut homes = self.deployment_homes(deployment)?.ok_or_else(|| {
            Error::Invariant("a stepped Home has no report for its deployment".to_string())
        })?;
        for stepped in home_stepped_vector {
            let Some(report) = homes.home_report_vector.iter_mut().find(|report| {
                report.home_activation == stepped.home_activation
                    && report.home_outcome_option.is_none()
            }) else {
                return Err(Error::Invariant(
                    "a stepped Home has no open entry in its deployment's report".to_string(),
                ));
            };
            report.home_outcome_option = Some(match stepped.home_step {
                runtime_model::HomeStep::Failed(failure) => {
                    use adapters::Raisable as _;
                    signal_lojix::HomeOutcome::Failed(signal_lojix::HomeFailure {
                        home_activation_stage: failure.home_activation_stage,
                        failure_evidence: failure.failure_evidence.raise()?,
                    })
                }
                runtime_model::HomeStep::Activated => {
                    let identifier = allocation.next_generation_identifier;
                    allocation.next_generation_identifier = identifier.next_identifier()?;
                    signal_lojix::HomeOutcome::Activated(signal_lojix::GenerationIdentifier(
                        i64::try_from(identifier).map_err(|_| {
                            Error::Invariant(
                                "generation identifier exceeds the wire range".to_string(),
                            )
                        })?,
                    ))
                }
            });
        }
        Ok((homes, allocation))
    }
}

impl DeploymentHomesStoring for Store {
    fn deployment_homes(
        &self,
        deployment: &runtime_model::DeploymentIdentifier,
    ) -> Result<Option<DeploymentHomes>> {
        Ok(self
            .records::<DeploymentHomesRecord>()?
            .into_iter()
            .map(|record| record.homes)
            .find(|homes| homes.deployment_identifier.0 as u64 == *deployment.payload()))
    }

    fn homes_of_deployments<'deployment>(
        &self,
        deployments: impl IntoIterator<Item = &'deployment runtime_model::DeploymentIdentifier>,
    ) -> Result<Vec<DeploymentHomes>> {
        let mut stored: std::collections::BTreeMap<u64, DeploymentHomes> = self
            .records::<DeploymentHomesRecord>()?
            .into_iter()
            .map(|record| (record.homes.deployment_identifier.0 as u64, record.homes))
            .collect();
        Ok(deployments
            .into_iter()
            .filter_map(|deployment| stored.remove(deployment.payload()))
            .collect())
    }

    fn report_deployment_homes(
        &self,
        roster: runtime_model::HomeRoster,
    ) -> Result<DeploymentHomes> {
        let _write = self.lock_write()?;
        let earlier = self.deployment_homes(&roster.deployment_identifier)?;
        if let Some(earlier) = &earlier
            && earlier
                .home_report_vector
                .iter()
                .any(|report| report.home_outcome_option.is_some())
        {
            return Ok(earlier.clone());
        }
        let live = self.records::<LiveGeneration>()?;
        let homes = DeploymentHomes {
            deployment_identifier: signal_lojix::DeploymentIdentifier(
                i64::try_from(*roster.deployment_identifier.payload()).map_err(|_| {
                    Error::Invariant("deployment identifier exceeds the wire range".to_string())
                })?,
            ),
            home_report_vector: roster
                .home_activations
                .0
                .into_iter()
                .map(|home_activation| {
                    let current = live.current_home(
                        &roster.cluster_name,
                        &roster.node_name,
                        &home_activation.user_name.0,
                    );
                    let home_comparison = match current {
                        Some(current) if current == home_activation.closure_path => {
                            signal_lojix::HomeComparison::Same
                        }
                        closure_path_option => {
                            signal_lojix::HomeComparison::Differs(signal_lojix::CurrentHome {
                                closure_path_option,
                            })
                        }
                    };
                    signal_lojix::HomeReport {
                        home_activation,
                        home_comparison,
                        home_outcome_option: None,
                    }
                })
                .collect(),
        };
        let record = DeploymentHomesRecord {
            homes: homes.clone(),
        };
        if earlier.is_some() {
            self.database
                .mutate(Mutation::new(self.directory.deployment_homes, record))?;
        } else {
            self.database
                .assert(Assertion::new(self.directory.deployment_homes, record))?;
        }
        Ok(homes)
    }

    fn record_home_steps(
        &self,
        deployment: &runtime_model::DeploymentIdentifier,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
    ) -> Result<()> {
        if home_stepped_vector.is_empty() {
            return Ok(());
        }
        let _write = self.lock_write()?;
        let allocation = self.identifier_allocation()?;
        let (homes, allocation) =
            self.stepped_homes(deployment, home_stepped_vector, allocation)?;
        self.database.commit_atomic(
            self.database
                .begin_atomic_commit()
                .mutate(
                    self.directory.deployment_homes,
                    DeploymentHomesRecord { homes },
                )
                .mutate(self.directory.identifier_allocation, allocation),
        )?;
        Ok(())
    }
}

impl IdentifierAllocating for Store {
    fn ensure_identifier_allocation(&self) -> Result<Option<IdentifierRebuild>> {
        if !self.records::<IdentifierAllocation>()?.is_empty() {
            return self.identifier_allocation().map(|_| None);
        }

        // Every retained row that holds an identifier of any of the three
        // namespaces keeps it spent for good: a record with no live
        // generation or job, a retirement whose public record is gone, a
        // journal event, an outbox row, an acknowledged intent, a GC root or a
        // Homes report or a hardware receipt's deploy-job key. An intent also
        // holds a position it has reserved but not yet journalled. Each row
        // also holds what its physical key encodes, and a row whose physical
        // key is not the key its value gives is reported. Rows set aside at
        // open hold what their source key encodes; the rest is reported as
        // unrecovered.
        let mut high_water = IdentifierHighWater::default();
        self.hold_family::<LiveGeneration>(&mut high_water)?;
        self.hold_family::<GcRoot>(&mut high_water)?;
        self.hold_family::<EventLogEntry>(&mut high_water)?;
        self.hold_family::<ContainerLifecycleRecord>(&mut high_water)?;
        self.hold_family::<DeployJob>(&mut high_water)?;
        self.hold_family::<DeploymentRecord>(&mut high_water)?;
        self.hold_family::<DeploymentOutboxRecord>(&mut high_water)?;
        self.hold_family::<PendingTransitionIntent>(&mut high_water)?;
        self.hold_family::<UserEnvironmentRetirementJob>(&mut high_water)?;
        self.hold_family::<DeploymentHomesRecord>(&mut high_water)?;
        self.hold_family::<quarantine::QuarantinedRow>(&mut high_water)?;
        self.hold_family::<hardware_upgrade::LibraryReceipt>(&mut high_water)?;
        self.database.assert(Assertion::new(
            self.directory.identifier_allocation,
            high_water.allocation()?,
        ))?;
        high_water.into_rebuild()
    }

    fn identifier_allocation(&self) -> Result<IdentifierAllocation> {
        let allocations = self.records::<IdentifierAllocation>()?;
        match allocations.as_slice() {
            [allocation] => Ok(allocation.clone()),
            [] => Err(Error::StoreMaintenance(
                "identifier allocation row is missing after store initialization".to_string(),
            )),
            _ => Err(Error::StoreMaintenance(
                "identifier allocation table contains more than one row".to_string(),
            )),
        }
    }

    fn next_generation_identifier(&self) -> Result<u64> {
        Ok(self.identifier_allocation()?.next_generation_identifier)
    }

    fn next_deployment_identifier(&self) -> Result<u64> {
        Ok(self.identifier_allocation()?.next_deployment_identifier)
    }

    fn next_event_log_position(&self) -> Result<u64> {
        Ok(self.identifier_allocation()?.next_event_log_position)
    }

    fn allocate_event_log_position(&self) -> Result<u64> {
        let _write = self.lock_write()?;
        let allocation = self.identifier_allocation()?;
        let position = allocation.next_event_log_position;
        self.database
            .commit_atomic(self.database.begin_atomic_commit().mutate(
                self.directory.identifier_allocation,
                IdentifierAllocation {
                    next_deployment_identifier: allocation.next_deployment_identifier,
                    next_generation_identifier: allocation.next_generation_identifier,
                    next_event_log_position: (position).next_identifier()?,
                },
            ))?;
        Ok(position)
    }

    fn next_test_run_identifier(&self) -> Result<u64> {
        Ok(self
            .records::<StoredTestRun>()?
            .iter()
            .map(|run| *run.test_run_identifier.payload())
            .max()
            .map(|maximum| maximum + 1)
            .unwrap_or(1))
    }
}

impl TransitionJournal for Store {
    fn outbox_key(
        deployment_identifier: &crate::runtime_model::DeploymentIdentifier,
        transition_marker: &TransitionMarker,
    ) -> RecordKey {
        RecordKey::new(format!(
            "{}:{}:{}",
            deployment_identifier.payload(),
            transition_marker.payload().commit_sequence.payload(),
            transition_marker.payload().state_digest.payload(),
        ))
    }

    fn transition_intent_key(intent: &PendingTransitionIntent) -> RecordKey {
        RecordKey::new(format!(
            "{}:{}",
            intent.deployment_identifier.payload(),
            intent.transition_ordinal.payload()
        ))
    }

    fn transition_intent_event(
        intent: &PendingTransitionIntent,
    ) -> Result<crate::runtime_model::DeploymentPhaseEvent> {
        let marker = intent.optional_transition_marker.clone().ok_or_else(|| {
            Error::Invariant("attempted to deliver an unbound transition intent".to_string())
        })?;
        Ok(crate::runtime_model::DeploymentPhaseEvent {
            deployment_identifier: intent.deployment_identifier.clone(),
            generation_identifier: intent.generation_identifier.clone(),
            cluster_name: intent.cluster_name.clone(),
            node_name: intent.node_name.clone(),
            deployment_phase: intent.deployment_phase,
            event_log_position: intent.event_log_position.clone(),
            state_marker: marker.into_payload(),
            optional_immutable_revision: intent.optional_immutable_revision.clone(),
            optional_deployment_terminal: intent.optional_deployment_terminal.clone(),
        })
    }

    fn initial_intent_marker(&self, intent: &PendingTransitionIntent) -> Result<TransitionMarker> {
        let intent_key = Self::transition_intent_key(intent);
        let deployment_key = RecordKey::new(intent.deployment_identifier.payload().to_string());
        let candidates: Vec<_> = self
            .database
            .versioned_commit_log()?
            .into_iter()
            .filter(|entry| {
                let operations = entry.operations();
                let has_intent = operations.head().table_name() == PendingTransitionIntent::TABLE
                    && operations.head().key() == Some(&intent_key)
                    || operations.tail().iter().any(|operation| {
                        operation.table_name() == PendingTransitionIntent::TABLE
                            && operation.key() == Some(&intent_key)
                    });
                let has_deployment_record = operations.head().table_name()
                    == DeploymentRecord::TABLE
                    && operations.head().key() == Some(&deployment_key)
                    || operations.tail().iter().any(|operation| {
                        operation.table_name() == DeploymentRecord::TABLE
                            && operation.key() == Some(&deployment_key)
                    });
                has_intent && has_deployment_record
            })
            .collect();
        match candidates.as_slice() {
            [entry] => Ok(TransitionMarker::new(StateMarker::from(
                entry.commit_sequence().value(),
            ))),
            [] => Err(Error::Invariant(
                "pending transition intent has no durable atomic source commit".to_string(),
            )),
            _ => Err(Error::Invariant(
                "pending transition intent has more than one durable source commit".to_string(),
            )),
        }
    }

    fn intent_from_key(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
    ) -> Result<PendingTransitionIntent> {
        self.records::<PendingTransitionIntent>()?
            .into_iter()
            .find(|intent| {
                *intent.deployment_identifier.payload() == deployment_identifier
                    && *intent.transition_ordinal.payload() == transition_ordinal
            })
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "pending transition intent {deployment_identifier}:{transition_ordinal} is missing"
                ))
            })
    }

    fn bind_transition_intent(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
    ) -> Result<PendingTransitionIntent> {
        let _write = self.lock_write()?;
        let mut intent = self.intent_from_key(deployment_identifier, transition_ordinal)?;
        if intent.optional_transition_marker.is_some() {
            return Ok(intent);
        }
        let marker = self.initial_intent_marker(&intent)?;
        let event = Self::transition_intent_event(&PendingTransitionIntent {
            optional_transition_marker: Some(marker.clone()),
            ..intent.clone()
        })?;
        let outbox = Self::outbox_record_for_event(event);
        if let Some(existing) =
            self.records::<DeploymentOutboxRecord>()?
                .into_iter()
                .find(|existing| {
                    existing.deployment_identifier == outbox.deployment_identifier
                        && existing.transition_marker == outbox.transition_marker
                })
        {
            if existing.deployment_phase_event != outbox.deployment_phase_event {
                return Err(Error::Invariant(
                    "transition intent marker is already bound to a different outbox payload"
                        .to_string(),
                ));
            }
            return Err(Error::Invariant(
                "unbound transition intent already has a delivery row".to_string(),
            ));
        }
        intent.optional_transition_marker = Some(marker.clone());
        intent.transition_intent_state = TransitionIntentState::Bound;

        let mut commit = self
            .database
            .begin_atomic_commit()
            .mutate(self.directory.pending_transition_intents, intent.clone())
            .assert(self.directory.deployment_outbox, outbox);
        if matches!(
            intent.deployment_phase,
            crate::runtime_model::DeploymentPhase::Submitted
        ) || intent.optional_deployment_terminal.is_some()
        {
            let mut record = self
                .records::<DeploymentRecord>()?
                .into_iter()
                .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
                .ok_or_else(|| {
                    Error::Invariant(format!(
                        "deployment record {deployment_identifier} is missing while binding admission"
                    ))
                })?;
            if matches!(
                intent.deployment_phase,
                crate::runtime_model::DeploymentPhase::Submitted
            ) {
                record.optional_admission_marker =
                    Some(AdmissionMarker::new(marker.clone().into_payload()));
            }
            if let Some(terminal) = &intent.optional_deployment_terminal {
                if record.optional_deployment_terminal.as_ref() != Some(terminal) {
                    return Err(Error::Invariant(
                        "terminal intent does not match its durable deployment record".to_string(),
                    ));
                }
                record.optional_terminal_marker = Some(TerminalMarker::new(marker.into_payload()));
            }
            commit = commit.mutate(self.directory.deployment_records, record);
        }
        self.database.commit_atomic(commit)?;
        Ok(intent)
    }

    fn dispatch_transition_intent(
        &self,
        intent: &PendingTransitionIntent,
    ) -> Result<PendingTransitionIntent> {
        let _write = self.lock_write()?;
        let intent = self.intent_from_key(
            *intent.deployment_identifier.payload(),
            *intent.transition_ordinal.payload(),
        )?;
        let event = Self::transition_intent_event(&intent)?;
        let expected = Self::outbox_record_for_event(event);
        let mut outbox = self
            .records::<DeploymentOutboxRecord>()?
            .into_iter()
            .find(|record| {
                record.deployment_identifier == expected.deployment_identifier
                    && record.transition_marker == expected.transition_marker
            })
            .ok_or_else(|| {
                Error::Invariant("bound intent is missing its outbox row".to_string())
            })?;
        if outbox.deployment_phase_event != expected.deployment_phase_event {
            return Err(Error::Invariant(
                "bound intent outbox payload does not match its full journal payload".to_string(),
            ));
        }
        if matches!(
            outbox.outbox_delivery_state,
            OutboxDeliveryState::Acknowledged
        ) {
            // An outbox acknowledgement is not proof of local delivery on its
            // own.  Continue to the exact journal check below; corrupted or
            // legacy rows must not cause a short-circuit around that boundary.
            return Ok(intent);
        }
        if matches!(outbox.outbox_delivery_state, OutboxDeliveryState::Pending) {
            outbox.outbox_delivery_state = OutboxDeliveryState::Dispatched;
            outbox.outbox_retry_count =
                OutboxRetryCount::new((*outbox.outbox_retry_count.payload()).next_identifier()?);
            self.database
                .mutate(Mutation::new(self.directory.deployment_outbox, outbox))?;
        }
        Ok(intent)
    }

    fn append_transition_intent_journal(
        &self,
        intent: &PendingTransitionIntent,
    ) -> Result<PendingTransitionIntent> {
        let _write = self.lock_write()?;
        let mut intent = self.intent_from_key(
            *intent.deployment_identifier.payload(),
            *intent.transition_ordinal.payload(),
        )?;
        let event = Self::transition_intent_event(&intent)?;
        let expected_entry = EventLogEntry {
            event_log_position: event.event_log_position.clone(),
            logged_event: crate::runtime_model::LoggedEvent::Deployment(event.clone()),
        };
        match self
            .records::<EventLogEntry>()?
            .into_iter()
            .find(|entry| entry.event_log_position == expected_entry.event_log_position)
        {
            Some(existing) if existing == expected_entry => {}
            Some(_) => {
                return Err(Error::Invariant(
                    "transition intent journal position has a mismatched payload".to_string(),
                ));
            }
            None => {
                intent.transition_intent_state = TransitionIntentState::Appended;
                self.database.commit_atomic(
                    self.database
                        .begin_atomic_commit()
                        .assert(self.directory.event_log, expected_entry)
                        .mutate(self.directory.pending_transition_intents, intent.clone()),
                )?;
                // The one commit of a phase event to the log. Announced while
                // the write gate is held, so every watcher sees commit order.
                self.deployment_watchers.announce(&event);
                return Ok(intent);
            }
        }
        if !matches!(
            intent.transition_intent_state,
            TransitionIntentState::Appended
        ) {
            intent.transition_intent_state = TransitionIntentState::Appended;
            self.database.mutate(Mutation::new(
                self.directory.pending_transition_intents,
                intent.clone(),
            ))?;
        }
        Ok(intent)
    }

    fn acknowledge_transition_intent(&self, intent: &PendingTransitionIntent) -> Result<()> {
        self.acknowledge_transition_intent_with_optional_job(intent, None)
    }

    fn acknowledge_transition_intent_with_job(
        &self,
        intent: &PendingTransitionIntent,
        job: DeployJob,
    ) -> Result<()> {
        self.acknowledge_transition_intent_with_optional_job(intent, Some(job))
    }

    fn acknowledge_transition_intent_with_optional_job(
        &self,
        intent: &PendingTransitionIntent,
        job: Option<DeployJob>,
    ) -> Result<()> {
        let _write = self.lock_write()?;
        let mut intent = self.intent_from_key(
            *intent.deployment_identifier.payload(),
            *intent.transition_ordinal.payload(),
        )?;
        let event = Self::transition_intent_event(&intent)?;
        let expected_entry = EventLogEntry {
            event_log_position: event.event_log_position.clone(),
            logged_event: crate::runtime_model::LoggedEvent::Deployment(event.clone()),
        };
        if !self
            .records::<EventLogEntry>()?
            .into_iter()
            .any(|entry| entry == expected_entry)
        {
            return Err(Error::Invariant(
                "cannot acknowledge a transition whose exact journal event is absent".to_string(),
            ));
        }
        let mut outbox = self
            .records::<DeploymentOutboxRecord>()?
            .into_iter()
            .find(|record| {
                record.deployment_identifier == event.deployment_identifier
                    && record.transition_marker.payload() == &event.state_marker
            })
            .ok_or_else(|| {
                Error::Invariant("journalled transition is missing its outbox row".to_string())
            })?;
        if outbox.deployment_phase_event != event {
            return Err(Error::Invariant(
                "journalled transition outbox payload mismatch".to_string(),
            ));
        }
        if matches!(
            intent.transition_intent_state,
            TransitionIntentState::Acknowledged
        ) && matches!(
            outbox.outbox_delivery_state,
            OutboxDeliveryState::Acknowledged
        ) {
            return Ok(());
        }
        outbox.outbox_delivery_state = OutboxDeliveryState::Acknowledged;
        intent.transition_intent_state = TransitionIntentState::Acknowledged;
        let terminal_job_key = if intent.optional_deployment_terminal.is_some()
            && self
                .deploy_jobs()?
                .into_iter()
                .any(|job| job.deployment_identifier == event.deployment_identifier)
        {
            Some(RecordKey::new(
                event.deployment_identifier.payload().to_string(),
            ))
        } else {
            None
        };
        let mut commit = self
            .database
            .begin_atomic_commit()
            .mutate(self.directory.deployment_outbox, outbox)
            .mutate(self.directory.pending_transition_intents, intent);
        if let Some(mut job) = job {
            job.optional_phase_receipt = Some(crate::runtime_model::PhaseReceipt {
                event_log_position: event.event_log_position.clone(),
                state_marker: event.state_marker.clone(),
            });
            commit = commit.mutate(self.directory.deploy_jobs, job);
        }
        if let Some(job_key) = terminal_job_key {
            commit = commit.retract(self.directory.deploy_jobs, job_key);
        }
        self.database.commit_atomic(commit)?;
        Ok(())
    }

    fn complete_pending_transition_intent(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
    ) -> Result<()> {
        self.complete_pending_transition_intent_with_optional_job(
            deployment_identifier,
            transition_ordinal,
            None,
        )
    }

    fn complete_pending_transition_intent_with_job(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
        job: DeployJob,
    ) -> Result<()> {
        self.complete_pending_transition_intent_with_optional_job(
            deployment_identifier,
            transition_ordinal,
            Some(job),
        )
    }

    fn complete_pending_transition_intent_with_optional_job(
        &self,
        deployment_identifier: u64,
        transition_ordinal: u64,
        job: Option<DeployJob>,
    ) -> Result<()> {
        let intent = self.bind_transition_intent(deployment_identifier, transition_ordinal)?;
        let intent = self.dispatch_transition_intent(&intent)?;
        let intent = self.append_transition_intent_journal(&intent)?;
        self.acknowledge_transition_intent_with_optional_job(&intent, job)
    }

    fn reconcile_pending_transition_intents(&self) -> Result<()> {
        for intent in self.records::<PendingTransitionIntent>()? {
            if !matches!(
                intent.transition_intent_state,
                TransitionIntentState::Acknowledged
            ) {
                self.complete_pending_transition_intent(
                    *intent.deployment_identifier.payload(),
                    *intent.transition_ordinal.payload(),
                )?;
            }
        }
        Ok(())
    }

    fn outbox_record_for_event(
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> DeploymentOutboxRecord {
        DeploymentOutboxRecord {
            deployment_identifier: event.deployment_identifier.clone(),
            transition_marker: TransitionMarker::new(event.state_marker.clone()),
            deployment_phase_event: event,
            outbox_delivery_state: OutboxDeliveryState::Pending,
            outbox_retry_count: OutboxRetryCount::new(0),
        }
    }

    fn requeue_dispatched_outbox(&self) -> Result<()> {
        let _write = self.lock_write()?;
        let dispatched: Vec<_> = self
            .records::<DeploymentOutboxRecord>()?
            .into_iter()
            .filter(|record| {
                matches!(
                    record.outbox_delivery_state,
                    OutboxDeliveryState::Dispatched
                )
            })
            .collect();
        if dispatched.is_empty() {
            return Ok(());
        }
        let mut commit = self.database.begin_atomic_commit();
        for mut record in dispatched {
            record.outbox_delivery_state = OutboxDeliveryState::Pending;
            commit = commit.mutate(self.directory.deployment_outbox, record);
        }
        self.database.commit_atomic(commit)?;
        Ok(())
    }

    fn reconcile_deployment_outbox(&self) -> Result<()> {
        let _write = self.lock_write()?;
        let existing = self.records::<DeploymentOutboxRecord>()?;
        let mut additions = Vec::new();
        for entry in self.records::<EventLogEntry>()? {
            let crate::runtime_model::LoggedEvent::Deployment(event) = entry.logged_event else {
                continue;
            };
            let candidate = Self::outbox_record_for_event(event);
            let same_key = existing.iter().chain(additions.iter()).find(|record| {
                record.deployment_identifier == candidate.deployment_identifier
                    && record.transition_marker == candidate.transition_marker
            });
            match same_key {
                Some(record)
                    if record.deployment_phase_event == candidate.deployment_phase_event => {}
                Some(_) => {
                    return Err(Error::Invariant(
                        "deployment outbox composite key has mismatched event payloads".to_string(),
                    ));
                }
                None => additions.push(candidate),
            }
        }
        if additions.is_empty() {
            return Ok(());
        }
        let mut commit = self.database.begin_atomic_commit();
        for record in additions {
            commit = commit.assert(self.directory.deployment_outbox, record);
        }
        self.database.commit_atomic(commit)?;
        Ok(())
    }
}

impl EventHistory for Store {
    fn append_event_log_entry(&self, entry: EventLogEntry) -> Result<()> {
        if matches!(
            entry.logged_event,
            crate::runtime_model::LoggedEvent::Deployment(_)
        ) {
            return Err(Error::Invariant(
                "deployment journal entries require a pending transition intent".to_string(),
            ));
        }
        {
            let _write = self.lock_write()?;
            let allocation = self.identifier_allocation()?;
            let position = *entry.event_log_position.payload();
            let mut commit = self
                .database
                .begin_atomic_commit()
                .assert(self.directory.event_log, entry);
            if position >= allocation.next_event_log_position {
                commit = commit.mutate(
                    self.directory.identifier_allocation,
                    IdentifierAllocation {
                        next_deployment_identifier: allocation.next_deployment_identifier,
                        next_generation_identifier: allocation.next_generation_identifier,
                        next_event_log_position: (position).next_identifier()?,
                    },
                );
            }
            self.database.commit_atomic(commit)?;
        }
        self.maintain_event_history()?;
        Ok(())
    }

    fn event_log_in_range(&self, from: u64, until: u64) -> Result<Vec<EventLogEntry>> {
        Ok(self
            .records::<EventLogEntry>()?
            .into_iter()
            .filter(|entry| {
                let position = *entry.event_log_position.payload();
                position >= from && position < until
            })
            .collect())
    }

    fn compact_event_history(&self, retention: EventLogRetention) -> Result<u64> {
        let _write = self.lock_write()?;
        let mut events = self.records::<EventLogEntry>()?;
        events.sort_by_key(|entry| *entry.event_log_position.payload());
        let retired = events.len().saturating_sub(*retention.payload() as usize);
        if retired == 0 {
            return Ok(0);
        }
        let retired_positions: std::collections::BTreeSet<u64> = events
            .into_iter()
            .take(retired)
            .map(|entry| *entry.event_log_position.payload())
            .collect();
        self.database.begin_compaction()?;
        let mut group = self.database.begin_atomic_commit();
        for container in self.records::<ContainerLifecycleRecord>()? {
            if retired_positions.contains(container.event_log_position.payload()) {
                group = group.retract(
                    self.directory.containers,
                    RecordKey::new(container.event_log_position.payload().to_string()),
                );
            }
        }
        for position in &retired_positions {
            group = group.retract(
                self.directory.event_log,
                RecordKey::new(position.to_string()),
            );
        }
        // A pending/dispatched delivery remains the recovery payload even when
        // its historical journal row ages out. Only an acknowledged delivery
        // is eligible for the same compaction pass.
        for outbox in self.records::<DeploymentOutboxRecord>()? {
            if retired_positions
                .contains(outbox.deployment_phase_event.event_log_position.payload())
                && matches!(
                    outbox.outbox_delivery_state,
                    OutboxDeliveryState::Acknowledged
                )
            {
                group = group.retract(
                    self.directory.deployment_outbox,
                    Self::outbox_key(&outbox.deployment_identifier, &outbox.transition_marker),
                );
            }
        }
        self.database.commit_atomic(group)?;
        if self.database.park_compaction()? {
            self.resume_compaction()?;
        }
        // Lojix has no external mirror consumer. The verified local checkpoint
        // is therefore the complete recovery artifact once the historical rows
        // are retracted, and compaction reclaims the corresponding raw log and
        // outbox rows rather than leaving a second unbounded on-disk history.
        self.database.compact_versioned_history(
            VersionedHistoryRetention::new(0),
            VersionedHistoryAcknowledgement::LocalCheckpoint,
        )?;
        Ok(retired as u64)
    }

    fn maintain_event_history(&self) -> Result<()> {
        self.compact_event_history(EventLogRetention::default())?;
        self.database.compact_configured_versioned_history()?;
        Ok(())
    }

    fn record_container_transition(
        &self,
        record: ContainerLifecycleRecord,
        entry: EventLogEntry,
    ) -> Result<matrix_engine::CommitSequence> {
        let receipt = {
            let _write = self.lock_write()?;
            self.database.commit_atomic(
                self.database
                    .begin_atomic_commit()
                    .assert(self.directory.containers, record)
                    .assert(self.directory.event_log, entry),
            )?
        };
        self.maintain_event_history()?;
        Ok(receipt.commit_sequence())
    }
}

impl DeploymentLedger for Store {
    fn begin_admission_transition(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        mut deploy_job: DeployJob,
    ) -> Result<DeploymentRecord> {
        deploy_job.validate_fresh()?;
        let _write = self.lock_write()?;
        if self
            .user_environment_retirement_jobs()?
            .iter()
            .any(|retirement| {
                retirement.cluster_name == deployment_request_identity.cluster_name
                    && retirement.node_name == deployment_request_identity.node_name
            })
        {
            return Err(Error::DeploymentInFlight);
        }
        // Two activations of one node cannot both run: their links, units and
        // recorded Homes would not agree. A deployment whose deploy job still
        // exists is in flight; Realize and Evaluate never conflict.
        if deployment_request_identity
            .requested_deployment_action
            .activates()
        {
            // Each surviving job is classified from its own stored request,
            // never from its public record: a job whose record is missing or
            // quarantined still excludes.
            if self.deploy_jobs()?.iter().any(|job| {
                job.targets(
                    &deployment_request_identity.cluster_name,
                    &deployment_request_identity.node_name,
                ) && job.activates()
            }) {
                return Err(Error::DeploymentInFlight);
            }
        }
        let allocation = self.identifier_allocation()?;
        let record = DeploymentRecord {
            deployment_identifier: allocation.next_deployment_identifier.into(),
            generation_identifier: allocation.next_generation_identifier.into(),
            deployment_request_identity,
            optional_admission_marker: None,
            deployment_lifecycle: DeploymentLifecycle::Submitted,
            optional_terminal_marker: None,
            optional_deployment_terminal: None,
        };
        let intent = PendingTransitionIntent {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: record.deployment_request_identity.cluster_name.clone(),
            node_name: record.deployment_request_identity.node_name.clone(),
            deployment_phase: crate::runtime_model::DeploymentPhase::Submitted,
            event_log_position: allocation.next_event_log_position.into(),
            optional_immutable_revision: record
                .deployment_request_identity
                .optional_immutable_revision
                .clone(),
            optional_deployment_terminal: None,
            transition_ordinal: TransitionOrdinal::new(0),
            optional_transition_marker: None,
            transition_intent_state: TransitionIntentState::Pending,
        };
        if !matches!(
            deploy_job.deploy_job_phase,
            crate::runtime_model::DeployJobPhase::Submitted
        ) || deploy_job.cluster_name != record.deployment_request_identity.cluster_name
            || deploy_job.node_name != record.deployment_request_identity.node_name
        {
            return Err(Error::Invariant(
                "admission restart cursor does not match its deployment identity".to_string(),
            ));
        }
        deploy_job.deployment_identifier = record.deployment_identifier.clone();
        deploy_job.generation_identifier = record.generation_identifier.clone();
        self.database.commit_atomic(
            self.database
                .begin_atomic_commit()
                .mutate(
                    self.directory.identifier_allocation,
                    IdentifierAllocation {
                        next_deployment_identifier: (allocation.next_deployment_identifier)
                            .next_identifier()?,
                        next_generation_identifier: (allocation.next_generation_identifier)
                            .next_identifier()?,
                        next_event_log_position: (allocation.next_event_log_position)
                            .next_identifier()?,
                    },
                )
                .assert(self.directory.deployment_records, record.clone())
                .assert(self.directory.deploy_jobs, deploy_job)
                .assert(self.directory.pending_transition_intents, intent),
        )?;
        Ok(record)
    }

    fn allocate_deployment_record(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deploy_job: DeployJob,
    ) -> Result<DeploymentRecord> {
        let record = self.begin_admission_transition(deployment_request_identity, deploy_job)?;
        self.complete_pending_transition_intent(*record.deployment_identifier.payload(), 0)?;
        self.records::<DeploymentRecord>()?
            .into_iter()
            .find(|existing| existing.deployment_identifier == record.deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant("admission record disappeared after acknowledgement".to_string())
            })
    }

    fn allocate_user_environment_retirement(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        mut job: UserEnvironmentRetirementJob,
    ) -> Result<DeploymentRecord> {
        if deployment_request_identity.requested_deployment_action
            != crate::runtime_model::RequestedDeploymentAction::UserEnvironmentRetirement
            || deployment_request_identity.deployment_environment
                != crate::runtime_model::DeploymentEnvironment::UserEnvironment(
                    job.user_name.clone(),
                )
            || deployment_request_identity.cluster_name != job.cluster_name
            || deployment_request_identity.node_name != job.node_name
        {
            return Err(Error::Invariant(
                "retirement admission job does not match its typed deployment identity".to_string(),
            ));
        }
        let record = {
            let _write = self.lock_write()?;
            let deploy_in_flight = self.deploy_jobs()?.iter().any(|existing| {
                existing.cluster_name == job.cluster_name && existing.node_name == job.node_name
            });
            let retirement_in_flight =
                self.user_environment_retirement_jobs()?
                    .iter()
                    .any(|existing| {
                        existing.cluster_name == job.cluster_name
                            && existing.node_name == job.node_name
                    });
            // A durable deploy-job is the evidence that effects may still be
            // running. Historical nonterminal correlation rows can outlive a
            // lost/stale resume cursor (for example, Copying with no job), so
            // they must not create an unexplained permanent node-wide wedge.
            if deploy_in_flight || retirement_in_flight {
                return Err(Error::DeploymentInFlight);
            }

            let allocation = self.identifier_allocation()?;
            let record = DeploymentRecord {
                deployment_identifier: allocation.next_deployment_identifier.into(),
                generation_identifier: allocation.next_generation_identifier.into(),
                deployment_request_identity,
                optional_admission_marker: None,
                deployment_lifecycle: DeploymentLifecycle::Submitted,
                optional_terminal_marker: None,
                optional_deployment_terminal: None,
            };
            let intent = PendingTransitionIntent {
                deployment_identifier: record.deployment_identifier.clone(),
                generation_identifier: record.generation_identifier.clone(),
                cluster_name: record.deployment_request_identity.cluster_name.clone(),
                node_name: record.deployment_request_identity.node_name.clone(),
                deployment_phase: crate::runtime_model::DeploymentPhase::Submitted,
                event_log_position: allocation.next_event_log_position.into(),
                optional_immutable_revision: None,
                optional_deployment_terminal: None,
                transition_ordinal: TransitionOrdinal::new(0),
                optional_transition_marker: None,
                transition_intent_state: TransitionIntentState::Pending,
            };
            job.deployment_identifier = record.deployment_identifier.clone();
            job.generation_identifier = record.generation_identifier.clone();
            self.database.commit_atomic(
                self.database
                    .begin_atomic_commit()
                    .mutate(
                        self.directory.identifier_allocation,
                        IdentifierAllocation {
                            next_deployment_identifier: allocation
                                .next_deployment_identifier
                                .next_identifier()?,
                            next_generation_identifier: allocation
                                .next_generation_identifier
                                .next_identifier()?,
                            next_event_log_position: allocation
                                .next_event_log_position
                                .next_identifier()?,
                        },
                    )
                    .assert(self.directory.deployment_records, record.clone())
                    .assert(self.directory.user_environment_retirement_jobs, job)
                    .assert(self.directory.pending_transition_intents, intent),
            )?;
            record
        };
        self.complete_pending_transition_intent(*record.deployment_identifier.payload(), 0)?;
        self.records::<DeploymentRecord>()?
            .into_iter()
            .find(|existing| existing.deployment_identifier == record.deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant(
                    "retirement admission record disappeared after acknowledgement".to_string(),
                )
            })
    }

    fn user_environment_retirement_jobs(&self) -> Result<Vec<UserEnvironmentRetirementJob>> {
        self.records::<UserEnvironmentRetirementJob>()
    }

    fn retract_user_environment_retirement_job(&self, deployment_identifier: u64) -> Result<()> {
        let _write = self.lock_write()?;
        if self
            .user_environment_retirement_jobs()?
            .iter()
            .any(|job| *job.deployment_identifier.payload() == deployment_identifier)
        {
            self.database.retract(Retraction::new(
                self.directory.user_environment_retirement_jobs,
                RecordKey::new(deployment_identifier.to_string()),
            ))?;
        }
        Ok(())
    }

    fn finish_user_environment_retirement(
        &self,
        deployment_identifier: u64,
    ) -> Result<DeploymentRecord> {
        let ordinal = {
            let _write = self.lock_write()?;
            let mut record = self
                .records::<DeploymentRecord>()?
                .into_iter()
                .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
                .ok_or_else(|| Error::Invariant("retirement record is missing".to_string()))?;
            let job = self
                .user_environment_retirement_jobs()?
                .into_iter()
                .find(|job| *job.deployment_identifier.payload() == deployment_identifier)
                .ok_or_else(|| Error::Invariant("retirement job is missing".to_string()))?;
            let environment =
                crate::runtime_model::DeploymentEnvironment::UserEnvironment(job.user_name.clone());
            if record.optional_deployment_terminal.is_some()
                || record
                    .deployment_request_identity
                    .requested_deployment_action
                    != crate::runtime_model::RequestedDeploymentAction::UserEnvironmentRetirement
                || record.deployment_request_identity.deployment_environment != environment
                || record.deployment_request_identity.cluster_name != job.cluster_name
                || record.deployment_request_identity.node_name != job.node_name
            {
                return Err(Error::Invariant(
                    "retirement finalization disagrees with its admitted identity".to_string(),
                ));
            }
            let matching_live: Vec<_> = self
                .records::<LiveGeneration>()?
                .into_iter()
                .filter(|live| {
                    live.cluster_name == job.cluster_name
                        && live.node_name == job.node_name
                        && live.deployment_environment == environment
                        && live.generation_artifact
                            == crate::runtime_model::GenerationArtifact::UserEnvironment
                })
                .collect();
            // The root has no user field of its own. Attribute it only through
            // the retained deployment identity that created that generation,
            // or through the user's own live generation under the same
            // identifier, which is how a Home a host deployment activated is
            // known; closure equality and node-only selection would sweep
            // another user's or a host deployment's root.
            let matching_deployments: Vec<_> = self
                .records::<DeploymentRecord>()?
                .into_iter()
                .filter(|candidate| {
                    let identity = &candidate.deployment_request_identity;
                    identity.cluster_name == job.cluster_name
                        && identity.node_name == job.node_name
                        && identity.deployment_environment == environment
                        && identity.generation_artifact
                            == crate::runtime_model::GenerationArtifact::UserEnvironment
                        && matches!(
                            &identity.requested_deployment_action,
                            crate::runtime_model::RequestedDeploymentAction::UserEnvironment(_)
                        )
                })
                .collect();
            let generation_ids: std::collections::BTreeSet<_> = matching_deployments
                .iter()
                .map(|candidate| *candidate.generation_identifier.payload())
                .chain(
                    matching_live
                        .iter()
                        .map(|live| *live.generation_identifier.payload()),
                )
                .collect();
            let matching_roots: Vec<_> = self
                .records::<GcRoot>()?
                .into_iter()
                .filter(|root| {
                    root.cluster_name == job.cluster_name
                        && root.node_name == job.node_name
                        && generation_ids.contains(root.generation_identifier.payload())
                })
                .collect();
            if matching_roots.iter().any(|root| {
                matches!(
                    root.generation_slot,
                    crate::runtime_model::GenerationSlot::Pinned
                )
            }) {
                return Err(Error::Invariant(
                    "a pinned root appeared during user-environment retirement".to_string(),
                ));
            }
            let intents = self.records::<PendingTransitionIntent>()?;
            if intents.iter().any(|intent| {
                *intent.deployment_identifier.payload() == deployment_identifier
                    && !matches!(
                        intent.transition_intent_state,
                        TransitionIntentState::Acknowledged
                    )
            }) {
                return Err(Error::Invariant(
                    "an earlier retirement transition remains unacknowledged".to_string(),
                ));
            }
            let transition_ordinal = intents
                .iter()
                .filter(|intent| *intent.deployment_identifier.payload() == deployment_identifier)
                .map(|intent| *intent.transition_ordinal.payload())
                .max()
                .map(u64::next_identifier)
                .transpose()?
                .unwrap_or(0);
            let allocation = self.identifier_allocation()?;
            record.deployment_lifecycle = DeploymentLifecycle::Completed;
            record.optional_terminal_marker = None;
            record.optional_deployment_terminal = Some(DeploymentTerminal::Succeeded);
            let intent = PendingTransitionIntent {
                deployment_identifier: record.deployment_identifier.clone(),
                generation_identifier: record.generation_identifier.clone(),
                cluster_name: job.cluster_name.clone(),
                node_name: job.node_name.clone(),
                deployment_phase: crate::runtime_model::DeploymentPhase::Completed,
                event_log_position: allocation.next_event_log_position.into(),
                optional_immutable_revision: None,
                optional_deployment_terminal: Some(DeploymentTerminal::Succeeded),
                transition_ordinal: TransitionOrdinal::new(transition_ordinal),
                optional_transition_marker: None,
                transition_intent_state: TransitionIntentState::Pending,
            };
            let mut commit = self
                .database
                .begin_atomic_commit()
                .mutate(
                    self.directory.identifier_allocation,
                    IdentifierAllocation {
                        next_deployment_identifier: allocation.next_deployment_identifier,
                        next_generation_identifier: allocation.next_generation_identifier,
                        next_event_log_position: allocation
                            .next_event_log_position
                            .next_identifier()?,
                    },
                )
                .mutate(self.directory.deployment_records, record)
                .assert(self.directory.pending_transition_intents, intent);
            for live in matching_live {
                commit = commit.retract(
                    self.directory.live_set,
                    RecordKey::new(live.generation_identifier.payload().to_string()),
                );
            }
            for root in matching_roots {
                commit = commit.retract(
                    self.directory.gc_roots,
                    RecordKey::new(root.generation_identifier.payload().to_string()),
                );
            }
            commit = commit.retract(
                self.directory.user_environment_retirement_jobs,
                RecordKey::new(deployment_identifier.to_string()),
            );
            self.database.commit_atomic(commit)?;
            transition_ordinal
        };
        self.complete_pending_transition_intent(deployment_identifier, ordinal)?;
        let record = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .ok_or_else(|| Error::Invariant("retirement record disappeared".to_string()))?;
        if record.optional_terminal_marker.is_none() {
            return Err(Error::Invariant(
                "acknowledged retirement terminal lacks its exact marker".to_string(),
            ));
        }
        self.maintain_event_history()?;
        Ok(record)
    }

    fn begin_terminal_transition(
        &self,
        deployment_identifier: u64,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<u64> {
        let deployment_lifecycle = deployment_terminal.deployment_lifecycle();
        let deployment_phase = deployment_terminal.deployment_phase();
        let deploy_job_phase = deployment_terminal.deploy_job_phase();
        let _write = self.lock_write()?;
        let mut record = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "deployment record {deployment_identifier} is missing for terminal transition"
                ))
            })?;
        if record.optional_deployment_terminal.is_some() {
            return Err(Error::Invariant(
                "deployment record is already terminal".to_string(),
            ));
        }
        let intents = self.records::<PendingTransitionIntent>()?;
        if intents.iter().any(|intent| {
            *intent.deployment_identifier.payload() == deployment_identifier
                && !matches!(
                    intent.transition_intent_state,
                    TransitionIntentState::Acknowledged
                )
        }) {
            return Err(Error::Invariant(
                "cannot terminalize deployment while an earlier transition lacks local acknowledgement"
                    .to_string(),
            ));
        }
        let transition_ordinal = intents
            .iter()
            .filter(|intent| *intent.deployment_identifier.payload() == deployment_identifier)
            .map(|intent| *intent.transition_ordinal.payload())
            .max()
            .map(u64::next_identifier)
            .transpose()?
            .unwrap_or(0);
        let allocation = self.identifier_allocation()?;
        record.deployment_lifecycle = deployment_lifecycle;
        record.optional_deployment_terminal = Some(deployment_terminal.clone());
        record.optional_terminal_marker = None;
        let intent = PendingTransitionIntent {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: record.deployment_request_identity.cluster_name.clone(),
            node_name: record.deployment_request_identity.node_name.clone(),
            deployment_phase,
            event_log_position: allocation.next_event_log_position.into(),
            optional_immutable_revision: record
                .deployment_request_identity
                .optional_immutable_revision
                .clone(),
            optional_deployment_terminal: Some(deployment_terminal),
            transition_ordinal: TransitionOrdinal::new(transition_ordinal),
            optional_transition_marker: None,
            transition_intent_state: TransitionIntentState::Pending,
        };
        let mut commit = self
            .database
            .begin_atomic_commit()
            .mutate(
                self.directory.identifier_allocation,
                IdentifierAllocation {
                    next_deployment_identifier: allocation.next_deployment_identifier,
                    next_generation_identifier: allocation.next_generation_identifier,
                    next_event_log_position: (allocation.next_event_log_position)
                        .next_identifier()?,
                },
            )
            .mutate(self.directory.deployment_records, record)
            .assert(self.directory.pending_transition_intents, intent);
        if let Some(mut job) = self
            .deploy_jobs()?
            .into_iter()
            .find(|job| *job.deployment_identifier.payload() == deployment_identifier)
        {
            job.deploy_job_phase = deploy_job_phase;
            job.deploy_resume_stage = crate::runtime_model::DeployResumeStage::FinishDeployment;
            commit = commit.mutate(self.directory.deploy_jobs, job);
        }
        if self
            .user_environment_retirement_jobs()?
            .iter()
            .any(|job| *job.deployment_identifier.payload() == deployment_identifier)
        {
            commit = commit.retract(
                self.directory.user_environment_retirement_jobs,
                RecordKey::new(deployment_identifier.to_string()),
            );
        }
        self.database.commit_atomic(commit)?;
        Ok(transition_ordinal)
    }

    fn terminalize_deployment(
        &self,
        deployment_identifier: u64,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<DeploymentRecord> {
        let ordinal = self.begin_terminal_transition(deployment_identifier, deployment_terminal)?;
        self.complete_pending_transition_intent(deployment_identifier, ordinal)?;
        let record = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant("terminal record disappeared after acknowledgement".to_string())
            })?;
        if record.optional_terminal_marker.is_none() {
            return Err(Error::Invariant(
                "acknowledged terminal record lacks its exact transition marker".to_string(),
            ));
        }
        self.maintain_event_history()?;
        Ok(record)
    }

    fn begin_rejected_deployment_request(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<DeploymentRecord> {
        let _write = self.lock_write()?;
        let allocation = self.identifier_allocation()?;
        let record = DeploymentRecord {
            deployment_identifier: allocation.next_deployment_identifier.into(),
            generation_identifier: allocation.next_generation_identifier.into(),
            deployment_request_identity,
            optional_admission_marker: None,
            deployment_lifecycle: deployment_terminal.deployment_lifecycle(),
            optional_terminal_marker: None,
            optional_deployment_terminal: Some(deployment_terminal.clone()),
        };
        let intent = PendingTransitionIntent {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: record.deployment_request_identity.cluster_name.clone(),
            node_name: record.deployment_request_identity.node_name.clone(),
            deployment_phase: deployment_terminal.deployment_phase(),
            event_log_position: allocation.next_event_log_position.into(),
            optional_immutable_revision: record
                .deployment_request_identity
                .optional_immutable_revision
                .clone(),
            optional_deployment_terminal: Some(deployment_terminal),
            transition_ordinal: TransitionOrdinal::new(0),
            optional_transition_marker: None,
            transition_intent_state: TransitionIntentState::Pending,
        };
        self.database.commit_atomic(
            self.database
                .begin_atomic_commit()
                .mutate(
                    self.directory.identifier_allocation,
                    IdentifierAllocation {
                        next_deployment_identifier: (allocation.next_deployment_identifier)
                            .next_identifier()?,
                        next_generation_identifier: (allocation.next_generation_identifier)
                            .next_identifier()?,
                        next_event_log_position: (allocation.next_event_log_position)
                            .next_identifier()?,
                    },
                )
                .assert(self.directory.deployment_records, record.clone())
                .assert(self.directory.pending_transition_intents, intent),
        )?;
        Ok(record)
    }

    fn reject_deployment_request(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        deployment_terminal: DeploymentTerminal,
    ) -> Result<DeploymentRecord> {
        let record = self
            .begin_rejected_deployment_request(deployment_request_identity, deployment_terminal)?;
        self.complete_pending_transition_intent(*record.deployment_identifier.payload(), 0)?;
        self.records::<DeploymentRecord>()?
            .into_iter()
            .find(|current| current.deployment_identifier == record.deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant("rejected record disappeared after acknowledgement".to_string())
            })
    }

    fn set_deployment_immutable_revision(
        &self,
        deployment_identifier: u64,
        immutable_revision: crate::runtime_model::ImmutableRevision,
    ) -> Result<()> {
        let _write = self.lock_write()?;
        let mut record = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "deployment record {deployment_identifier} is missing"
                ))
            })?;
        record
            .deployment_request_identity
            .optional_immutable_revision = Some(immutable_revision);
        self.database
            .mutate(Mutation::new(self.directory.deployment_records, record))?;
        Ok(())
    }

    fn record_resolved_source(
        &self,
        deployment_identifier: u64,
        immutable_revision: crate::runtime_model::ImmutableRevision,
        deploy_job: DeployJob,
    ) -> Result<()> {
        deploy_job.validate_fresh()?;
        let _write = self.lock_write()?;
        let mut record = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "deployment record {deployment_identifier} is missing"
                ))
            })?;
        if *deploy_job.deployment_identifier.payload() != deployment_identifier {
            return Err(Error::Invariant(
                "resolved source job has a different deployment identity".to_string(),
            ));
        }
        record
            .deployment_request_identity
            .optional_immutable_revision = Some(immutable_revision);
        self.database.commit_atomic(
            self.database
                .begin_atomic_commit()
                .mutate(self.directory.deployment_records, record)
                .mutate(self.directory.deploy_jobs, deploy_job),
        )?;
        Ok(())
    }

    fn begin_deployment_phase_transition(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> Result<u64> {
        self.begin_deployment_phase_transition_with_home_steps(
            deployment_identifier,
            deployment_lifecycle,
            deploy_job,
            event,
            Vec::new(),
        )
    }

    fn begin_deployment_phase_transition_with_home_steps(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
    ) -> Result<u64> {
        if matches!(
            deployment_lifecycle,
            DeploymentLifecycle::Completed
                | DeploymentLifecycle::Rejected
                | DeploymentLifecycle::Failed
        ) {
            return Err(Error::Invariant(
                "terminal deployment phases require a terminal correlation transition".to_string(),
            ));
        }
        deploy_job.validate_fresh()?;
        let _write = self.lock_write()?;
        if *deploy_job.deployment_identifier.payload() != deployment_identifier {
            return Err(Error::Invariant(
                "deployment phase job identity does not match its correlation record".to_string(),
            ));
        }
        if *event.deployment_identifier.payload() != deployment_identifier {
            return Err(Error::Invariant(
                "deployment phase event identity does not match its correlation record".to_string(),
            ));
        }
        let mut record = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant(format!(
                    "deployment record {deployment_identifier} is missing"
                ))
            })?;
        let job_present = self
            .deploy_jobs()?
            .into_iter()
            .any(|job| *job.deployment_identifier.payload() == deployment_identifier);
        if !job_present {
            return Err(Error::Invariant(format!(
                "deployment job {deployment_identifier} is missing for phase commit"
            )));
        }
        if record.generation_identifier != event.generation_identifier
            || record.deployment_request_identity.cluster_name != event.cluster_name
            || record.deployment_request_identity.node_name != event.node_name
        {
            return Err(Error::Invariant(
                "deployment phase event does not match its correlation identity".to_string(),
            ));
        }
        let intents = self.records::<PendingTransitionIntent>()?;
        if intents.iter().any(|intent| {
            *intent.deployment_identifier.payload() == deployment_identifier
                && !matches!(
                    intent.transition_intent_state,
                    TransitionIntentState::Acknowledged
                )
        }) {
            return Err(Error::Invariant(
                "cannot advance deployment while an earlier transition lacks local acknowledgement"
                    .to_string(),
            ));
        }
        if self
            .records::<EventLogEntry>()?
            .iter()
            .any(|entry| entry.event_log_position == event.event_log_position)
        {
            return Err(Error::Invariant(
                "deployment phase event-log position is already occupied".to_string(),
            ));
        }
        let transition_ordinal = intents
            .iter()
            .filter(|intent| *intent.deployment_identifier.payload() == deployment_identifier)
            .map(|intent| *intent.transition_ordinal.payload())
            .max()
            .map(u64::next_identifier)
            .transpose()?
            .unwrap_or(0);
        record.deployment_lifecycle = deployment_lifecycle;
        record.optional_deployment_terminal = None;
        record.optional_terminal_marker = None;
        let intent = PendingTransitionIntent {
            deployment_identifier: event.deployment_identifier.clone(),
            generation_identifier: event.generation_identifier.clone(),
            cluster_name: event.cluster_name.clone(),
            node_name: event.node_name.clone(),
            deployment_phase: event.deployment_phase,
            event_log_position: event.event_log_position,
            optional_immutable_revision: event.optional_immutable_revision,
            optional_deployment_terminal: None,
            transition_ordinal: TransitionOrdinal::new(transition_ordinal),
            optional_transition_marker: None,
            transition_intent_state: TransitionIntentState::Pending,
        };
        let event_deployment = intent.deployment_identifier.clone();
        let mut commit = self
            .database
            .begin_atomic_commit()
            .mutate(self.directory.deployment_records, record)
            .mutate(self.directory.deploy_jobs, deploy_job)
            .assert(self.directory.pending_transition_intents, intent);
        if !home_stepped_vector.is_empty() {
            let allocation = self.identifier_allocation()?;
            let (homes, allocation) =
                self.stepped_homes(&event_deployment, home_stepped_vector, allocation)?;
            commit = commit
                .mutate(
                    self.directory.deployment_homes,
                    DeploymentHomesRecord { homes },
                )
                .mutate(self.directory.identifier_allocation, allocation);
        }
        self.database.commit_atomic(commit)?;
        Ok(transition_ordinal)
    }

    fn advance_deployment_phase(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> Result<StateMarker> {
        self.advance_deployment_phase_with_optional_job(
            deployment_identifier,
            deployment_lifecycle,
            deploy_job,
            event,
            None,
        )
    }

    fn advance_deployment_phase_with_job(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
    ) -> Result<StateMarker> {
        self.advance_deployment_phase_with_optional_job(
            deployment_identifier,
            deployment_lifecycle,
            deploy_job.clone(),
            event,
            Some(deploy_job),
        )
    }

    fn advance_deployment_phase_with_job_and_home_steps(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
        home_stepped_vector: Vec<runtime_model::HomeStepped>,
    ) -> Result<StateMarker> {
        let transition_ordinal = self.begin_deployment_phase_transition_with_home_steps(
            deployment_identifier,
            deployment_lifecycle,
            deploy_job.clone(),
            event,
            home_stepped_vector,
        )?;
        self.finish_deployment_phase_transition(
            deployment_identifier,
            transition_ordinal,
            Some(deploy_job),
        )
    }

    fn advance_deployment_phase_with_optional_job(
        &self,
        deployment_identifier: u64,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
        event: crate::runtime_model::DeploymentPhaseEvent,
        acknowledgement_job: Option<DeployJob>,
    ) -> Result<StateMarker> {
        let transition_ordinal = self.begin_deployment_phase_transition(
            deployment_identifier,
            deployment_lifecycle,
            deploy_job,
            event,
        )?;
        self.finish_deployment_phase_transition(
            deployment_identifier,
            transition_ordinal,
            acknowledgement_job,
        )
    }

    fn record_deployment_phase(
        &self,
        mut entry: EventLogEntry,
        deployment_lifecycle: DeploymentLifecycle,
        deploy_job: DeployJob,
    ) -> Result<EventLogEntry> {
        let event = match &entry.logged_event {
            crate::runtime_model::LoggedEvent::Deployment(event) => event.clone(),
            _ => {
                return Err(Error::Invariant(
                    "deployment phase commit requires a deployment event".to_string(),
                ));
            }
        };
        let marker = self.advance_deployment_phase(
            *event.deployment_identifier.payload(),
            deployment_lifecycle,
            deploy_job,
            event,
        )?;
        if let crate::runtime_model::LoggedEvent::Deployment(event) = &mut entry.logged_event {
            event.state_marker = marker;
        }
        Ok(entry)
    }

    fn deploy_jobs(&self) -> Result<Vec<DeployJob>> {
        let jobs = self
            .database
            .match_records(QueryPlan::all(self.directory.deploy_jobs))?
            .records()
            .to_vec();
        for job in &jobs {
            job.validate_persisted()?;
        }
        Ok(jobs)
    }

    fn upsert_deploy_job(&self, job: DeployJob) -> Result<()> {
        job.validate_fresh()?;
        let _write = self.lock_write()?;
        let key = *job.deployment_identifier.payload();
        let present = self
            .deploy_jobs()?
            .iter()
            .any(|existing| *existing.deployment_identifier.payload() == key);
        if present {
            self.database
                .mutate(Mutation::new(self.directory.deploy_jobs, job))?;
        } else {
            self.database
                .assert(Assertion::new(self.directory.deploy_jobs, job))?;
        }
        Ok(())
    }

    fn retract_deploy_job(&self, deployment_identifier: u64) -> Result<()> {
        let _write = self.lock_write()?;
        let present = self
            .deploy_jobs()?
            .iter()
            .any(|existing| *existing.deployment_identifier.payload() == deployment_identifier);
        if present {
            self.database.retract(Retraction::new(
                self.directory.deploy_jobs,
                RecordKey::new(deployment_identifier.to_string()),
            ))?;
        }
        Ok(())
    }
}

impl GenerationLedger for Store {
    fn matching_live_generations(
        &self,
        keep: impl Fn(&LiveGeneration) -> bool,
    ) -> Result<Vec<LiveGeneration>> {
        Ok(self
            .records::<LiveGeneration>()?
            .into_iter()
            .filter(|generation| keep(generation))
            .collect())
    }

    fn append_live_generation(&self, generation: LiveGeneration) -> Result<()> {
        if !NixStorePath::from(generation.closure_path.payload().as_str()).is_canonical_item_root()
        {
            return Err(Error::Invariant(
                "fresh live generation requires a canonical immutable store-item root".to_string(),
            ));
        }
        let _write = self.lock_write()?;
        let allocation = self.identifier_allocation()?;
        let deployment_identifier = *generation.deployment_identifier.payload();
        let generation_identifier = *generation.generation_identifier.payload();
        self.database.commit_atomic(
            self.database
                .begin_atomic_commit()
                .assert(self.directory.live_set, generation)
                .mutate(
                    self.directory.identifier_allocation,
                    IdentifierAllocation {
                        next_deployment_identifier: allocation
                            .next_deployment_identifier
                            .max((deployment_identifier).next_identifier()?),
                        next_generation_identifier: allocation
                            .next_generation_identifier
                            .max((generation_identifier).next_identifier()?),
                        next_event_log_position: allocation.next_event_log_position,
                    },
                ),
        )?;
        Ok(())
    }

    fn record_activation(
        &self,
        generation: LiveGeneration,
        root: GcRoot,
    ) -> Result<matrix_engine::CommitSequence> {
        if !NixStorePath::from(generation.closure_path.payload().as_str()).is_canonical_item_root()
            || !NixStorePath::from(root.closure_path.payload().as_str()).is_canonical_item_root()
        {
            return Err(Error::Invariant(
                "fresh activation requires a canonical immutable store-item root".to_string(),
            ));
        }
        let _write = self.lock_write()?;
        let allocation = self.identifier_allocation()?;
        let live = self.records::<LiveGeneration>()?;
        let roots = self.records::<GcRoot>()?;
        let present = |identifier: u64| {
            live.iter()
                .any(|existing| *existing.generation_identifier.payload() == identifier)
        };
        let mut fresh: Vec<(LiveGeneration, GcRoot)> = Vec::new();
        if !present(*generation.generation_identifier.payload()) {
            fresh.push((generation.clone(), root));
        }
        let homes = self.deployment_homes(&generation.deployment_identifier)?;
        for report in homes.iter().flat_map(|homes| &homes.home_report_vector) {
            let Some(signal_lojix::HomeOutcome::Activated(identifier)) =
                &report.home_outcome_option
            else {
                continue;
            };
            let identifier = u64::try_from(identifier.0).map_err(|_| {
                Error::Invariant("an activated Home's identifier is negative".to_string())
            })?;
            if present(identifier) {
                continue;
            }
            let closure_path =
                runtime_model::ClosurePath::new(report.home_activation.closure_path.0.clone());
            if !NixStorePath::from(closure_path.payload().as_str()).is_canonical_item_root() {
                return Err(Error::Invariant(
                    "an embedded Home is not a canonical immutable store-item root".to_string(),
                ));
            }
            let home = LiveGeneration {
                deployment_identifier: generation.deployment_identifier.clone(),
                generation_identifier: runtime_model::GenerationIdentifier::new(identifier),
                cluster_name: generation.cluster_name.clone(),
                node_name: generation.node_name.clone(),
                deployment_environment: runtime_model::DeploymentEnvironment::UserEnvironment(
                    runtime_model::UserName::new(report.home_activation.user_name.0.clone()),
                ),
                generation_artifact: runtime_model::GenerationArtifact::UserEnvironment,
                activation_effect: runtime_model::ActivationEffect::LiveActivation,
                generation_slot: runtime_model::GenerationSlot::Current,
                closure_path: closure_path.clone(),
                source_revision_record: generation.source_revision_record.clone(),
            };
            let home_root = GcRoot {
                generation_identifier: home.generation_identifier.clone(),
                cluster_name: home.cluster_name.clone(),
                node_name: home.node_name.clone(),
                generation_slot: runtime_model::GenerationSlot::Current,
                closure_path,
                optional_pin_label: None,
            };
            fresh.push((home, home_root));
        }
        if fresh.is_empty() {
            return Ok(self.database.current_commit_sequence()?);
        }
        let next_generation_identifier =
            fresh
                .iter()
                .try_fold(allocation.next_generation_identifier, |next, (fresh, _)| {
                    Ok::<_, Error>(
                        next.max(fresh.generation_identifier.payload().next_identifier()?),
                    )
                })?;
        let displaced: std::collections::BTreeSet<u64> = fresh
            .iter()
            .flat_map(|(fresh, _)| live.displaced_by(fresh))
            .collect();
        let mut commit = self.database.begin_atomic_commit().mutate(
            self.directory.identifier_allocation,
            IdentifierAllocation {
                next_deployment_identifier: allocation.next_deployment_identifier.max(
                    generation
                        .deployment_identifier
                        .payload()
                        .next_identifier()?,
                ),
                next_generation_identifier,
                next_event_log_position: allocation.next_event_log_position,
            },
        );
        for (fresh, fresh_root) in fresh {
            commit = commit
                .assert(self.directory.live_set, fresh)
                .assert(self.directory.gc_roots, fresh_root);
        }
        for mut existing in live {
            if displaced.contains(existing.generation_identifier.payload()) {
                existing.generation_slot = runtime_model::GenerationSlot::Recent;
                commit = commit.mutate(self.directory.live_set, existing);
            }
        }
        for mut existing in roots {
            // A displaced root in the Pinned slot keeps its slot and label:
            // only Unpin makes a pinned root retireable.
            if displaced.contains(existing.generation_identifier.payload())
                && matches!(
                    existing.generation_slot,
                    runtime_model::GenerationSlot::Current
                )
            {
                existing.generation_slot = runtime_model::GenerationSlot::Recent;
                commit = commit.mutate(self.directory.gc_roots, existing);
            }
        }
        Ok(self.database.commit_atomic(commit)?.commit_sequence())
    }

    fn append_gc_root(&self, root: GcRoot) -> Result<()> {
        root.validate_fresh()?;
        let _write = self.lock_write()?;
        self.database
            .assert(Assertion::new(self.directory.gc_roots, root))?;
        Ok(())
    }

    fn mutate_gc_root(&self, root: GcRoot) -> Result<GenerationMutationOutcome> {
        root.validate_fresh()?;
        let _write = self.lock_write()?;
        if self
            .user_environment_retirement_jobs()?
            .iter()
            .any(|job| job.cluster_name == root.cluster_name && job.node_name == root.node_name)
        {
            return Ok(GenerationMutationOutcome::EnvironmentRetirementInFlight);
        }
        let receipt = self
            .database
            .mutate(Mutation::new(self.directory.gc_roots, root))?;
        Ok(GenerationMutationOutcome::Applied(
            receipt.commit_sequence(),
        ))
    }

    fn retract_gc_root(&self, generation_identifier: u64) -> Result<GenerationMutationOutcome> {
        let _write = self.lock_write()?;
        let matching = self
            .records::<GcRoot>()?
            .into_iter()
            .find(|root| *root.generation_identifier.payload() == generation_identifier);
        if let Some(root) = &matching
            && self
                .user_environment_retirement_jobs()?
                .iter()
                .any(|job| job.cluster_name == root.cluster_name && job.node_name == root.node_name)
        {
            return Ok(GenerationMutationOutcome::EnvironmentRetirementInFlight);
        }
        let receipt = self.database.retract(Retraction::new(
            self.directory.gc_roots,
            RecordKey::new(generation_identifier.to_string()),
        ))?;
        Ok(GenerationMutationOutcome::Applied(
            receipt.commit_sequence(),
        ))
    }
}

impl TestRunLedger for Store {
    fn upsert_test_run(&self, run: StoredTestRun) -> Result<matrix_engine::CommitSequence> {
        let _write = self.lock_write()?;
        let key = *run.test_run_identifier.payload();
        let present = self
            .records::<StoredTestRun>()?
            .iter()
            .any(|existing| *existing.test_run_identifier.payload() == key);
        let receipt = if present {
            self.database
                .mutate(Mutation::new(self.directory.test_runs, run))?
        } else {
            self.database
                .assert(Assertion::new(self.directory.test_runs, run))?
        };
        Ok(receipt.commit_sequence())
    }
}

impl LegacyConfigurationMigratable for Store {
    fn migrate_configuration_copy(
        source: &Path,
        target: &Path,
        legacy_configuration: &LegacyStartupConfiguration,
    ) -> Result<Self> {
        if Path::new(&legacy_configuration.store_path) != source {
            return Err(Error::StoreMaintenance(
                "legacy startup configuration does not identify the source Memory".to_string(),
            ));
        }
        if target.exists() {
            return Err(Error::StoreMaintenance(format!(
                "migration target already exists: {}",
                target.display()
            )));
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(source, target)?;
        let desired_configuration = NexusConfiguration::from(legacy_configuration);
        let migration = Self::open_unchecked(target, desired_configuration, true);
        if migration.is_err() {
            let _ = std::fs::remove_file(target);
        }
        migration
    }
}

impl EngineRecord for LiveGeneration {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.generation_identifier.payload().to_string())
    }
}

impl KeyIdentifying for LiveGeneration {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
    ];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            generation: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for GcRoot {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.generation_identifier.payload().to_string())
    }
}

impl KeyIdentifying for GcRoot {
    const HELD: &'static [IdentifierNamespace] = &[IdentifierNamespace::Generation];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            generation: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for EventLogEntry {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.event_log_position.payload().to_string())
    }
}

impl KeyIdentifying for EventLogEntry {
    /// The entry's own position and the identifiers of its event.
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
        IdentifierNamespace::Position,
    ];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            position: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for ContainerLifecycleRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.event_log_position.payload().to_string())
    }
}

impl KeyIdentifying for ContainerLifecycleRecord {
    const HELD: &'static [IdentifierNamespace] = &[IdentifierNamespace::Position];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            position: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for DeployJob {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

impl KeyIdentifying for DeployJob {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
        IdentifierNamespace::Position,
    ];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            deployment: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for UserEnvironmentRetirementJob {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

impl KeyIdentifying for UserEnvironmentRetirementJob {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
    ];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            deployment: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for DeploymentRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

impl KeyIdentifying for DeploymentRecord {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
    ];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        Some(KeyIdentifiers {
            deployment: Some(key.canonical_identifier()?.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for DeploymentOutboxRecord {
    fn record_key(&self) -> RecordKey {
        Store::outbox_key(&self.deployment_identifier, &self.transition_marker)
    }
}

impl KeyIdentifying for DeploymentOutboxRecord {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
        IdentifierNamespace::Position,
    ];

    /// `"{deployment}:{commit_sequence}:{state_digest}"`.
    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        let mut parts = key.split(':');
        let deployment = parts.next()?.canonical_identifier()?;
        parts.next()?.canonical_identifier()?;
        parts.next()?.canonical_identifier()?;
        parts.next().is_none().then_some(KeyIdentifiers {
            deployment: Some(deployment.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for PendingTransitionIntent {
    fn record_key(&self) -> RecordKey {
        Store::transition_intent_key(self)
    }
}

impl KeyIdentifying for PendingTransitionIntent {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
        IdentifierNamespace::Position,
    ];

    /// `"{deployment}:{transition_ordinal}"`.
    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        let mut parts = key.split(':');
        let deployment = parts.next()?.canonical_identifier()?;
        parts.next()?.canonical_identifier()?;
        parts.next().is_none().then_some(KeyIdentifiers {
            deployment: Some(deployment.into()),
            ..KeyIdentifiers::default()
        })
    }
}

impl EngineRecord for IdentifierAllocation {
    fn record_key(&self) -> RecordKey {
        RecordKey::new("global")
    }
}

impl EngineRecord for StoredTestRun {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.test_run_identifier.payload().to_string())
    }
}

const NEXUS_CONFIGURATION_KEY: &str = "desired";

impl EngineRecord for NexusConfigurationRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(NEXUS_CONFIGURATION_KEY)
    }
}

impl EngineRecord for TargetToolsRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new("configured")
    }
}

impl EngineRecord for TargetLayoutRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new("configured")
    }
}

impl EngineRecord for DeploymentHomesRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.homes.deployment_identifier.0.to_string())
    }
}

impl KeyIdentifying for DeploymentHomesRecord {
    const HELD: &'static [IdentifierNamespace] = &[
        IdentifierNamespace::Deployment,
        IdentifierNamespace::Generation,
    ];

    /// The wire deployment identifier, signed: only a non-negative one is a
    /// deployment identifier.
    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        let deployment = key.canonical_identifier()?;
        i64::try_from(deployment).ok()?;
        Some(KeyIdentifiers {
            deployment: Some(deployment.into()),
            ..KeyIdentifiers::default()
        })
    }
}

#[cfg(test)]
mod default_store_path_tests {
    use super::{LojixNexusConfigurable, NexusConfiguration};

    fn discover_default_store_path(state: std::path::PathBuf) -> super::Result<std::path::PathBuf> {
        NexusConfiguration::discover_default_store_path(state)
    }

    #[test]
    fn fresh_state_selects_matrix_path() {
        let directory = tempfile::tempdir().expect("tempdir");
        let selected = discover_default_store_path(directory.path().to_path_buf()).expect("path");
        assert_eq!(selected, directory.path().join("lojix.matrix"));
        assert!(!selected.exists());
    }

    #[test]
    fn current_store_wins_and_legacy_is_not_present() {
        let directory = tempfile::tempdir().expect("tempdir");
        let current = directory.path().join("lojix.matrix");
        std::fs::write(&current, b"current").expect("current store");
        let selected = discover_default_store_path(directory.path().to_path_buf()).expect("path");
        assert_eq!(selected, current);
        assert_eq!(std::fs::read(&selected).expect("read current"), b"current");
    }

    #[test]
    fn memory_store_is_left_to_the_upgrade_and_the_sema_store_is_not_converted() {
        let directory = tempfile::tempdir().expect("tempdir");
        let sema = directory.path().join("lojix.sema");
        let memory = directory.path().join("lojix.memory");
        std::fs::write(&sema, b"sema").expect("stale sema store");
        std::fs::write(&memory, b"memory").expect("memory store");
        let selected = discover_default_store_path(directory.path().to_path_buf()).expect("path");
        assert_eq!(selected, directory.path().join("lojix.matrix"));
        assert!(!selected.exists(), "the upgrade is the engine's, on open");
        assert_eq!(std::fs::read(&sema).expect("read sema"), b"sema");
        assert_eq!(std::fs::read(&memory).expect("read memory"), b"memory");
    }

    #[test]
    fn current_store_wins_over_the_legacy_store_and_neither_is_touched() {
        let directory = tempfile::tempdir().expect("tempdir");
        let legacy = directory.path().join("lojix.sema");
        let current = directory.path().join("lojix.matrix");
        std::fs::write(&legacy, b"legacy").expect("legacy store");
        std::fs::write(&current, b"current").expect("current store");
        let selected = discover_default_store_path(directory.path().to_path_buf()).expect("path");
        assert_eq!(selected, current);
        assert_eq!(std::fs::read(&legacy).expect("read legacy"), b"legacy");
        assert_eq!(std::fs::read(&current).expect("read current"), b"current");
    }
}

#[cfg(test)]
mod transition_intent_tests {
    use super::*;
    use crate::runtime_model as ordinary;

    // These enums and rows describe a pre-retirement Memory archive. The
    // retirement-only enum variants are deliberately absent, preserving the
    // discriminants of the deployment vocabulary that existed beforehand.
    #[allow(dead_code)]
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    enum HistoricalDeploymentEnvironment {
        HostEnvironment,
        UserEnvironment(ordinary::UserName),
    }

    #[allow(dead_code)]
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    enum HistoricalRequestedDeploymentAction {
        Host(ordinary::HostDeployAction),
        UserEnvironment(ordinary::UserEnvironmentAction),
    }

    #[allow(dead_code)]
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    enum HistoricalActivationEffect {
        LiveActivation,
        BootProfile,
        TestActivation,
        BootOnceProfile,
        ProfileOnly,
    }

    #[allow(dead_code)]
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    enum HistoricalSourceRevisionPolicy {
        RequireImmutable,
        ResolveAndRecord,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct HistoricalDeploymentRequestIdentity {
        deployment_environment: HistoricalDeploymentEnvironment,
        cluster_name: ordinary::ClusterName,
        node_name: ordinary::NodeName,
        generation_artifact: ordinary::GenerationArtifact,
        requested_deployment_action: HistoricalRequestedDeploymentAction,
        activation_effect: HistoricalActivationEffect,
        source_revision_policy: HistoricalSourceRevisionPolicy,
        optional_immutable_revision: Option<ordinary::ImmutableRevision>,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct HistoricalDeploymentRecord {
        deployment_identifier: ordinary::DeploymentIdentifier,
        generation_identifier: ordinary::GenerationIdentifier,
        deployment_request_identity: HistoricalDeploymentRequestIdentity,
        optional_admission_marker: Option<ordinary::AdmissionMarker>,
        deployment_lifecycle: ordinary::DeploymentLifecycle,
        optional_terminal_marker: Option<ordinary::TerminalMarker>,
        optional_deployment_terminal: Option<ordinary::DeploymentTerminal>,
    }

    fn admission_identity() -> ordinary::DeploymentRequestIdentity {
        ordinary::DeploymentRequestIdentity {
            deployment_environment: ordinary::DeploymentEnvironment::HostEnvironment,
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            generation_artifact: ordinary::GenerationArtifact::BaseHost,
            requested_deployment_action: ordinary::RequestedDeploymentAction::Host(
                ordinary::HostDeployAction::Evaluate,
            ),
            activation_effect: ordinary::ActivationEffect::ProfileOnly,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            optional_immutable_revision: Some(ordinary::ImmutableRevision::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            )),
        }
    }

    fn admission_job() -> ordinary::DeployJob {
        ordinary::DeployJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(0),
            generation_identifier: ordinary::GenerationIdentifier::new(0),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            deploy_job_phase: ordinary::DeployJobPhase::Submitted,
            optional_closure_path: None,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            flake_reference: ordinary::FlakeReference::new(
                "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            ),
            optional_flake_reference: None,
            resolved_revision: None,
            deployment_transport: ordinary::DeploymentTransport {
                nix_store_uri: ordinary::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
                ssh_destination: ordinary::SshDestination::new(
                    "fixture-login@fixture-activate.invalid".to_string(),
                ),
            },
            deployment_input_mode: ordinary::DeploymentInputMode::Direct,
            deployment_output_selector: ordinary::DeploymentOutputSelector::new(
                ordinary::FlakeAttribute::from("checks.fixture-a"),
            ),
            activation_backend: ordinary::ActivationBackend::NixosSystemdBootV1,
            optional_nix_builder_spec: None,
            boot_once_unit: None,
            optional_generation_slot: None,
            persisted_flake_input_override_vector: Vec::new(),
            deploy_resume_stage: ordinary::DeployResumeStage::ResolveFlakeAuth,
            optional_phase_receipt: None,
            optional_deploy_submission: None,
        }
    }

    fn user_environment_identity(user: &str) -> ordinary::DeploymentRequestIdentity {
        ordinary::DeploymentRequestIdentity {
            deployment_environment: ordinary::DeploymentEnvironment::UserEnvironment(
                ordinary::UserName::from(user),
            ),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            generation_artifact: ordinary::GenerationArtifact::UserEnvironment,
            requested_deployment_action: ordinary::RequestedDeploymentAction::UserEnvironment(
                ordinary::UserEnvironmentAction::ActivateNow,
            ),
            activation_effect: ordinary::ActivationEffect::LiveActivation,
            source_revision_policy: ordinary::SourceRevisionPolicy::ResolveAndRecord,
            optional_immutable_revision: Some(ordinary::ImmutableRevision::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            )),
        }
    }

    fn retirement_identity(user: &str) -> ordinary::DeploymentRequestIdentity {
        ordinary::DeploymentRequestIdentity {
            deployment_environment: ordinary::DeploymentEnvironment::UserEnvironment(
                ordinary::UserName::from(user),
            ),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            generation_artifact: ordinary::GenerationArtifact::UserEnvironment,
            requested_deployment_action:
                ordinary::RequestedDeploymentAction::UserEnvironmentRetirement,
            activation_effect: ordinary::ActivationEffect::UserEnvironmentRetirement,
            source_revision_policy: ordinary::SourceRevisionPolicy::NoFlakeSource,
            optional_immutable_revision: None,
        }
    }

    fn user_environment_retirement_job(user: &str) -> ordinary::UserEnvironmentRetirementJob {
        ordinary::UserEnvironmentRetirementJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(0),
            generation_identifier: ordinary::GenerationIdentifier::new(0),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            user_name: ordinary::UserName::from(user),
            deployment_transport: ordinary::DeploymentTransport {
                nix_store_uri: ordinary::NixStoreUri::from("ssh-ng://fixture.invalid"),
                ssh_destination: ordinary::SshDestination::from(format!("{user}@fixture.invalid")),
            },
        }
    }

    #[test]
    fn successor_decodes_a_pre_retirement_deployment_archive() {
        let directory = tempfile::TempDir::new().expect("temporary Memory directory");
        let path = directory.path().join("lojix.matrix");
        drop(Store::open(&path).expect("create disposable current Memory schema"));

        let historical = HistoricalDeploymentRecord {
            deployment_identifier: ordinary::DeploymentIdentifier::new(41),
            generation_identifier: ordinary::GenerationIdentifier::new(73),
            deployment_request_identity: HistoricalDeploymentRequestIdentity {
                deployment_environment: HistoricalDeploymentEnvironment::UserEnvironment(
                    ordinary::UserName::from("ada"),
                ),
                cluster_name: ordinary::ClusterName::from("alpha"),
                node_name: ordinary::NodeName::from("beacon"),
                generation_artifact: ordinary::GenerationArtifact::UserEnvironment,
                requested_deployment_action: HistoricalRequestedDeploymentAction::UserEnvironment(
                    ordinary::UserEnvironmentAction::ActivateNow,
                ),
                activation_effect: HistoricalActivationEffect::LiveActivation,
                source_revision_policy: HistoricalSourceRevisionPolicy::ResolveAndRecord,
                optional_immutable_revision: Some(ordinary::ImmutableRevision::from(
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                )),
            },
            optional_admission_marker: Some(ordinary::AdmissionMarker::from(
                ordinary::StateMarker::from(1),
            )),
            deployment_lifecycle: ordinary::DeploymentLifecycle::Completed,
            optional_terminal_marker: Some(ordinary::TerminalMarker::from(
                ordinary::StateMarker::from(2),
            )),
            optional_deployment_terminal: Some(ordinary::DeploymentTerminal::Succeeded),
        };
        let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&historical)
            .expect("archive historical pre-retirement row");

        let database = redb::Database::open(&path).expect("open disposable Memory with redb");
        let write = database
            .begin_write()
            .expect("begin historical archive insert");
        {
            let mut table = write
                .open_table(redb::TableDefinition::<String, &[u8]>::new(
                    "deployment-record",
                ))
                .expect("open deployment-record table");
            table
                .insert("41".to_string(), archive.as_ref())
                .expect("insert historical deployment archive");
        }
        write.commit().expect("commit historical archive");
        drop(database);

        let successor = Store::open(&path).expect("successor Memory opens archived record");
        let records = successor
            .records::<ordinary::DeploymentRecord>()
            .expect("successor decodes archived deployment rows");
        let record = records
            .iter()
            .find(|record| *record.deployment_identifier.payload() == 41)
            .expect("historical deployment remains queryable");
        assert_eq!(
            record.deployment_request_identity.deployment_environment,
            ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from("ada"))
        );
        assert_eq!(
            record
                .deployment_request_identity
                .requested_deployment_action,
            ordinary::RequestedDeploymentAction::UserEnvironment(
                ordinary::UserEnvironmentAction::ActivateNow
            )
        );
        assert_eq!(
            record.deployment_request_identity.activation_effect,
            ordinary::ActivationEffect::LiveActivation
        );
        assert_eq!(
            record.deployment_request_identity.source_revision_policy,
            ordinary::SourceRevisionPolicy::ResolveAndRecord
        );
        assert_eq!(
            record.optional_deployment_terminal,
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
    }

    fn store_user_generation(
        store: &Store,
        user: &str,
        closure: &str,
    ) -> ordinary::DeploymentRecord {
        let identity = user_environment_identity(user);
        let mut job = admission_job();
        job.cluster_name = identity.cluster_name.clone();
        job.node_name = identity.node_name.clone();
        job.source_revision_policy = ordinary::SourceRevisionPolicy::ResolveAndRecord;
        let record = store
            .allocate_deployment_record(identity.clone(), job)
            .expect("admit user-environment generation");
        store
            .terminalize_deployment(
                *record.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("complete retained user deployment record");
        let closure_path = ordinary::ClosurePath::from(closure);
        let generation = ordinary::LiveGeneration {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: identity.cluster_name.clone(),
            node_name: identity.node_name.clone(),
            deployment_environment: identity.deployment_environment.clone(),
            generation_artifact: identity.generation_artifact,
            activation_effect: identity.activation_effect,
            generation_slot: ordinary::GenerationSlot::Current,
            closure_path: closure_path.clone(),
            source_revision_record: ordinary::SourceRevisionRecord {
                source_revision_policy: ordinary::SourceRevisionPolicy::ResolveAndRecord,
                requested_ref: ordinary::FlakeReference::from("github:owner/repo"),
                resolved_ref: ordinary::FlakeReference::from(
                    "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                ),
                string: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            },
        };
        let root = ordinary::GcRoot {
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: identity.cluster_name,
            node_name: identity.node_name,
            generation_slot: ordinary::GenerationSlot::Current,
            closure_path,
            optional_pin_label: None,
        };
        store
            .record_activation(generation, root)
            .expect("record exact user activation and durable root");
        record
    }

    fn store_host_generation(store: &Store, closure: &str) -> ordinary::DeploymentRecord {
        let identity = admission_identity();
        let record = store
            .allocate_deployment_record(identity.clone(), admission_job())
            .expect("admit host generation");
        store
            .terminalize_deployment(
                *record.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("complete retained host record");
        let closure_path = ordinary::ClosurePath::from(closure);
        store
            .record_activation(
                ordinary::LiveGeneration {
                    deployment_identifier: record.deployment_identifier.clone(),
                    generation_identifier: record.generation_identifier.clone(),
                    cluster_name: identity.cluster_name.clone(),
                    node_name: identity.node_name.clone(),
                    deployment_environment: identity.deployment_environment.clone(),
                    generation_artifact: identity.generation_artifact,
                    activation_effect: identity.activation_effect,
                    generation_slot: ordinary::GenerationSlot::Current,
                    closure_path: closure_path.clone(),
                    source_revision_record: ordinary::SourceRevisionRecord {
                        source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
                        requested_ref: ordinary::FlakeReference::from("github:owner/repo"),
                        resolved_ref: ordinary::FlakeReference::from(
                            "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        ),
                        string: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                    },
                },
                ordinary::GcRoot {
                    generation_identifier: record.generation_identifier.clone(),
                    cluster_name: identity.cluster_name,
                    node_name: identity.node_name,
                    generation_slot: ordinary::GenerationSlot::Current,
                    closure_path,
                    optional_pin_label: None,
                },
            )
            .expect("record host activation and durable root");
        record
    }

    #[test]
    fn fresh_job_and_gc_root_writes_reject_noncanonical_closure_paths() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let unsafe_path = ordinary::ClosurePath::new(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-private-secret".to_string(),
        );
        let mut job = admission_job();
        job.optional_closure_path = Some(unsafe_path.clone());
        assert!(
            store
                .begin_admission_transition(admission_identity(), job)
                .is_err()
        );
        let root = ordinary::GcRoot {
            generation_identifier: ordinary::GenerationIdentifier::new(1),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            generation_slot: ordinary::GenerationSlot::Current,
            closure_path: unsafe_path,
            optional_pin_label: None,
        };
        assert!(store.append_gc_root(root.clone()).is_err());
        assert!(store.mutate_gc_root(root).is_err());
    }

    #[test]
    fn retirement_finalization_retracts_only_identity_matched_roots_and_current_rows() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let user_old = store_user_generation(
            &store,
            "fixture-user",
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-user-old",
        );
        let user_current = store_user_generation(
            &store,
            "fixture-user",
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-user-current",
        );
        let other_user = store_user_generation(
            &store,
            "other-user",
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-user-current",
        );
        let host = store_host_generation(
            &store,
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-user-current",
        );

        let admitted = store
            .allocate_user_environment_retirement(
                retirement_identity("fixture-user"),
                user_environment_retirement_job("fixture-user"),
            )
            .expect("admit retirement");
        assert!(
            store
                .user_environment_retirement_jobs()
                .expect("read retirement job")
                .iter()
                .any(|job| job.deployment_identifier == admitted.deployment_identifier)
        );

        let completed = store
            .finish_user_environment_retirement(*admitted.deployment_identifier.payload())
            .expect("atomically finalize retirement");
        assert_eq!(
            completed.optional_deployment_terminal,
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
        assert!(completed.optional_terminal_marker.is_some());
        assert!(
            store
                .user_environment_retirement_jobs()
                .expect("read retirement jobs after finalization")
                .is_empty()
        );

        let live = store
            .records::<ordinary::LiveGeneration>()
            .expect("read live set");
        let roots = store.records::<ordinary::GcRoot>().expect("read roots");
        for retired in [&user_old, &user_current] {
            assert!(
                !live
                    .iter()
                    .any(|row| row.generation_identifier == retired.generation_identifier)
            );
            assert!(
                !roots
                    .iter()
                    .any(|row| row.generation_identifier == retired.generation_identifier)
            );
        }
        for retained in [&other_user, &host] {
            assert!(
                live.iter()
                    .any(|row| row.generation_identifier == retained.generation_identifier)
            );
            assert!(
                roots
                    .iter()
                    .any(|row| row.generation_identifier == retained.generation_identifier)
            );
        }
        assert_eq!(live.len(), 2, "other user's and host Current rows remain");
        assert_eq!(roots.len(), 2, "other user's and host roots remain");
    }

    #[test]
    fn admitted_retirement_serializes_deploy_pin_unpin_and_generation_retire_mutations() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let generation = store_user_generation(
            &store,
            "fixture-user",
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-user-current",
        );
        store
            .allocate_user_environment_retirement(
                retirement_identity("fixture-user"),
                user_environment_retirement_job("fixture-user"),
            )
            .expect("admit retirement");

        assert!(matches!(
            store.mutate_gc_root(ordinary::GcRoot {
                generation_identifier: generation.generation_identifier.clone(),
                cluster_name: ordinary::ClusterName::from("cluster"),
                node_name: ordinary::NodeName::from("node"),
                generation_slot: ordinary::GenerationSlot::Pinned,
                closure_path: ordinary::ClosurePath::from(
                    "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-user-current"
                ),
                optional_pin_label: Some(ordinary::PinLabel::from("fixture-pin")),
            }),
            Ok(GenerationMutationOutcome::EnvironmentRetirementInFlight)
        ));
        assert!(matches!(
            store.retract_gc_root(*generation.generation_identifier.payload()),
            Ok(GenerationMutationOutcome::EnvironmentRetirementInFlight)
        ));
        assert!(matches!(
            store.begin_admission_transition(admission_identity(), admission_job()),
            Err(Error::DeploymentInFlight)
        ));
        assert!(matches!(
            store.allocate_user_environment_retirement(
                retirement_identity("fixture-user"),
                user_environment_retirement_job("fixture-user"),
            ),
            Err(Error::DeploymentInFlight)
        ));
    }

    #[test]
    fn reopen_rejects_an_unsafe_resumable_job_closure() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let store = Store::open(&path).expect("open store");
        let record = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("admit deployment");
        let mut job = store
            .deploy_jobs()
            .expect("read restart cursor")
            .into_iter()
            .find(|job| job.deployment_identifier == record.deployment_identifier)
            .expect("one restart cursor");
        job.optional_closure_path = Some(ordinary::ClosurePath::new(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-private-secret".to_string(),
        ));
        store
            .database
            .mutate(Mutation::new(store.directory.deploy_jobs, job))
            .expect("inject malformed persisted row");
        drop(store);

        assert!(Store::open(&path).is_err());
    }

    fn building_event(
        record: &ordinary::DeploymentRecord,
        position: u64,
    ) -> ordinary::DeploymentPhaseEvent {
        ordinary::DeploymentPhaseEvent {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: record.deployment_request_identity.cluster_name.clone(),
            node_name: record.deployment_request_identity.node_name.clone(),
            deployment_phase: ordinary::DeploymentPhase::Building,
            event_log_position: ordinary::EventLogPosition::new(position),
            state_marker: StateMarker::from(0),
            optional_immutable_revision: record
                .deployment_request_identity
                .optional_immutable_revision
                .clone(),
            optional_deployment_terminal: None,
        }
    }

    #[test]
    fn admission_intent_recovery_is_exactly_once_at_every_crash_window() {
        for crash_after in ["intent", "bind", "dispatch", "journal"] {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let path = directory.path().join("lojix.matrix");
            let deployment_identifier = {
                let store = Store::open(&path).expect("open store");
                let record = store
                    .begin_admission_transition(admission_identity(), admission_job())
                    .expect("atomically create admission record and intent");
                let deployment_identifier = *record.deployment_identifier.payload();
                match crash_after {
                    "intent" => {}
                    "bind" => {
                        store
                            .bind_transition_intent(deployment_identifier, 0)
                            .expect("bind exact durable receipt and outbox");
                    }
                    "dispatch" => {
                        let intent = store
                            .bind_transition_intent(deployment_identifier, 0)
                            .expect("bind exact durable receipt and outbox");
                        store
                            .dispatch_transition_intent(&intent)
                            .expect("persist dispatched state");
                    }
                    "journal" => {
                        let intent = store
                            .bind_transition_intent(deployment_identifier, 0)
                            .expect("bind exact durable receipt and outbox");
                        let intent = store
                            .dispatch_transition_intent(&intent)
                            .expect("persist dispatched state");
                        store
                            .append_transition_intent_journal(&intent)
                            .expect("append exact journal row before acknowledgement");
                    }
                    _ => unreachable!(),
                }
                deployment_identifier
            };

            let store = Store::open(&path).expect("reopen recovers admission intent");
            assert_eq!(
                store
                    .deploy_jobs()
                    .expect("read durable restart cursor")
                    .len(),
                1,
                "{crash_after} retains the admission restart cursor"
            );
            let intents = store
                .records::<PendingTransitionIntent>()
                .expect("read recovered transition intent");
            assert!(matches!(
                intents[0].transition_intent_state,
                TransitionIntentState::Acknowledged
            ));
            let marker = intents[0]
                .optional_transition_marker
                .as_ref()
                .expect("intent is bound to its source commit");
            let journal: Vec<_> = store
                .records::<EventLogEntry>()
                .expect("read journal")
                .into_iter()
                .filter(|entry| match &entry.logged_event {
                    ordinary::LoggedEvent::Deployment(event) => {
                        *event.deployment_identifier.payload() == deployment_identifier
                            && event.state_marker == marker.payload().clone()
                    }
                    _ => false,
                })
                .collect();
            assert_eq!(journal.len(), 1, "{crash_after} replays one exact event");
            let outbox: Vec<_> = store
                .records::<DeploymentOutboxRecord>()
                .expect("read outbox")
                .into_iter()
                .filter(|record| {
                    *record.deployment_identifier.payload() == deployment_identifier
                        && record.transition_marker == marker.clone()
                })
                .collect();
            assert_eq!(outbox.len(), 1, "{crash_after} retains one delivery row");
            assert!(matches!(
                outbox[0].outbox_delivery_state,
                OutboxDeliveryState::Acknowledged
            ));
        }
    }

    #[test]
    fn reopening_after_acknowledged_transition_compaction_does_not_redeliver() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let store = Store::open(&path).expect("open store");
        let record = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("admit deployment");
        let deployment_identifier = *record.deployment_identifier.payload();
        assert_eq!(
            store
                .compact_event_history(EventLogRetention::new(0))
                .expect("compact acknowledged admission"),
            1
        );
        assert!(
            store
                .records::<EventLogEntry>()
                .expect("journal compacted")
                .is_empty()
        );
        assert!(
            store
                .records::<DeploymentOutboxRecord>()
                .expect("outbox compacted")
                .is_empty()
        );
        let commit_before_reopen = store.commit_sequence().expect("commit sequence");
        drop(store);

        let reopened = Store::open(&path).expect("reopen compacted store");
        assert_eq!(
            reopened.commit_sequence().expect("commit sequence"),
            commit_before_reopen,
            "reopen must not redeliver an acknowledged compacted transition"
        );
        assert!(
            reopened
                .records::<EventLogEntry>()
                .expect("journal remains compacted")
                .is_empty()
        );
        assert!(
            reopened
                .records::<DeploymentOutboxRecord>()
                .expect("outbox remains compacted")
                .is_empty()
        );
        assert!(
            reopened
                .records::<PendingTransitionIntent>()
                .expect("intent remains durable")
                .iter()
                .any(|intent| {
                    *intent.deployment_identifier.payload() == deployment_identifier
                        && matches!(
                            intent.transition_intent_state,
                            TransitionIntentState::Acknowledged
                        )
                })
        );
    }

    #[test]
    fn intermediate_phase_intent_recovery_acknowledges_before_continuation() {
        for crash_after in ["intent", "bind", "dispatch", "journal"] {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let path = directory.path().join("lojix.matrix");
            let deployment_identifier = {
                let store = Store::open(&path).expect("open store");
                let record = store
                    .allocate_deployment_record(admission_identity(), admission_job())
                    .expect("admit deployment and restart cursor");
                let position = store
                    .allocate_event_log_position()
                    .expect("reserve building journal position");
                let mut job = admission_job();
                job.deployment_identifier = record.deployment_identifier.clone();
                job.generation_identifier = record.generation_identifier.clone();
                job.deploy_job_phase = ordinary::DeployJobPhase::Building;
                job.deploy_resume_stage = ordinary::DeployResumeStage::NixEval;
                let ordinal = store
                    .begin_deployment_phase_transition(
                        *record.deployment_identifier.payload(),
                        ordinary::DeploymentLifecycle::Building,
                        job,
                        building_event(&record, position),
                    )
                    .expect("atomically persist phase state and intent");
                assert_eq!(ordinal, 1, "admission owns ordinal zero");
                match crash_after {
                    "intent" => {}
                    "bind" => {
                        store
                            .bind_transition_intent(
                                *record.deployment_identifier.payload(),
                                ordinal,
                            )
                            .expect("bind phase receipt and outbox");
                    }
                    "dispatch" => {
                        let intent = store
                            .bind_transition_intent(
                                *record.deployment_identifier.payload(),
                                ordinal,
                            )
                            .expect("bind phase receipt and outbox");
                        store
                            .dispatch_transition_intent(&intent)
                            .expect("persist dispatched phase delivery");
                    }
                    "journal" => {
                        let intent = store
                            .bind_transition_intent(
                                *record.deployment_identifier.payload(),
                                ordinal,
                            )
                            .expect("bind phase receipt and outbox");
                        let intent = store
                            .dispatch_transition_intent(&intent)
                            .expect("persist dispatched phase delivery");
                        store
                            .append_transition_intent_journal(&intent)
                            .expect("append phase journal before acknowledgement");
                    }
                    _ => unreachable!(),
                }
                *record.deployment_identifier.payload()
            };

            let store = Store::open(&path).expect("reopen recovers phase intent");
            let intents: Vec<_> = store
                .records::<PendingTransitionIntent>()
                .expect("read intents")
                .into_iter()
                .filter(|intent| *intent.deployment_identifier.payload() == deployment_identifier)
                .collect();
            assert_eq!(intents.len(), 2, "admission plus one phase intent");
            let building = intents
                .iter()
                .find(|intent| {
                    matches!(intent.deployment_phase, ordinary::DeploymentPhase::Building)
                })
                .expect("building intent");
            assert!(matches!(
                building.transition_intent_state,
                TransitionIntentState::Acknowledged
            ));
            let marker = building
                .optional_transition_marker
                .as_ref()
                .expect("building intent marker");
            let events: Vec<_> = store
                .records::<EventLogEntry>()
                .expect("read journal")
                .into_iter()
                .filter(|entry| match &entry.logged_event {
                    ordinary::LoggedEvent::Deployment(event) => {
                        *event.deployment_identifier.payload() == deployment_identifier
                            && matches!(event.deployment_phase, ordinary::DeploymentPhase::Building)
                            && event.state_marker == marker.payload().clone()
                    }
                    _ => false,
                })
                .collect();
            assert_eq!(events.len(), 1, "{crash_after} records one building event");
            assert!(
                store
                    .records::<DeploymentOutboxRecord>()
                    .expect("read outbox")
                    .iter()
                    .any(|outbox| {
                        *outbox.deployment_identifier.payload() == deployment_identifier
                            && outbox.transition_marker
                                == TransitionMarker::new(marker.payload().clone())
                            && matches!(
                                outbox.outbox_delivery_state,
                                OutboxDeliveryState::Acknowledged
                            )
                    })
            );
            let job = store
                .deploy_jobs()
                .expect("read restart cursor")
                .into_iter()
                .find(|job| *job.deployment_identifier.payload() == deployment_identifier)
                .expect("phase restart cursor");
            assert!(matches!(
                job.deploy_job_phase,
                ordinary::DeployJobPhase::Building
            ));
            assert!(matches!(
                job.deploy_resume_stage,
                ordinary::DeployResumeStage::NixEval
            ));
        }
    }

    #[test]
    fn terminal_intent_recovery_keeps_the_job_until_local_acknowledgement() {
        for crash_after in ["intent", "bind", "dispatch", "journal"] {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let path = directory.path().join("lojix.matrix");
            let deployment_identifier = {
                let store = Store::open(&path).expect("open store");
                let record = store
                    .allocate_deployment_record(admission_identity(), admission_job())
                    .expect("admit deployment");
                let deployment_identifier = *record.deployment_identifier.payload();
                let ordinal = store
                    .begin_terminal_transition(
                        deployment_identifier,
                        ordinary::DeploymentTerminal::Succeeded,
                    )
                    .expect("atomically persist completed state and terminal intent");
                assert_eq!(ordinal, 1, "terminal follows admission ordinal zero");
                match crash_after {
                    "intent" => {}
                    "bind" => {
                        store
                            .bind_transition_intent(deployment_identifier, ordinal)
                            .expect("bind terminal receipt and outbox");
                    }
                    "dispatch" => {
                        let intent = store
                            .bind_transition_intent(deployment_identifier, ordinal)
                            .expect("bind terminal receipt and outbox");
                        store
                            .dispatch_transition_intent(&intent)
                            .expect("persist terminal dispatched state");
                    }
                    "journal" => {
                        let intent = store
                            .bind_transition_intent(deployment_identifier, ordinal)
                            .expect("bind terminal receipt and outbox");
                        let intent = store
                            .dispatch_transition_intent(&intent)
                            .expect("persist terminal dispatched state");
                        store
                            .append_transition_intent_journal(&intent)
                            .expect("append terminal journal before acknowledgement");
                    }
                    _ => unreachable!(),
                }
                assert!(
                    store
                        .deploy_jobs()
                        .expect("read pre-ack restart cursor")
                        .iter()
                        .any(|job| *job.deployment_identifier.payload() == deployment_identifier),
                    "terminal job survives until the acknowledgement commit"
                );
                deployment_identifier
            };

            let store = Store::open(&path).expect("reopen terminal recovery");
            let record = store
                .records::<DeploymentRecord>()
                .expect("read terminal record")
                .into_iter()
                .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
                .expect("terminal record");
            assert!(matches!(
                record.deployment_lifecycle,
                ordinary::DeploymentLifecycle::Completed
            ));
            let marker = record
                .optional_terminal_marker
                .as_ref()
                .expect("terminal marker is bound from source commit");
            assert!(
                store
                    .records::<EventLogEntry>()
                    .expect("read terminal journal")
                    .iter()
                    .filter(|entry| match &entry.logged_event {
                        ordinary::LoggedEvent::Deployment(event) => {
                            *event.deployment_identifier.payload() == deployment_identifier
                                && matches!(
                                    event.deployment_phase,
                                    ordinary::DeploymentPhase::Completed
                                )
                                && event.state_marker == marker.payload().clone()
                        }
                        _ => false,
                    })
                    .count()
                    == 1
            );
            assert!(
                store
                    .records::<DeploymentOutboxRecord>()
                    .expect("read terminal outbox")
                    .iter()
                    .any(|outbox| {
                        *outbox.deployment_identifier.payload() == deployment_identifier
                            && outbox.transition_marker
                                == TransitionMarker::new(marker.payload().clone())
                            && matches!(
                                outbox.outbox_delivery_state,
                                OutboxDeliveryState::Acknowledged
                            )
                    })
            );
            assert!(
                store
                    .deploy_jobs()
                    .expect("read post-ack job rows")
                    .iter()
                    .all(|job| *job.deployment_identifier.payload() != deployment_identifier)
            );
        }
    }

    #[test]
    fn phase_receipt_write_failure_keeps_intent_and_outbox_unacknowledged() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let store = Store::open(&path).expect("open store");
        let record = store
            .begin_rejected_deployment_request(
                admission_identity(),
                ordinary::DeploymentTerminal::Rejected(
                    ordinary::DeploymentTerminalReason::ProposalSourceUnreachable,
                ),
            )
            .expect("persist terminal intent");
        let deployment_identifier = *record.deployment_identifier.payload();
        let mut job = admission_job();
        job.deployment_identifier = record.deployment_identifier.clone();
        job.generation_identifier = record.generation_identifier.clone();
        store
            .upsert_deploy_job(job.clone())
            .expect("persist resume job");
        let ordinal = 0;
        let intent = store
            .bind_transition_intent(deployment_identifier, ordinal)
            .expect("bind terminal intent");
        let intent = store
            .dispatch_transition_intent(&intent)
            .expect("dispatch terminal intent");
        let intent = store
            .append_transition_intent_journal(&intent)
            .expect("append terminal journal");

        // A terminal acknowledgement both mutates the cursor and retracts it.
        // Those two writes intentionally share one key here, making Memory's
        // transaction preflight fail. The earlier rows must remain untouched.
        assert!(
            store
                .acknowledge_transition_intent_with_job(&intent, job)
                .is_err()
        );
        let persisted_intent = store
            .records::<PendingTransitionIntent>()
            .expect("read intent")
            .into_iter()
            .find(|candidate| *candidate.deployment_identifier.payload() == deployment_identifier)
            .expect("phase intent remains");
        assert!(matches!(
            persisted_intent.transition_intent_state,
            TransitionIntentState::Appended
        ));
        let outbox = store
            .records::<DeploymentOutboxRecord>()
            .expect("read outbox")
            .into_iter()
            .find(|candidate| *candidate.deployment_identifier.payload() == deployment_identifier)
            .expect("phase outbox remains");
        assert!(matches!(
            outbox.outbox_delivery_state,
            OutboxDeliveryState::Dispatched
        ));
        assert!(
            store
                .deploy_jobs()
                .expect("read resume job")
                .into_iter()
                .find(
                    |candidate| *candidate.deployment_identifier.payload() == deployment_identifier
                )
                .expect("resume job remains")
                .optional_phase_receipt
                .is_none()
        );
    }

    #[test]
    fn preflight_rejection_intent_recovers_an_acknowledged_terminal_event() {
        for crash_after in ["intent", "bind", "dispatch", "journal"] {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let path = directory.path().join("lojix.matrix");
            let deployment_identifier = {
                let store = Store::open(&path).expect("open store");
                let record = store
                    .begin_rejected_deployment_request(
                        admission_identity(),
                        ordinary::DeploymentTerminal::Rejected(
                            ordinary::DeploymentTerminalReason::ProposalSourceUnreachable,
                        ),
                    )
                    .expect("atomically persist rejection record and intent");
                let deployment_identifier = *record.deployment_identifier.payload();
                match crash_after {
                    "intent" => {}
                    "bind" => {
                        store
                            .bind_transition_intent(deployment_identifier, 0)
                            .expect("bind rejection receipt and outbox");
                    }
                    "dispatch" => {
                        let intent = store
                            .bind_transition_intent(deployment_identifier, 0)
                            .expect("bind rejection receipt and outbox");
                        store
                            .dispatch_transition_intent(&intent)
                            .expect("persist rejection dispatched state");
                    }
                    "journal" => {
                        let intent = store
                            .bind_transition_intent(deployment_identifier, 0)
                            .expect("bind rejection receipt and outbox");
                        let intent = store
                            .dispatch_transition_intent(&intent)
                            .expect("persist rejection dispatched state");
                        store
                            .append_transition_intent_journal(&intent)
                            .expect("append rejection journal before acknowledgement");
                    }
                    _ => unreachable!(),
                }
                deployment_identifier
            };
            let store = Store::open(&path).expect("reopen rejection recovery");
            let intent = store
                .records::<PendingTransitionIntent>()
                .expect("read rejection intent")
                .into_iter()
                .find(|intent| *intent.deployment_identifier.payload() == deployment_identifier)
                .expect("rejection intent");
            assert!(matches!(
                intent.transition_intent_state,
                TransitionIntentState::Acknowledged
            ));
            assert!(
                store
                    .records::<DeploymentOutboxRecord>()
                    .expect("read rejection outbox")
                    .iter()
                    .any(|outbox| {
                        *outbox.deployment_identifier.payload() == deployment_identifier
                            && outbox.transition_marker
                                == intent.optional_transition_marker.clone().expect("marker")
                            && matches!(
                                outbox.outbox_delivery_state,
                                OutboxDeliveryState::Acknowledged
                            )
                    })
            );
        }
    }

    // ---- the Home step: layout, reports, steps, recording, retirement ----

    /// A canonical store path whose hash is `letter` repeated.
    fn store_path(letter: char, name: &str) -> String {
        format!("/nix/store/{}-{name}", letter.to_string().repeat(32))
    }

    fn home_activation(user: &str, closure: &str) -> signal_lojix::HomeActivation {
        signal_lojix::HomeActivation {
            user_name: signal_lojix::UserName(user.to_string()),
            systemd_unit_name: signal_lojix::SystemdUnitName(format!(
                "home-manager-{user}.service"
            )),
            closure_path: signal_lojix::ClosurePath(closure.to_string()),
        }
    }

    fn home_failure(stage: signal_lojix::HomeActivationStage) -> ordinary::HomeStageFailure {
        ordinary::HomeStageFailure {
            home_activation_stage: stage,
            failure_evidence: ordinary::FailureEvidence {
                optional_failed_command: None,
                failure_detail: ordinary::FailureDetail::from("the unit did not start"),
                detail_truncated: false,
            },
        }
    }

    fn roster_for(
        record: &ordinary::DeploymentRecord,
        home_activations: Vec<signal_lojix::HomeActivation>,
    ) -> ordinary::HomeRoster {
        ordinary::HomeRoster {
            deployment_identifier: record.deployment_identifier.clone(),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            home_activations: signal_lojix::HomeActivations(home_activations),
        }
    }

    fn fixture_source_revision() -> ordinary::SourceRevisionRecord {
        ordinary::SourceRevisionRecord {
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            requested_ref: ordinary::FlakeReference::from("github:owner/repo"),
            resolved_ref: ordinary::FlakeReference::from(
                "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ),
            string: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
        }
    }

    /// A host deployment admitted and left in flight, as a host ActivateNow
    /// is while its Homes are reported and stepped.
    fn admit_host_deployment(store: &Store) -> ordinary::DeploymentRecord {
        store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("admit host deployment")
    }

    fn host_rows(
        record: &ordinary::DeploymentRecord,
        closure: &str,
    ) -> (ordinary::LiveGeneration, ordinary::GcRoot) {
        let identity = admission_identity();
        let closure_path = ordinary::ClosurePath::from(closure);
        (
            ordinary::LiveGeneration {
                deployment_identifier: record.deployment_identifier.clone(),
                generation_identifier: record.generation_identifier.clone(),
                cluster_name: identity.cluster_name.clone(),
                node_name: identity.node_name.clone(),
                deployment_environment: identity.deployment_environment,
                generation_artifact: identity.generation_artifact,
                activation_effect: ordinary::ActivationEffect::LiveActivation,
                generation_slot: ordinary::GenerationSlot::Current,
                closure_path: closure_path.clone(),
                source_revision_record: fixture_source_revision(),
            },
            ordinary::GcRoot {
                generation_identifier: record.generation_identifier.clone(),
                cluster_name: identity.cluster_name,
                node_name: identity.node_name,
                generation_slot: ordinary::GenerationSlot::Current,
                closure_path,
                optional_pin_label: None,
            },
        )
    }

    fn user_live_rows(store: &Store, user: &str) -> Vec<ordinary::LiveGeneration> {
        store
            .records::<ordinary::LiveGeneration>()
            .expect("read live set")
            .into_iter()
            .filter(|live| {
                live.deployment_environment
                    == ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from(
                        user,
                    ))
            })
            .collect()
    }

    fn the_current_of(rows: &[ordinary::LiveGeneration]) -> Option<&ordinary::LiveGeneration> {
        rows.iter()
            .find(|live| live.generation_slot == ordinary::GenerationSlot::Current)
    }

    fn layout_at(path: Option<&str>) -> TargetLayout {
        TargetLayout {
            home_activations_path_option: path
                .map(|path| meta_signal_lojix::HomeActivationsPath(path.to_string())),
        }
    }

    #[test]
    fn an_unset_target_layout_reads_as_no_path_and_a_second_set_replaces_the_first() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        assert_eq!(
            store.target_layout().expect("read absent layout"),
            layout_at(None),
            "an absent row reads as unset"
        );

        let first = store
            .set_target_layout(layout_at(Some("etc/first.datom")))
            .expect("first set asserts the row");
        assert_eq!(first, layout_at(Some("etc/first.datom")));
        let second = store
            .set_target_layout(layout_at(Some("etc/second.datom")))
            .expect("second set mutates the row");
        assert_eq!(second, layout_at(Some("etc/second.datom")));
        assert_eq!(
            store.target_layout().expect("read last layout"),
            layout_at(Some("etc/second.datom")),
            "the read returns the last set"
        );
        assert_eq!(
            store
                .records::<TargetLayoutRecord>()
                .expect("read layout rows")
                .len(),
            1,
            "a second set leaves one row"
        );
        store
            .set_target_layout(layout_at(None))
            .expect("a layout with no path replaces the path");
        assert_eq!(
            store.target_layout().expect("read cleared"),
            layout_at(None)
        );
    }

    #[test]
    fn a_report_compares_each_home_with_the_users_current_home() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let same = store_path('a', "home-same");
        let running = store_path('b', "home-running");
        store_user_generation(&store, "same-user", &same);
        store_user_generation(&store, "differs-user", &running);
        let host = admit_host_deployment(&store);

        let entered = store_path('c', "home-entered");
        let reported = store
            .report_deployment_homes(roster_for(
                &host,
                vec![
                    home_activation("same-user", &same),
                    home_activation("differs-user", &entered),
                    home_activation("new-user", &entered),
                ],
            ))
            .expect("report Homes");

        let comparisons: Vec<_> = reported
            .home_report_vector
            .iter()
            .map(|report| report.home_comparison.clone())
            .collect();
        assert_eq!(
            comparisons,
            vec![
                signal_lojix::HomeComparison::Same,
                signal_lojix::HomeComparison::Differs(signal_lojix::CurrentHome {
                    closure_path_option: Some(signal_lojix::ClosurePath(running)),
                }),
                signal_lojix::HomeComparison::Differs(signal_lojix::CurrentHome {
                    closure_path_option: None,
                }),
            ]
        );
        assert!(
            reported
                .home_report_vector
                .iter()
                .all(|report| report.home_outcome_option.is_none()),
            "a fresh report holds no outcome"
        );
        assert_eq!(
            store
                .deployment_homes(&host.deployment_identifier)
                .expect("read report"),
            Some(reported)
        );
    }

    #[test]
    fn a_second_report_for_the_same_deployment_replaces_the_first() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        let first_closure = store_path('a', "home-first");
        let second_closure = store_path('b', "home-second");

        store
            .report_deployment_homes(roster_for(
                &host,
                vec![home_activation("first-user", &first_closure)],
            ))
            .expect("first report");
        let second = store
            .report_deployment_homes(roster_for(
                &host,
                vec![home_activation("second-user", &second_closure)],
            ))
            .expect("a second report is not refused");

        let stored = store
            .homes_of_deployments([&host.deployment_identifier])
            .expect("read reports");
        assert_eq!(stored, vec![second.clone()], "one report, the second");
        assert_eq!(second.home_report_vector.len(), 1);
        assert_eq!(
            second.home_report_vector[0].home_activation.user_name.0,
            "second-user"
        );
        assert_eq!(
            store
                .records::<DeploymentHomesRecord>()
                .expect("read report rows")
                .len(),
            1
        );
    }

    #[test]
    fn an_empty_roster_is_kept_as_a_report_with_no_home() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        let reported = store
            .report_deployment_homes(roster_for(&host, Vec::new()))
            .expect("report no Homes");
        assert!(reported.home_report_vector.is_empty());
        assert_eq!(
            store
                .deployment_homes(&host.deployment_identifier)
                .expect("read report"),
            Some(reported),
            "the read that found no Homes is kept as a row"
        );
    }

    #[test]
    fn an_empty_reread_replaces_an_earlier_roster() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        store
            .report_deployment_homes(roster_for(
                &host,
                vec![home_activation("ada", &store_path('a', "home-ada"))],
            ))
            .expect("first report");
        let empty = store
            .report_deployment_homes(roster_for(&host, Vec::new()))
            .expect("the empty reread is reported");
        assert!(empty.home_report_vector.is_empty());
        assert_eq!(
            store
                .deployment_homes(&host.deployment_identifier)
                .expect("read report"),
            Some(empty),
            "the earlier roster is replaced, not kept"
        );
    }

    #[test]
    fn a_reread_keeps_a_report_that_has_an_outcome() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        let ada = home_activation("ada", &store_path('a', "home-ada"));
        store
            .report_deployment_homes(roster_for(&host, vec![ada.clone()]))
            .expect("first report");
        store
            .record_home_steps(
                &host.deployment_identifier,
                vec![ordinary::HomeStepped {
                    home_activation: ada,
                    home_step: ordinary::HomeStep::Activated,
                }],
            )
            .expect("step the Home");
        let kept = store
            .deployment_homes(&host.deployment_identifier)
            .expect("read report");
        let answered = store
            .report_deployment_homes(roster_for(&host, Vec::new()))
            .expect("a reread after a step is not refused");
        assert_eq!(
            Some(answered),
            kept,
            "the stepped report is answered as kept"
        );
        assert_eq!(
            store
                .deployment_homes(&host.deployment_identifier)
                .expect("read report"),
            kept,
            "a report with an outcome is not replaced"
        );
    }

    #[test]
    fn an_activated_home_becomes_the_users_current_and_a_failed_home_leaves_the_previous_one() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let old_ada = store_path('a', "home-ada-old");
        let old_bob = store_path('b', "home-bob-old");
        store_user_generation(&store, "ada", &old_ada);
        store_user_generation(&store, "bob", &old_bob);
        let host = admit_host_deployment(&store);
        let new_ada = store_path('c', "home-ada-new");
        let new_bob = store_path('d', "home-bob-new");
        let ada = home_activation("ada", &new_ada);
        let bob = home_activation("bob", &new_bob);
        store
            .report_deployment_homes(roster_for(&host, vec![ada.clone(), bob.clone()]))
            .expect("report Homes");
        let before = store.commit_sequence().expect("sequence before");

        store
            .record_home_steps(
                &host.deployment_identifier,
                vec![
                    ordinary::HomeStepped {
                        home_activation: ada.clone(),
                        home_step: ordinary::HomeStep::Activated,
                    },
                    ordinary::HomeStepped {
                        home_activation: bob.clone(),
                        home_step: ordinary::HomeStep::Failed(home_failure(
                            signal_lojix::HomeActivationStage::ProfileSet,
                        )),
                    },
                ],
            )
            .expect("keep the Home steps");
        assert_eq!(
            store.commit_sequence().expect("sequence after steps"),
            before + 1,
            "the Home steps land in one commit"
        );
        assert!(
            user_live_rows(&store, "ada").len() == 1,
            "a step alone records no generation"
        );
        let (generation, root) = host_rows(&host, &store_path('f', "toplevel"));
        let landed = store
            .record_activation(generation, root)
            .expect("record the host and its Homes");
        assert_eq!(
            landed.value(),
            before + 2,
            "the host and its Homes land in one commit"
        );

        let ada_rows = user_live_rows(&store, "ada");
        let ada_current = the_current_of(&ada_rows).expect("ada has a Current Home");
        assert_eq!(ada_current.closure_path.payload(), &new_ada);
        assert_eq!(
            ada_current.generation_artifact,
            ordinary::GenerationArtifact::UserEnvironment
        );
        assert_eq!(
            ada_current.activation_effect,
            ordinary::ActivationEffect::LiveActivation
        );
        assert_eq!(
            ada_current.deployment_identifier, host.deployment_identifier,
            "the Home is recorded under the host's deployment"
        );
        assert_eq!(ada_rows.len(), 2);
        let ada_old = ada_rows
            .iter()
            .find(|live| live.closure_path.payload() == &old_ada)
            .expect("the previous Home stays recorded");
        assert_eq!(ada_old.generation_slot, ordinary::GenerationSlot::Recent);
        let roots = store.records::<ordinary::GcRoot>().expect("read roots");
        assert!(roots.iter().any(|root| {
            root.generation_identifier == ada_current.generation_identifier
                && root.closure_path.payload() == &new_ada
                && root.generation_slot == ordinary::GenerationSlot::Current
        }));

        let bob_rows = user_live_rows(&store, "bob");
        assert_eq!(bob_rows.len(), 1, "a failed Home records no generation");
        assert_eq!(
            bob_rows[0].generation_slot,
            ordinary::GenerationSlot::Current
        );
        assert_eq!(bob_rows[0].closure_path.payload(), &old_bob);

        let host_current = store
            .records::<ordinary::LiveGeneration>()
            .expect("read live set")
            .into_iter()
            .find(|live| {
                live.deployment_environment == ordinary::DeploymentEnvironment::HostEnvironment
            })
            .expect("the host is recorded");
        assert_eq!(
            host_current.generation_identifier,
            host.generation_identifier
        );

        let homes = store
            .deployment_homes(&host.deployment_identifier)
            .expect("read report")
            .expect("report kept");
        assert_eq!(
            homes.home_report_vector[0].home_outcome_option,
            Some(signal_lojix::HomeOutcome::Activated(
                signal_lojix::GenerationIdentifier(
                    *ada_current.generation_identifier.payload() as i64
                )
            ))
        );
        assert!(matches!(
            &homes.home_report_vector[1].home_outcome_option,
            Some(signal_lojix::HomeOutcome::Failed(failure))
                if failure.home_activation_stage == signal_lojix::HomeActivationStage::ProfileSet
        ));
        assert_eq!(
            homes.home_step_terminal(),
            ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
                deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                deployment_terminal_reason:
                    ordinary::DeploymentTerminalReason::HomeActivationFailed,
                optional_failure_evidence: None,
            })
        );
    }

    #[test]
    fn a_stepped_home_with_no_open_report_entry_is_refused_and_changes_nothing() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        store
            .report_deployment_homes(roster_for(&host, Vec::new()))
            .expect("report no Homes");
        let stranger = home_activation("stranger", &store_path('c', "home-stranger"));
        let before = store.commit_sequence().expect("sequence before");

        assert!(
            store
                .record_home_steps(
                    &host.deployment_identifier,
                    vec![ordinary::HomeStepped {
                        home_activation: stranger,
                        home_step: ordinary::HomeStep::Activated,
                    }],
                )
                .is_err()
        );
        assert_eq!(store.commit_sequence().expect("sequence after"), before);
    }

    #[test]
    fn recording_an_activation_twice_creates_nothing_twice() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        let ada = home_activation("ada", &store_path('c', "home-ada"));
        store
            .report_deployment_homes(roster_for(&host, vec![ada.clone()]))
            .expect("report Homes");
        store
            .record_home_steps(
                &host.deployment_identifier,
                vec![ordinary::HomeStepped {
                    home_activation: ada,
                    home_step: ordinary::HomeStep::Activated,
                }],
            )
            .expect("keep the Home steps");
        let (generation, root) = host_rows(&host, &store_path('f', "toplevel"));
        store
            .record_activation(generation.clone(), root.clone())
            .expect("record once");
        let live = store.records::<ordinary::LiveGeneration>().expect("live");
        let roots = store.records::<ordinary::GcRoot>().expect("roots");
        let allocation = store.identifier_allocation().expect("allocation");
        store
            .record_activation(generation, root)
            .expect("a rerun is not refused");
        assert_eq!(live.len(), 2, "the host and the Home");
        assert_eq!(
            store.records::<ordinary::LiveGeneration>().expect("live"),
            live
        );
        assert_eq!(store.records::<ordinary::GcRoot>().expect("roots"), roots);
        assert_eq!(
            store.identifier_allocation().expect("allocation"),
            allocation
        );
    }

    fn report_with(outcomes: Vec<Option<signal_lojix::HomeOutcome>>) -> DeploymentHomes {
        DeploymentHomes {
            deployment_identifier: signal_lojix::DeploymentIdentifier(1),
            home_report_vector: outcomes
                .into_iter()
                .enumerate()
                .map(|(position, home_outcome_option)| signal_lojix::HomeReport {
                    home_activation: home_activation(
                        &format!("user-{position}"),
                        &store_path('a', "home"),
                    ),
                    home_comparison: signal_lojix::HomeComparison::Same,
                    home_outcome_option,
                })
                .collect(),
        }
    }

    fn activated() -> Option<signal_lojix::HomeOutcome> {
        Some(signal_lojix::HomeOutcome::Activated(
            signal_lojix::GenerationIdentifier(5),
        ))
    }

    fn failed() -> Option<signal_lojix::HomeOutcome> {
        Some(signal_lojix::HomeOutcome::Failed(
            signal_lojix::HomeFailure {
                home_activation_stage: signal_lojix::HomeActivationStage::UnitStart,
                failure_evidence: signal_lojix::FailureEvidence {
                    failed_command_option: None,
                    failure_detail: signal_lojix::FailureDetail("no".to_string()),
                    detail_truncated: signal_lojix::DetailTruncated(false),
                },
            },
        ))
    }

    #[test]
    fn the_home_step_succeeds_only_when_every_report_is_activated() {
        assert_eq!(
            report_with(vec![activated(), activated()]).home_step_terminal(),
            ordinary::DeploymentTerminal::Succeeded
        );
        let activate_failed = ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
            deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
            deployment_terminal_reason: ordinary::DeploymentTerminalReason::HomeActivationFailed,
            optional_failure_evidence: None,
        });
        for outcomes in [
            vec![activated(), failed()],
            vec![failed(), activated()],
            vec![failed()],
            vec![activated(), None],
        ] {
            assert_eq!(
                report_with(outcomes.clone()).home_step_terminal(),
                activate_failed,
                "{outcomes:?}"
            );
        }
    }

    #[test]
    fn unstepped_activations_lists_only_the_reports_with_no_outcome() {
        let homes = report_with(vec![activated(), None, failed(), None]);
        let unstepped: Vec<String> = homes
            .unstepped_activations()
            .into_iter()
            .map(|activation| activation.user_name.0)
            .collect();
        assert_eq!(unstepped, vec!["user-1".to_string(), "user-3".to_string()]);
        assert!(
            report_with(vec![activated(), failed()])
                .unstepped_activations()
                .is_empty()
        );
    }

    #[test]
    fn a_home_a_host_activation_made_current_is_retired_with_its_user_by_its_live_generation_id() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let host = admit_host_deployment(&store);
        let ada_home = home_activation("fixture-user", &store_path('c', "home-ada"));
        let other_home = home_activation("other-user", &store_path('d', "home-other"));
        store
            .report_deployment_homes(roster_for(
                &host,
                vec![ada_home.clone(), other_home.clone()],
            ))
            .expect("report Homes");
        store
            .record_home_steps(
                &host.deployment_identifier,
                [&ada_home, &other_home]
                    .map(|home| ordinary::HomeStepped {
                        home_activation: home.clone(),
                        home_step: ordinary::HomeStep::Activated,
                    })
                    .to_vec(),
            )
            .expect("keep the Home steps");
        let (generation, root) = host_rows(&host, &store_path('f', "toplevel"));
        store
            .record_activation(generation, root)
            .expect("record the host and its Homes");
        store
            .terminalize_deployment(
                *host.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("end the host deployment");
        let home_generation = the_current_of(&user_live_rows(&store, "fixture-user"))
            .expect("the user's Home generation")
            .generation_identifier
            .clone();
        let home_roots_before = store.records::<ordinary::GcRoot>().expect("read roots");
        assert!(
            home_roots_before
                .iter()
                .any(|root| root.generation_identifier == home_generation)
        );

        let admitted = store
            .allocate_user_environment_retirement(
                retirement_identity("fixture-user"),
                user_environment_retirement_job("fixture-user"),
            )
            .expect("admit retirement");
        store
            .finish_user_environment_retirement(*admitted.deployment_identifier.payload())
            .expect("finish retirement");

        let live = store
            .records::<ordinary::LiveGeneration>()
            .expect("read live set");
        let roots = store.records::<ordinary::GcRoot>().expect("read roots");
        assert!(
            !live
                .iter()
                .any(|row| row.generation_identifier == home_generation),
            "the user's Home generation is retired"
        );
        assert!(
            !roots
                .iter()
                .any(|row| row.generation_identifier == home_generation),
            "its root is retired"
        );
        assert!(user_live_rows(&store, "fixture-user").is_empty());
        assert_eq!(
            user_live_rows(&store, "other-user").len(),
            1,
            "another user's Home stays"
        );
        assert!(
            live.iter().any(|row| row.deployment_environment
                == ordinary::DeploymentEnvironment::HostEnvironment),
            "the host's generation stays"
        );
        assert_eq!(roots.len(), 2, "the host's and the other user's roots stay");
    }
    fn root_for(store: &Store, closure: &str) -> ordinary::GcRoot {
        store
            .records::<ordinary::GcRoot>()
            .expect("read roots")
            .into_iter()
            .find(|root| root.closure_path.payload() == closure)
            .expect("the root is recorded")
    }

    fn pin(store: &Store, closure: &str, label: &str) {
        let mut root = root_for(store, closure);
        root.generation_slot = ordinary::GenerationSlot::Pinned;
        root.optional_pin_label = Some(ordinary::PinLabel::from(label));
        store.mutate_gc_root(root).expect("pin the root");
    }

    #[test]
    fn a_pinned_home_keeps_its_pin_when_a_host_activation_embeds_a_successor() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let old_ada = store_path('a', "home-ada-old");
        store_user_generation(&store, "ada", &old_ada);
        pin(&store, &old_ada, "keep");
        let host = admit_host_deployment(&store);
        let new_ada = store_path('c', "home-ada-new");
        let ada = home_activation("ada", &new_ada);
        store
            .report_deployment_homes(roster_for(&host, vec![ada.clone()]))
            .expect("report Homes");
        store
            .record_home_steps(
                &host.deployment_identifier,
                vec![ordinary::HomeStepped {
                    home_activation: ada,
                    home_step: ordinary::HomeStep::Activated,
                }],
            )
            .expect("keep the Home steps");
        let (generation, root) = host_rows(&host, &store_path('f', "toplevel"));
        store
            .record_activation(generation, root)
            .expect("record the host and its Home");

        let kept = root_for(&store, &old_ada);
        assert_eq!(kept.generation_slot, ordinary::GenerationSlot::Pinned);
        assert_eq!(
            kept.optional_pin_label,
            Some(ordinary::PinLabel::from("keep"))
        );
        let old_row = user_live_rows(&store, "ada")
            .into_iter()
            .find(|live| live.closure_path.payload() == &old_ada)
            .expect("the displaced Home stays recorded");
        assert_eq!(old_row.generation_slot, ordinary::GenerationSlot::Recent);
        assert_eq!(
            root_for(&store, &new_ada).generation_slot,
            ordinary::GenerationSlot::Current
        );

        store
            .terminalize_deployment(
                *host.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("end the host deployment");
        let admitted = store
            .allocate_user_environment_retirement(
                retirement_identity("ada"),
                user_environment_retirement_job("ada"),
            )
            .expect("admit retirement");
        assert!(
            store
                .finish_user_environment_retirement(*admitted.deployment_identifier.payload())
                .is_err(),
            "retirement does not finish over a pinned root"
        );
        let still = root_for(&store, &old_ada);
        assert_eq!(still.generation_slot, ordinary::GenerationSlot::Pinned);
        assert_eq!(
            still.optional_pin_label,
            Some(ordinary::PinLabel::from("keep"))
        );
    }

    #[test]
    fn a_pinned_host_generation_keeps_its_pin_when_a_new_host_generation_is_current() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let old_host = store_path('a', "toplevel-old");
        store_host_generation(&store, &old_host);
        pin(&store, &old_host, "keep");
        let host = admit_host_deployment(&store);
        let new_host = store_path('f', "toplevel-new");
        let (generation, root) = host_rows(&host, &new_host);
        store
            .record_activation(generation, root)
            .expect("record the new host generation");

        let kept = root_for(&store, &old_host);
        assert_eq!(kept.generation_slot, ordinary::GenerationSlot::Pinned);
        assert_eq!(
            kept.optional_pin_label,
            Some(ordinary::PinLabel::from("keep"))
        );
        assert_eq!(
            root_for(&store, &new_host).generation_slot,
            ordinary::GenerationSlot::Current
        );
        let old_row = store
            .records::<ordinary::LiveGeneration>()
            .expect("read live set")
            .into_iter()
            .find(|live| live.closure_path.payload() == &old_host)
            .expect("the displaced host generation stays recorded");
        assert_eq!(old_row.generation_slot, ordinary::GenerationSlot::Recent);
    }

    /// Re-audit j5ir finding 2: the allocator rebuilt on open counts the
    /// generation identifiers a Home report has reserved, before any live row
    /// records them.
    #[test]
    fn a_rebuilt_allocator_stays_above_a_home_identifier_reserved_in_a_report() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let (host, reserved) = {
            let store = Store::open(&path).expect("open store");
            let host = admit_host_deployment(&store);
            let ada = home_activation("ada", &store_path('c', "home-ada"));
            store
                .report_deployment_homes(roster_for(&host, vec![ada.clone()]))
                .expect("report Homes");
            store
                .record_home_steps(
                    &host.deployment_identifier,
                    vec![ordinary::HomeStepped {
                        home_activation: ada,
                        home_step: ordinary::HomeStep::Activated,
                    }],
                )
                .expect("reserve the Home's identifier");
            let reserved = store
                .deployment_homes(&host.deployment_identifier)
                .expect("read report")
                .and_then(
                    |homes| match homes.home_report_vector[0].home_outcome_option {
                        Some(signal_lojix::HomeOutcome::Activated(identifier)) => {
                            Some(identifier.0 as u64)
                        }
                        _ => None,
                    },
                )
                .expect("the Home is reserved an identifier");
            assert!(
                store
                    .records::<ordinary::LiveGeneration>()
                    .expect("read live set")
                    .is_empty(),
                "no live row yet"
            );
            (host, reserved)
        };
        // Only the allocator row becomes unreadable.
        let table = redb::TableDefinition::<String, &[u8]>::new(IdentifierAllocation::TABLE);
        let database = redb::Database::open(&path).expect("open redb");
        let transaction = database.begin_write().expect("begin write");
        {
            let mut rows = transaction.open_table(table).expect("allocator table");
            let keys: Vec<String> = redb::ReadableTable::iter(&rows)
                .expect("iterate allocator rows")
                .map(|entry| entry.expect("allocator row").0.value())
                .collect();
            for key in keys {
                rows.insert(key, &b"short".as_slice())
                    .expect("spoil the allocator row");
            }
        }
        transaction.commit().expect("commit");
        drop(database);

        let store = Store::open(&path).expect("cold open");
        assert!(
            quarantine::OpenedStore::opening(&store)
                .quarantined_rows
                .iter()
                .any(|row| row.table == IdentifierAllocation::TABLE),
            "the allocator row is quarantined"
        );
        assert!(
            store.next_generation_identifier().expect("allocator") > reserved,
            "the rebuilt allocator is above the reserved Home identifier"
        );
        let next = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("admit a deployment");
        assert!(*next.generation_identifier.payload() > reserved);

        let (generation, root) = host_rows(&host, &store_path('f', "toplevel"));
        store
            .record_activation(generation, root)
            .expect("recovery records the host and its Home");
        let home = user_live_rows(&store, "ada");
        assert_eq!(
            home.iter()
                .map(|live| *live.generation_identifier.payload())
                .collect::<Vec<_>>(),
            vec![reserved],
            "the Home is recorded under its reserved identifier"
        );
    }

    /// Re-audit j5ir finding 3: the allocator rebuilt on open counts every
    /// retained deployment record, so a completed deployment that left no
    /// live generation or job still holds its identifiers.
    #[test]
    fn a_rebuilt_allocator_stays_above_a_retained_deployment_record() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let retained = {
            let store = Store::open(&path).expect("open store");
            let admitted = admit_host_deployment(&store);
            let retained = store
                .terminalize_deployment(
                    *admitted.deployment_identifier.payload(),
                    ordinary::DeploymentTerminal::Succeeded,
                )
                .expect("complete the Host Evaluate");
            assert!(
                store
                    .records::<ordinary::LiveGeneration>()
                    .expect("read live set")
                    .is_empty(),
                "no live generation"
            );
            assert!(store.deploy_jobs().expect("read jobs").is_empty(), "no job");
            retained
        };
        // The allocator row becomes absent.
        let table = redb::TableDefinition::<String, &[u8]>::new(IdentifierAllocation::TABLE);
        let database = redb::Database::open(&path).expect("open redb");
        let transaction = database.begin_write().expect("begin write");
        {
            let mut rows = transaction.open_table(table).expect("allocator table");
            let keys: Vec<String> = redb::ReadableTable::iter(&rows)
                .expect("iterate allocator rows")
                .map(|entry| entry.expect("allocator row").0.value())
                .collect();
            for key in keys {
                rows.remove(key).expect("remove the allocator row");
            }
        }
        transaction.commit().expect("commit");
        drop(database);

        let store = Store::open(&path).expect("cold open");
        let first = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("first fresh admission");
        let second = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("second fresh admission");
        for fresh in [&first, &second] {
            assert!(
                fresh.deployment_identifier.payload() > retained.deployment_identifier.payload()
            );
            assert!(
                fresh.generation_identifier.payload() > retained.generation_identifier.payload()
            );
        }
        assert_ne!(first.deployment_identifier, second.deployment_identifier);
        let kept = store
            .records::<DeploymentRecord>()
            .expect("read records")
            .into_iter()
            .find(|record| record.deployment_identifier == retained.deployment_identifier)
            .expect("the old record is retained");
        assert_eq!(kept, retained, "the old record is unchanged");
    }

    // ---- the rebuilt allocator counts every retained identifier ----

    /// Remove every row of the allocator table, as a quarantined or absent
    /// allocator leaves the store.
    fn remove_allocator_row(path: &Path) {
        let table = redb::TableDefinition::<String, &[u8]>::new(IdentifierAllocation::TABLE);
        let database = redb::Database::open(path).expect("open redb");
        let transaction = database.begin_write().expect("begin write");
        {
            let mut rows = transaction.open_table(table).expect("allocator table");
            let keys: Vec<String> = redb::ReadableTable::iter(&rows)
                .expect("iterate allocator rows")
                .map(|entry| entry.expect("allocator row").0.value())
                .collect();
            for key in keys {
                rows.remove(key).expect("remove the allocator row");
            }
        }
        transaction.commit().expect("commit");
    }

    /// Overwrite one stored row with bytes no schema reads.
    fn spoil_row(path: &Path, table: &'static str, key: &str) {
        let definition = redb::TableDefinition::<String, &[u8]>::new(table);
        let database = redb::Database::open(path).expect("open redb");
        let transaction = database.begin_write().expect("begin write");
        {
            let mut rows = transaction.open_table(definition).expect("table");
            rows.insert(key.to_string(), &b"short".as_slice())
                .expect("spoil the row");
        }
        transaction.commit().expect("commit");
    }

    /// A disposable store in which `put` writes the only rows there are, closed,
    /// its allocator row removed and opened cold.
    fn cold_open_holding(put: impl FnOnce(&Store)) -> (Store, tempfile::TempDir) {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        {
            let store = Store::open(&path).expect("open store");
            put(&store);
        }
        remove_allocator_row(&path);
        (Store::open(&path).expect("cold open"), directory)
    }

    fn assert_allocation(store: &Store, deployment: u64, generation: u64, position: u64) {
        assert_eq!(
            store.identifier_allocation().expect("allocation"),
            IdentifierAllocation {
                next_deployment_identifier: deployment,
                next_generation_identifier: generation,
                next_event_log_position: position,
            }
        );
    }

    fn phase_event(
        deployment: u64,
        generation: u64,
        position: u64,
    ) -> ordinary::DeploymentPhaseEvent {
        ordinary::DeploymentPhaseEvent {
            deployment_identifier: ordinary::DeploymentIdentifier::new(deployment),
            generation_identifier: ordinary::GenerationIdentifier::new(generation),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            deployment_phase: ordinary::DeploymentPhase::Completed,
            event_log_position: ordinary::EventLogPosition::new(position),
            state_marker: StateMarker::from(1),
            optional_immutable_revision: None,
            optional_deployment_terminal: None,
        }
    }

    fn cache_retention_event(
        generation: u64,
        position: u64,
    ) -> ordinary::CacheRetentionTransitionEvent {
        ordinary::CacheRetentionTransitionEvent {
            generation_identifier: ordinary::GenerationIdentifier::new(generation),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            cache_retention_transition: ordinary::CacheRetentionTransition::Evicted,
            generation_slot: ordinary::GenerationSlot::Recent,
            optional_generation_slot: None,
            optional_pin_label: None,
            event_log_position: ordinary::EventLogPosition::new(position),
        }
    }

    fn intent_holding(
        deployment: u64,
        generation: u64,
        position: u64,
        state: TransitionIntentState,
    ) -> PendingTransitionIntent {
        PendingTransitionIntent {
            deployment_identifier: ordinary::DeploymentIdentifier::new(deployment),
            generation_identifier: ordinary::GenerationIdentifier::new(generation),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            deployment_phase: ordinary::DeploymentPhase::Completed,
            event_log_position: ordinary::EventLogPosition::new(position),
            optional_immutable_revision: None,
            optional_deployment_terminal: None,
            transition_ordinal: TransitionOrdinal::new(3),
            optional_transition_marker: None,
            transition_intent_state: state,
        }
    }

    fn outbox_holding(deployment: u64, generation: u64, position: u64) -> DeploymentOutboxRecord {
        DeploymentOutboxRecord {
            deployment_identifier: ordinary::DeploymentIdentifier::new(deployment),
            transition_marker: TransitionMarker::new(StateMarker::from(5)),
            deployment_phase_event: phase_event(deployment, generation, position),
            outbox_delivery_state: OutboxDeliveryState::Acknowledged,
            outbox_retry_count: OutboxRetryCount::new(0),
        }
    }

    fn record_holding(deployment: u64, generation: u64) -> DeploymentRecord {
        DeploymentRecord {
            deployment_identifier: ordinary::DeploymentIdentifier::new(deployment),
            generation_identifier: ordinary::GenerationIdentifier::new(generation),
            deployment_request_identity: admission_identity(),
            optional_admission_marker: None,
            deployment_lifecycle: DeploymentLifecycle::Submitted,
            optional_terminal_marker: None,
            optional_deployment_terminal: None,
        }
    }

    fn retirement_holding(
        deployment: u64,
        generation: u64,
    ) -> ordinary::UserEnvironmentRetirementJob {
        ordinary::UserEnvironmentRetirementJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(deployment),
            generation_identifier: ordinary::GenerationIdentifier::new(generation),
            node_name: ordinary::NodeName::from("other-node"),
            ..user_environment_retirement_job("ada")
        }
    }

    fn gc_root_holding(generation: u64) -> ordinary::GcRoot {
        ordinary::GcRoot {
            generation_identifier: ordinary::GenerationIdentifier::new(generation),
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            generation_slot: ordinary::GenerationSlot::Recent,
            closure_path: ordinary::ClosurePath::from(store_path('9', "retained")),
            optional_pin_label: None,
        }
    }

    fn homes_holding(deployment: i64, activated: Option<i64>) -> DeploymentHomesRecord {
        DeploymentHomesRecord {
            homes: DeploymentHomes {
                deployment_identifier: signal_lojix::DeploymentIdentifier(deployment),
                home_report_vector: vec![signal_lojix::HomeReport {
                    home_activation: home_activation("ada", &store_path('c', "home-ada")),
                    home_comparison: signal_lojix::HomeComparison::Same,
                    home_outcome_option: activated.map(|identifier| {
                        signal_lojix::HomeOutcome::Activated(signal_lojix::GenerationIdentifier(
                            identifier,
                        ))
                    }),
                }],
            },
        }
    }

    fn container_holding(position: u64) -> ContainerLifecycleRecord {
        ContainerLifecycleRecord {
            cluster_name: ordinary::ClusterName::from("cluster"),
            node_name: ordinary::NodeName::from("node"),
            container_name: ordinary::ContainerName::from("web".to_string()),
            container_state: ordinary::ContainerState::Started,
            event_log_position: ordinary::EventLogPosition::new(position),
        }
    }

    /// Re-audit 1uj1: a retirement in flight whose public record is gone
    /// still holds its deployment and generation identifiers.
    #[test]
    fn a_rebuilt_allocator_stays_above_a_retirement_job_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.user_environment_retirement_jobs,
                    retirement_holding(50, 60),
                ))
                .expect("retain the retirement job");
        });
        assert_allocation(&store, 51, 61, 0);
        let next = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("an unrelated admission");
        assert_eq!(
            (
                *next.deployment_identifier.payload(),
                *next.generation_identifier.payload()
            ),
            (51, 61)
        );
    }

    /// Re-audit 1uj1: an acknowledged terminal intent holds all three.
    #[test]
    fn a_rebuilt_allocator_stays_above_an_acknowledged_intent_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.pending_transition_intents,
                    intent_holding(50, 60, 70, TransitionIntentState::Acknowledged),
                ))
                .expect("retain the intent");
        });
        assert_allocation(&store, 51, 61, 71);
    }

    #[test]
    fn a_rebuilt_allocator_stays_above_an_outbox_row_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.deployment_outbox,
                    outbox_holding(50, 60, 70),
                ))
                .expect("retain the outbox row");
        });
        assert_allocation(&store, 51, 61, 71);
    }

    #[test]
    fn a_rebuilt_allocator_stays_above_a_deployment_journal_event_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.event_log,
                    EventLogEntry {
                        event_log_position: ordinary::EventLogPosition::new(70),
                        logged_event: ordinary::LoggedEvent::Deployment(phase_event(50, 60, 70)),
                    },
                ))
                .expect("retain the journal event");
        });
        assert_allocation(&store, 51, 61, 71);
    }

    #[test]
    fn a_rebuilt_allocator_stays_above_a_gc_root_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.gc_roots,
                    gc_root_holding(60),
                ))
                .expect("retain the GC root");
        });
        assert_allocation(&store, 1, 61, 0);
    }

    #[test]
    fn a_rebuilt_allocator_stays_above_a_cache_retention_event_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.event_log,
                    EventLogEntry {
                        event_log_position: ordinary::EventLogPosition::new(70),
                        logged_event: ordinary::LoggedEvent::CacheRetention(cache_retention_event(
                            60, 70,
                        )),
                    },
                ))
                .expect("retain the cache-retention event");
        });
        assert_allocation(&store, 1, 61, 71);
    }

    #[test]
    fn a_rebuilt_allocator_stays_above_a_container_lifecycle_row_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.containers,
                    container_holding(70),
                ))
                .expect("retain the container row");
        });
        assert_allocation(&store, 1, 1, 71);
    }

    #[test]
    fn a_rebuilt_allocator_stays_above_a_deploy_jobs_phase_receipt_alone() {
        let (store, _directory) = cold_open_holding(|store| {
            let mut job = admission_job();
            job.deployment_identifier = ordinary::DeploymentIdentifier::new(50);
            job.generation_identifier = ordinary::GenerationIdentifier::new(60);
            job.optional_phase_receipt = Some(ordinary::PhaseReceipt {
                event_log_position: ordinary::EventLogPosition::new(70),
                state_marker: StateMarker::from(1),
            });
            store
                .database
                .assert(Assertion::new(store.directory.deploy_jobs, job))
                .expect("retain the job");
        });
        assert_allocation(&store, 51, 61, 71);
    }

    /// Re-audit 1uj1: a Homes report's owning deployment is counted, besides
    /// the Home generations it activated.
    #[test]
    fn a_rebuilt_allocator_stays_above_a_homes_reports_owning_deployment() {
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.deployment_homes,
                    homes_holding(50, None),
                ))
                .expect("retain the Homes report");
            store
                .database
                .assert(Assertion::new(
                    store.directory.deployment_homes,
                    homes_holding(3, Some(60)),
                ))
                .expect("retain a Home activation");
        });
        assert_allocation(&store, 51, 61, 0);
    }

    /// A negative wire identifier in a Homes report is a store fault, as it
    /// was before.
    #[test]
    fn a_negative_wire_identifier_in_a_homes_report_is_refused() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        {
            let store = Store::open(&path).expect("open store");
            store
                .database
                .assert(Assertion::new(
                    store.directory.deployment_homes,
                    homes_holding(5, Some(-1)),
                ))
                .expect("retain the Homes report");
        }
        remove_allocator_row(&path);
        assert!(Store::open(&path).is_err());
    }

    /// Re-audit 1uj1: the largest deployment and the largest generation come
    /// from different records.
    #[test]
    fn a_rebuilt_allocator_takes_each_namespaces_maximum_from_its_own_record() {
        let (store, _directory) = cold_open_holding(|store| {
            for (deployment, generation) in [(41, 73), (12, 84)] {
                store
                    .database
                    .assert(Assertion::new(
                        store.directory.deployment_records,
                        record_holding(deployment, generation),
                    ))
                    .expect("retain the record");
            }
        });
        assert_allocation(&store, 42, 85, 0);
        assert!(
            !quarantine::OpeningReport::report_lines(quarantine::OpenedStore::opening(&store))
                .is_empty()
        );
    }

    /// Re-audit 1uj1: admission 1 commits its record, job and intent
    /// reserving position 0 but is not journalled; the allocator is lost; the
    /// replay journals position 0, admission 2 takes position 1, and every
    /// later cold open succeeds.
    #[test]
    fn an_interrupted_admission_survives_two_cold_opens() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        {
            let store = Store::open(&path).expect("open store");
            let first = store
                .begin_admission_transition(admission_identity(), admission_job())
                .expect("admission 1 commits without journalling");
            assert_eq!(*first.deployment_identifier.payload(), 1);
            assert!(
                store
                    .records::<EventLogEntry>()
                    .expect("read the journal")
                    .is_empty()
            );
        }
        remove_allocator_row(&path);
        let second = {
            let store = Store::open(&path).expect("first cold open");
            assert_eq!(
                store
                    .records::<EventLogEntry>()
                    .expect("read the journal")
                    .iter()
                    .map(|entry| *entry.event_log_position.payload())
                    .collect::<Vec<_>>(),
                vec![0],
                "replay journals position 0"
            );
            let second = store
                .allocate_deployment_record(admission_identity(), admission_job())
                .expect("admission 2");
            let positions: Vec<u64> = store
                .records::<EventLogEntry>()
                .expect("read the journal")
                .iter()
                .map(|entry| *entry.event_log_position.payload())
                .collect();
            assert!(positions.contains(&0) && positions.contains(&1));
            assert!(
                store
                    .records::<PendingTransitionIntent>()
                    .expect("read the intents")
                    .iter()
                    .all(|intent| matches!(
                        intent.transition_intent_state,
                        TransitionIntentState::Acknowledged
                    ))
            );
            second
        };
        assert_eq!(*second.deployment_identifier.payload(), 2);
        let reopened = Store::open(&path).expect("second cold open");
        assert_allocation(&reopened, 3, 3, 2);
        drop(reopened);
        remove_allocator_row(&path);
        let rebuilt = Store::open(&path).expect("a cold open with the allocator lost again");
        assert_allocation(&rebuilt, 3, 3, 2);
    }

    /// A deployment-record row set aside at open still holds its key's
    /// deployment identifier; its generation is reported as unrecovered.
    #[test]
    fn a_quarantined_deployment_record_holds_its_key_and_reports_the_rest() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        {
            let store = Store::open(&path).expect("open store");
            store
                .database
                .assert(Assertion::new(
                    store.directory.deployment_records,
                    record_holding(41, 73),
                ))
                .expect("retain the record");
        }
        spoil_row(&path, DeploymentRecord::TABLE, "41");
        remove_allocator_row(&path);
        use quarantine::{OpenedStore as _, OpeningReport as _};
        let store = Store::open(&path).expect("cold open");
        assert_eq!(store.opening().quarantined_rows.len(), 1);
        let next = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("the next admission");
        assert_eq!(*next.deployment_identifier.payload(), 42);
        let lines = store.opening().report_lines();
        assert!(
            lines.contains(&"IdentifierAllocationRebuilt.{ 42 1 0 }".to_string()),
            "{lines:?}"
        );
        assert!(
            lines.contains(
                &"IdentifierMaximumUnknown.{ deployment-record 41 [generation] }".to_string()
            ),
            "{lines:?}"
        );
    }

    /// A store created new starts its allocator at { 1 1 0 }, and its open
    /// reports no rebuild.
    #[test]
    fn a_store_created_new_reports_no_allocator_rebuild() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        use quarantine::{OpenedStore as _, OpeningReport as _};
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        assert_eq!(store.opening().identifier_rebuild, None);
        let lines = store.opening().report_lines();
        assert!(
            !lines
                .iter()
                .any(|line| line.starts_with("IdentifierAllocationRebuilt")),
            "{lines:?}"
        );
        let allocation = store.identifier_allocation().expect("allocation");
        assert_eq!(
            (
                allocation.next_deployment_identifier,
                allocation.next_generation_identifier,
                allocation.next_event_log_position,
            ),
            (1, 1, 0)
        );
    }

    /// A set-aside row whose key does not parse leaves every namespace its
    /// family holds unrecovered.
    #[test]
    fn a_quarantined_row_with_an_unreadable_key_leaves_every_namespace_unrecovered() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        {
            let store = Store::open(&path).expect("open store");
            store
                .database
                .assert(Assertion::new(
                    store.directory.deployment_records,
                    record_holding(41, 73),
                ))
                .expect("retain the record");
        }
        spoil_row(&path, DeploymentRecord::TABLE, "41");
        remove_allocator_row(&path);
        // The key as a quarantined row keeps it, replaced by one outside the
        // family's key format.
        let mut high_water = IdentifierHighWater::default();
        let row = quarantine::QuarantinedRow {
            table: DeploymentRecord::TABLE.to_string(),
            key: "not-an-identifier".to_string(),
            quarantine_number: 1,
            archive: Vec::new(),
            decode_error: String::new(),
        };
        row.hold(&mut high_water).expect("hold");
        let rebuild = high_water
            .into_rebuild()
            .expect("rebuild")
            .expect("something held or unrecovered");
        assert_eq!(
            rebuild.unrecovered_rows,
            vec![identifier_holding::UnrecoveredRow {
                table: "deployment-record".to_string(),
                key: "not-an-identifier".to_string(),
                namespaces: vec![
                    IdentifierNamespace::Deployment,
                    IdentifierNamespace::Generation
                ],
            }]
        );
    }

    fn receipt_naming(
        family: ingress::EmbeddedFamily,
        key: &str,
    ) -> hardware_upgrade::LibraryReceipt {
        hardware_upgrade::LibraryReceipt {
            receipt: ingress::HardwareReceipt {
                hardware_row_identity: ingress::HardwareRowIdentity {
                    embedded_family: family,
                    stored_key: ingress::StoredKey(key.to_string()),
                    archive_sha256: ingress::ArchiveSha256("0".repeat(64)),
                },
                hardware_library_name: ingress::HardwareLibraryName("library".to_string()),
                library_sha256: ingress::LibrarySha256("1".repeat(64)),
            },
            library_source: b"library".to_vec(),
        }
    }

    /// Re-audit gy6o: a hardware receipt that names a deploy job holds that
    /// deployment identifier when its job is gone, so it is not issued again.
    #[test]
    fn a_rebuilt_allocator_stays_above_a_hardware_receipts_deployment() {
        let (store, _directory) = cold_open_holding(|store| {
            let mut job = admission_job();
            job.deployment_identifier = ordinary::DeploymentIdentifier::new(700);
            store
                .database
                .assert(Assertion::new(store.directory.deploy_jobs, job))
                .expect("retain the ordinary job");
            let mut retracted = admission_job();
            retracted.deployment_identifier = ordinary::DeploymentIdentifier::new(701);
            store
                .database
                .assert(Assertion::new(
                    store.directory.deploy_jobs,
                    retracted.clone(),
                ))
                .expect("write the interpreted job");
            store
                .database
                .retract(Retraction::new(
                    store.directory.deploy_jobs,
                    RecordKey::new("701"),
                ))
                .expect("retract the interpreted job");
            store
                .database
                .assert(Assertion::new(
                    store.directory.hardware_library_receipts,
                    receipt_naming(ingress::EmbeddedFamily::DeployJob, "701"),
                ))
                .expect("retain the receipt");
        });
        assert_eq!(
            store
                .identifier_allocation()
                .expect("allocation")
                .next_deployment_identifier,
            702
        );
        let fresh = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("a fresh admission");
        assert_eq!(*fresh.deployment_identifier.payload(), 702);
    }

    /// A configuration receipt holds no identifier and leaves nothing
    /// unrecovered, though its stored key is numeric, as a deploy-job parse
    /// applied without regard to the family would read it.
    #[test]
    fn a_configuration_hardware_receipt_holds_nothing() {
        let mut high_water = IdentifierHighWater::default();
        receipt_naming(ingress::EmbeddedFamily::NexusConfiguration, "900")
            .hold(&mut high_water)
            .expect("hold");
        assert_eq!(high_water, IdentifierHighWater::default());
        let (store, _directory) = cold_open_holding(|store| {
            store
                .database
                .assert(Assertion::new(
                    store.directory.hardware_library_receipts,
                    receipt_naming(ingress::EmbeddedFamily::NexusConfiguration, "900"),
                ))
                .expect("retain the configuration receipt");
        });
        assert_allocation(&store, 1, 1, 0);
    }

    /// Re-audit gy6o, second: a hardware receipt whose bytes no schema reads
    /// is set aside at open, and the deployment its source key names is still
    /// held, so the cold open succeeds and does not issue it again.
    #[test]
    fn an_undecodable_hardware_receipt_is_set_aside_and_its_key_held() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        {
            let store = Store::open(&path).expect("open store");
            let mut job = admission_job();
            job.deployment_identifier = ordinary::DeploymentIdentifier::new(700);
            store
                .database
                .assert(Assertion::new(store.directory.deploy_jobs, job))
                .expect("retain the ordinary job");
        }
        spoil_row(
            &path,
            hardware_upgrade::LibraryReceipt::TABLE,
            "deploy-job/701",
        );
        remove_allocator_row(&path);
        use quarantine::OpenedStore as _;
        let store = Store::open(&path).expect("a cold open with an unreadable receipt");
        assert!(
            store.opening().quarantined_rows.iter().any(|row| {
                row.table == hardware_upgrade::LibraryReceipt::TABLE && row.key == "deploy-job/701"
            }),
            "{:?}",
            store.opening().quarantined_rows
        );
        assert!(
            store
                .records::<hardware_upgrade::LibraryReceipt>()
                .expect("receipts")
                .is_empty(),
            "the receipt table no longer holds the row"
        );
        assert_eq!(
            store
                .identifier_allocation()
                .expect("allocation")
                .next_deployment_identifier,
            702
        );
        let fresh = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("a fresh admission");
        assert_eq!(*fresh.deployment_identifier.payload(), 702);
    }

    /// Re-audit gy6o, third: a readable set-aside row stored under
    /// `hardware-library-receipt/deploy-job/701/1`, whose value names another
    /// row, takes that key. An undecodable receipt at `deploy-job/701` is set
    /// aside under the next free number, so the open is not refused.
    #[test]
    fn a_set_aside_row_is_numbered_by_the_keys_already_taken() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        drop(Store::open(&path).expect("open store"));
        let taken = "hardware-library-receipt/deploy-job/701/1";
        {
            let definition =
                redb::TableDefinition::<String, &[u8]>::new(quarantine::QuarantinedRow::TABLE);
            let row = quarantine::QuarantinedRow {
                table: DeploymentRecord::TABLE.to_string(),
                key: "1".to_string(),
                quarantine_number: 1,
                archive: Vec::new(),
                decode_error: String::new(),
            };
            let archive =
                rkyv::to_bytes::<rkyv::rancor::Error>(&row).expect("archive the set-aside row");
            let database = redb::Database::open(&path).expect("open redb");
            let transaction = database.begin_write().expect("begin write");
            {
                let mut rows = transaction.open_table(definition).expect("table");
                rows.insert(taken.to_string(), &archive.as_slice())
                    .expect("write the row under the receipt's key");
            }
            transaction.commit().expect("commit");
        }
        spoil_row(
            &path,
            hardware_upgrade::LibraryReceipt::TABLE,
            "deploy-job/701",
        );
        use quarantine::{OpenedStore as _, RowQuarantine as _};
        let store = Store::open(&path).expect("an open whose receipt key is taken");
        assert!(
            store.opening().quarantined_rows.iter().any(|row| {
                row.table == hardware_upgrade::LibraryReceipt::TABLE
                    && row.key == "deploy-job/701"
                    && row.quarantine_number == 2
            }),
            "{:?}",
            store.opening().quarantined_rows
        );
        let physical: Vec<String> = store
            .stored_archives(quarantine::QuarantinedRow::TABLE)
            .expect("set-aside rows")
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert!(physical.contains(&taken.to_string()), "{physical:?}");
        assert!(
            physical.contains(&"hardware-library-receipt/deploy-job/701/2".to_string()),
            "{physical:?}"
        );
        assert!(
            store
                .quarantined_rows()
                .expect("set-aside rows")
                .iter()
                .any(|row| row.table == DeploymentRecord::TABLE
                    && row.key == "1"
                    && row.quarantine_number == 1),
            "the earlier row stays"
        );
    }

    /// Re-audit gy6o, fourth: a set-aside row takes the smallest number its
    /// source has free. A row stored under the receipt's key with the largest
    /// number and a row whose value takes number 1 leave 2, where one past the
    /// largest number would overflow and refuse the open.
    #[test]
    fn a_set_aside_row_takes_the_smallest_free_number() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        drop(Store::open(&path).expect("open store"));
        let largest = format!("hardware-library-receipt/deploy-job/701/{}", u64::MAX);
        {
            let definition =
                redb::TableDefinition::<String, &[u8]>::new(quarantine::QuarantinedRow::TABLE);
            let elsewhere = quarantine::QuarantinedRow {
                table: DeploymentRecord::TABLE.to_string(),
                key: "1".to_string(),
                quarantine_number: 1,
                archive: Vec::new(),
                decode_error: String::new(),
            };
            let numbered_one = quarantine::QuarantinedRow {
                table: hardware_upgrade::LibraryReceipt::TABLE.to_string(),
                key: "deploy-job/701".to_string(),
                quarantine_number: 1,
                archive: Vec::new(),
                decode_error: String::new(),
            };
            let database = redb::Database::open(&path).expect("open redb");
            let transaction = database.begin_write().expect("begin write");
            {
                let mut rows = transaction.open_table(definition).expect("table");
                for (physical_key, row) in [
                    (largest.clone(), elsewhere),
                    ("deployment-record/1/1".to_string(), numbered_one),
                ] {
                    let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&row)
                        .expect("archive the set-aside row");
                    rows.insert(physical_key, &archive.as_slice())
                        .expect("write the set-aside row");
                }
            }
            transaction.commit().expect("commit");
        }
        spoil_row(
            &path,
            hardware_upgrade::LibraryReceipt::TABLE,
            "deploy-job/701",
        );
        use quarantine::{OpenedStore as _, RowQuarantine as _};
        let store = Store::open(&path).expect("an open whose receipt numbers are taken");
        assert!(
            store.opening().quarantined_rows.iter().any(|row| {
                row.table == hardware_upgrade::LibraryReceipt::TABLE
                    && row.key == "deploy-job/701"
                    && row.quarantine_number == 2
            }),
            "{:?}",
            store.opening().quarantined_rows
        );
        let physical: Vec<String> = store
            .stored_archives(quarantine::QuarantinedRow::TABLE)
            .expect("set-aside rows")
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert!(physical.contains(&largest), "{physical:?}");
        assert!(
            physical.contains(&"hardware-library-receipt/deploy-job/701/2".to_string()),
            "{physical:?}"
        );
    }

    /// Re-audit gy6o, second: a set-aside row's physical key
    /// `{table}/{key}/{number}` holds its source identifiers apart from its
    /// value, which here names another row.
    #[test]
    fn a_set_aside_rows_physical_key_holds_its_source_identifiers() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        drop(Store::open(&path).expect("open store"));
        {
            let definition =
                redb::TableDefinition::<String, &[u8]>::new(quarantine::QuarantinedRow::TABLE);
            let row = quarantine::QuarantinedRow {
                table: DeploymentRecord::TABLE.to_string(),
                key: "1".to_string(),
                quarantine_number: 1,
                archive: Vec::new(),
                decode_error: String::new(),
            };
            let archive =
                rkyv::to_bytes::<rkyv::rancor::Error>(&row).expect("archive the set-aside row");
            let database = redb::Database::open(&path).expect("open redb");
            let transaction = database.begin_write().expect("begin write");
            {
                let mut rows = transaction.open_table(definition).expect("table");
                rows.insert("deployment-record/2/1".to_string(), &archive.as_slice())
                    .expect("write the row under another key");
            }
            transaction.commit().expect("commit");
        }
        remove_allocator_row(&path);
        use quarantine::{OpenedStore as _, OpeningReport as _};
        let store = Store::open(&path).expect("cold open");
        assert_allocation(&store, 3, 1, 0);
        let lines = store.opening().report_lines();
        assert!(
            lines.contains(
                &"IdentifierKeyDisagrees.{ quarantined-row deployment-record/2/1 deployment-record/1/1 }"
                    .to_string()
            ),
            "{lines:?}"
        );
        assert!(
            lines.contains(
                &"IdentifierMaximumUnknown.{ deployment-record 1 [generation] }".to_string()
            ),
            "{lines:?}"
        );
    }

    /// Re-audit gy6o: a row stored under `deployment-record/2` whose value
    /// names deployment 1 holds both, and the open reports the disagreement.
    #[test]
    fn a_row_whose_physical_key_disagrees_with_its_value_holds_both() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        drop(Store::open(&path).expect("open store"));
        {
            let definition = redb::TableDefinition::<String, &[u8]>::new(DeploymentRecord::TABLE);
            let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&record_holding(1, 76))
                .expect("archive the record");
            let database = redb::Database::open(&path).expect("open redb");
            let transaction = database.begin_write().expect("begin write");
            {
                let mut rows = transaction.open_table(definition).expect("table");
                rows.insert("2".to_string(), &archive.as_slice())
                    .expect("write the row under another key");
            }
            transaction.commit().expect("commit");
        }
        remove_allocator_row(&path);
        use quarantine::{OpenedStore as _, OpeningReport as _};
        let store = Store::open(&path).expect("cold open");
        assert_allocation(&store, 3, 77, 0);
        let lines = store.opening().report_lines();
        assert!(
            lines.contains(&"IdentifierKeyDisagrees.{ deployment-record 2 1 }".to_string()),
            "{lines:?}"
        );
        let first = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("first fresh admission");
        let second = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("second fresh admission");
        assert_eq!(*first.deployment_identifier.payload(), 3);
        assert_eq!(*second.deployment_identifier.payload(), 4);
    }

    /// The parse of a family's key gives back the identifiers the key encodes.
    #[test]
    fn every_family_key_parses_back_to_the_identifiers_it_encodes() {
        fn key_of(row: &impl EngineRecord) -> String {
            row.record_key().to_owned_string()
        }
        let deployment = |value: u64| KeyIdentifiers {
            deployment: Some(ordinary::DeploymentIdentifier::new(value)),
            ..KeyIdentifiers::default()
        };
        let generation = |value: u64| KeyIdentifiers {
            generation: Some(ordinary::GenerationIdentifier::new(value)),
            ..KeyIdentifiers::default()
        };
        let position = |value: u64| KeyIdentifiers {
            position: Some(ordinary::EventLogPosition::new(value)),
            ..KeyIdentifiers::default()
        };

        let (live, root) = host_rows(&record_holding(50, 60), &store_path('f', "toplevel"));
        assert_eq!(
            LiveGeneration::identifiers_in_key(&key_of(&live)),
            Some(generation(60))
        );
        assert_eq!(
            GcRoot::identifiers_in_key(&key_of(&root)),
            Some(generation(60))
        );
        let entry = EventLogEntry {
            event_log_position: ordinary::EventLogPosition::new(70),
            logged_event: ordinary::LoggedEvent::Deployment(phase_event(50, 60, 70)),
        };
        assert_eq!(
            EventLogEntry::identifiers_in_key(&key_of(&entry)),
            Some(position(70))
        );
        assert_eq!(
            ContainerLifecycleRecord::identifiers_in_key(&key_of(&container_holding(70))),
            Some(position(70))
        );
        let mut job = admission_job();
        job.deployment_identifier = ordinary::DeploymentIdentifier::new(50);
        assert_eq!(
            DeployJob::identifiers_in_key(&key_of(&job)),
            Some(deployment(50))
        );
        assert_eq!(
            DeploymentRecord::identifiers_in_key(&key_of(&record_holding(50, 60))),
            Some(deployment(50))
        );
        assert_eq!(
            DeploymentOutboxRecord::identifiers_in_key(&key_of(&outbox_holding(50, 60, 70))),
            Some(deployment(50))
        );
        assert_eq!(
            PendingTransitionIntent::identifiers_in_key(&key_of(&intent_holding(
                50,
                60,
                70,
                TransitionIntentState::Pending
            ))),
            Some(deployment(50))
        );
        assert_eq!(
            ordinary::UserEnvironmentRetirementJob::identifiers_in_key(&key_of(
                &retirement_holding(50, 60)
            )),
            Some(deployment(50))
        );
        assert_eq!(
            DeploymentHomesRecord::identifiers_in_key(&key_of(&homes_holding(50, None))),
            Some(deployment(50))
        );

        // A key outside a family's format parses to nothing.
        for malformed in ["", "x", "-1", "007", "1:2", "1 "] {
            assert_eq!(DeploymentRecord::identifiers_in_key(malformed), None);
        }
        assert_eq!(DeploymentOutboxRecord::identifiers_in_key("50:5"), None);
        assert_eq!(DeploymentOutboxRecord::identifiers_in_key("50:5:5:5"), None);
        assert_eq!(PendingTransitionIntent::identifiers_in_key("50"), None);
        assert_eq!(PendingTransitionIntent::identifiers_in_key("50:3:3"), None);
        assert_eq!(
            DeploymentHomesRecord::identifiers_in_key("18446744073709551615"),
            None
        );
    }
}
