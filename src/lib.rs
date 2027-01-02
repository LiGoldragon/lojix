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
use crate::inspected_text::{NixStorePath, StoreItemShape};
use crate::legacy_store::LegacyStoreConverting as _;
use crate::quarantine::{OpeningReport as _, RowQuarantine as _};
use crate::raw_history::{RawHistoryPolicy as _, RawHistoryRetention};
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
/// Target tool paths as the host running a command
/// has them, each absent until the owner sets it.
pub type TargetTools = meta_signal_lojix::TargetTools;
/// One target tool's path, as the owner sets it.
pub type TargetToolSetting = meta_signal_lojix::TargetToolSetting;

mod activation_recovery;
mod activation_transport;
pub mod adapters;
#[cfg(feature = "tools")]
pub mod bootstrap;
pub mod client;
pub mod daemon;
mod deployment_archive;
pub mod deployment_watch;
pub mod exchange;
mod horizon_architecture;
pub mod horizon_upgrade;
pub mod ingress;
mod inspected_text;
#[cfg(feature = "tools")]
pub mod inspection;
pub mod legacy_store;
mod live_reconciliation;
pub mod quarantine;
mod raw_history;
mod store_trial;
use store_trial::{StoreTrial, TrialOpening as _};
#[cfg(feature = "tools")]
pub mod reconstruction;
pub mod runtime_flow;
pub mod runtime_model;
pub mod schema_runtime;
mod systemd_boot;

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

#[cfg(feature = "datom")]
pub struct Ingress;

/// A value with exactly one text form it is known by — the name that appears
/// in a durable record, a generated attribute, or an operator's terminal.
pub trait Named {
    fn as_str(&self) -> &str;
}

/// Capability to create the bounded budget for one public Datom ingress.
#[cfg(feature = "datom")]
pub trait Budgeted {
    fn budget() -> datom_codec::Budget;
}

#[cfg(feature = "datom")]
impl Budgeted for Ingress {
    fn budget() -> datom_codec::Budget {
        let limit: usize = include_str!("../data/datom-reader-budget")
            .trim_ascii_end()
            .parse()
            .expect("numeric Datom reader budget");
        let remaining = i64::try_from(limit).expect("bounded Datom reader budget");
        datom_codec::Budget {
            remaining,
            reader: protos::ReaderBudget::try_from(limit).expect("bounded reader budget"),
            depth: 0,
            maximum_depth: remaining,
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
    const SCHEMA_HASH: [u8; 32] = [32; 32];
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
    const SCHEMA_HASH: [u8; 32] = [33; 32];
    const ROLE: &'static str = "nexus configuration row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.nexus_configuration
    }
}

impl LojixRecord for TargetToolsRecord {
    const TABLE: &'static str = "target-tools";
    const FAMILY: &'static str = "TargetToolsFamily";
    const SCHEMA_HASH: [u8; 32] = [15; 32];
    const ROLE: &'static str = "target tools row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.target_tools
    }
}

impl LojixRecord for HostToolsRecord {
    const TABLE: &'static str = "host-tools";
    const FAMILY: &'static str = "HostToolsFamily";
    const SCHEMA_HASH: [u8; 32] = [34; 32];
    const ROLE: &'static str = "host tools row";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.host_tools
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

    #[error(transparent)]
    Exchange(#[from] nexus_exchange::ExchangeError),

    #[error("expected exactly one argument")]
    ExpectedSingleArgument,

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

    #[error("frame progress deadline must be positive, got {0} milliseconds")]
    InvalidFrameProgressDeadline(i64),

    #[error("signal request was rejected before execution")]
    SignalRequestRejected,

    #[error("memory database engine error: {0}")]
    Database(#[from] matrix_engine::Error),

    #[error("{0}")]
    InterpretationRequired(horizon_upgrade::InterpretationRequired),
    #[error("Horizon family upgrade failed: {0:?}")]
    HorizonFamilyUpgrade(matrix_engine::StorageFailure),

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
    pub horizon_definition: Option<horizon_lib_027::HorizonDefinition>,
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

/// The built-in store name. Its suffix lets Matrix carry a sibling
/// legacy Memory without replacing the old file.
const STORE_FILE_NAME: &str = include_str!("../data/store-file-name").trim_ascii_end();

/// Optional directories supplied by the process launcher. Startup does not
/// consult the environment for them.
#[derive(Default)]
pub struct StartupDirectoryBases {
    pub runtime: Option<PathBuf>,
    pub state: Option<PathBuf>,
}

pub struct StartupDirectories {
    runtime: PathBuf,
    state: PathBuf,
}

impl TryFrom<ingress::NexusDirectories> for StartupDirectories {
    type Error = Error;

    fn try_from(directories: ingress::NexusDirectories) -> Result<Self> {
        let runtime = PathBuf::from(directories.runtime_directory.0);
        let state = PathBuf::from(directories.state_directory.0);
        if !runtime.is_absolute() || !state.is_absolute() {
            return Err(Error::InvalidNexusConfiguration(
                "launch directories must be absolute".into(),
            ));
        }
        Ok(Self { runtime, state })
    }
}

impl From<StartupDirectoryBases> for StartupDirectories {
    fn from(bases: StartupDirectoryBases) -> Self {
        let subdirectory = include_str!("../data/startup-subdirectory").trim_ascii_end();
        let directory = |base: Option<PathBuf>, default: &str| {
            base.unwrap_or_else(|| PathBuf::from(default.trim_ascii_end()))
                .join(subdirectory)
        };
        Self {
            runtime: directory(bases.runtime, include_str!("../data/startup-runtime-base")),
            state: directory(bases.state, include_str!("../data/startup-state-base")),
        }
    }
}

/// Capability supplied by Lojix's generated Nexus configuration.
pub trait LojixNexusConfigurable {
    fn built_in() -> Self
    where
        Self: Sized,
    {
        Self::built_in_for(&StartupDirectoryBases::default().into())
    }

    fn built_in_for(directories: &StartupDirectories) -> Self;
    fn discover_default_store_path(state: PathBuf) -> Result<PathBuf>;
    fn discover_store_path(&self) -> Result<PathBuf>;
    fn validate(&self) -> Result<()>;
}

impl LojixNexusConfigurable for NexusConfiguration {
    fn built_in_for(directories: &StartupDirectories) -> Self {
        let runtime = &directories.runtime;
        let state = &directories.state;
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

    fn discover_default_store_path(state: PathBuf) -> Result<PathBuf> {
        let directories = StartupDirectories {
            state,
            ..StartupDirectoryBases::default().into()
        };
        Self::built_in_for(&directories).discover_store_path()
    }

    fn discover_store_path(&self) -> Result<PathBuf> {
        let state = Path::new(&self.state_directory_path.0);
        let current = state.join(STORE_FILE_NAME);
        let upgradable =
            LegacyStore::beside(&current).is_some_and(|memory_store| memory_store.path().exists());
        let legacy = state.join("lojix.sema");
        if !current.exists() && !upgradable && legacy.exists() {
            let conversion = legacy_store::LegacyStoreConversion {
                legacy,
                current: current.clone(),
                default_configuration: self.clone(),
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
    raw_history_retention: RawHistoryRetention,
    raw_history_ready: bool,
    /// Serializes the settlement of a retained same-host activation across
    /// the observer and the start that read the same ended unit. It is
    /// held across awaits, which the synchronous write gate must not be.
    settlement_gate: tokio::sync::Mutex<()>,
    /// Counts the retractions of deploy-job rows, of every kind: a terminal
    /// acknowledgement, an Archive, any other. An observer registers a
    /// receiver before it reads its job and waits on it, so a retraction
    /// between its read and its wait is not missed. Memory only.
    deploy_job_retractions: tokio::sync::watch::Sender<u64>,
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
    /// The test constructor owns a private directory for the lifetime of the store.
    pub(crate) temporary_directory: Option<tempfile::TempDir>,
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
    host_tools: TableReference<HostToolsRecord>,
    quarantined_rows: TableReference<quarantine::QuarantinedRow>,
    uncarried_archives: TableReference<horizon_upgrade::UncarriedArchive>,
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
            host_tools: HostToolsRecord::register(database, path)?,
            quarantined_rows: quarantine::QuarantinedRow::register(database, path)?,
            uncarried_archives: horizon_upgrade::UncarriedArchive::register(database, path)?,
        })
    }
}

/// The complete desired-configuration archive, including the authority bit.
/// Offline interpreters supply this type, never the configuration alone.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
pub struct NexusConfigurationRecord {
    pub state: NexusConfigurationState,
}

/// The existing Matrix row is not the owner wire record. Keep the former
/// first optional string in its original position; it never selects a tool.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
struct TargetToolsRecord {
    tools: StoredTargetToolSelection,
}

#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq)]
struct StoredTargetToolSelection {
    former_loginctl_path: Option<String>,
    systemd_run_path_option: Option<meta_signal_lojix::SystemdRunPath>,
    bash_path_option: Option<meta_signal_lojix::BashPath>,
}

/// A separate optional row keeps the original two-tool archive byte-for-byte.
/// A 0.33.3 store has no selection here; its first explicit write creates one.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, Default, PartialEq)]
struct HostToolsRecord {
    systemctl_path_option: Option<meta_signal_lojix::SystemctlPath>,
    runuser_path_option: Option<meta_signal_lojix::RunuserPath>,
    nix_env_path_option: Option<meta_signal_lojix::NixEnvPath>,
}

impl EngineRecord for HostToolsRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new("configured")
    }
}

impl From<TargetTools> for TargetToolsRecord {
    fn from(tools: TargetTools) -> Self {
        Self {
            tools: StoredTargetToolSelection {
                former_loginctl_path: None,
                systemd_run_path_option: tools.systemd_run_path_option,
                bash_path_option: tools.bash_path_option,
            },
        }
    }
}

impl From<&TargetToolsRecord> for TargetTools {
    fn from(record: &TargetToolsRecord) -> Self {
        Self {
            systemd_run_path_option: record.tools.systemd_run_path_option.clone(),
            bash_path_option: record.tools.bash_path_option.clone(),
            ..Self::from(TargetToolsUnset)
        }
    }
}

/// Nothing is inferred for a fresh or unselected store.
struct TargetToolsUnset;

impl From<TargetToolsUnset> for TargetTools {
    fn from(_: TargetToolsUnset) -> Self {
        Self {
            systemd_run_path_option: None,
            bash_path_option: None,
            systemctl_path_option: None,
            runuser_path_option: None,
            nix_env_path_option: None,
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
            HostToolsRecord::TABLE => row.apply(self.host_tools),
            quarantine::QuarantinedRow::TABLE => row.apply(self.quarantined_rows),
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

    /// While the write gate is held, make room for the next raw commit.
    fn reserve_raw_history(&self) -> Result<()>;

    /// Bind a row read under the write gate without acquiring the gate again.
    fn bind_transition_intent_under_gate(
        &self,
        intent: PendingTransitionIntent,
    ) -> Result<PendingTransitionIntent>;

    /// The gate a retained activation's settlement holds from its terminal
    /// check through its commit.
    fn settlement_gate(&self) -> &tokio::sync::Mutex<()>;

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

    fn open_with_startup(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
        startup: &ingress::StoreStartup,
    ) -> Result<Self>
    where
        Self: Sized;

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
    /// records that can issue identities.
    fn ensure_identifier_allocation(&self) -> Result<()>;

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

    /// Finish the deployment's terminal transition when one is bound and not
    /// acknowledged, whatever phase its job has reached: binding the terminal
    /// moves the job out of Activating, and only the acknowledgement retracts
    /// it. True when one was finished. Store work only.
    fn finish_unacknowledged_terminal(&self, deployment_identifier: u64) -> Result<bool>;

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
    /// recheck and remove that profile. Every deploy job that holds the node
    /// refuses the retirement; nothing is read but the store.
    fn allocate_user_environment_retirement(
        &self,
        deployment_request_identity: DeploymentRequestIdentity,
        job: UserEnvironmentRetirementJob,
    ) -> Result<DeploymentRecord>;

    /// A receiver of the store's deploy-job retractions. Its value counts
    /// them; a receiver that has marked the value seen is woken by the next
    /// retraction, whatever job it is of. Mark the value seen before reading
    /// the job, then wait.
    fn deploy_job_retractions(&self) -> tokio::sync::watch::Receiver<u64>;

    /// What holds a node: its deploy jobs whose deployment record holds no
    /// terminal. This is the one rule; an activating admission counts the
    /// activating jobs among them, a Home retirement counts every one. A job
    /// whose record is missing holds. The read is not gated; the admissions
    /// that count it hold the write gate.
    fn deploy_jobs_holding_node(
        &self,
        cluster_name: &runtime_model::ClusterName,
        node_name: &runtime_model::NodeName,
    ) -> Result<Vec<DeployJob>>;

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

    /// Record the live generation and its GC root as one durable commit, as
    /// its witness knew the activation end. A `Seen` Current takes its slot and
    /// demotes every other Current of its cluster, node and deployment
    /// environment, whatever their generation. A `Found` generation older than
    /// a Current of its cluster, node and deployment environment is recorded
    /// Recent, its GC root too, and demotes nothing; any other `Found`
    /// generation becomes Current and the older Currents are demoted. A
    /// generation whose activation puts it on the profile, and that is not
    /// outranked, also demotes every other BootPending of its cluster, node
    /// and deployment environment: the profile holds one closure, and a
    /// BootPending is the closure on the profile not yet running. The check
    /// and the commit are made under one write gate.
    fn record_activation(
        &self,
        generation: LiveGeneration,
        root: GcRoot,
        witness: ActivationWitness,
    ) -> Result<matrix_engine::CommitSequence>;

    /// Record a live activation's generation Current as its node was read to
    /// run it, with its GC root when it is not yet recorded, demoting the
    /// other Currents of its environment, and the BootPendings staged before
    /// it when `next_boot` is the closure. Under the same write gate it is
    /// refused when the deployment's generation is recorded otherwise than as
    /// the Current of the closure, when a later deployment of the node
    /// activates, or when a job holds the node. The deployment record is not
    /// written.
    fn record_reconciliation(
        &self,
        generation: LiveGeneration,
        root: GcRoot,
        next_boot: NextBoot,
    ) -> Result<ReconciliationCommit>;

    /// Append one GC-root, keyed by its generation identifier (decision 4).
    fn append_gc_root(&self, root: GcRoot) -> Result<()>;

    /// Overwrite one GC-root in place (a slot/label change), keyed by its
    /// generation identifier.
    fn mutate_gc_root(&self, root: GcRoot) -> Result<GenerationMutationOutcome>;

    /// Drop one GC-root by its generation identifier.
    fn retract_gc_root(&self, generation_identifier: u64) -> Result<GenerationMutationOutcome>;
}

/// How the end of an activation was known to the daemon that records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationWitness {
    /// This daemon saw the activation end: its pipeline ran it, or an
    /// observer followed its unit and read its end. The order of the ends is
    /// the order they were seen in.
    Seen,
    /// The daemon's start found the end already there. Generation order
    /// stands in for the order of the ends: an older generation never
    /// replaces a newer Current. What the end left on the profile and the
    /// boot loader is not known, so no BootPending is ended by it.
    Found,
    /// An owner's reconciliation read the node now: it runs the closure from
    /// its profile. What its boot loader starts next says whether the
    /// generations waiting on the profile are still waiting.
    Read(NextBoot),
}

/// What a read node's boot loader starts next, as it bears on the closure it
/// was read to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextBoot {
    /// The selected boot entry starts the closure.
    TheClosure,
    /// It starts something else, or could not be read.
    Unconfirmed,
}

/// A generation as the live-set commit takes it: new to the store with its
/// GC root, or already recorded, when only its demotions are committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveGenerationEntry {
    Fresh(LiveGeneration, GcRoot),
    Recorded(LiveGeneration),
}

/// What the write gate found when a reconciliation came to commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconciliationCommit {
    /// The generation is recorded Current; these generations left Current or
    /// BootPending for Recent.
    Recorded(LiveGenerationReceipt),
    /// The deployment's generation is recorded, but not as the Current
    /// generation of the closure.
    GenerationRecorded,
    /// A job holds the node.
    DeploymentInFlight,
    /// A later deployment of the node activates, admitted before the read or
    /// during it, so the read no longer says what the deployment left.
    DeploymentSuperseded,
}

/// The sequence and demotions of one generation write. For an unchanged
/// reconciliation the sequence is the one read under the same write gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveGenerationReceipt {
    pub commit_sequence: matrix_engine::CommitSequence,
    pub demoted: Vec<u64>,
}

/// Whether a later deployment of a node may have changed what an earlier one
/// left on it.
pub(crate) trait DeploymentSuperseding {
    /// A deployment of the same cluster and node, newer than `deployment`,
    /// whose action activates.
    fn supersedes(
        &self,
        cluster: &runtime_model::ClusterName,
        node: &runtime_model::NodeName,
        deployment: u64,
    ) -> bool;
}

impl DeploymentSuperseding for DeploymentRecord {
    fn supersedes(
        &self,
        cluster: &runtime_model::ClusterName,
        node: &runtime_model::NodeName,
        deployment: u64,
    ) -> bool {
        let identity = &self.deployment_request_identity;
        identity.cluster_name == *cluster
            && identity.node_name == *node
            && *self.deployment_identifier.payload() > deployment
            && identity.requested_deployment_action.activates()
    }
}

/// Whether an activation effect leaves its closure on the profile of its
/// environment: the system profile of a host, the Home profile of a user.
trait ProfileOccupying {
    fn occupies_profile(&self) -> bool;
}

impl ProfileOccupying for crate::runtime_model::ActivationEffect {
    fn occupies_profile(&self) -> bool {
        use crate::runtime_model::ActivationEffect as Effect;
        match self {
            Effect::LiveActivation
            | Effect::BootProfile
            | Effect::BootOnceProfile
            | Effect::ProfileOnly => true,
            Effect::TestActivation | Effect::UserEnvironmentRetirement => false,
        }
    }
}

/// The one commit of a live generation and its GC root, with the demotions it
/// carries. Called with the write gate held.
trait LiveGenerationCommitting {
    fn commit_live_generation(
        &self,
        entry: LiveGenerationEntry,
        witness: ActivationWitness,
    ) -> Result<LiveGenerationReceipt>;
}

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
        let gate = self
            .write_gate
            .lock()
            .map_err(|_| Error::Invariant("lojix store write gate is poisoned".to_string()))?;
        if self.raw_history_ready {
            self.reserve_raw_history()?;
        }
        Ok(gate)
    }

    fn reserve_raw_history(&self) -> Result<()> {
        let maximum = self.raw_history_retention.maximum_entries()?;
        if self.database.retained_versioned_entries()? < maximum {
            return Ok(());
        }
        // The gate excludes all new source writes until after the checkpoint.
        // Leave no unbound transition behind the new history floor.
        for intent in self.records::<PendingTransitionIntent>()? {
            if intent.optional_transition_marker.is_none() {
                self.bind_transition_intent_under_gate(intent)?;
            }
        }
        self.database.compact_versioned_history(
            VersionedHistoryRetention::new(maximum - 1),
            VersionedHistoryAcknowledgement::LocalCheckpoint,
        )?;
        Ok(())
    }

    fn bind_transition_intent_under_gate(
        &self,
        mut intent: PendingTransitionIntent,
    ) -> Result<PendingTransitionIntent> {
        if intent.optional_transition_marker.is_some() {
            return Ok(intent);
        }
        let deployment_identifier = *intent.deployment_identifier.payload();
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

    fn settlement_gate(&self) -> &tokio::sync::Mutex<()> {
        &self.settlement_gate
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
            host_tools: self.directory.host_tools,
            quarantined_rows: self.directory.quarantined_rows,
            uncarried_archives: self.directory.uncarried_archives,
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
            EngineOpen::new(path, LOJIX_SCHEMA_VERSION)
                .with_versioning(
                    VersioningPolicy::new(VersionedStoreName::new("lojix"))
                        .with_retention(VersionedHistoryRetention::new(4_096)),
                )
                .with_caller_managed_history(),
        )
        .map_err(|source| Error::StoreStartupCompatibility {
            path: path.to_owned(),
            stage: "opening matrix-engine".to_string(),
            source: Box::new(source),
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ConfigurationSeedAuthority {
    Startup,
    LegacyArchive,
}

pub(crate) trait OpeningConfiguredStore: Sized {
    fn open_rehearsed(
        path: PathBuf,
        default_configuration: NexusConfiguration,
        startup: Option<&ingress::StoreStartup>,
    ) -> Result<Self>;

    fn open_prepared(
        path: PathBuf,
        default_configuration: NexusConfiguration,
        authority: ConfigurationSeedAuthority,
        startup: Option<&ingress::StoreStartup>,
    ) -> Result<Self>;
}

impl OpeningConfiguredStore for Store {
    fn open_rehearsed(
        path: PathBuf,
        default_configuration: NexusConfiguration,
        startup: Option<&ingress::StoreStartup>,
    ) -> Result<Self> {
        if let Some(trial) = StoreTrial::for_open(&path)? {
            trial.on_copy(default_configuration.clone(), startup, |_| Ok(()))?;
        }
        let store = Self::open_prepared(
            path,
            default_configuration,
            ConfigurationSeedAuthority::Startup,
            startup,
        )?;
        for line in store.opening.report_lines() {
            eprintln!("lojix-nexus: {line}");
        }
        Ok(store)
    }

    fn open_prepared(
        path: PathBuf,
        default_configuration: NexusConfiguration,
        authority: ConfigurationSeedAuthority,
        startup: Option<&ingress::StoreStartup>,
    ) -> Result<Self> {
        let raw_history_retention = RawHistoryRetention::from_environment()?;
        raw_history_retention.maximum_entries()?;
        let mut database = MatrixDatabase::open_lojix(&path)?;
        let suffix_upgrade = database.suffix_upgrade().cloned();
        use horizon_upgrade::UpgradingEmbeddedHorizon as _;
        horizon_upgrade::HorizonArchiveUpgrade.upgrade(
            &mut database,
            &path,
            startup.and_then(|input| input.predecessor_writer_option.as_ref()),
        )?;
        let directory = LojixDirectory::register(&mut database, &path)?;
        let mut store = Self {
            database,
            directory,
            path,
            write_gate: Mutex::new(()),
            raw_history_retention,
            raw_history_ready: false,
            settlement_gate: tokio::sync::Mutex::new(()),
            deploy_job_retractions: tokio::sync::watch::channel(0).0,
            subscription_sequence: AtomicU64::new(0),
            deployment_watchers: deployment_watch::DeploymentWatchers::default(),
            opening: quarantine::StoreOpening {
                suffix_upgrade,
                ..quarantine::StoreOpening::default()
            },
            temporary_directory: None,
        };
        // Rows the current schema does not read are set aside before anything
        // reads a family whole, so no such row can refuse the store.
        store.opening.quarantined_rows = store.quarantine_undecodable_rows()?;
        store.ensure_target_tools(startup.map(|input| &input.startup_target_tools))?;
        store.opening.configuration_rebuilt =
            store.ensure_nexus_configuration(default_configuration, authority)?;
        store.ensure_identifier_allocation()?;
        store.resume_compaction()?;
        store.validate_startup_compatibility()?;
        store.requeue_dispatched_outbox()?;
        store.reconcile_pending_transition_intents()?;
        store.reconcile_deployment_outbox()?;
        store.raw_history_ready = true;
        drop(store.lock_write()?);
        Ok(store)
    }
}

impl NexusPersistable for Store {
    fn open_with_default_configuration(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
    ) -> Result<Self> {
        Self::open_rehearsed(path.into(), default_configuration, None)
    }

    fn open_with_startup(
        path: impl Into<PathBuf>,
        default_configuration: NexusConfiguration,
        startup: &ingress::StoreStartup,
    ) -> Result<Self> {
        Self::open_rehearsed(path.into(), default_configuration, Some(startup))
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

trait InitializingNexusConfiguration {
    /// Seed an absent configuration row. Answers true when the stored row
    /// had been quarantined and was rebuilt.
    fn ensure_nexus_configuration(
        &self,
        default_configuration: NexusConfiguration,
        authority: ConfigurationSeedAuthority,
    ) -> Result<bool>;
}

impl InitializingNexusConfiguration for Store {
    fn ensure_nexus_configuration(
        &self,
        default_configuration: NexusConfiguration,
        authority: ConfigurationSeedAuthority,
    ) -> Result<bool> {
        use nexus::Configurable as _;

        match self.records::<NexusConfigurationRecord>()?.as_slice() {
            [] => {
                let configuration_quarantined = self.configuration_quarantined()?;
                if matches!(authority, ConfigurationSeedAuthority::Startup)
                    && !configuration_quarantined
                    && self.legacy_state_exists()?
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
}

/// Whether an open found a store or made one. Read once, before the open
/// seeds anything.
trait StoreFreshness {
    /// State an earlier Lojix left: any row of the families a store held
    /// before the Nexus configuration existed.
    fn legacy_state_exists(&self) -> Result<bool>;

    /// Whether a configuration row was set aside because it no longer decodes.
    fn configuration_quarantined(&self) -> Result<bool>;
}

impl StoreFreshness for Store {
    fn legacy_state_exists(&self) -> Result<bool> {
        Ok(!self.records::<LiveGeneration>()?.is_empty()
            || !self.records::<GcRoot>()?.is_empty()
            || !self.records::<EventLogEntry>()?.is_empty()
            || !self.records::<ContainerLifecycleRecord>()?.is_empty()
            || !self.deploy_jobs()?.is_empty()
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
}

/// The target tools the store keeps, read whenever an effect needs one.
pub trait TargetToolStoring {
    /// The current tool selection, not the retired archive slot.
    fn target_tools(&self) -> Result<TargetTools>;

    /// Replace one tool's path, as given. Report the selection this write
    /// committed without rereading the store.
    fn set_target_tool(
        &self,
        setting: TargetToolSetting,
    ) -> std::result::Result<TargetTools, TargetToolsFault>;
}

trait TargetToolRecordStoring {
    fn ensure_target_tools(&self, selection: Option<&ingress::StartupTargetTools>) -> Result<()>;
    fn target_tools_record(&self) -> Result<TargetToolsRecord>;
}

impl TargetToolRecordStoring for Store {
    fn ensure_target_tools(&self, selection: Option<&ingress::StartupTargetTools>) -> Result<()> {
        let requested = selection.map(|data| TargetTools {
            systemd_run_path_option: Some(meta_signal_lojix::SystemdRunPath(
                data.startup_systemd_run_path.0.clone(),
            )),
            bash_path_option: Some(meta_signal_lojix::BashPath(
                data.startup_bash_path.0.clone(),
            )),
            ..TargetTools::from(TargetToolsUnset)
        });
        match self.records::<TargetToolsRecord>()?.as_slice() {
            [current] => {
                if let Some(requested) = requested
                    && TargetTools::from(current) != requested
                {
                    let mut record = current.clone();
                    record.tools.systemd_run_path_option = requested.systemd_run_path_option;
                    record.tools.bash_path_option = requested.bash_path_option;
                    self.database
                        .mutate(Mutation::new(self.directory.target_tools, record))?;
                }
                Ok(())
            }
            [] => {
                self.database.assert(Assertion::new(
                    self.directory.target_tools,
                    TargetToolsRecord::from(
                        requested.unwrap_or_else(|| TargetTools::from(TargetToolsUnset)),
                    ),
                ))?;
                Ok(())
            }
            _ => Err(Error::StoreMaintenance(
                "target tools table contains more than one row".to_string(),
            )),
        }
    }

    fn target_tools_record(&self) -> Result<TargetToolsRecord> {
        let mut records = self.records::<TargetToolsRecord>()?;
        match records.len() {
            1 => Ok(records.remove(0)),
            0 => Err(Error::StoreMaintenance(
                "target tools row is missing after store initialization".to_string(),
            )),
            _ => Err(Error::StoreMaintenance(
                "target tools table contains more than one row".to_string(),
            )),
        }
    }
}

/// Why setting a target tool did not complete. The cause is kept for the
/// daemon's journal.
#[derive(Debug)]
pub enum TargetToolsFault {
    Unreadable(Error),
    Unwritable(Error),
}

impl TargetToolStoring for Store {
    fn target_tools(&self) -> Result<TargetTools> {
        let mut selection = TargetTools::from(&self.target_tools_record()?);
        if let Some(extra) = self.records::<HostToolsRecord>()?.pop() {
            selection.systemctl_path_option = extra.systemctl_path_option;
            selection.runuser_path_option = extra.runuser_path_option;
            selection.nix_env_path_option = extra.nix_env_path_option;
        }
        Ok(selection)
    }

    fn set_target_tool(
        &self,
        setting: TargetToolSetting,
    ) -> std::result::Result<TargetTools, TargetToolsFault> {
        let _write = self.lock_write().map_err(TargetToolsFault::Unwritable)?;
        let mut selection = self.target_tools().map_err(TargetToolsFault::Unreadable)?;
        let write = match setting {
            TargetToolSetting::SystemdRun(_) | TargetToolSetting::Bash(_) => {
                let mut record = self
                    .target_tools_record()
                    .map_err(TargetToolsFault::Unreadable)?;
                match setting {
                    TargetToolSetting::SystemdRun(path) => {
                        record.tools.systemd_run_path_option = Some(path.clone());
                        selection.systemd_run_path_option = Some(path);
                    }
                    TargetToolSetting::Bash(path) => {
                        record.tools.bash_path_option = Some(path.clone());
                        selection.bash_path_option = Some(path);
                    }
                    _ => unreachable!(),
                }
                self.database
                    .mutate(Mutation::new(self.directory.target_tools, record))
                    .map(drop)
            }
            extra => {
                let previous = self
                    .records::<HostToolsRecord>()
                    .map_err(TargetToolsFault::Unreadable)?
                    .pop();
                let mut record = previous.clone().unwrap_or_default();
                match extra {
                    TargetToolSetting::Systemctl(path) => record.systemctl_path_option = Some(path),
                    TargetToolSetting::Runuser(path) => record.runuser_path_option = Some(path),
                    TargetToolSetting::NixEnv(path) => record.nix_env_path_option = Some(path),
                    _ => unreachable!(),
                }
                selection.systemctl_path_option = record.systemctl_path_option.clone();
                selection.runuser_path_option = record.runuser_path_option.clone();
                selection.nix_env_path_option = record.nix_env_path_option.clone();
                if previous.is_some() {
                    self.database
                        .mutate(Mutation::new(self.directory.host_tools, record))
                        .map(drop)
                } else {
                    self.database
                        .assert(Assertion::new(self.directory.host_tools, record))
                        .map(drop)
                }
            }
        };
        write.map_err(|error| TargetToolsFault::Unwritable(Error::from(error)))?;
        Ok(selection)
    }
}

impl IdentifierAllocating for Store {
    fn ensure_identifier_allocation(&self) -> Result<()> {
        if !self.records::<IdentifierAllocation>()?.is_empty() {
            return self.identifier_allocation().map(|_| ());
        }

        let next_deployment_identifier = self
            .records::<LiveGeneration>()?
            .iter()
            .map(|generation| *generation.deployment_identifier.payload())
            .chain(
                self.deploy_jobs()?
                    .iter()
                    .map(|job| *job.deployment_identifier.payload()),
            )
            .max()
            .map(u64::next_identifier)
            .transpose()?
            .unwrap_or(1);
        let next_generation_identifier = self
            .records::<LiveGeneration>()?
            .iter()
            .map(|generation| *generation.generation_identifier.payload())
            .chain(
                self.deploy_jobs()?
                    .iter()
                    .map(|job| *job.generation_identifier.payload()),
            )
            .max()
            .map(u64::next_identifier)
            .transpose()?
            .unwrap_or(1);
        let next_event_log_position = self
            .records::<EventLogEntry>()?
            .iter()
            .map(|entry| *entry.event_log_position.payload())
            .max()
            .map(u64::next_identifier)
            .transpose()?
            .unwrap_or(0);
        self.database.assert(Assertion::new(
            self.directory.identifier_allocation,
            IdentifierAllocation {
                next_deployment_identifier,
                next_generation_identifier,
                next_event_log_position,
            },
        ))?;
        Ok(())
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
        let intent = self.intent_from_key(deployment_identifier, transition_ordinal)?;
        self.bind_transition_intent_under_gate(intent)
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
        let retracts_job = terminal_job_key.is_some();
        if let Some(job_key) = terminal_job_key {
            commit = commit.retract(self.directory.deploy_jobs, job_key);
        }
        // The signal follows every attempt: a commit that reports an error may
        // have been made, and a woken observer reads its job to see.
        let committed = self.database.commit_atomic(commit);
        if retracts_job {
            self.deploy_job_retractions.send_modify(|count| *count += 1);
        }
        committed?;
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
        match job {
            Some(job) => self.acknowledge_transition_intent_with_job(&intent, job),
            None => self.acknowledge_transition_intent(&intent),
        }
    }

    fn finish_unacknowledged_terminal(&self, deployment_identifier: u64) -> Result<bool> {
        let unacknowledged =
            self.records::<PendingTransitionIntent>()?
                .into_iter()
                .find(|intent| {
                    *intent.deployment_identifier.payload() == deployment_identifier
                        && intent.optional_deployment_terminal.is_some()
                        && !matches!(
                            intent.transition_intent_state,
                            TransitionIntentState::Acknowledged
                        )
                });
        match unacknowledged {
            Some(intent) => {
                self.complete_pending_transition_intent(
                    deployment_identifier,
                    *intent.transition_ordinal.payload(),
                )?;
                Ok(true)
            }
            None => Ok(false),
        }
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
        let pending_positions: std::collections::BTreeSet<_> = self
            .records::<PendingTransitionIntent>()?
            .into_iter()
            .filter(|intent| intent.transition_intent_state != TransitionIntentState::Acknowledged)
            .map(|intent| *intent.event_log_position.payload())
            .collect();
        let retired_positions: std::collections::BTreeSet<u64> = events
            .into_iter()
            .take(retired)
            .map(|entry| *entry.event_log_position.payload())
            .filter(|position| !pending_positions.contains(position))
            .collect();
        if retired_positions.is_empty() {
            return Ok(0);
        }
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
        // Retire the acknowledged delivery together with its historical row.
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
        // Public retractions are atomic; the raw replay layer checkpoints them
        // at its own safe boundary rather than trimming at every event.
        self.database.commit_atomic(group)?;
        Ok(retired_positions.len() as u64)
    }

    fn maintain_event_history(&self) -> Result<()> {
        self.compact_event_history(EventLogRetention::default())?;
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

/// Whether a requested action switches, boots into or sets the profile of its
/// target: the actions that cannot run twice at once on one node.
trait ActivationConflicting {
    fn activates(&self) -> bool;
}

impl ActivationConflicting for runtime_model::RequestedDeploymentAction {
    fn activates(&self) -> bool {
        use runtime_model::{
            HistoricalUserEnvironmentAction, HostDeployAction, RequestedDeploymentAction,
        };
        match self {
            RequestedDeploymentAction::Host(action) => matches!(
                action,
                HostDeployAction::TestActivation
                    | HostDeployAction::ScheduleBootOnce
                    | HostDeployAction::SetBootProfile
                    | HostDeployAction::ActivateNow
            ),
            RequestedDeploymentAction::HistoricalUserEnvironment(action) => matches!(
                action,
                HistoricalUserEnvironmentAction::SetProfile
                    | HistoricalUserEnvironmentAction::ActivateNow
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
            runtime_model::DeploySubmission::HistoricalUserEnvironment(environment) => {
                runtime_model::RequestedDeploymentAction::HistoricalUserEnvironment(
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
            Some(runtime_model::DeploySubmission::HistoricalUserEnvironment(environment)) => {
                Some((&environment.cluster_name, &environment.node_name))
            }
            None => None,
        };
        (self.cluster_name == *cluster_name && self.node_name == *node_name)
            || requested == Some((cluster_name, node_name))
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
        // An activation holds its node from admission until its terminal is
        // recorded: two activations of one node cannot both run, and under
        // this rule generation order is switch order. Each job is classified
        // from its own stored request. Realize and Evaluate never conflict.
        if deployment_request_identity
            .requested_deployment_action
            .activates()
            && self
                .deploy_jobs_holding_node(
                    &deployment_request_identity.cluster_name,
                    &deployment_request_identity.node_name,
                )?
                .iter()
                .any(|job| job.activates())
        {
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
            // A deploy job holds the node until its terminal is recorded,
            // whatever PID 1 says of its unit.
            let deploy_in_flight = !self
                .deploy_jobs_holding_node(&job.cluster_name, &job.node_name)?
                .is_empty();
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

    fn deploy_job_retractions(&self) -> tokio::sync::watch::Receiver<u64> {
        self.deploy_job_retractions.subscribe()
    }

    fn deploy_jobs_holding_node(
        &self,
        cluster_name: &runtime_model::ClusterName,
        node_name: &runtime_model::NodeName,
    ) -> Result<Vec<DeployJob>> {
        // A job whose deployment record holds its terminal does no activation
        // work: its terminal was bound by a commit whose acknowledgement did
        // not follow, and it holds no node.
        let terminal_jobs: std::collections::BTreeSet<u64> = self
            .records::<DeploymentRecord>()?
            .into_iter()
            .filter(|record| record.optional_deployment_terminal.is_some())
            .map(|record| *record.deployment_identifier.payload())
            .collect();
        Ok(self
            .deploy_jobs()?
            .into_iter()
            .filter(|job| {
                job.targets(cluster_name, node_name)
                    && !terminal_jobs.contains(job.deployment_identifier.payload())
            })
            .collect())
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
            // the retained deployment identity that created that generation;
            // closure equality and node-only selection would sweep another
            // user's or a host deployment's root.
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
                            crate::runtime_model::RequestedDeploymentAction::HistoricalUserEnvironment(_)
                        )
                })
                .collect();
            let generation_ids: std::collections::BTreeSet<_> = matching_deployments
                .iter()
                .map(|candidate| *candidate.generation_identifier.payload())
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
        self.database.commit_atomic(
            self.database
                .begin_atomic_commit()
                .mutate(self.directory.deployment_records, record)
                .mutate(self.directory.deploy_jobs, deploy_job)
                .assert(self.directory.pending_transition_intents, intent),
        )?;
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
            // The signal follows every attempt: a retraction that reports an
            // error may have been made, and a woken observer reads its job to
            // see.
            let retracted = self.database.retract(Retraction::new(
                self.directory.deploy_jobs,
                RecordKey::new(deployment_identifier.to_string()),
            ));
            self.deploy_job_retractions.send_modify(|count| *count += 1);
            retracted?;
        }
        Ok(())
    }
}

impl LiveGenerationCommitting for Store {
    fn commit_live_generation(
        &self,
        entry: LiveGenerationEntry,
        witness: ActivationWitness,
    ) -> Result<LiveGenerationReceipt> {
        use crate::runtime_model::GenerationSlot;
        let (mut generation, optional_root) = match entry {
            LiveGenerationEntry::Fresh(generation, root) => (generation, Some(root)),
            LiveGenerationEntry::Recorded(generation) => (generation, None),
        };
        let canonical = |path: &runtime_model::ClosurePath| {
            NixStorePath::from(path.payload().as_str()).is_canonical_item_root()
        };
        if !canonical(&generation.closure_path)
            || optional_root
                .as_ref()
                .is_some_and(|root| !canonical(&root.closure_path))
        {
            return Err(Error::Invariant(
                "fresh activation requires a canonical immutable store-item root".to_string(),
            ));
        }
        let allocation = self.identifier_allocation()?;
        let deployment_identifier = *generation.deployment_identifier.payload();
        let generation_identifier = *generation.generation_identifier.payload();
        let live = self.records::<LiveGeneration>()?;
        let cluster_name = generation.cluster_name.clone();
        let node_name = generation.node_name.clone();
        let deployment_environment = generation.deployment_environment.clone();
        let same_environment = |existing: &LiveGeneration, slot: GenerationSlot| {
            existing.cluster_name == cluster_name
                && existing.node_name == node_name
                && existing.deployment_environment == deployment_environment
                && existing.generation_slot == slot
                && *existing.generation_identifier.payload() != generation_identifier
        };
        let same_node_currents: Vec<u64> =
            if matches!(generation.generation_slot, GenerationSlot::Current) {
                live.iter()
                    .filter(|existing| same_environment(existing, GenerationSlot::Current))
                    .map(|existing| *existing.generation_identifier.payload())
                    .collect()
            } else {
                Vec::new()
            };
        // An end the start found is ordered by generation: an activation older
        // than a Current never replaces it, and is kept as Recent, in its GC
        // root too, with nothing demoted. An end this daemon saw takes its
        // slot.
        let outranked = matches!(witness, ActivationWitness::Found)
            && same_node_currents
                .iter()
                .any(|current| *current > generation_identifier);
        let mut optional_root = optional_root;
        let fresh = optional_root.is_some();
        if outranked {
            generation.generation_slot = GenerationSlot::Recent;
            if let Some(root) = optional_root.as_mut() {
                root.generation_slot = GenerationSlot::Recent;
            }
        }
        let mut demoted: std::collections::BTreeSet<u64> = if outranked {
            std::collections::BTreeSet::new()
        } else {
            same_node_currents.into_iter().collect()
        };
        // The profile holds one closure: once this generation is on it, and
        // the boot loader was written for it, no generation of its
        // environment staged before it is the closure waiting there. Only an
        // end that shows both ends a BootPending, and never a later one.
        let profile_and_boot_loader_shown = match witness {
            ActivationWitness::Seen | ActivationWitness::Read(NextBoot::TheClosure) => true,
            ActivationWitness::Found | ActivationWitness::Read(NextBoot::Unconfirmed) => false,
        };
        if !outranked
            && profile_and_boot_loader_shown
            && generation.activation_effect.occupies_profile()
        {
            demoted.extend(
                live.iter()
                    .filter(|existing| {
                        same_environment(existing, GenerationSlot::BootPending)
                            && *existing.generation_identifier.payload() < generation_identifier
                    })
                    .map(|existing| *existing.generation_identifier.payload()),
            );
        }
        let roots = self.records::<GcRoot>()?;
        let mut commit = self.database.begin_atomic_commit();
        if let Some(root) = optional_root {
            commit = commit
                .assert(self.directory.live_set, generation)
                .assert(self.directory.gc_roots, root)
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
                );
        }
        for mut existing in live {
            if demoted.contains(existing.generation_identifier.payload()) {
                existing.generation_slot = GenerationSlot::Recent;
                commit = commit.mutate(self.directory.live_set, existing);
            }
        }
        // A pinned root keeps its pin when its generation leaves its slot:
        // only retiring the pin releases it.
        for mut existing in roots {
            if demoted.contains(existing.generation_identifier.payload())
                && existing.generation_slot != GenerationSlot::Pinned
            {
                existing.generation_slot = GenerationSlot::Recent;
                commit = commit.mutate(self.directory.gc_roots, existing);
            }
        }
        // A recorded generation with nothing to demote writes nothing.
        let commit_sequence = if fresh || !demoted.is_empty() {
            self.database.commit_atomic(commit)?.commit_sequence()
        } else {
            matrix_engine::CommitSequence::new(self.commit_sequence()?)
        };
        Ok(LiveGenerationReceipt {
            commit_sequence,
            demoted: demoted.into_iter().collect(),
        })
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
        witness: ActivationWitness,
    ) -> Result<matrix_engine::CommitSequence> {
        let _write = self.lock_write()?;
        self.commit_live_generation(LiveGenerationEntry::Fresh(generation, root), witness)
            .map(|receipt| receipt.commit_sequence)
    }

    fn record_reconciliation(
        &self,
        generation: LiveGeneration,
        root: GcRoot,
        next_boot: NextBoot,
    ) -> Result<ReconciliationCommit> {
        use crate::runtime_model::GenerationSlot;
        let _write = self.lock_write()?;
        let live = self.records::<LiveGeneration>()?;
        let recorded: Vec<&LiveGeneration> = live
            .iter()
            .filter(|existing| {
                existing.generation_identifier == generation.generation_identifier
                    || existing.deployment_identifier == generation.deployment_identifier
            })
            .collect();
        let rooted = self
            .records::<GcRoot>()?
            .iter()
            .any(|existing| existing.generation_identifier == generation.generation_identifier);
        let entry = match recorded.as_slice() {
            [] if !rooted => LiveGenerationEntry::Fresh(generation.clone(), root),
            [existing]
                if existing.generation_identifier == generation.generation_identifier
                    && existing.generation_slot == GenerationSlot::Current
                    && existing.closure_path == generation.closure_path =>
            {
                LiveGenerationEntry::Recorded((*existing).clone())
            }
            _ => return Ok(ReconciliationCommit::GenerationRecorded),
        };
        // A deployment admitted while the node was read may have changed it,
        // and may have ended already: the read no longer says what it runs.
        let deployment = *generation.deployment_identifier.payload();
        if self.records::<DeploymentRecord>()?.iter().any(|record| {
            record.supersedes(&generation.cluster_name, &generation.node_name, deployment)
        }) {
            return Ok(ReconciliationCommit::DeploymentSuperseded);
        }
        if !self
            .deploy_jobs_holding_node(&generation.cluster_name, &generation.node_name)?
            .is_empty()
        {
            return Ok(ReconciliationCommit::DeploymentInFlight);
        }
        Ok(ReconciliationCommit::Recorded(
            self.commit_live_generation(entry, ActivationWitness::Read(next_boot))?,
        ))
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
        let migration = Self::open_prepared(
            target.to_owned(),
            desired_configuration,
            ConfigurationSeedAuthority::LegacyArchive,
            None,
        );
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

impl EngineRecord for GcRoot {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.generation_identifier.payload().to_string())
    }
}

impl EngineRecord for EventLogEntry {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.event_log_position.payload().to_string())
    }
}

impl EngineRecord for ContainerLifecycleRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.event_log_position.payload().to_string())
    }
}

impl EngineRecord for DeployJob {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

impl EngineRecord for UserEnvironmentRetirementJob {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

impl EngineRecord for DeploymentRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

impl EngineRecord for DeploymentOutboxRecord {
    fn record_key(&self) -> RecordKey {
        Store::outbox_key(&self.deployment_identifier, &self.transition_marker)
    }
}

impl EngineRecord for PendingTransitionIntent {
    fn record_key(&self) -> RecordKey {
        Store::transition_intent_key(self)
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

impl EngineRecord for NexusConfigurationRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new("desired")
    }
}

impl EngineRecord for TargetToolsRecord {
    fn record_key(&self) -> RecordKey {
        RecordKey::new("configured")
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
        UserEnvironment(ordinary::HistoricalUserEnvironmentAction),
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
            requested_deployment_action:
                ordinary::RequestedDeploymentAction::HistoricalUserEnvironment(
                    ordinary::HistoricalUserEnvironmentAction::ActivateNow,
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
                    ordinary::HistoricalUserEnvironmentAction::ActivateNow,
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
            ordinary::RequestedDeploymentAction::HistoricalUserEnvironment(
                ordinary::HistoricalUserEnvironmentAction::ActivateNow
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
            .record_activation(generation, root, ActivationWitness::Seen)
            .expect("record exact user activation and durable root");
        record
    }

    /// A host deployment admitted and completed, whose activation is not yet
    /// recorded.
    fn complete_host_deployment(store: &Store) -> ordinary::DeploymentRecord {
        let record = store
            .allocate_deployment_record(admission_identity(), admission_job())
            .expect("admit host generation");
        store
            .terminalize_deployment(
                *record.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("complete retained host record");
        record
    }

    /// The live generation and GC root a host deployment's activation records,
    /// both Current.
    fn host_activation_rows(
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
    }

    fn store_host_generation(store: &Store, closure: &str) -> ordinary::DeploymentRecord {
        let record = complete_host_deployment(store);
        let (generation, root) = host_activation_rows(&record, closure);
        store
            .record_activation(generation, root, ActivationWitness::Seen)
            .expect("record host activation and durable root");
        record
    }

    /// The slots of a generation's live row and its GC root.
    fn slots_of(
        store: &Store,
        identifier: &ordinary::GenerationIdentifier,
    ) -> (ordinary::GenerationSlot, ordinary::GenerationSlot) {
        let live = store
            .records::<LiveGeneration>()
            .expect("live rows")
            .into_iter()
            .find(|row| row.generation_identifier == *identifier)
            .expect("live row")
            .generation_slot;
        let root = store
            .records::<GcRoot>()
            .expect("roots")
            .into_iter()
            .find(|row| row.generation_identifier == *identifier)
            .expect("root")
            .generation_slot;
        (live, root)
    }

    /// Two completed host deployments; the newer one's activation is recorded
    /// first and the older one's second, each under its witness.
    fn record_newer_then_older(
        store: &Store,
        newer_witness: ActivationWitness,
        older_witness: ActivationWitness,
    ) -> (ordinary::DeploymentRecord, ordinary::DeploymentRecord) {
        let older = complete_host_deployment(store);
        let newer = complete_host_deployment(store);
        assert!(older.generation_identifier.payload() < newer.generation_identifier.payload());
        let (newer_generation, newer_root) = host_activation_rows(
            &newer,
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-host-newer",
        );
        store
            .record_activation(newer_generation, newer_root, newer_witness)
            .expect("record the newer activation first");
        let (older_generation, older_root) = host_activation_rows(
            &older,
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-host-older",
        );
        store
            .record_activation(older_generation, older_root, older_witness)
            .expect("record the older activation after the newer one");
        (older, newer)
    }

    // k5jm: a generation the start found ended, older than a Current of its
    // node, never replaces it. It is kept Recent, its root with it, and
    // nothing is demoted.
    #[test]
    fn a_found_generation_older_than_the_current_is_recorded_recent() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let (older, newer) =
            record_newer_then_older(&store, ActivationWitness::Seen, ActivationWitness::Found);
        assert_eq!(
            slots_of(&store, &newer.generation_identifier),
            (
                ordinary::GenerationSlot::Current,
                ordinary::GenerationSlot::Current
            )
        );
        assert_eq!(
            slots_of(&store, &older.generation_identifier),
            (
                ordinary::GenerationSlot::Recent,
                ordinary::GenerationSlot::Recent
            )
        );
    }

    // k5jm: an end this daemon saw takes its slot, whatever the generation
    // order: the older generation that switched last is the Current, and the
    // newer one it replaced is demoted, its root with it.
    #[test]
    fn a_seen_generation_older_than_the_current_replaces_it() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let (older, newer) =
            record_newer_then_older(&store, ActivationWitness::Seen, ActivationWitness::Seen);
        assert_eq!(
            slots_of(&store, &older.generation_identifier),
            (
                ordinary::GenerationSlot::Current,
                ordinary::GenerationSlot::Current
            )
        );
        assert_eq!(
            slots_of(&store, &newer.generation_identifier),
            (
                ordinary::GenerationSlot::Recent,
                ordinary::GenerationSlot::Recent
            )
        );
    }

    // An activation newer than the Current is the Current, and the Current it
    // replaces is demoted.
    #[test]
    fn an_activation_newer_than_the_current_replaces_it() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let older = complete_host_deployment(&store);
        let newer = complete_host_deployment(&store);
        let (older_generation, older_root) = host_activation_rows(
            &older,
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-host-older",
        );
        store
            .record_activation(older_generation, older_root, ActivationWitness::Found)
            .expect("record the older activation");
        let (newer_generation, newer_root) = host_activation_rows(
            &newer,
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-host-newer",
        );
        store
            .record_activation(newer_generation, newer_root, ActivationWitness::Found)
            .expect("record the newer activation after the older one");
        let slot = |identifier: &ordinary::GenerationIdentifier| {
            store
                .records::<LiveGeneration>()
                .expect("live rows")
                .into_iter()
                .find(|row| row.generation_identifier == *identifier)
                .expect("live row")
                .generation_slot
        };
        assert_eq!(
            slot(&newer.generation_identifier),
            ordinary::GenerationSlot::Current
        );
        assert_eq!(
            slot(&older.generation_identifier),
            ordinary::GenerationSlot::Recent
        );
    }

    /// A canonical closure path made of one letter of the store's alphabet.
    fn closure_of(letter: char) -> String {
        format!("/nix/store/{}-generation", letter.to_string().repeat(32))
    }

    /// One generation to record: where it lives, what its activation does, and
    /// the slot it asks for.
    struct GenerationSpecimen {
        node: &'static str,
        environment: ordinary::DeploymentEnvironment,
        effect: ordinary::ActivationEffect,
        slot: ordinary::GenerationSlot,
        letter: char,
    }

    impl GenerationSpecimen {
        fn host(
            node: &'static str,
            effect: ordinary::ActivationEffect,
            slot: ordinary::GenerationSlot,
            letter: char,
        ) -> Self {
            Self {
                node,
                environment: ordinary::DeploymentEnvironment::HostEnvironment,
                effect,
                slot,
                letter,
            }
        }

        fn rows(
            &self,
            record: &ordinary::DeploymentRecord,
        ) -> (ordinary::LiveGeneration, ordinary::GcRoot) {
            let (mut generation, mut root) = host_activation_rows(record, &closure_of(self.letter));
            generation.node_name = ordinary::NodeName::from(self.node);
            generation.deployment_environment = self.environment.clone();
            generation.activation_effect = self.effect;
            generation.generation_slot = self.slot;
            root.node_name = ordinary::NodeName::from(self.node);
            root.generation_slot = self.slot;
            (generation, root)
        }

        /// The generation written as a row of the live set and a GC root,
        /// whatever else is already there: no demotion is applied.
        fn seed(&self, store: &Store) -> ordinary::GenerationIdentifier {
            let record = complete_host_deployment(store);
            self.seed_for(store, &record, self.slot)
        }

        /// The same, with the GC root in `root_slot`, whatever the live row's.
        fn seed_with_root(
            &self,
            store: &Store,
            root_slot: ordinary::GenerationSlot,
        ) -> ordinary::GenerationIdentifier {
            let record = complete_host_deployment(store);
            self.seed_for(store, &record, root_slot)
        }

        /// The generation of an admitted deployment written as rows, its root
        /// in `root_slot`.
        fn seed_for(
            &self,
            store: &Store,
            record: &ordinary::DeploymentRecord,
            root_slot: ordinary::GenerationSlot,
        ) -> ordinary::GenerationIdentifier {
            let (generation, mut root) = self.rows(record);
            root.generation_slot = root_slot;
            store
                .append_live_generation(generation)
                .expect("seed live row");
            store.append_gc_root(root).expect("seed root");
            record.generation_identifier.clone()
        }

        /// The generation recorded as an activation of the node.
        fn record(
            &self,
            store: &Store,
            witness: ActivationWitness,
        ) -> ordinary::GenerationIdentifier {
            let record = complete_host_deployment(store);
            let (generation, root) = self.rows(&record);
            store
                .record_activation(generation, root, witness)
                .expect("record the activation");
            record.generation_identifier
        }
    }

    use ordinary::ActivationEffect as Effect;
    use ordinary::GenerationSlot as Slot;

    fn both(slot: Slot) -> (Slot, Slot) {
        (slot, slot)
    }

    /// The prior rows of one scenario: the node's Current and two BootPending,
    /// and the BootPending that are not the node's host environment.
    struct PriorGenerations {
        current: ordinary::GenerationIdentifier,
        pending: [ordinary::GenerationIdentifier; 2],
        recent: ordinary::GenerationIdentifier,
        other_node: ordinary::GenerationIdentifier,
        user_environment: ordinary::GenerationIdentifier,
    }

    impl PriorGenerations {
        fn seed(store: &Store) -> Self {
            let user = GenerationSpecimen {
                environment: ordinary::DeploymentEnvironment::UserEnvironment(
                    ordinary::UserName::from("ada"),
                ),
                ..GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'f')
            };
            Self {
                current: GenerationSpecimen::host(
                    "node",
                    Effect::LiveActivation,
                    Slot::Current,
                    'a',
                )
                .seed(store),
                pending: [
                    GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'b')
                        .seed(store),
                    GenerationSpecimen::host(
                        "node",
                        Effect::BootOnceProfile,
                        Slot::BootPending,
                        'c',
                    )
                    .seed(store),
                ],
                recent: GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Recent, 'd')
                    .seed(store),
                other_node: GenerationSpecimen::host(
                    "other-node",
                    Effect::BootProfile,
                    Slot::BootPending,
                    'g',
                )
                .seed(store),
                user_environment: user.seed(store),
            }
        }

        /// What every generation that is not the node's host profile holds
        /// stands as, whatever was recorded.
        fn assert_untouched_beyond_the_node(&self, store: &Store) {
            assert_eq!(slots_of(store, &self.recent), both(Slot::Recent));
            assert_eq!(slots_of(store, &self.other_node), both(Slot::BootPending));
            assert_eq!(
                slots_of(store, &self.user_environment),
                both(Slot::BootPending)
            );
        }
    }

    // A generation whose activation puts it on the profile, and that nothing
    // outranks, demotes the Current and every BootPending of its node and
    // environment, live row and GC root both, and nothing else.
    #[test]
    fn a_seen_profile_activation_demotes_the_current_and_every_boot_pending_of_its_node() {
        for effect in [
            Effect::LiveActivation,
            Effect::BootProfile,
            Effect::BootOnceProfile,
            Effect::ProfileOnly,
        ] {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
            let prior = PriorGenerations::seed(&store);
            let recorded = GenerationSpecimen::host("node", effect, Slot::Current, 'h')
                .record(&store, ActivationWitness::Seen);
            assert_eq!(
                slots_of(&store, &recorded),
                both(Slot::Current),
                "{effect:?}"
            );
            assert_eq!(
                slots_of(&store, &prior.current),
                both(Slot::Recent),
                "{effect:?}"
            );
            for pending in &prior.pending {
                assert_eq!(slots_of(&store, pending), both(Slot::Recent), "{effect:?}");
            }
            prior.assert_untouched_beyond_the_node(&store);
        }
    }

    // A BootPending generation on the profile demotes the BootPending before
    // it, and leaves the Current, which still runs.
    #[test]
    fn a_boot_pending_profile_activation_demotes_the_earlier_boot_pending_and_keeps_the_current() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let prior = PriorGenerations::seed(&store);
        let recorded =
            GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'h')
                .record(&store, ActivationWitness::Seen);
        assert_eq!(slots_of(&store, &recorded), both(Slot::BootPending));
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Current));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::Recent));
        }
        prior.assert_untouched_beyond_the_node(&store);
    }

    // A test activation leaves the profile alone, so no BootPending is the
    // closure it replaced: a Recent one demotes nothing, and a Current one
    // demotes only the Current.
    #[test]
    fn a_test_activation_demotes_no_boot_pending() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let prior = PriorGenerations::seed(&store);
        let recorded = GenerationSpecimen::host("node", Effect::TestActivation, Slot::Recent, 'h')
            .record(&store, ActivationWitness::Seen);
        assert_eq!(slots_of(&store, &recorded), both(Slot::Recent));
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Current));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::BootPending));
        }
        prior.assert_untouched_beyond_the_node(&store);

        let current = GenerationSpecimen::host("node", Effect::TestActivation, Slot::Current, 'i')
            .record(&store, ActivationWitness::Seen);
        assert_eq!(slots_of(&store, &current), both(Slot::Current));
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Recent));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::BootPending));
        }
        prior.assert_untouched_beyond_the_node(&store);
    }

    // A `Found` generation older than the node's Current is recorded Recent
    // and is not on the profile after the Current: it demotes no BootPending.
    #[test]
    fn a_found_generation_older_than_the_current_demotes_no_boot_pending() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let older = complete_host_deployment(&store);
        let prior = PriorGenerations::seed(&store);
        assert!(older.generation_identifier.payload() < prior.current.payload());
        let (generation, root) =
            GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Current, 'h')
                .rows(&older);
        store
            .record_activation(generation, root, ActivationWitness::Found)
            .expect("record the older Found generation");
        assert_eq!(
            slots_of(&store, &older.generation_identifier),
            both(Slot::Recent)
        );
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Current));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::BootPending));
        }
        prior.assert_untouched_beyond_the_node(&store);
    }

    // A `Found` generation newer than the Current is not outranked: it takes
    // the Current's place as a `Seen` one does. What the end left on the
    // profile and the boot loader is not known, so it demotes no BootPending.
    #[test]
    fn a_found_generation_newer_than_the_current_takes_it_and_demotes_no_boot_pending() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let prior = PriorGenerations::seed(&store);
        let recorded = GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Current, 'h')
            .record(&store, ActivationWitness::Found);
        assert_eq!(slots_of(&store, &recorded), both(Slot::Current));
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Recent));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::BootPending));
        }
        prior.assert_untouched_beyond_the_node(&store);
    }

    // A BootPending is ended only by an activation after it: one newer than a
    // `Seen` live activation is a later staging, and stays.
    #[test]
    fn a_boot_pending_newer_than_a_seen_live_activation_stays_boot_pending() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let older = complete_host_deployment(&store);
        let prior = PriorGenerations::seed(&store);
        assert!(older.generation_identifier.payload() < prior.pending[0].payload());
        let (generation, root) =
            GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Current, 'h')
                .rows(&older);
        store
            .record_activation(generation, root, ActivationWitness::Seen)
            .expect("record the older Seen activation");
        assert_eq!(
            slots_of(&store, &older.generation_identifier),
            both(Slot::Current)
        );
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Recent));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::BootPending));
        }
        prior.assert_untouched_beyond_the_node(&store);
    }

    // A demoted generation leaves its slot in the live set, but a pinned root
    // keeps its pin: only retiring the pin releases it.
    #[test]
    fn a_demoted_current_and_a_demoted_boot_pending_keep_their_pinned_roots() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let pinned_current =
            GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Current, 'a')
                .seed_with_root(&store, Slot::Pinned);
        let pinned_pending =
            GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'b')
                .seed_with_root(&store, Slot::Pinned);
        let loose_pending =
            GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'c')
                .seed(&store);
        let recorded = GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Current, 'h')
            .record(&store, ActivationWitness::Seen);
        assert_eq!(slots_of(&store, &recorded), both(Slot::Current));
        assert_eq!(
            slots_of(&store, &pinned_current),
            (Slot::Recent, Slot::Pinned)
        );
        assert_eq!(
            slots_of(&store, &pinned_pending),
            (Slot::Recent, Slot::Pinned)
        );
        assert_eq!(slots_of(&store, &loose_pending), both(Slot::Recent));
    }

    /// The identifiers of generations, as the store's commit names them.
    fn identifiers(generations: &[&ordinary::GenerationIdentifier]) -> Vec<u64> {
        let mut identifiers: Vec<u64> = generations
            .iter()
            .map(|generation| *generation.payload())
            .collect();
        identifiers.sort();
        identifiers
    }

    fn demoted_by(commit: ReconciliationCommit) -> Vec<u64> {
        match commit {
            ReconciliationCommit::Recorded(LiveGenerationReceipt { mut demoted, .. }) => {
                demoted.sort();
                demoted
            }
            other => panic!("expected Recorded, got {other:?}"),
        }
    }

    fn live_row_count(store: &Store) -> usize {
        store.records::<LiveGeneration>().expect("live rows").len()
    }

    /// The reconciled deployment's generation as a reconciliation commits it.
    fn reconciled_rows(
        record: &ordinary::DeploymentRecord,
    ) -> (ordinary::LiveGeneration, ordinary::GcRoot) {
        GenerationSpecimen::host("node", Effect::LiveActivation, Slot::Current, 'h').rows(record)
    }

    // A reconciliation that reads the node booting the closure next records
    // its generation Current and ends the Current and every BootPending
    // staged before it, live row and root; a BootPending staged after it, and
    // every other node and environment, stand.
    #[test]
    fn a_fresh_reconciliation_that_reads_the_closure_next_demotes_the_older_current_and_boot_pending()
     {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let prior = PriorGenerations::seed(&store);
        let record = complete_host_deployment(&store);
        let later_pending =
            GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'j')
                .seed(&store);
        let (generation, root) = reconciled_rows(&record);
        let commit = store
            .record_reconciliation(generation, root, NextBoot::TheClosure)
            .expect("record the reconciliation");
        assert_eq!(
            demoted_by(commit),
            identifiers(&[&prior.current, &prior.pending[0], &prior.pending[1]])
        );
        assert_eq!(
            slots_of(&store, &record.generation_identifier),
            both(Slot::Current)
        );
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Recent));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::Recent));
        }
        assert_eq!(slots_of(&store, &later_pending), both(Slot::BootPending));
        prior.assert_untouched_beyond_the_node(&store);
    }

    // A boot loader that starts something else, or could not be read, leaves
    // the BootPendings waiting: only the Current is demoted.
    #[test]
    fn a_fresh_reconciliation_that_does_not_confirm_the_next_boot_demotes_only_the_current() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let prior = PriorGenerations::seed(&store);
        let record = complete_host_deployment(&store);
        let (generation, root) = reconciled_rows(&record);
        let commit = store
            .record_reconciliation(generation, root, NextBoot::Unconfirmed)
            .expect("record the reconciliation");
        assert_eq!(demoted_by(commit), identifiers(&[&prior.current]));
        assert_eq!(
            slots_of(&store, &record.generation_identifier),
            both(Slot::Current)
        );
        assert_eq!(slots_of(&store, &prior.current), both(Slot::Recent));
        for pending in &prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::BootPending));
        }
        prior.assert_untouched_beyond_the_node(&store);
    }

    /// A node whose Current is the reconciled generation, recorded as a
    /// `Found` end that demoted no BootPending, with the older BootPendings
    /// still waiting and one staged after it.
    struct RecordedReconciliation {
        record: ordinary::DeploymentRecord,
        prior: PriorGenerations,
        later_pending: ordinary::GenerationIdentifier,
    }

    impl RecordedReconciliation {
        fn seed(store: &Store) -> Self {
            let prior = PriorGenerations::seed(store);
            let record = complete_host_deployment(store);
            let (generation, root) = reconciled_rows(&record);
            store
                .record_activation(generation, root, ActivationWitness::Found)
                .expect("record the end the start found");
            let later_pending =
                GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'j')
                    .seed(store);
            Self {
                record,
                prior,
                later_pending,
            }
        }
    }

    // A generation already recorded Current with the closure takes only the
    // demotions: no row and no root is added, and the BootPendings before it
    // go, a later one not.
    #[test]
    fn a_recorded_reconciliation_that_reads_the_closure_next_demotes_only_the_older_boot_pendings()
    {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let seeded = RecordedReconciliation::seed(&store);
        let rows_before = live_row_count(&store);
        let roots_before = store.records::<GcRoot>().expect("roots").len();
        assert_eq!(
            slots_of(&store, &seeded.prior.pending[0]),
            both(Slot::BootPending)
        );
        let (generation, root) = reconciled_rows(&seeded.record);
        let commit = store
            .record_reconciliation(generation, root, NextBoot::TheClosure)
            .expect("record the reconciliation");
        assert_eq!(
            demoted_by(commit),
            identifiers(&[&seeded.prior.pending[0], &seeded.prior.pending[1]])
        );
        assert_eq!(live_row_count(&store), rows_before, "no row was added");
        assert_eq!(
            store.records::<GcRoot>().expect("roots").len(),
            roots_before,
            "no root was added"
        );
        assert_eq!(
            slots_of(&store, &seeded.record.generation_identifier),
            both(Slot::Current)
        );
        assert_eq!(
            slots_of(&store, &seeded.prior.current),
            both(Slot::Recent),
            "the Current the end found had already demoted it"
        );
        for pending in &seeded.prior.pending {
            assert_eq!(slots_of(&store, pending), both(Slot::Recent));
        }
        assert_eq!(
            slots_of(&store, &seeded.later_pending),
            both(Slot::BootPending)
        );
        seeded.prior.assert_untouched_beyond_the_node(&store);
    }

    // A recorded generation with nothing to demote writes nothing at all.
    #[test]
    fn a_recorded_reconciliation_with_nothing_to_demote_writes_nothing() {
        // The boot loader is not confirmed: the BootPendings wait.
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let seeded = RecordedReconciliation::seed(&store);
        let (generation, root) = reconciled_rows(&seeded.record);
        let sequence = store.commit_sequence().expect("commit sequence");
        let commit = store
            .record_reconciliation(generation, root, NextBoot::Unconfirmed)
            .expect("record the reconciliation");
        assert_eq!(demoted_by(commit), Vec::<u64>::new());
        assert_eq!(store.commit_sequence().expect("commit sequence"), sequence);

        // The closure is next, but no BootPending is older than the generation.
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let record = complete_host_deployment(&store);
        let (generation, root) = reconciled_rows(&record);
        store
            .record_activation(generation.clone(), root.clone(), ActivationWitness::Found)
            .expect("record the end the start found");
        let later_pending =
            GenerationSpecimen::host("node", Effect::BootProfile, Slot::BootPending, 'j')
                .seed(&store);
        let sequence = store.commit_sequence().expect("commit sequence");
        let commit = store
            .record_reconciliation(generation, root, NextBoot::TheClosure)
            .expect("record the reconciliation");
        assert_eq!(demoted_by(commit), Vec::<u64>::new());
        assert_eq!(store.commit_sequence().expect("commit sequence"), sequence);
        assert_eq!(slots_of(&store, &later_pending), both(Slot::BootPending));
    }

    // A deployment whose generation is recorded otherwise than as the Current
    // of the closure, or whose root stands without a row, is refused, and
    // nothing is written.
    #[test]
    fn a_reconciliation_of_a_deployment_whose_generation_is_recorded_otherwise_is_refused() {
        let recorded_as = |slot: Slot, letter: char, root_only: bool| {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
            let record = complete_host_deployment(&store);
            let specimen = GenerationSpecimen::host("node", Effect::LiveActivation, slot, letter);
            let (_, root) = specimen.rows(&record);
            if root_only {
                store.append_gc_root(root).expect("seed only the root");
            } else {
                specimen.seed_for(&store, &record, slot);
            }
            let (generation_asked, root_asked) = reconciled_rows(&record);
            let before = (
                store.commit_sequence().expect("commit sequence"),
                store.records::<LiveGeneration>().expect("live rows"),
                store.records::<GcRoot>().expect("roots"),
            );
            let commit = store
                .record_reconciliation(generation_asked, root_asked, NextBoot::TheClosure)
                .expect("the gated check");
            assert_eq!(commit, ReconciliationCommit::GenerationRecorded);
            assert_eq!(
                (
                    store.commit_sequence().expect("commit sequence"),
                    store.records::<LiveGeneration>().expect("live rows"),
                    store.records::<GcRoot>().expect("roots"),
                ),
                before
            );
        };
        recorded_as(Slot::BootPending, 'h', false);
        recorded_as(Slot::Recent, 'h', false);
        recorded_as(Slot::Pinned, 'h', false);
        // Current, but of another closure.
        recorded_as(Slot::Current, 'i', false);
        // A root without a row.
        recorded_as(Slot::Current, 'h', true);
    }

    /// A later deployment of the fixture node, admitted and, when `ended`,
    /// ended.
    fn admit_later_deployment(
        store: &Store,
        identity: ordinary::DeploymentRequestIdentity,
        ended: bool,
    ) -> ordinary::DeploymentRecord {
        let mut job = admission_job();
        job.node_name = identity.node_name.clone();
        let record = store
            .allocate_deployment_record(identity, job)
            .expect("admit the later deployment");
        if ended {
            store
                .terminalize_deployment(
                    *record.deployment_identifier.payload(),
                    ordinary::DeploymentTerminal::Succeeded,
                )
                .expect("end the later deployment");
        }
        record
    }

    fn host_identity_of(action: ordinary::HostDeployAction) -> ordinary::DeploymentRequestIdentity {
        let mut identity = admission_identity();
        identity.requested_deployment_action = ordinary::RequestedDeploymentAction::Host(action);
        identity
    }

    fn user_identity_of(
        action: ordinary::HistoricalUserEnvironmentAction,
    ) -> ordinary::DeploymentRequestIdentity {
        let mut identity = user_environment_identity("ada");
        identity.requested_deployment_action =
            ordinary::RequestedDeploymentAction::HistoricalUserEnvironment(action);
        identity
    }

    // A later deployment of the node whose action activates, ended or not,
    // means the read no longer says what the deployment left: the commit is
    // refused, and nothing is written. One that does not activate, one of
    // another node and one before the deployment do not.
    #[test]
    fn a_reconciliation_is_refused_when_a_later_activating_deployment_of_the_node_exists() {
        use ordinary::HistoricalUserEnvironmentAction as User;
        use ordinary::HostDeployAction as Host;
        let activating: Vec<(String, ordinary::DeploymentRequestIdentity)> = [
            Host::TestActivation,
            Host::ScheduleBootOnce,
            Host::SetBootProfile,
            Host::ActivateNow,
        ]
        .into_iter()
        .map(|action| (format!("{action:?}"), host_identity_of(action)))
        .chain(
            [User::SetProfile, User::ActivateNow]
                .into_iter()
                .map(|action| (format!("{action:?}"), user_identity_of(action))),
        )
        .collect();
        for (case, identity) in activating {
            for ended in [true, false] {
                let directory = tempfile::TempDir::new().expect("temporary store directory");
                let store = Store::open(directory.path().join("lojix.matrix")).expect("open");
                let record = complete_host_deployment(&store);
                admit_later_deployment(&store, identity.clone(), ended);
                let (generation, root) = reconciled_rows(&record);
                let before = (
                    store.commit_sequence().expect("commit sequence"),
                    store.records::<LiveGeneration>().expect("live rows"),
                    store.records::<GcRoot>().expect("roots"),
                );
                assert_eq!(
                    store
                        .record_reconciliation(generation, root, NextBoot::TheClosure)
                        .expect("the gated check"),
                    ReconciliationCommit::DeploymentSuperseded,
                    "{case}, ended: {ended}"
                );
                assert_eq!(
                    (
                        store.commit_sequence().expect("commit sequence"),
                        store.records::<LiveGeneration>().expect("live rows"),
                        store.records::<GcRoot>().expect("roots"),
                    ),
                    before,
                    "{case}, ended: {ended}"
                );
            }
        }

        let neither: Vec<(&str, ordinary::DeploymentRequestIdentity)> = vec![
            ("a later Evaluate", host_identity_of(Host::Evaluate)),
            ("a later Realize", host_identity_of(Host::Realize)),
            ("a later retirement", {
                let mut identity = retirement_identity("ada");
                identity.requested_deployment_action =
                    ordinary::RequestedDeploymentAction::UserEnvironmentRetirement;
                identity
            }),
            ("a later activation of another node", {
                let mut identity = host_identity_of(Host::ActivateNow);
                identity.node_name = ordinary::NodeName::from("other-node");
                identity
            }),
        ];
        for (case, identity) in neither {
            let directory = tempfile::TempDir::new().expect("temporary store directory");
            let store = Store::open(directory.path().join("lojix.matrix")).expect("open");
            let record = complete_host_deployment(&store);
            let later = admit_later_deployment(&store, identity, true);
            assert!(later.deployment_identifier.payload() > record.deployment_identifier.payload());
            let (generation, root) = reconciled_rows(&record);
            assert!(
                matches!(
                    store
                        .record_reconciliation(generation, root, NextBoot::TheClosure)
                        .expect("the gated commit"),
                    ReconciliationCommit::Recorded(_)
                ),
                "{case}"
            );
        }

        // An activating deployment before the reconciled one does not count.
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open");
        admit_later_deployment(&store, host_identity_of(Host::ActivateNow), true);
        let record = complete_host_deployment(&store);
        let (generation, root) = reconciled_rows(&record);
        assert!(matches!(
            store
                .record_reconciliation(generation, root, NextBoot::TheClosure)
                .expect("the gated commit"),
            ReconciliationCommit::Recorded(_)
        ));
    }

    // A job that holds the node may be changing it: the commit is refused, and
    // nothing is written, until the job's deployment has its terminal.
    #[test]
    fn a_reconciliation_is_refused_while_a_job_holds_the_node() {
        let directory = tempfile::TempDir::new().expect("temporary store directory");
        let store = Store::open(directory.path().join("lojix.matrix")).expect("open store");
        let record = complete_host_deployment(&store);
        let holding = admit_later_deployment(
            &store,
            host_identity_of(ordinary::HostDeployAction::Realize),
            false,
        );
        let (generation, root) = reconciled_rows(&record);
        let before = (
            store.commit_sequence().expect("commit sequence"),
            store.records::<LiveGeneration>().expect("live rows"),
            store.records::<GcRoot>().expect("roots"),
        );
        assert_eq!(
            store
                .record_reconciliation(generation.clone(), root.clone(), NextBoot::TheClosure)
                .expect("the gated check"),
            ReconciliationCommit::DeploymentInFlight
        );
        assert_eq!(
            (
                store.commit_sequence().expect("commit sequence"),
                store.records::<LiveGeneration>().expect("live rows"),
                store.records::<GcRoot>().expect("roots"),
            ),
            before
        );
        store
            .terminalize_deployment(
                *holding.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("end the holder");
        assert!(matches!(
            store
                .record_reconciliation(generation, root, NextBoot::TheClosure)
                .expect("the gated commit"),
            ReconciliationCommit::Recorded(_)
        ));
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

    #[cfg(feature = "tools")]
    #[test]
    fn startup_persists_tool_selection_before_reconciling_the_outbox() {
        use crate::store_trial::{ColdStoreInspection, OpeningColdInspection as _};
        use redb::{ReadableDatabase as _, TableDefinition};

        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("lojix.matrix");
        let store = Store::open(&path).unwrap();
        store
            .allocate_deployment_record(admission_identity(), admission_job())
            .unwrap();
        let mut outbox = store.records::<DeploymentOutboxRecord>().unwrap().remove(0);
        assert_eq!(
            outbox.outbox_delivery_state,
            OutboxDeliveryState::Acknowledged
        );
        outbox.deployment_phase_event.node_name = ordinary::NodeName::from("different-node");
        store
            .database
            .mutate(Mutation::new(store.directory.deployment_outbox, outbox))
            .unwrap();
        drop(store);

        let tools = ingress::StartupTargetTools {
            startup_systemd_run_path: ingress::StartupSystemdRunPath(
                "/fixture/tools/systemd-run".into(),
            ),
            startup_bash_path: ingress::StartupBashPath("/fixture/tools/bash".into()),
        };
        let selection = ingress::StoreStartup {
            predecessor_writer_option: None,
            startup_target_tools: tools.clone(),
        };
        // Run the real startup sequence on this disposable store. The
        // mismatched outbox halts open before it returns a Store handle.
        let failure = Store::open_prepared(
            path.clone(),
            NexusConfiguration::built_in(),
            ConfigurationSeedAuthority::Startup,
            Some(&selection),
        );
        assert!(
            matches!(failure, Err(Error::Invariant(ref detail))
                if detail == "deployment outbox composite key has mismatched event payloads"),
            "{failure:?}"
        );
        let snapshot = ColdStoreInspection::open(&path).unwrap();
        let read = snapshot.begin_read().unwrap();
        let table = read
            .open_table(TableDefinition::<String, &[u8]>::new(
                TargetToolsRecord::TABLE,
            ))
            .unwrap();
        let bytes = table.get("configured".to_owned()).unwrap().unwrap();
        let record =
            rkyv::from_bytes::<TargetToolsRecord, rkyv::rancor::Error>(bytes.value()).unwrap();
        assert_eq!(
            record.tools.systemd_run_path_option.unwrap().0,
            tools.startup_systemd_run_path.0
        );
        assert_eq!(
            record.tools.bash_path_option.unwrap().0,
            tools.startup_bash_path.0
        );
    }

    #[test]
    fn raw_retention_binds_the_exact_source_without_waiting_for_the_job() {
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("lojix.matrix");
        let mut store = Store::open(&path).unwrap();
        let record = store
            .begin_admission_transition(admission_identity(), admission_job())
            .unwrap();
        let source = store.commit_sequence().unwrap();
        let deployment = *record.deployment_identifier.payload();
        assert!(
            store
                .intent_from_key(deployment, 0)
                .unwrap()
                .optional_transition_marker
                .is_none()
        );

        // Reach the raw limit while this transition is between its source
        // write and its original caller's binding step.
        let policy = directory.path().join("raw-limit");
        std::fs::write(&policy, "7\n").unwrap();
        store.raw_history_retention.configuration_path = Some(policy.clone());
        for _ in 0..7 {
            store.allocate_event_log_position().unwrap();
            assert!(store.database.retained_versioned_entries().unwrap() <= 7);
        }
        assert!(
            !store
                .database
                .versioned_commit_log()
                .unwrap()
                .iter()
                .any(|entry| { entry.commit_sequence().value() == source })
        );
        let intent = store.bind_transition_intent(deployment, 0).unwrap();
        assert_eq!(
            intent.optional_transition_marker.unwrap().into_payload(),
            StateMarker::from(source)
        );
        store
            .complete_pending_transition_intent(deployment, 0)
            .unwrap();
        std::fs::write(&policy, "3\n").unwrap();
        for _ in 0..35 {
            store.allocate_event_log_position().unwrap();
            assert!(store.database.retained_versioned_entries().unwrap() <= 3);
        }
        assert_eq!(store.deploy_jobs().unwrap().len(), 1);
        assert!(store.database.latest_checkpoint().unwrap().is_some());
        drop(store);

        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.deploy_jobs().unwrap().len(), 1);
        let intent = reopened.intent_from_key(deployment, 0).unwrap();
        assert_eq!(
            intent.transition_intent_state,
            TransitionIntentState::Acknowledged
        );
        assert_eq!(
            intent.optional_transition_marker.unwrap().into_payload(),
            StateMarker::from(source)
        );
    }

    #[test]
    fn event_retention_leaves_an_appended_but_unacknowledged_journal_row() {
        let directory = tempfile::TempDir::new().unwrap();
        let store = Store::open(directory.path().join("lojix.matrix")).unwrap();
        let record = store
            .begin_admission_transition(admission_identity(), admission_job())
            .unwrap();
        let intent = store
            .bind_transition_intent(*record.deployment_identifier.payload(), 0)
            .unwrap();
        let intent = store.dispatch_transition_intent(&intent).unwrap();
        let intent = store.append_transition_intent_journal(&intent).unwrap();
        assert_eq!(
            store
                .compact_event_history(EventLogRetention::new(0))
                .unwrap(),
            0
        );
        store.acknowledge_transition_intent(&intent).unwrap();
        assert_eq!(
            store
                .compact_event_history(EventLogRetention::new(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn a_pruned_unbound_source_is_not_recreated_from_the_checkpoint() {
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("lojix.matrix");
        let store = Store::open(&path).unwrap();
        store
            .begin_admission_transition(admission_identity(), admission_job())
            .unwrap();
        // Model the older writer's whole-log prune after the source commit
        // and before binding. The checkpoint contains the unbound intent.
        store
            .database
            .compact_versioned_history(
                VersionedHistoryRetention::new(0),
                VersionedHistoryAcknowledgement::LocalCheckpoint,
            )
            .unwrap();
        assert_eq!(store.database.retained_versioned_entries().unwrap(), 0);
        drop(store);
        let result = Store::open(&path);
        assert!(
            matches!(
                result, Err(Error::Invariant(ref reason))
                    if reason == "pending transition intent has no durable atomic source commit"
            ),
            "{result:?}"
        );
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
}
