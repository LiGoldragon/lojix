//! Handwritten durable and decision-plane nouns for lojix.
//!
//! These Rust values are owned by the daemon itself. Public Interface values
//! enter and leave only through `adapters`; no build-time schema language or
//! generated source participates in the runtime model.

macro_rules! runtime_newtype {
    ($name:ident, $inner:ty) => {
        #[derive(
            rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq,
        )]
        pub struct $name($inner);
        impl crate::Payload for $name {
            type Carried = $inner;

            fn new(payload: $inner) -> Self {
                Self(payload)
            }

            fn payload(&self) -> &$inner {
                &self.0
            }

            fn into_payload(self) -> $inner {
                self.0
            }
        }
        impl From<$inner> for $name {
            fn from(payload: $inner) -> Self {
                Self(payload)
            }
        }
    };
}

/// A refusal made at the state the store reported, or, when the store cannot
/// say which commit it stands at, the refusal that names no state (fzvh). A
/// marker that cannot be read is never made up.
pub trait MarkedRefusal: Sized {
    type Reason: std::fmt::Debug;

    fn marked(reason: Self::Reason, state_marker: StateMarker) -> Self;

    fn commit_sequence_unreadable() -> Self;
}

macro_rules! marked_refusal {
    ($refusal:ident, $marked:ident, $reason_field:ident: $reason:ty) => {
        #[derive(
            rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq,
        )]
        pub enum $refusal {
            Marked($marked),
            CommitSequenceUnreadable,
        }
        #[derive(
            rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq,
        )]
        pub struct $marked {
            pub $reason_field: $reason,
            pub state_marker: StateMarker,
        }
        impl MarkedRefusal for $refusal {
            type Reason = $reason;

            fn marked(reason: $reason, state_marker: StateMarker) -> Self {
                Self::Marked($marked {
                    $reason_field: reason,
                    state_marker,
                })
            }

            fn commit_sequence_unreadable() -> Self {
                Self::CommitSequenceUnreadable
            }
        }
    };
}

macro_rules! runtime_text {
    ($name:ident) => {
        #[derive(
            rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq,
        )]
        pub struct $name(String);
        impl crate::Payload for $name {
            type Carried = String;

            fn new(payload: String) -> Self {
                Self(payload)
            }

            fn payload(&self) -> &String {
                &self.0
            }

            fn into_payload(self) -> String {
                self.0
            }
        }
        impl From<String> for $name {
            fn from(payload: String) -> Self {
                Self(payload)
            }
        }
        impl From<&str> for $name {
            fn from(payload: &str) -> Self {
                Self(payload.to_string())
            }
        }
    };
}

runtime_text!(ClusterName);
runtime_text!(NodeName);
runtime_text!(UserName);
runtime_text!(PinLabel);
runtime_text!(CommandProgram);
runtime_text!(CommandArgument);
runtime_text!(FailureDetail);
runtime_text!(ClosurePath);
runtime_text!(FlakeReference);
runtime_text!(NixStoreUri);
runtime_text!(SshDestination);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentTransport {
    pub nix_store_uri: NixStoreUri,
    pub ssh_destination: SshDestination,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeploymentInputMode {
    Direct,
    Horizon,
}
runtime_text!(FlakeAttribute);
runtime_newtype!(DeploymentOutputSelector, FlakeAttribute);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum ActivationBackend {
    NixosSystemdBootV1,
    // Archived tag zero: decode old cursors, never activate.
    HistoricalHomeProfile,
}
runtime_text!(NixBuilderSpec);
runtime_text!(NixSystem);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct TestExecutionProfile {
    pub test_mode: TestMode,
    pub nix_system: NixSystem,
    pub deployment_output_selector: DeploymentOutputSelector,
    pub optional_deployment_transport: Option<DeploymentTransport>,
}
runtime_text!(ProposalSource);
runtime_text!(SecretsDirectory);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum SecretsInput {
    NoSecrets,
    SecretsDirectory(SecretsDirectory),
}
runtime_text!(ImmutableRevision);
runtime_newtype!(DeploymentIdentifier, u64);
runtime_newtype!(GenerationIdentifier, u64);
runtime_newtype!(TestRunIdentifier, u64);
runtime_newtype!(SubscriptionToken, u64);
runtime_newtype!(EventLogPosition, u64);
runtime_newtype!(ExitCode, u64);
runtime_newtype!(CommitSequence, u64);
runtime_newtype!(StateDigest, u64);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum SourceRevisionPolicy {
    RequireImmutable,
    ResolveAndRecord,
    NoFlakeSource,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum GenerationArtifact {
    CompleteHost,
    BaseHost,
    UserEnvironment,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum ActivationEffect {
    LiveActivation,
    BootProfile,
    TestActivation,
    BootOnceProfile,
    ProfileOnly,
    UserEnvironmentRetirement,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum GenerationSlot {
    Current,
    BootPending,
    Rollback,
    Pinned,
    Recent,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum TestMode {
    Hermetic,
    Live,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum TestRunPhase {
    Submitted,
    BringingUp,
    Deploying,
    Asserting,
    TearingDown,
    Completed,
    Failed,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum FailureStage {
    BringUp,
    Deploy,
    Assert,
    TearDown,
    HermeticCheck,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum TestOutcome {
    Pending,
    Passed,
    Failed(FailureStage),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct StateMarker {
    pub commit_sequence: CommitSequence,
    pub state_digest: StateDigest,
}
runtime_newtype!(DatabaseMarker, StateMarker);
runtime_newtype!(AdmissionMarker, StateMarker);
runtime_newtype!(TerminalMarker, StateMarker);
runtime_newtype!(TransitionMarker, StateMarker);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct NodeSelector {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub optional_generation_artifact: Option<GenerationArtifact>,
}
runtime_newtype!(GenerationLookup, GenerationIdentifier);
runtime_newtype!(DeploymentLookup, DeploymentIdentifier);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct EventLogRange {
    pub from: EventLogPosition,
    pub until: EventLogPosition,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct TestRunLookup {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub optional_test_run_identifier: Option<TestRunIdentifier>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum GenerationSelection {
    ByNode(NodeSelector),
    ByGeneration(GenerationLookup),
    ByDeployment(DeploymentLookup),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct SourceRevisionRecord {
    pub source_revision_policy: SourceRevisionPolicy,
    pub requested_ref: FlakeReference,
    pub resolved_ref: FlakeReference,
    pub string: String,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Generation {
    pub generation_identifier: GenerationIdentifier,
    pub deployment_identifier: DeploymentIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_environment: DeploymentEnvironment,
    pub generation_artifact: GenerationArtifact,
    pub activation_effect: ActivationEffect,
    pub generation_slot: GenerationSlot,
    pub closure_path: ClosurePath,
    pub optional_immutable_revision: Option<ImmutableRevision>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum DeploymentEnvironment {
    HostEnvironment,
    UserEnvironment(UserName),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum RequestedDeploymentAction {
    Host(HostDeployAction),
    HistoricalUserEnvironment(HistoricalUserEnvironmentAction),
    UserEnvironmentRetirement,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeploymentLifecycle {
    Submitted,
    Building,
    Built,
    Copying,
    Activating,
    Activated,
    Completed,
    Rejected,
    Failed,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeploymentFailureStage {
    Admission,
    FlakeAuth,
    MaterializeHorizon,
    Eval,
    Build,
    CopyClosure,
    Activate,
    Daemon,
    ReadHomes,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeploymentTerminalReason {
    ClusterUnknown,
    NodeUnknown,
    ProposalSourceUnreachable,
    FlakeReferenceMalformed,
    InvalidDeploymentRouting,
    BuilderUnreachable,
    SubstituterUnreachable,
    DeploymentInFlight,
    UnsupportedDeployAction,
    InternalError,
    ActivationFailed,
    EvaluationFailed,
    BuildFailed,
    ClosureCopyFailed,
    UnknownEnvironment,
    EnvironmentLive,
    EnvironmentPinned,
    EnvironmentRetirementFailed,
    RetiredTargetToolUnset,
    SystemdRunUnset,
    BashUnset,
    SystemctlUnset,
    RunuserUnset,
    NixEnvUnset,
    HomeActivationsPathUnset,
    HomeActivationFailed,
    HomeActivationsUnreadable,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentFailure {
    pub deployment_failure_stage: DeploymentFailureStage,
    pub deployment_terminal_reason: DeploymentTerminalReason,
    pub optional_failure_evidence: Option<FailureEvidence>,
}
/// What the failing stage actually reported. The detail is always present and
/// always bounded; the command is present only when a subprocess ran.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FailureEvidence {
    pub optional_failed_command: Option<FailedCommand>,
    pub failure_detail: FailureDetail,
    pub detail_truncated: bool,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FailedCommand {
    pub command_program: CommandProgram,
    pub command_argument_vector: Vec<CommandArgument>,
    pub optional_exit_code: Option<ExitCode>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum DeploymentTerminal {
    Succeeded,
    Rejected(DeploymentTerminalReason),
    Failed(DeploymentFailure),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentRequestIdentity {
    pub deployment_environment: DeploymentEnvironment,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub generation_artifact: GenerationArtifact,
    pub requested_deployment_action: RequestedDeploymentAction,
    pub activation_effect: ActivationEffect,
    pub source_revision_policy: SourceRevisionPolicy,
    pub optional_immutable_revision: Option<ImmutableRevision>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentRecord {
    pub deployment_identifier: DeploymentIdentifier,
    pub generation_identifier: GenerationIdentifier,
    pub deployment_request_identity: DeploymentRequestIdentity,
    pub optional_admission_marker: Option<AdmissionMarker>,
    pub deployment_lifecycle: DeploymentLifecycle,
    pub optional_terminal_marker: Option<TerminalMarker>,
    pub optional_deployment_terminal: Option<DeploymentTerminal>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct IdentifierAllocation {
    pub next_deployment_identifier: u64,
    pub next_generation_identifier: u64,
    pub next_event_log_position: u64,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct GenerationListing {
    pub generation_vector: Vec<Generation>,
    pub deployment_record_vector: Vec<DeploymentRecord>,
    pub deployment_homes_vector: Vec<signal_lojix::DeploymentHomes>,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeploymentPhase {
    Submitted,
    Building,
    Built,
    Copying,
    Activating,
    Activated,
    Completed,
    Rejected,
    Failed,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentPhaseEvent {
    pub deployment_identifier: DeploymentIdentifier,
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_phase: DeploymentPhase,
    pub event_log_position: EventLogPosition,
    pub state_marker: StateMarker,
    pub optional_immutable_revision: Option<ImmutableRevision>,
    pub optional_deployment_terminal: Option<DeploymentTerminal>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum OutboxDeliveryState {
    Pending,
    Dispatched,
    Acknowledged,
}
runtime_newtype!(OutboxRetryCount, u64);
runtime_newtype!(TransitionOrdinal, u64);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentOutboxRecord {
    pub deployment_identifier: DeploymentIdentifier,
    pub transition_marker: TransitionMarker,
    pub deployment_phase_event: DeploymentPhaseEvent,
    pub outbox_delivery_state: OutboxDeliveryState,
    pub outbox_retry_count: OutboxRetryCount,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PendingTransitionIntent {
    pub deployment_identifier: DeploymentIdentifier,
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_phase: DeploymentPhase,
    pub event_log_position: EventLogPosition,
    pub optional_immutable_revision: Option<ImmutableRevision>,
    pub optional_deployment_terminal: Option<DeploymentTerminal>,
    pub transition_ordinal: TransitionOrdinal,
    pub optional_transition_marker: Option<TransitionMarker>,
    pub transition_intent_state: TransitionIntentState,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum TransitionIntentState {
    Pending,
    Bound,
    Appended,
    Acknowledged,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum CacheRetentionTransition {
    Pinned,
    Unpinned,
    Promoted,
    Demoted,
    Retired,
    Evicted,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct CacheRetentionTransitionEvent {
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub cache_retention_transition: CacheRetentionTransition,
    pub generation_slot: GenerationSlot,
    pub optional_generation_slot: Option<GenerationSlot>,
    pub optional_pin_label: Option<PinLabel>,
    pub event_log_position: EventLogPosition,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct TestRunRecord {
    pub test_run_identifier: TestRunIdentifier,
    pub cluster_name: ClusterName,
    pub node: NodeName,
    pub host: NodeName,
    pub test_mode: TestMode,
    pub test_run_phase: TestRunPhase,
    pub test_outcome: TestOutcome,
    pub optional_closure_path: Option<ClosurePath>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct TestRunListing {
    pub test_run_record_vector: Vec<TestRunRecord>,
    pub database_marker: DatabaseMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentWatch {
    pub optional_deployment_identifier: Option<DeploymentIdentifier>,
    pub optional_cluster_name: Option<ClusterName>,
    pub optional_node_name: Option<NodeName>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct CacheRetentionWatch {
    pub optional_cluster_name: Option<ClusterName>,
    pub optional_node_name: Option<NodeName>,
}
runtime_newtype!(SubscriptionClose, SubscriptionToken);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct SubscriptionOpened {
    pub subscription_token: SubscriptionToken,
    pub commit_sequence: CommitSequence,
}
runtime_newtype!(SubscriptionClosed, SubscriptionToken);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum HostDeployAction {
    Evaluate,
    Realize,
    SetBootProfile,
    ActivateNow,
    TestActivation,
    ScheduleBootOnce,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum HostComposition {
    CompleteHost,
    BaseHost,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum HistoricalUserEnvironmentAction {
    Realize,
    SetProfile,
    ActivateNow,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum HostSelection {
    DefaultHost,
    OnHost(NodeName),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum NodeSelection {
    Nodes(Vec<NodeName>),
    All,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct TestRun {
    pub cluster_name: ClusterName,
    pub node_selection: NodeSelection,
    pub host_selection: HostSelection,
    pub test_execution_profile: TestExecutionProfile,
}
runtime_newtype!(QuickCheck, Vec<NodeName>);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum TestRequest {
    Run(TestRun),
    Check(QuickCheck),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ExtraSubstituter {
    pub url: String,
    pub public_key: String,
}
runtime_text!(HorizonJson);
pub use crate::horizon_architecture::HorizonArchitecture;

/// The flake input of an already admitted job, recovered without projecting
/// its old proposal through the current Horizon library.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ProjectedHorizon {
    pub json: HorizonJson,
    pub architecture: HorizonArchitecture,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum DeploymentHorizon {
    Definition(horizon_lib::HorizonDefinition),
    Interpreted(ProjectedHorizon),
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub struct HostDeployment {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub host_composition: HostComposition,
    pub proposal_source: ProposalSource,
    pub secrets_input: SecretsInput,
    pub flake_reference: FlakeReference,
    pub deployment_transport: DeploymentTransport,
    pub deployment_input_mode: DeploymentInputMode,
    pub horizon_input: Option<DeploymentHorizon>,
    pub deployment_output_selector: DeploymentOutputSelector,
    pub activation_backend: ActivationBackend,
    pub host_deploy_action: HostDeployAction,
    pub source_revision_policy: SourceRevisionPolicy,
    pub optional_nix_builder_spec: Option<NixBuilderSpec>,
    pub extra_substituter_vector: Vec<ExtraSubstituter>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub struct HistoricalUserEnvironmentDeployment {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub user_name: UserName,
    pub proposal_source: ProposalSource,
    pub secrets_input: SecretsInput,
    pub flake_reference: FlakeReference,
    pub deployment_transport: DeploymentTransport,
    pub deployment_input_mode: DeploymentInputMode,
    pub horizon_input: Option<DeploymentHorizon>,
    pub deployment_output_selector: DeploymentOutputSelector,
    pub activation_backend: ActivationBackend,
    pub user_environment_action: HistoricalUserEnvironmentAction,
    pub source_revision_policy: SourceRevisionPolicy,
    pub optional_nix_builder_spec: Option<NixBuilderSpec>,
    pub extra_substituter_vector: Vec<ExtraSubstituter>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PinRequest {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub generation_identifier: GenerationIdentifier,
    pub pin_label: PinLabel,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct UnpinRequest {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub pin_label: PinLabel,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ArchiveRequest {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_identifier: DeploymentIdentifier,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RetireRequest {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub generation_identifier: GenerationIdentifier,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct UserEnvironmentRetirement {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub user_name: UserName,
    pub deployment_transport: DeploymentTransport,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeployHandle {
    pub deployment_identifier: DeploymentIdentifier,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AcceptedTest {
    pub test_run_identifier: TestRunIdentifier,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AppliedPin {
    pub generation_identifier: GenerationIdentifier,
    pub pin_label: PinLabel,
    pub from_slot: GenerationSlot,
    pub to_slot: GenerationSlot,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AppliedUnpin {
    pub generation_identifier: GenerationIdentifier,
    pub pin_label: PinLabel,
    pub from_slot: GenerationSlot,
    pub to_slot: GenerationSlot,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AppliedRetire {
    pub generation_identifier: GenerationIdentifier,
    pub generation_slot: GenerationSlot,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MemoryReadInput {
    QueryGenerations(GenerationSelection),
    ReadEventLog(EventLogRange),
    QueryTestRuns(TestRunLookup),
    ReadTargetTools,
    ReadTargetLayout,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MemoryReadOutput {
    GenerationsQueried(GenerationListing),
    EventLogRead(EventLogPage),
    TestRunsQueried(TestRunListing),
    ReadMissed(RejectedQuery),
    TargetToolsRead(crate::TargetTools),
    TargetLayoutRead(meta_signal_lojix::TargetLayout),
    TargetLayoutRejected(meta_signal_lojix::TargetLayoutRejectionReason),
    TargetToolsRejected(TargetToolsRejectionReason),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct EventLogPage {
    pub deployment_phase_event_vector: Vec<DeploymentPhaseEvent>,
    pub cache_retention_transition_event_vector: Vec<CacheRetentionTransitionEvent>,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum MemoryWriteInput {
    OrdinaryConfigure(crate::NexusConfiguration),
    MetaConfigure(crate::NexusConfiguration),
    ReverseConfiguration,
    RecordDeploySubmitted(HostDeployment),
    RecordPhaseTransition(DeploymentPhaseEvent),
    RecordGenerationActivated(ActivationCommit),
    PinGeneration(PinRequest),
    UnpinGeneration(UnpinRequest),
    RetireGeneration(RetireRequest),
    RecordUserEnvironmentRetirement(UserEnvironmentRetirement),
    RecordContainerTransition(ContainerTransition),
    RecordTestRun(TestRunRecord),
    SetTargetTool(crate::TargetToolSetting),
    SetTargetLayout(meta_signal_lojix::TargetLayout),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum DeploySubmission {
    Host(HostDeployment),
    // Historical Matrix rows still carry this payload.
    HistoricalUserEnvironment(HistoricalUserEnvironmentDeployment),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ActivationCommit {
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_environment: DeploymentEnvironment,
    pub generation_slot: GenerationSlot,
    pub closure_path: ClosurePath,
    pub source_revision_record: SourceRevisionRecord,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ContainerTransition {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub container_name: ContainerName,
    pub container_state: ContainerState,
}
runtime_text!(ContainerName);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum ContainerState {
    Starting,
    Started,
    Stopping,
    Stopped,
    Failed,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum MemoryWriteOutput {
    OrdinaryConfigured(ConfigurationReceipt),
    MetaConfigured(ConfigurationReceipt),
    ConfigurationReversed(ConfigurationReceipt),
    OrdinaryConfigurationRejected(ConfigurationRejection),
    MetaConfigurationRejected(ConfigurationRejection),
    DeploySubmitted(DeployHandle),
    PhaseRecorded(PhaseReceipt),
    GenerationActivated(AppliedActivation),
    GenerationPinned(AppliedPin),
    GenerationUnpinned(AppliedUnpin),
    GenerationRetired(AppliedRetire),
    UserEnvironmentRetirementSubmitted(DeployHandle),
    UserEnvironmentRetirementRejected(RejectedDeploy),
    UserEnvironmentRetirementRefused(RefusedDeploy),
    ContainerRecorded(ContainerReceipt),
    TestRunRecorded(AcceptedTest),
    /// A write refused for its reason. The reply that carries it reads the
    /// store's marker where it is made, so a write refusal holds none.
    WriteRejected(RejectionReason),
    TargetToolSet(crate::TargetTools),
    TargetLayoutSet(meta_signal_lojix::TargetLayout),
    TargetLayoutRejected(meta_signal_lojix::TargetLayoutRejectionReason),
    TargetToolsRejected(TargetToolsRejectionReason),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PhaseReceipt {
    pub event_log_position: EventLogPosition,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AppliedActivation {
    pub generation_identifier: GenerationIdentifier,
    pub generation_slot: GenerationSlot,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ContainerReceipt {
    pub event_log_position: EventLogPosition,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum RejectionReason {
    GenerationUnknown,
    NodeUnknown,
    ClusterUnknown,
    PlanNotApproved,
    PinLabelInUse,
    PinLabelUnknown,
    GenerationActive,
    GenerationPinned,
    EventLogPositionOutOfRange,
    ProposalSourceUnreachable,
    /// The durable write itself failed, so no record was produced.
    DurableWriteFailed,
    EnvironmentRetirementInFlight,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum QueryRejectionReason {
    GenerationUnknown,
    NodeUnknown,
    EventLogPositionOutOfRange,
    MalformedSelector,
    StoreUnreadable,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum WatchRejectionReason {
    SubscriptionLimitReached,
    MalformedWatch,
    StreamUnavailable,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum UnwatchRejectionReason {
    SubscriptionTokenUnknown,
    SubscriptionAlreadyClosed,
}
marked_refusal!(RejectedQuery, MarkedQueryRejection, query_rejection_reason: QueryRejectionReason);
runtime_newtype!(RejectedWatch, WatchRejectionReason);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RejectedUnwatch {
    pub unwatch_rejection_reason: UnwatchRejectionReason,
    pub subscription_token: SubscriptionToken,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum PinRejectionReason {
    GenerationUnknown,
    NodeUnknown,
    PinLabelInUse,
    PinSlotExhausted,
    InternalError,
    EnvironmentRetirementInFlight,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum UnpinRejectionReason {
    PinLabelUnknown,
    NodeUnknown,
    GenerationNotPinned,
    InternalError,
    EnvironmentRetirementInFlight,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum RetireRejectionReason {
    GenerationUnknown,
    NodeUnknown,
    GenerationActive,
    GenerationPinned,
    InternalError,
    EnvironmentRetirementInFlight,
}
/// Why the target tools could not be set or read: the store refused the
/// write, or the read.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum TargetToolsRejectionReason {
    StoreUnwritable,
    StoreUnreadable,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum TestRejectionReason {
    ClusterUnknown,
    NodeUnknown,
    VmHostNotDeclaredForNode,
    HostDeclaresNoVmHost,
    NoTestDefaults,
    LiveNotYetEnabled,
    SubstrateUnavailable,
    InternalError,
}
runtime_newtype!(RejectedDeploy, DeploymentRecord);
// A deploy refusal that names no deployment, because at the moment of refusal
// there is none to name. `RejectedDeploy` carries the record it rejected;
// this carries only what happened, in the shape every other meta refusal has.
marked_refusal!(RefusedDeploy, MarkedDeployRefusal, deploy_refusal_reason: DeployRefusalReason);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeployRefusalReason {
    ContinuationBudgetExhausted,
    NoCorrelatedDeployment,
    DurableWriteFailed,
    UnsupportedDeployAction,
}
marked_refusal!(RejectedArchive, MarkedArchiveRejection, archive_rejection_reason: ArchiveRejectionReason);
/// The record as archived, its terminal included.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AppliedArchive {
    pub deployment_record: DeploymentRecord,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum ArchiveRejectionReason {
    NodeUnknown,
    DeploymentUnknown,
    NodeMismatch,
    AlreadyTerminal,
    NoDurableJob,
    NotSameHostActivation,
    ActivationUnitHeld,
    ActivationUnitUnreadable,
    InternalError,
    DeploymentPipelineRunning,
}
runtime_text!(RunningSystemLink);
runtime_text!(SystemProfileLink);
runtime_text!(BootLoaderDirectory);
runtime_text!(FirmwareVariableDirectory);
runtime_text!(HomeLinkPath);
runtime_text!(ObservedPath);
runtime_text!(ObservationFailure);
runtime_text!(LoaderDefaultEntry);
runtime_text!(FirmwareDefaultEntry);
runtime_text!(FirmwareOneShotEntry);
/// The owner's word that a failed host activation of a deployment left its
/// closure on the node, with the route and the places on the node that show
/// it. Every place is the request's, never derived.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ReconcileRequest {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_identifier: DeploymentIdentifier,
    pub closure_path: ClosurePath,
    pub deployment_transport: DeploymentTransport,
    pub node_observation_source: NodeObservationSource,
}
/// Where on the node each observation is read: the link to the running
/// system, the system profile, the systemd-boot directory holding
/// `loader.conf` and `entries/`, the firmware variable directory, and the link
/// to each named user's live Home.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct NodeObservationSource {
    pub running_system_link: RunningSystemLink,
    pub system_profile_link: SystemProfileLink,
    pub boot_loader_directory: BootLoaderDirectory,
    pub firmware_variable_directory: FirmwareVariableDirectory,
    pub home_link_vector: Vec<HomeLink>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct HomeLink {
    pub user_name: UserName,
    pub home_link_path: HomeLinkPath,
}
/// What one link on the node resolves to, against the request's closure.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum LinkReading {
    Closure,
    Other(ObservedPath),
    Unreadable(ObservationFailure),
}
/// The entry the next boot takes and the system that entry boots: the one-shot
/// firmware entry when set, else the firmware default, else `loader.conf`'s.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct BootSelection {
    pub optional_loader_default_entry: Option<LoaderDefaultEntry>,
    pub optional_firmware_default_entry: Option<FirmwareDefaultEntry>,
    pub optional_firmware_one_shot_entry: Option<FirmwareOneShotEntry>,
    pub selected_system: LinkReading,
}
/// A user's live Home, and whether the request's closure embeds it.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum HomeReading {
    Embedded(ObservedPath),
    NotEmbedded(ObservedPath),
    Unreadable(ObservationFailure),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct HomeObservation {
    pub user_name: UserName,
    pub home_reading: HomeReading,
}
/// Each observation of the node, read on its own.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct NodeObservation {
    pub running_system: LinkReading,
    pub system_profile: LinkReading,
    pub boot_selection: BootSelection,
    pub home_observation_vector: Vec<HomeObservation>,
}
/// The record as it stands, its failed terminal unchanged, the generation as
/// recorded, the observation it was recorded from, and the generations that
/// left Current or BootPending for Recent.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AppliedReconciliation {
    pub deployment_record: DeploymentRecord,
    pub generation: Generation,
    pub node_observation: NodeObservation,
    pub demoted_generation_vector: Vec<GenerationIdentifier>,
    pub state_marker: StateMarker,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum RejectedReconciliation {
    Marked(MarkedReconciliationRejection),
    CommitSequenceUnreadable,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct MarkedReconciliationRejection {
    pub reconcile_rejection_reason: ReconcileRejectionReason,
    pub optional_node_observation: Option<NodeObservation>,
    pub state_marker: StateMarker,
}
impl MarkedRefusal for RejectedReconciliation {
    type Reason = (ReconcileRejectionReason, Option<NodeObservation>);

    fn marked(
        (reconcile_rejection_reason, optional_node_observation): Self::Reason,
        state_marker: StateMarker,
    ) -> Self {
        Self::Marked(MarkedReconciliationRejection {
            reconcile_rejection_reason,
            optional_node_observation,
            state_marker,
        })
    }

    fn commit_sequence_unreadable() -> Self {
        Self::CommitSequenceUnreadable
    }
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum ReconcileRejectionReason {
    NodeUnknown,
    DeploymentUnknown,
    NodeMismatch,
    NotLiveActivation,
    GenerationRecorded,
    DeploymentInFlight,
    ObservationSourceInvalid,
    NodeUnreadable,
    ClosureNotLive,
    InternalError,
    ClosureUnbound,
    DeploymentSuperseded,
}
marked_refusal!(RejectedPin, MarkedPinRejection, pin_rejection_reason: PinRejectionReason);
marked_refusal!(RejectedUnpin, MarkedUnpinRejection, unpin_rejection_reason: UnpinRejectionReason);
marked_refusal!(RejectedRetire, MarkedRetireRejection, retire_rejection_reason: RetireRejectionReason);
marked_refusal!(RejectedTest, MarkedTestRejection, test_rejection_reason: TestRejectionReason);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub struct ConfigurationReceipt {
    pub configuration: crate::NexusConfiguration,
    pub meta_configure_occurred: bool,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum ConfigurationRejectionReason {
    OrdinaryConfigureClosed,
    InvalidConfiguration,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ConfigurationRejection {
    pub reason: ConfigurationRejectionReason,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum OrdinaryIngress {
    Configure(crate::NexusConfiguration),
    QueryGenerations(GenerationSelection),
    QueryTestRuns(TestRunLookup),
    QueryEventLog(EventLogRange),
    WatchDeployments(DeploymentWatch),
    WatchCacheRetention(CacheRetentionWatch),
    Unwatch(SubscriptionClose),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum OrdinaryEgress {
    Configured(ConfigurationReceipt),
    ConfigurationRejected(ConfigurationRejection),
    GenerationsQueried(GenerationListing),
    EventLogQueried(EventLogPage),
    TestRunsQueried(TestRunListing),
    DeploymentsWatched(SubscriptionOpened),
    CacheRetentionWatched(SubscriptionOpened),
    Unwatched(SubscriptionClosed),
    QueryRejected(RejectedQuery),
    WatchRejected(RejectedWatch),
    UnwatchRejected(RejectedUnwatch),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum MetaIngress {
    Configure(crate::NexusConfiguration),
    ReverseConfiguration,
    Deploy(DeploySubmission),
    Pin(PinRequest),
    Unpin(UnpinRequest),
    Retire(RetireRequest),
    RetireUserEnvironment(UserEnvironmentRetirement),
    Test(TestRequest),
    Archive(ArchiveRequest),
    Reconcile(ReconcileRequest),
    SetTargetTool(crate::TargetToolSetting),
    SetTargetLayout(meta_signal_lojix::TargetLayout),
    ReadTargetTools,
    ReadTargetLayout,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum MetaEgress {
    Configured(ConfigurationReceipt),
    ConfigurationRejected(ConfigurationRejection),
    ConfigurationReversed(ConfigurationReceipt),
    DeployAccepted(DeployHandle),
    DeployRejected(RejectedDeploy),
    DeployRefused(RefusedDeploy),
    DeployTerminal(DeploymentRecord),
    Pinned(AppliedPin),
    PinRejected(RejectedPin),
    Unpinned(AppliedUnpin),
    UnpinRejected(RejectedUnpin),
    Retired(AppliedRetire),
    RetireRejected(RejectedRetire),
    Tested(AcceptedTest),
    TestRejected(RejectedTest),
    Archived(AppliedArchive),
    ArchiveRejected(RejectedArchive),
    Reconciled(AppliedReconciliation),
    ReconcileRejected(RejectedReconciliation),
    TargetToolSet(crate::TargetTools),
    TargetToolsRead(crate::TargetTools),
    TargetLayoutSet(meta_signal_lojix::TargetLayout),
    TargetLayoutRead(meta_signal_lojix::TargetLayout),
    TargetLayoutRejected(meta_signal_lojix::TargetLayoutRejectionReason),
    TargetToolsRejected(TargetToolsRejectionReason),
}
runtime_newtype!(LiveSetTable, Vec<LiveGeneration>);
runtime_newtype!(DeploymentRecordTable, Vec<DeploymentRecord>);
runtime_newtype!(IdentifierAllocationTable, Vec<IdentifierAllocation>);
runtime_newtype!(DeploymentOutboxTable, Vec<DeploymentOutboxRecord>);
runtime_newtype!(
    UserEnvironmentRetirementJobTable,
    Vec<UserEnvironmentRetirementJob>
);
runtime_newtype!(PendingTransitionIntentTable, Vec<PendingTransitionIntent>);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LiveGeneration {
    pub deployment_identifier: DeploymentIdentifier,
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deployment_environment: DeploymentEnvironment,
    pub generation_artifact: GenerationArtifact,
    pub activation_effect: ActivationEffect,
    pub generation_slot: GenerationSlot,
    pub closure_path: ClosurePath,
    pub source_revision_record: SourceRevisionRecord,
}
runtime_newtype!(GcRootsTable, Vec<GcRoot>);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct GcRoot {
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub generation_slot: GenerationSlot,
    pub closure_path: ClosurePath,
    pub optional_pin_label: Option<PinLabel>,
}
runtime_newtype!(EventLogTable, Vec<EventLogEntry>);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct EventLogEntry {
    pub event_log_position: EventLogPosition,
    pub logged_event: LoggedEvent,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum LoggedEvent {
    Deployment(DeploymentPhaseEvent),
    CacheRetention(CacheRetentionTransitionEvent),
    Container(ContainerLifecycleRecord),
}
runtime_newtype!(ContainerLifecycleTable, Vec<ContainerLifecycleRecord>);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ContainerLifecycleRecord {
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub container_name: ContainerName,
    pub container_state: ContainerState,
    pub event_log_position: EventLogPosition,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PersistedFlakeInputReference {
    pub url: String,
    pub nix_archive_hash: String,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PersistedFlakeInputOverride {
    pub string: String,
    pub persisted_flake_input_reference: PersistedFlakeInputReference,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeployResumeStage {
    ResolveFlakeAuth,
    MaterializeHorizon,
    RecordBuilding,
    NixEval,
    NixBuild,
    CopyClosure,
    ActivateGeneration,
    RecordGenerationActivated,
    FinishDeployment,
    ReadHomes,
    CopyWithHomes,
    ActivateWithHomes,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub struct DeployJob {
    pub deployment_identifier: DeploymentIdentifier,
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub deploy_job_phase: DeployJobPhase,
    pub optional_closure_path: Option<ClosurePath>,
    pub source_revision_policy: SourceRevisionPolicy,
    pub flake_reference: FlakeReference,
    pub optional_flake_reference: Option<FlakeReference>,
    pub resolved_revision: Option<String>,
    pub deployment_transport: DeploymentTransport,
    pub deployment_input_mode: DeploymentInputMode,
    pub deployment_output_selector: DeploymentOutputSelector,
    pub activation_backend: ActivationBackend,
    pub optional_nix_builder_spec: Option<NixBuilderSpec>,
    pub boot_once_unit: Option<String>,
    pub optional_generation_slot: Option<GenerationSlot>,
    pub persisted_flake_input_override_vector: Vec<PersistedFlakeInputOverride>,
    pub deploy_resume_stage: DeployResumeStage,
    pub optional_phase_receipt: Option<PhaseReceipt>,
    pub optional_deploy_submission: Option<DeploySubmission>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct UserEnvironmentRetirementJob {
    pub deployment_identifier: DeploymentIdentifier,
    pub generation_identifier: GenerationIdentifier,
    pub cluster_name: ClusterName,
    pub node_name: NodeName,
    pub user_name: UserName,
    pub deployment_transport: DeploymentTransport,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Copy)]
pub enum DeployJobPhase {
    Submitted,
    Building,
    Built,
    Copying,
    Activating,
    Activated,
    Failed,
}
runtime_newtype!(TestRunTable, Vec<StoredTestRun>);
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct StoredTestRun {
    pub test_run_identifier: TestRunIdentifier,
    pub cluster_name: ClusterName,
    pub node: NodeName,
    pub host: NodeName,
    pub test_mode: TestMode,
    pub test_run_phase: TestRunPhase,
    pub test_outcome: TestOutcome,
    pub optional_closure_path: Option<ClosurePath>,
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum Input {
    Read(MemoryReadInput),
    Write(MemoryWriteInput),
}
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
pub enum Output {
    ReadCompleted(MemoryReadOutput),
    WriteCompleted(MemoryWriteOutput),
}

impl triad_runtime::MemoryWriteInput for MemoryWriteInput {}
impl triad_runtime::MemoryWriteOutput for MemoryWriteOutput {}
impl triad_runtime::MemoryReadInput for MemoryReadInput {}
impl triad_runtime::MemoryReadOutput for MemoryReadOutput {}
