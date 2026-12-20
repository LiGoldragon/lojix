//! Direct typed boundary between generated contracts and the runtime model.
//!
//! The daemon maps named fields without a Datom or textual intermediate.

use crate::Payload;
use crate::inspected_text::{NixStorePath, StoreItemShape};
use crate::runtime_model as memory;
use meta_signal_lojix as owner;
use signal_lojix as ordinary;

#[derive(Debug, thiserror::Error)]
#[error("generated contract value cannot be represented by the lojix runtime model")]
pub struct WireShapeError;

pub trait Lowerable<T> {
    fn lower(self) -> Result<T, WireShapeError>;
}
pub trait Raisable<T> {
    fn raise(self) -> Result<T, WireShapeError>;
}
impl Lowerable<horizon_lib::HorizonDefinition> for horizon_lib::HorizonDefinition {
    fn lower(self) -> Result<horizon_lib::HorizonDefinition, WireShapeError> {
        Ok(self)
    }
}
impl Raisable<horizon_lib::HorizonDefinition> for horizon_lib::HorizonDefinition {
    fn raise(self) -> Result<horizon_lib::HorizonDefinition, WireShapeError> {
        Ok(self)
    }
}
impl Lowerable<ordinary::LojixNexusConfiguration> for ordinary::LojixNexusConfiguration {
    fn lower(self) -> Result<ordinary::LojixNexusConfiguration, WireShapeError> {
        Ok(self)
    }
}
/// The target tools cross the owner seam without changing their roles.
impl Lowerable<owner::TargetToolSetting> for owner::TargetToolSetting {
    fn lower(self) -> Result<owner::TargetToolSetting, WireShapeError> {
        Ok(self)
    }
}
impl Raisable<ordinary::DeploymentHomes> for ordinary::DeploymentHomes {
    fn raise(self) -> Result<ordinary::DeploymentHomes, WireShapeError> {
        Ok(self)
    }
}
impl Raisable<owner::TargetTools> for owner::TargetTools {
    fn raise(self) -> Result<owner::TargetTools, WireShapeError> {
        Ok(self)
    }
}

impl From<WireShapeError> for crate::Error {
    fn from(error: WireShapeError) -> Self {
        Self::Wire(error.to_string())
    }
}
impl Lowerable<String> for String {
    fn lower(self) -> Result<String, WireShapeError> {
        Ok(self)
    }
}
impl Lowerable<bool> for bool {
    fn lower(self) -> Result<bool, WireShapeError> {
        Ok(self)
    }
}
impl Raisable<bool> for bool {
    fn raise(self) -> Result<bool, WireShapeError> {
        Ok(self)
    }
}
impl Raisable<String> for String {
    fn raise(self) -> Result<String, WireShapeError> {
        Ok(self)
    }
}

impl<P, R> Lowerable<Option<R>> for Option<P>
where
    P: Lowerable<R>,
{
    fn lower(self) -> Result<Option<R>, WireShapeError> {
        self.map(Lowerable::lower).transpose()
    }
}
impl<P, R> Raisable<Option<P>> for Option<R>
where
    R: Raisable<P>,
{
    fn raise(self) -> Result<Option<P>, WireShapeError> {
        self.map(Raisable::raise).transpose()
    }
}
impl<P, R> Lowerable<Vec<R>> for Vec<P>
where
    P: Lowerable<R>,
{
    fn lower(self) -> Result<Vec<R>, WireShapeError> {
        self.into_iter().map(Lowerable::lower).collect()
    }
}
impl<P, R> Raisable<Vec<P>> for Vec<R>
where
    R: Raisable<P>,
{
    fn raise(self) -> Result<Vec<P>, WireShapeError> {
        self.into_iter().map(Raisable::raise).collect()
    }
}

macro_rules! text_value {
    ($head:ident) => {
        text_value!(ordinary::$head);
    };
    ($contract:ident::$head:ident) => {
        impl Lowerable<memory::$head> for $contract::$head {
            fn lower(self) -> Result<memory::$head, WireShapeError> {
                Ok(memory::$head::new(self.0))
            }
        }
        impl Raisable<$contract::$head> for memory::$head {
            fn raise(self) -> Result<$contract::$head, WireShapeError> {
                Ok($contract::$head(self.into_payload()))
            }
        }
    };
}
macro_rules! integer_value {
    ($head:ident) => {
        impl Lowerable<memory::$head> for ordinary::$head {
            fn lower(self) -> Result<memory::$head, WireShapeError> {
                Ok(memory::$head::new(
                    u64::try_from(self.0).map_err(|_| WireShapeError)?,
                ))
            }
        }
        impl Raisable<ordinary::$head> for memory::$head {
            fn raise(self) -> Result<ordinary::$head, WireShapeError> {
                Ok(ordinary::$head(
                    i64::try_from(self.into_payload()).map_err(|_| WireShapeError)?,
                ))
            }
        }
    };
}
impl Lowerable<bool> for ordinary::DetailTruncated {
    fn lower(self) -> Result<bool, WireShapeError> {
        Ok(self.0)
    }
}
impl Raisable<ordinary::DetailTruncated> for bool {
    fn raise(self) -> Result<ordinary::DetailTruncated, WireShapeError> {
        Ok(ordinary::DetailTruncated(self))
    }
}

macro_rules! shared_unit_enum { ($name:ident { $($variant:ident),+ $(,)? }) => {
    impl Lowerable<memory::$name> for ordinary::$name {
        fn lower(self) -> Result<memory::$name, WireShapeError> { Ok(match self { $(ordinary::$name::$variant => memory::$name::$variant),+ }) }
    }
    impl Raisable<ordinary::$name> for memory::$name {
        fn raise(self) -> Result<ordinary::$name, WireShapeError> { Ok(match self { $(memory::$name::$variant => ordinary::$name::$variant),+ }) }
    }
}; }
macro_rules! owner_unit_enum { ($name:ident { $($variant:ident),+ $(,)? }) => {
    impl Lowerable<memory::$name> for owner::$name {
        fn lower(self) -> Result<memory::$name, WireShapeError> { Ok(match self { $(owner::$name::$variant => memory::$name::$variant),+ }) }
    }
    impl Raisable<owner::$name> for memory::$name {
        fn raise(self) -> Result<owner::$name, WireShapeError> { Ok(match self { $(memory::$name::$variant => owner::$name::$variant),+ }) }
    }
}; }
macro_rules! shared_struct { ($public:ident => $runtime:ident { $($pf:ident => $rf:ident),+ $(,)? }) => {
    impl Lowerable<memory::$runtime> for ordinary::$public {
        fn lower(self) -> Result<memory::$runtime, WireShapeError> { Ok(memory::$runtime { $($rf: self.$pf.lower()?),+ }) }
    }
    impl Raisable<ordinary::$public> for memory::$runtime {
        fn raise(self) -> Result<ordinary::$public, WireShapeError> { Ok(ordinary::$public { $($pf: self.$rf.raise()?),+ }) }
    }
}; }
macro_rules! owner_struct { ($public:ident => $runtime:ident { $($pf:ident => $rf:ident),+ $(,)? }) => {
    impl Lowerable<memory::$runtime> for owner::$public {
        fn lower(self) -> Result<memory::$runtime, WireShapeError> { Ok(memory::$runtime { $($rf: self.$pf.lower()?),+ }) }
    }
    impl Raisable<owner::$public> for memory::$runtime {
        fn raise(self) -> Result<owner::$public, WireShapeError> { Ok(owner::$public { $($pf: self.$rf.raise()?),+ }) }
    }
}; }
macro_rules! shared_raise_struct { ($public:ident => $runtime:ident { $($pf:ident => $rf:ident),+ $(,)? }) => {
    impl Raisable<ordinary::$public> for memory::$runtime {
        fn raise(self) -> Result<ordinary::$public, WireShapeError> { Ok(ordinary::$public { $($pf: self.$rf.raise()?),+ }) }
    }
}; }
macro_rules! owner_raise_struct { ($public:ident => $runtime:ident { $($pf:ident => $rf:ident),+ $(,)? }) => {
    impl Raisable<owner::$public> for memory::$runtime {
        fn raise(self) -> Result<owner::$public, WireShapeError> { Ok(owner::$public { $($pf: self.$rf.raise()?),+ }) }
    }
}; }

// A refusal is raised as its marked shape, or as the refusal that names no
// state when the store could not read its commit sequence (fzvh).
macro_rules! shared_raise_refusal { ($refusal:ident, $marked:ident { $($pf:ident => $rf:ident),+ $(,)? }) => {
    shared_raise_struct!($marked => $marked { $($pf => $rf),+ });
    impl Raisable<ordinary::$refusal> for memory::$refusal {
        fn raise(self) -> Result<ordinary::$refusal, WireShapeError> {
            Ok(match self {
                memory::$refusal::Marked(marked) => ordinary::$refusal::Marked(marked.raise()?),
                memory::$refusal::CommitSequenceUnreadable => ordinary::$refusal::CommitSequenceUnreadable,
            })
        }
    }
}; }
macro_rules! owner_raise_refusal { ($refusal:ident, $marked:ident { $($pf:ident => $rf:ident),+ $(,)? }) => {
    owner_raise_struct!($marked => $marked { $($pf => $rf),+ });
    impl Raisable<owner::$refusal> for memory::$refusal {
        fn raise(self) -> Result<owner::$refusal, WireShapeError> {
            Ok(match self {
                memory::$refusal::Marked(marked) => owner::$refusal::Marked(marked.raise()?),
                memory::$refusal::CommitSequenceUnreadable => owner::$refusal::CommitSequenceUnreadable,
            })
        }
    }
}; }

text_value!(ClusterName);
text_value!(NodeName);
text_value!(UserName);
text_value!(PinLabel);
text_value!(CommandProgram);
text_value!(CommandArgument);
text_value!(FailureDetail);
text_value!(ClosurePath);
text_value!(owner::RunningSystemLink);
text_value!(owner::SystemProfileLink);
text_value!(owner::BootLoaderDirectory);
text_value!(owner::FirmwareVariableDirectory);
text_value!(owner::HomeLinkPath);
text_value!(owner::ObservedPath);
text_value!(owner::ObservationFailure);
text_value!(owner::LoaderDefaultEntry);
text_value!(owner::FirmwareDefaultEntry);
text_value!(owner::FirmwareOneShotEntry);
text_value!(FlakeReference);
text_value!(NixStoreUri);
text_value!(SshDestination);
text_value!(FlakeAttribute);
text_value!(NixBuilderSpec);
text_value!(NixSystem);
text_value!(ProposalSource);
text_value!(SecretsDirectory);
text_value!(ImmutableRevision);
integer_value!(DeploymentIdentifier);
integer_value!(GenerationIdentifier);
integer_value!(TestRunIdentifier);
integer_value!(SubscriptionToken);
integer_value!(EventLogPosition);
integer_value!(ExitCode);
integer_value!(CommitSequence);
integer_value!(StateDigest);

shared_unit_enum!(HistoricalUserEnvironmentAction {
    ActivateNow,
    Realize,
    SetProfile
});
shared_unit_enum!(CacheRetentionTransition {
    Demoted,
    Retired,
    Pinned,
    Promoted,
    Unpinned,
    Evicted
});
shared_unit_enum!(FailureStage {
    HermeticCheck,
    BringUp,
    Assert,
    Deploy,
    TearDown
});
shared_unit_enum!(HostDeployAction {
    TestActivation,
    ScheduleBootOnce,
    Realize,
    SetBootProfile,
    Evaluate,
    ActivateNow
});
shared_unit_enum!(UnwatchRejectionReason {
    SubscriptionTokenUnknown,
    SubscriptionAlreadyClosed
});
shared_unit_enum!(GenerationSlot {
    Pinned,
    Recent,
    Rollback,
    BootPending,
    Current
});
shared_unit_enum!(HostComposition {
    CompleteHost,
    BaseHost
});
shared_unit_enum!(DeploymentPhase {
    Built,
    Completed,
    Failed,
    Copying,
    Rejected,
    Activated,
    Submitted,
    Building,
    Activating
});
shared_unit_enum!(DeploymentInputMode { Horizon, Direct });
shared_unit_enum!(TestRunPhase {
    Submitted,
    BringingUp,
    TearingDown,
    Completed,
    Deploying,
    Asserting,
    Failed
});
shared_unit_enum!(WatchRejectionReason {
    MalformedWatch,
    SubscriptionLimitReached,
    StreamUnavailable
});
shared_unit_enum!(GenerationArtifact {
    BaseHost,
    CompleteHost,
    UserEnvironment
});
shared_unit_enum!(DeploymentLifecycle {
    Failed,
    Rejected,
    Completed,
    Building,
    Activating,
    Submitted,
    Copying,
    Activated,
    Built
});
shared_unit_enum!(ActivationEffect {
    ProfileOnly,
    BootOnceProfile,
    TestActivation,
    LiveActivation,
    BootProfile,
    UserEnvironmentRetirement
});
shared_unit_enum!(TestMode { Hermetic, Live });
shared_unit_enum!(QueryRejectionReason {
    MalformedSelector,
    EventLogPositionOutOfRange,
    GenerationUnknown,
    NodeUnknown,
    StoreUnreadable
});
shared_unit_enum!(SourceRevisionPolicy {
    ResolveAndRecord,
    RequireImmutable,
    NoFlakeSource
});
shared_unit_enum!(DeploymentFailureStage {
    Build,
    Eval,
    MaterializeHorizon,
    Daemon,
    Activate,
    CopyClosure,
    Admission,
    FlakeAuth,
    ReadHomes
});
shared_unit_enum!(DeploymentTerminalReason {
    NodeUnknown,
    FlakeReferenceMalformed,
    ProposalSourceUnreachable,
    DeploymentInFlight,
    InvalidDeploymentRouting,
    UnsupportedDeployAction,
    InternalError,
    ClusterUnknown,
    ActivationFailed,
    BuilderUnreachable,
    SubstituterUnreachable,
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
    HomeActivationsUnreadable
});
owner_unit_enum!(TargetToolsRejectionReason {
    StoreUnwritable,
    StoreUnreadable
});
owner_unit_enum!(PinRejectionReason {
    PinSlotExhausted,
    InternalError,
    NodeUnknown,
    PinLabelInUse,
    GenerationUnknown,
    EnvironmentRetirementInFlight
});
owner_unit_enum!(RetireRejectionReason {
    NodeUnknown,
    GenerationUnknown,
    GenerationPinned,
    InternalError,
    GenerationActive,
    EnvironmentRetirementInFlight
});
owner_unit_enum!(UnpinRejectionReason {
    GenerationNotPinned,
    PinLabelUnknown,
    InternalError,
    NodeUnknown,
    EnvironmentRetirementInFlight
});
owner_unit_enum!(ArchiveRejectionReason {
    NodeUnknown,
    DeploymentUnknown,
    NodeMismatch,
    AlreadyTerminal,
    NoDurableJob,
    NotSameHostActivation,
    ActivationUnitHeld,
    ActivationUnitUnreadable,
    InternalError,
    DeploymentPipelineRunning
});
owner_unit_enum!(ReconcileRejectionReason {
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
    DeploymentSuperseded
});
owner_unit_enum!(DeployRefusalReason {
    ContinuationBudgetExhausted,
    NoCorrelatedDeployment,
    DurableWriteFailed,
    UnsupportedDeployAction
});
owner_unit_enum!(TestRejectionReason {
    SubstrateUnavailable,
    NoTestDefaults,
    ClusterUnknown,
    HostDeclaresNoVmHost,
    LiveNotYetEnabled,
    NodeUnknown,
    VmHostNotDeclaredForNode,
    InternalError
});

macro_rules! shared_unary_enum { ($name:ident { $($variant:ident($public:ty => $runtime:ty)),+ $(,)? }) => {
    impl Lowerable<memory::$name> for ordinary::$name {
        fn lower(self) -> Result<memory::$name, WireShapeError> { Ok(match self { $(ordinary::$name::$variant(value) => memory::$name::$variant(<$public as Lowerable<$runtime>>::lower(value)?)),+ }) }
    }
    impl Raisable<ordinary::$name> for memory::$name {
        fn raise(self) -> Result<ordinary::$name, WireShapeError> { Ok(match self { $(memory::$name::$variant(value) => ordinary::$name::$variant(<$runtime as Raisable<$public>>::raise(value)?)),+ }) }
    }
}; }
macro_rules! owner_unary_enum { ($name:ident { $($variant:ident($public:ty => $runtime:ty)),+ $(,)? }) => {
    impl Lowerable<memory::$name> for owner::$name {
        fn lower(self) -> Result<memory::$name, WireShapeError> { Ok(match self { $(owner::$name::$variant(value) => memory::$name::$variant(<$public as Lowerable<$runtime>>::lower(value)?)),+ }) }
    }
    impl Raisable<owner::$name> for memory::$name {
        fn raise(self) -> Result<owner::$name, WireShapeError> { Ok(match self { $(memory::$name::$variant(value) => owner::$name::$variant(<$runtime as Raisable<$public>>::raise(value)?)),+ }) }
    }
}; }

impl Lowerable<memory::SecretsInput> for ordinary::SecretsInput {
    fn lower(self) -> Result<memory::SecretsInput, WireShapeError> {
        Ok(match self {
            Self::NoSecrets => memory::SecretsInput::NoSecrets,
            Self::SecretsDirectory(value) => memory::SecretsInput::SecretsDirectory(value.lower()?),
        })
    }
}
impl Raisable<ordinary::SecretsInput> for memory::SecretsInput {
    fn raise(self) -> Result<ordinary::SecretsInput, WireShapeError> {
        Ok(match self {
            Self::NoSecrets => ordinary::SecretsInput::NoSecrets,
            Self::SecretsDirectory(value) => {
                ordinary::SecretsInput::SecretsDirectory(value.raise()?)
            }
        })
    }
}
impl Lowerable<memory::RequestedDeploymentAction> for ordinary::RequestedDeploymentAction {
    fn lower(self) -> Result<memory::RequestedDeploymentAction, WireShapeError> {
        Ok(match self {
            Self::Host(value) => memory::RequestedDeploymentAction::Host(value.lower()?),
            Self::HistoricalUserEnvironment(value) => {
                memory::RequestedDeploymentAction::HistoricalUserEnvironment(value.lower()?)
            }
            Self::UserEnvironmentRetirement => {
                memory::RequestedDeploymentAction::UserEnvironmentRetirement
            }
        })
    }
}
impl Raisable<ordinary::RequestedDeploymentAction> for memory::RequestedDeploymentAction {
    fn raise(self) -> Result<ordinary::RequestedDeploymentAction, WireShapeError> {
        Ok(match self {
            Self::Host(value) => ordinary::RequestedDeploymentAction::Host(value.raise()?),
            Self::HistoricalUserEnvironment(value) => {
                ordinary::RequestedDeploymentAction::HistoricalUserEnvironment(value.raise()?)
            }
            Self::UserEnvironmentRetirement => {
                ordinary::RequestedDeploymentAction::UserEnvironmentRetirement
            }
        })
    }
}
impl Lowerable<memory::TestOutcome> for ordinary::TestOutcome {
    fn lower(self) -> Result<memory::TestOutcome, WireShapeError> {
        Ok(match self {
            Self::Pending => memory::TestOutcome::Pending,
            Self::Passed => memory::TestOutcome::Passed,
            Self::Failed(value) => memory::TestOutcome::Failed(value.lower()?),
        })
    }
}
impl Raisable<ordinary::TestOutcome> for memory::TestOutcome {
    fn raise(self) -> Result<ordinary::TestOutcome, WireShapeError> {
        Ok(match self {
            Self::Pending => ordinary::TestOutcome::Pending,
            Self::Passed => ordinary::TestOutcome::Passed,
            Self::Failed(value) => ordinary::TestOutcome::Failed(value.raise()?),
        })
    }
}
impl Lowerable<memory::DeploymentEnvironment> for ordinary::DeploymentEnvironment {
    fn lower(self) -> Result<memory::DeploymentEnvironment, WireShapeError> {
        Ok(match self {
            Self::HostEnvironment => memory::DeploymentEnvironment::HostEnvironment,
            Self::UserEnvironment(value) => {
                memory::DeploymentEnvironment::UserEnvironment(value.lower()?)
            }
        })
    }
}
impl Raisable<ordinary::DeploymentEnvironment> for memory::DeploymentEnvironment {
    fn raise(self) -> Result<ordinary::DeploymentEnvironment, WireShapeError> {
        Ok(match self {
            Self::HostEnvironment => ordinary::DeploymentEnvironment::HostEnvironment,
            Self::UserEnvironment(value) => {
                ordinary::DeploymentEnvironment::UserEnvironment(value.raise()?)
            }
        })
    }
}
impl Lowerable<memory::HostSelection> for ordinary::HostSelection {
    fn lower(self) -> Result<memory::HostSelection, WireShapeError> {
        Ok(match self {
            Self::DefaultHost => memory::HostSelection::DefaultHost,
            Self::OnHost(value) => memory::HostSelection::OnHost(value.lower()?),
        })
    }
}
impl Raisable<ordinary::HostSelection> for memory::HostSelection {
    fn raise(self) -> Result<ordinary::HostSelection, WireShapeError> {
        Ok(match self {
            Self::DefaultHost => ordinary::HostSelection::DefaultHost,
            Self::OnHost(value) => ordinary::HostSelection::OnHost(value.raise()?),
        })
    }
}
impl Lowerable<memory::DeploymentTerminal> for ordinary::DeploymentTerminal {
    fn lower(self) -> Result<memory::DeploymentTerminal, WireShapeError> {
        Ok(match self {
            Self::Succeeded => memory::DeploymentTerminal::Succeeded,
            Self::Failed(value) => memory::DeploymentTerminal::Failed(value.lower()?),
            Self::Rejected(value) => memory::DeploymentTerminal::Rejected(value.lower()?),
        })
    }
}
impl Raisable<ordinary::DeploymentTerminal> for memory::DeploymentTerminal {
    fn raise(self) -> Result<ordinary::DeploymentTerminal, WireShapeError> {
        Ok(match self {
            Self::Succeeded => ordinary::DeploymentTerminal::Succeeded,
            Self::Failed(value) => ordinary::DeploymentTerminal::Failed(value.raise()?),
            Self::Rejected(value) => ordinary::DeploymentTerminal::Rejected(value.raise()?),
        })
    }
}
shared_unary_enum!(GenerationSelection {
    ByNode(ordinary::NodeSelector => memory::NodeSelector),
    ByDeployment(ordinary::DeploymentLookup => memory::DeploymentLookup),
    ByGeneration(ordinary::GenerationLookup => memory::GenerationLookup)
});
owner_unary_enum!(TestRequest {
    Run(owner::TestRun => memory::TestRun), Check(owner::QuickCheck => memory::QuickCheck)
});
impl Lowerable<memory::NodeSelection> for owner::NodeSelection {
    fn lower(self) -> Result<memory::NodeSelection, WireShapeError> {
        Ok(match self {
            Self::All => memory::NodeSelection::All,
            Self::Nodes(value) => memory::NodeSelection::Nodes(value.lower()?),
        })
    }
}
impl Raisable<owner::NodeSelection> for memory::NodeSelection {
    fn raise(self) -> Result<owner::NodeSelection, WireShapeError> {
        Ok(match self {
            Self::All => owner::NodeSelection::All,
            Self::Nodes(value) => owner::NodeSelection::Nodes(value.raise()?),
        })
    }
}

shared_struct!(DeploymentTransport => DeploymentTransport { nix_store_uri => nix_store_uri, ssh_destination => ssh_destination });
shared_struct!(TestExecutionProfile => TestExecutionProfile { test_mode => test_mode, nix_system => nix_system, deployment_output_selector => deployment_output_selector, deployment_transport_option => optional_deployment_transport });
shared_struct!(DatabaseMarker => StateMarker { commit_sequence => commit_sequence, state_digest => state_digest });
shared_struct!(NodeSelector => NodeSelector { cluster_name => cluster_name, node_name => node_name, requested_generation_artifact_option => optional_generation_artifact });
shared_struct!(EventLogRange => EventLogRange { first_event_log_position => from, second_event_log_position => until });
shared_struct!(TestRunLookup => TestRunLookup { cluster_name => cluster_name, node_name => node_name, test_run_identifier_option => optional_test_run_identifier });
shared_struct!(DeploymentWatch => DeploymentWatch { deployment_identifier_option => optional_deployment_identifier, cluster_name_option => optional_cluster_name, node_name_option => optional_node_name });
shared_struct!(CacheRetentionWatch => CacheRetentionWatch { cluster_name_option => optional_cluster_name, node_name_option => optional_node_name });
shared_struct!(DeploymentFailure => DeploymentFailure { deployment_failure_stage => deployment_failure_stage, deployment_terminal_reason => deployment_terminal_reason, failure_evidence_option => optional_failure_evidence });
shared_struct!(FailureEvidence => FailureEvidence { failed_command_option => optional_failed_command, failure_detail => failure_detail, detail_truncated => detail_truncated });
shared_struct!(FailedCommand => FailedCommand { command_program => command_program, command_argument_vector => command_argument_vector, exit_code_option => optional_exit_code });

impl Lowerable<memory::GenerationLookup> for ordinary::GenerationLookup {
    fn lower(self) -> Result<memory::GenerationLookup, WireShapeError> {
        Ok(memory::GenerationLookup::new(
            self.generation_identifier.lower()?,
        ))
    }
}
impl Raisable<ordinary::GenerationLookup> for memory::GenerationLookup {
    fn raise(self) -> Result<ordinary::GenerationLookup, WireShapeError> {
        Ok(ordinary::GenerationLookup {
            generation_identifier: self.into_payload().raise()?,
        })
    }
}
impl Lowerable<memory::DeploymentLookup> for ordinary::DeploymentLookup {
    fn lower(self) -> Result<memory::DeploymentLookup, WireShapeError> {
        Ok(memory::DeploymentLookup::new(
            self.deployment_identifier.lower()?,
        ))
    }
}
impl Raisable<ordinary::DeploymentLookup> for memory::DeploymentLookup {
    fn raise(self) -> Result<ordinary::DeploymentLookup, WireShapeError> {
        Ok(ordinary::DeploymentLookup {
            deployment_identifier: self.into_payload().raise()?,
        })
    }
}
impl Lowerable<memory::SubscriptionClose> for ordinary::SubscriptionClose {
    fn lower(self) -> Result<memory::SubscriptionClose, WireShapeError> {
        Ok(memory::SubscriptionClose::new(
            self.subscription_token.lower()?,
        ))
    }
}
impl Raisable<ordinary::SubscriptionClose> for memory::SubscriptionClose {
    fn raise(self) -> Result<ordinary::SubscriptionClose, WireShapeError> {
        Ok(ordinary::SubscriptionClose {
            subscription_token: self.into_payload().raise()?,
        })
    }
}
impl Lowerable<memory::DeploymentOutputSelector> for ordinary::DeploymentOutputSelector {
    fn lower(self) -> Result<memory::DeploymentOutputSelector, WireShapeError> {
        Ok(memory::DeploymentOutputSelector::new(
            self.flake_attribute.lower()?,
        ))
    }
}
impl Raisable<ordinary::DeploymentOutputSelector> for memory::DeploymentOutputSelector {
    fn raise(self) -> Result<ordinary::DeploymentOutputSelector, WireShapeError> {
        Ok(ordinary::DeploymentOutputSelector {
            flake_attribute: self.into_payload().raise()?,
        })
    }
}
impl Lowerable<memory::QuickCheck> for owner::QuickCheck {
    fn lower(self) -> Result<memory::QuickCheck, WireShapeError> {
        Ok(memory::QuickCheck::new(self.0.lower()?))
    }
}
impl Raisable<owner::QuickCheck> for memory::QuickCheck {
    fn raise(self) -> Result<owner::QuickCheck, WireShapeError> {
        Ok(owner::QuickCheck(self.into_payload().raise()?))
    }
}
impl Lowerable<memory::GenerationArtifact> for ordinary::RequestedGenerationArtifact {
    fn lower(self) -> Result<memory::GenerationArtifact, WireShapeError> {
        Ok(match self {
            Self::UserEnvironment => memory::GenerationArtifact::UserEnvironment,
            Self::CompleteHost => memory::GenerationArtifact::CompleteHost,
            Self::BaseHost => memory::GenerationArtifact::BaseHost,
        })
    }
}
impl Raisable<ordinary::RequestedGenerationArtifact> for memory::GenerationArtifact {
    fn raise(self) -> Result<ordinary::RequestedGenerationArtifact, WireShapeError> {
        Ok(match self {
            Self::UserEnvironment => ordinary::RequestedGenerationArtifact::UserEnvironment,
            Self::CompleteHost => ordinary::RequestedGenerationArtifact::CompleteHost,
            Self::BaseHost => ordinary::RequestedGenerationArtifact::BaseHost,
        })
    }
}

owner_struct!(PinRequest => PinRequest { cluster_name => cluster_name, node_name => node_name, generation_identifier => generation_identifier, pin_label => pin_label });
owner_struct!(UnpinRequest => UnpinRequest { cluster_name => cluster_name, node_name => node_name, pin_label => pin_label });
owner_struct!(GenerationRetirement => RetireRequest { cluster_name => cluster_name, node_name => node_name, generation_identifier => generation_identifier });
owner_struct!(UserEnvironmentRetirement => UserEnvironmentRetirement { cluster_name => cluster_name, node_name => node_name, user_name => user_name, deployment_transport => deployment_transport });
owner_struct!(ArchiveRequest => ArchiveRequest { cluster_name => cluster_name, node_name => node_name, deployment_identifier => deployment_identifier });
owner_struct!(ReconcileRequest => ReconcileRequest { cluster_name => cluster_name, node_name => node_name, deployment_identifier => deployment_identifier, closure_path => closure_path, deployment_transport => deployment_transport, node_observation_source => node_observation_source });
owner_struct!(NodeObservationSource => NodeObservationSource { running_system_link => running_system_link, system_profile_link => system_profile_link, boot_loader_directory => boot_loader_directory, firmware_variable_directory => firmware_variable_directory, home_link_vector => home_link_vector });
owner_struct!(HomeLink => HomeLink { user_name => user_name, home_link_path => home_link_path });
owner_struct!(TestRun => TestRun { cluster_name => cluster_name, node_selection => node_selection, host_selection => host_selection, test_execution_profile => test_execution_profile });
owner_struct!(ExtraSubstituter => ExtraSubstituter { first_string => url, second_string => public_key });
impl Lowerable<memory::DeploySubmission> for owner::ActualizedDeployment {
    fn lower(self) -> Result<memory::DeploySubmission, WireShapeError> {
        let host = self.host_deployment;
        Ok(memory::DeploySubmission::Host(memory::HostDeployment {
            cluster_name: host.cluster_name.lower()?,
            node_name: host.node_name.lower()?,
            host_composition: host.host_composition.lower()?,
            proposal_source: host.proposal_source.lower()?,
            secrets_input: host.secrets_input.lower()?,
            flake_reference: host.flake_reference.lower()?,
            deployment_transport: host.deployment_transport.lower()?,
            deployment_input_mode: host.deployment_input_mode.lower()?,
            horizon_input: self
                .horizon_definition_option
                .map(memory::DeploymentHorizon::Definition),
            deployment_output_selector: host.deployment_output_selector.lower()?,
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            host_deploy_action: host.host_deploy_action.lower()?,
            source_revision_policy: host.source_revision_policy.lower()?,
            optional_nix_builder_spec: host.nix_builder_spec_option.lower()?,
            extra_substituter_vector: host.extra_substituter_vector.lower()?,
        }))
    }
}

macro_rules! marker_wrapper {
    ($head:ident) => {
        impl Raisable<ordinary::$head> for memory::$head {
            fn raise(self) -> Result<ordinary::$head, WireShapeError> {
                let marker = self.into_payload();
                Ok(ordinary::$head {
                    commit_sequence: marker.commit_sequence.raise()?,
                    state_digest: marker.state_digest.raise()?,
                })
            }
        }
    };
}
marker_wrapper!(DatabaseMarker);
marker_wrapper!(AdmissionMarker);
marker_wrapper!(TransitionMarker);
marker_wrapper!(TerminalMarker);
shared_raise_struct!(AdmissionMarker => StateMarker { commit_sequence => commit_sequence, state_digest => state_digest });
shared_raise_struct!(TransitionMarker => StateMarker { commit_sequence => commit_sequence, state_digest => state_digest });
shared_raise_struct!(TerminalMarker => StateMarker { commit_sequence => commit_sequence, state_digest => state_digest });

shared_raise_struct!(DeploymentRequestIdentity => DeploymentRequestIdentity {
    deployment_environment => deployment_environment, cluster_name => cluster_name,
    node_name => node_name, generation_artifact => generation_artifact,
    requested_deployment_action => requested_deployment_action, activation_effect => activation_effect,
    source_revision_policy => source_revision_policy, immutable_revision_option => optional_immutable_revision
});
shared_raise_struct!(DeploymentRecord => DeploymentRecord {
    deployment_identifier => deployment_identifier, generation_identifier => generation_identifier,
    deployment_request_identity => deployment_request_identity, admission_marker_option => optional_admission_marker,
    deployment_lifecycle => deployment_lifecycle, terminal_marker_option => optional_terminal_marker,
    deployment_terminal_option => optional_deployment_terminal
});
shared_raise_struct!(DeploymentPhaseEvent => DeploymentPhaseEvent {
    deployment_identifier => deployment_identifier, generation_identifier => generation_identifier,
    cluster_name => cluster_name, node_name => node_name, deployment_phase => deployment_phase,
    event_log_position => event_log_position, transition_marker => state_marker,
    immutable_revision_option => optional_immutable_revision, deployment_terminal_option => optional_deployment_terminal
});
shared_raise_struct!(CacheRetentionTransitionEvent => CacheRetentionTransitionEvent {
    generation_identifier => generation_identifier, cluster_name => cluster_name, node_name => node_name,
    cache_retention_transition => cache_retention_transition, generation_slot => generation_slot,
    generation_slot_option => optional_generation_slot, pin_label_option => optional_pin_label,
    event_log_position => event_log_position
});
shared_raise_refusal!(RejectedQuery, MarkedQueryRejection { query_rejection_reason => query_rejection_reason, database_marker => state_marker });
shared_raise_struct!(RejectedUnwatch => RejectedUnwatch { unwatch_rejection_reason => unwatch_rejection_reason, subscription_token => subscription_token });
shared_raise_struct!(SubscriptionOpened => SubscriptionOpened { subscription_token => subscription_token, commit_sequence => commit_sequence });
shared_raise_struct!(GenerationListing => GenerationListing { generation_vector => generation_vector, deployment_record_vector => deployment_record_vector, deployment_homes_vector => deployment_homes_vector, database_marker => state_marker });
shared_raise_struct!(EventLogPage => EventLogPage { deployment_phase_event_vector => deployment_phase_event_vector, cache_retention_transition_event_vector => cache_retention_transition_event_vector, database_marker => state_marker });
shared_raise_struct!(TestRunListing => TestRunListing { test_run_record_vector => test_run_record_vector, database_marker => database_marker });

owner_raise_struct!(DeployHandle => DeployHandle { deployment_identifier => deployment_identifier, database_marker => state_marker });
owner_raise_struct!(AcceptedTest => AcceptedTest { test_run_identifier => test_run_identifier, database_marker => state_marker });
owner_raise_struct!(AppliedPin => AppliedPin { generation_identifier => generation_identifier, pin_label => pin_label, first_generation_slot => from_slot, second_generation_slot => to_slot, database_marker => state_marker });
owner_raise_struct!(AppliedUnpin => AppliedUnpin { generation_identifier => generation_identifier, pin_label => pin_label, first_generation_slot => from_slot, second_generation_slot => to_slot, database_marker => state_marker });
owner_raise_struct!(AppliedRetire => AppliedRetire { generation_identifier => generation_identifier, generation_slot => generation_slot, database_marker => state_marker });
owner_raise_struct!(AppliedArchive => AppliedArchive { deployment_record => deployment_record, database_marker => state_marker });
owner_raise_struct!(AppliedReconciliation => AppliedReconciliation { deployment_record => deployment_record, generation => generation, node_observation => node_observation, generation_identifier_vector => demoted_generation_vector, database_marker => state_marker });
owner_raise_refusal!(RejectedArchive, MarkedArchiveRejection { archive_rejection_reason => archive_rejection_reason, database_marker => state_marker });
owner_raise_refusal!(RejectedReconciliation, MarkedReconciliationRejection { reconcile_rejection_reason => reconcile_rejection_reason, node_observation_option => optional_node_observation, database_marker => state_marker });
owner_raise_struct!(NodeObservation => NodeObservation { running_system => running_system, system_profile => system_profile, boot_selection => boot_selection, home_observation_vector => home_observation_vector });
owner_raise_struct!(BootSelection => BootSelection { loader_default_entry_option => optional_loader_default_entry, firmware_default_entry_option => optional_firmware_default_entry, firmware_one_shot_entry_option => optional_firmware_one_shot_entry, selected_system => selected_system });
owner_raise_struct!(HomeObservation => HomeObservation { user_name => user_name, home_reading => home_reading });

impl Raisable<owner::RunningSystem> for memory::LinkReading {
    fn raise(self) -> Result<owner::RunningSystem, WireShapeError> {
        Ok(owner::RunningSystem {
            link_reading: self.raise()?,
        })
    }
}
impl Raisable<owner::SystemProfile> for memory::LinkReading {
    fn raise(self) -> Result<owner::SystemProfile, WireShapeError> {
        Ok(owner::SystemProfile {
            link_reading: self.raise()?,
        })
    }
}
impl Raisable<owner::SelectedSystem> for memory::LinkReading {
    fn raise(self) -> Result<owner::SelectedSystem, WireShapeError> {
        Ok(owner::SelectedSystem {
            link_reading: self.raise()?,
        })
    }
}

impl Raisable<owner::LinkReading> for memory::LinkReading {
    fn raise(self) -> Result<owner::LinkReading, WireShapeError> {
        Ok(match self {
            Self::Closure => owner::LinkReading::Closure,
            Self::Other(value) => owner::LinkReading::Other(value.raise()?),
            Self::Unreadable(value) => owner::LinkReading::Unreadable(value.raise()?),
        })
    }
}
impl Raisable<owner::HomeReading> for memory::HomeReading {
    fn raise(self) -> Result<owner::HomeReading, WireShapeError> {
        Ok(match self {
            Self::Embedded(value) => owner::HomeReading::Embedded(value.raise()?),
            Self::NotEmbedded(value) => owner::HomeReading::NotEmbedded(value.raise()?),
            Self::Unreadable(value) => owner::HomeReading::Unreadable(value.raise()?),
        })
    }
}
owner_raise_refusal!(RejectedPin, MarkedPinRejection { pin_rejection_reason => pin_rejection_reason, database_marker => state_marker });
owner_raise_refusal!(RejectedUnpin, MarkedUnpinRejection { unpin_rejection_reason => unpin_rejection_reason, database_marker => state_marker });
owner_raise_refusal!(RejectedRetire, MarkedRetireRejection { retire_rejection_reason => retire_rejection_reason, database_marker => state_marker });
owner_raise_refusal!(RejectedTest, MarkedTestRejection { test_rejection_reason => test_rejection_reason, database_marker => state_marker });
owner_raise_refusal!(RefusedDeploy, MarkedDeployRefusal { deploy_refusal_reason => deploy_refusal_reason, database_marker => state_marker });

impl Raisable<ordinary::RejectedWatch> for memory::RejectedWatch {
    fn raise(self) -> Result<ordinary::RejectedWatch, WireShapeError> {
        Ok(ordinary::RejectedWatch {
            watch_rejection_reason: self.into_payload().raise()?,
        })
    }
}
impl Raisable<ordinary::SubscriptionClosed> for memory::SubscriptionClosed {
    fn raise(self) -> Result<ordinary::SubscriptionClosed, WireShapeError> {
        Ok(ordinary::SubscriptionClosed {
            subscription_token: self.into_payload().raise()?,
        })
    }
}
impl Raisable<owner::RejectedDeploy> for memory::RejectedDeploy {
    fn raise(self) -> Result<owner::RejectedDeploy, WireShapeError> {
        Ok(owner::RejectedDeploy {
            deployment_record: self.into_payload().raise()?,
        })
    }
}

impl Raisable<ordinary::Generation> for memory::Generation {
    fn raise(self) -> Result<ordinary::Generation, WireShapeError> {
        let closure_path_option = NixStorePath::from(self.closure_path.payload().as_str())
            .is_canonical_item_root()
            .then_some(self.closure_path)
            .raise()?;
        Ok(ordinary::Generation {
            generation_identifier: self.generation_identifier.raise()?,
            deployment_identifier: self.deployment_identifier.raise()?,
            cluster_name: self.cluster_name.raise()?,
            node_name: self.node_name.raise()?,
            deployment_environment: self.deployment_environment.raise()?,
            generation_artifact: self.generation_artifact.raise()?,
            activation_effect: self.activation_effect.raise()?,
            generation_slot: self.generation_slot.raise()?,
            closure_path_option,
            immutable_revision_option: self.optional_immutable_revision.raise()?,
        })
    }
}
impl Raisable<ordinary::TestRunRecord> for memory::TestRunRecord {
    fn raise(self) -> Result<ordinary::TestRunRecord, WireShapeError> {
        let closure_path_option = self
            .optional_closure_path
            .filter(|path| NixStorePath::from(path.payload().as_str()).is_canonical_item_root())
            .raise()?;
        Ok(ordinary::TestRunRecord {
            test_run_identifier: self.test_run_identifier.raise()?,
            cluster_name: self.cluster_name.raise()?,
            first_node_name: self.node.raise()?,
            second_node_name: self.host.raise()?,
            test_mode: self.test_mode.raise()?,
            test_run_phase: self.test_run_phase.raise()?,
            test_outcome: self.test_outcome.raise()?,
            closure_path_option,
        })
    }
}

impl Lowerable<memory::OrdinaryIngress> for ordinary::Input {
    fn lower(self) -> Result<memory::OrdinaryIngress, WireShapeError> {
        Ok(match self {
            ordinary::Input::Configure(value) => memory::OrdinaryIngress::Configure(value.lower()?),
            ordinary::Input::WatchDeployments(value) => {
                memory::OrdinaryIngress::WatchDeployments(value.lower()?)
            }
            ordinary::Input::QueryGenerations(value) => {
                memory::OrdinaryIngress::QueryGenerations(value.lower()?)
            }
            ordinary::Input::QueryEventLog(value) => {
                memory::OrdinaryIngress::QueryEventLog(value.lower()?)
            }
            ordinary::Input::QueryTestRuns(value) => {
                memory::OrdinaryIngress::QueryTestRuns(value.lower()?)
            }
            ordinary::Input::WatchCacheRetention(value) => {
                memory::OrdinaryIngress::WatchCacheRetention(value.lower()?)
            }
            ordinary::Input::Unwatch(value) => memory::OrdinaryIngress::Unwatch(value.lower()?),
        })
    }
}
impl Lowerable<memory::MetaIngress> for owner::Input {
    fn lower(self) -> Result<memory::MetaIngress, WireShapeError> {
        Ok(match self {
            owner::Input::Configure(value) => memory::MetaIngress::Configure(value.lower()?),
            owner::Input::ReverseConfiguration => memory::MetaIngress::ReverseConfiguration,
            owner::Input::Retire(owner::RetirementRequest::Generation(value)) => {
                memory::MetaIngress::Retire(value.lower()?)
            }
            owner::Input::Retire(owner::RetirementRequest::UserEnvironment(value)) => {
                memory::MetaIngress::RetireUserEnvironment(value.lower()?)
            }
            owner::Input::Archive(value) => memory::MetaIngress::Archive(value.lower()?),
            owner::Input::Reconcile(value) => memory::MetaIngress::Reconcile(value.lower()?),
            owner::Input::Pin(value) => memory::MetaIngress::Pin(value.lower()?),
            owner::Input::Deploy(value) => memory::MetaIngress::Deploy(value.lower()?),
            owner::Input::Test(value) => memory::MetaIngress::Test(value.lower()?),
            owner::Input::Unpin(value) => memory::MetaIngress::Unpin(value.lower()?),
            owner::Input::SetTargetTool(value) => {
                memory::MetaIngress::SetTargetTool(value.lower()?)
            }
            owner::Input::ReadTargetTools => memory::MetaIngress::ReadTargetTools,
            owner::Input::ReadTargetLayout => memory::MetaIngress::ReadTargetLayout,
            owner::Input::SetTargetLayout(layout) => memory::MetaIngress::SetTargetLayout(layout),
        })
    }
}

impl Raisable<ordinary::Output> for memory::OrdinaryEgress {
    fn raise(self) -> Result<ordinary::Output, WireShapeError> {
        Ok(match self {
            memory::OrdinaryEgress::Configured(value) => {
                ordinary::Output::Configured(ordinary::ConfigurationReceipt {
                    lojix_nexus_configuration: value.configuration,
                    meta_configure_occurred: ordinary::MetaConfigureOccurred(
                        value.meta_configure_occurred,
                    ),
                })
            }
            memory::OrdinaryEgress::ConfigurationRejected(value) => {
                ordinary::Output::ConfigurationRejected(value.raise()?)
            }
            memory::OrdinaryEgress::TestRunsQueried(value) => {
                ordinary::Output::TestRunsQueried(value.raise()?)
            }
            memory::OrdinaryEgress::UnwatchRejected(value) => {
                ordinary::Output::UnwatchRejected(value.raise()?)
            }
            memory::OrdinaryEgress::QueryRejected(value) => {
                ordinary::Output::QueryRejected(value.raise()?)
            }
            memory::OrdinaryEgress::DeploymentsWatched(value) => {
                ordinary::Output::DeploymentsWatched(value.raise()?)
            }
            memory::OrdinaryEgress::CacheRetentionWatched(value) => {
                ordinary::Output::CacheRetentionWatched(value.raise()?)
            }
            memory::OrdinaryEgress::GenerationsQueried(value) => {
                ordinary::Output::GenerationsQueried(value.raise()?)
            }
            memory::OrdinaryEgress::EventLogQueried(value) => {
                ordinary::Output::EventLogQueried(value.raise()?)
            }
            memory::OrdinaryEgress::Unwatched(value) => ordinary::Output::Unwatched(value.raise()?),
            memory::OrdinaryEgress::WatchRejected(value) => {
                ordinary::Output::WatchRejected(value.raise()?)
            }
        })
    }
}
impl Raisable<owner::Output> for memory::MetaEgress {
    fn raise(self) -> Result<owner::Output, WireShapeError> {
        Ok(match self {
            memory::MetaEgress::Configured(value) => owner::Output::Configured(value.raise()?),
            memory::MetaEgress::ConfigurationRejected(value) => {
                owner::Output::ConfigurationRejected(value.raise()?)
            }
            memory::MetaEgress::ConfigurationReversed(value) => {
                owner::Output::ConfigurationReversed(value.raise()?)
            }
            memory::MetaEgress::PinRejected(value) => owner::Output::PinRejected(value.raise()?),
            memory::MetaEgress::DeployRefused(value) => {
                owner::Output::DeployRefused(value.raise()?)
            }
            memory::MetaEgress::DeployRejected(value) => {
                owner::Output::DeployRejected(value.raise()?)
            }
            memory::MetaEgress::DeployAccepted(value) => {
                owner::Output::DeployAccepted(value.raise()?)
            }
            memory::MetaEgress::TestRejected(value) => owner::Output::TestRejected(value.raise()?),
            memory::MetaEgress::Unpinned(value) => owner::Output::Unpinned(value.raise()?),
            memory::MetaEgress::Tested(value) => owner::Output::Tested(value.raise()?),
            memory::MetaEgress::UnpinRejected(value) => {
                owner::Output::UnpinRejected(value.raise()?)
            }
            memory::MetaEgress::DeployTerminal(value) => {
                owner::Output::DeployTerminal(value.raise()?)
            }
            memory::MetaEgress::Pinned(value) => owner::Output::Pinned(value.raise()?),
            memory::MetaEgress::RetireRejected(value) => {
                owner::Output::RetireRejected(value.raise()?)
            }
            memory::MetaEgress::Retired(value) => owner::Output::Retired(value.raise()?),
            memory::MetaEgress::TargetToolSet(value) => {
                owner::Output::TargetToolSet(value.raise()?)
            }
            memory::MetaEgress::TargetLayoutRead(layout) => owner::Output::TargetLayoutRead(layout),
            memory::MetaEgress::TargetLayoutSet(layout) => owner::Output::TargetLayoutSet(layout),
            memory::MetaEgress::TargetLayoutRejected(reason) => {
                owner::Output::TargetLayoutRejected(reason)
            }
            memory::MetaEgress::TargetToolsRead(value) => {
                owner::Output::TargetToolsRead(value.raise()?)
            }
            memory::MetaEgress::TargetToolsRejected(value) => {
                owner::Output::TargetToolsRejected(value.raise()?)
            }
            memory::MetaEgress::Archived(value) => owner::Output::Archived(value.raise()?),
            memory::MetaEgress::ArchiveRejected(value) => {
                owner::Output::ArchiveRejected(value.raise()?)
            }
            memory::MetaEgress::Reconciled(value) => owner::Output::Reconciled(value.raise()?),
            memory::MetaEgress::ReconcileRejected(value) => {
                owner::Output::ReconcileRejected(value.raise()?)
            }
        })
    }
}

impl Raisable<ordinary::ConfigurationReceipt> for memory::ConfigurationReceipt {
    fn raise(self) -> Result<ordinary::ConfigurationReceipt, WireShapeError> {
        Ok(ordinary::ConfigurationReceipt {
            lojix_nexus_configuration: self.configuration,
            meta_configure_occurred: ordinary::MetaConfigureOccurred(self.meta_configure_occurred),
        })
    }
}

impl Raisable<ordinary::ConfigurationRejection> for memory::ConfigurationRejection {
    fn raise(self) -> Result<ordinary::ConfigurationRejection, WireShapeError> {
        Ok(ordinary::ConfigurationRejection {
            configuration_rejection_reason: match self.reason {
                memory::ConfigurationRejectionReason::OrdinaryConfigureClosed => {
                    ordinary::ConfigurationRejectionReason::OrdinaryConfigureClosed
                }
                memory::ConfigurationRejectionReason::InvalidConfiguration => {
                    ordinary::ConfigurationRejectionReason::InvalidConfiguration
                }
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marker() -> memory::StateMarker {
        memory::StateMarker {
            commit_sequence: memory::CommitSequence::new(7),
            state_digest: memory::StateDigest::new(7),
        }
    }
    fn generation(path: &str) -> memory::Generation {
        memory::Generation {
            generation_identifier: memory::GenerationIdentifier::new(1),
            deployment_identifier: memory::DeploymentIdentifier::new(1),
            cluster_name: memory::ClusterName::from("alpha"),
            node_name: memory::NodeName::from("node-1"),
            deployment_environment: memory::DeploymentEnvironment::HostEnvironment,
            generation_artifact: memory::GenerationArtifact::BaseHost,
            activation_effect: memory::ActivationEffect::LiveActivation,
            generation_slot: memory::GenerationSlot::Current,
            closure_path: memory::ClosurePath::from(path),
            optional_immutable_revision: None,
        }
    }
    #[test]
    fn ordinary_projection_keeps_only_canonical_store_item_roots() {
        let valid = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-system-toplevel";
        let visible = memory::OrdinaryEgress::GenerationsQueried(memory::GenerationListing {
            generation_vector: vec![generation(valid)],
            deployment_record_vector: Vec::new(),
            deployment_homes_vector: Vec::new(),
            state_marker: marker(),
        })
        .raise()
        .unwrap();
        assert!(format!("{visible:?}").contains(valid));
        for private in [
            "/home/li/private",
            "/nix/store/short-system",
            "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-secret",
        ] {
            let visible = memory::OrdinaryEgress::GenerationsQueried(memory::GenerationListing {
                generation_vector: vec![generation(private)],
                deployment_record_vector: Vec::new(),
                deployment_homes_vector: Vec::new(),
                state_marker: marker(),
            })
            .raise()
            .unwrap();
            assert!(!format!("{visible:?}").contains(private));
        }
    }
    #[test]
    fn negative_public_identifiers_are_rejected_without_wrapping() {
        assert!(
            ordinary::Input::Unwatch(ordinary::SubscriptionClose {
                subscription_token: signal_lojix::SubscriptionToken(-1)
            })
            .lower()
            .is_err()
        );
    }
}
