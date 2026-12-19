//! Frozen deploy-job and the archived values it owns. Field and variant
//! order are the writer's; the receiving type is constructed by name.
use super::{Archive, Carry, Deserialize, Serialize, writer_021};
use crate::runtime_model as current;

macro_rules! head {
    ($name:ident, $inner:ty) => {
        #[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
        pub(in super::super) struct $name($inner);
        impl Carry<current::$name> for $name {
            fn carry(self) -> current::$name {
                <current::$name as crate::Payload>::new(self.0.carry())
            }
        }
    };
}
macro_rules! record {
    ($name:ident { $( $field:ident : $kind:ty ),* $(,)? }) => {
        #[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
        pub(in super::super) struct $name { $( $field: $kind ),* }
        impl Carry<current::$name> for $name {
            fn carry(self) -> current::$name {
                current::$name { $( $field: self.$field.carry() ),* }
            }
        }
    };
}
macro_rules! variants {
    ($name:ident { $( $variant:ident $(($kind:ty => $value:ident))? ),* $(,)? }) => {
        #[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
        pub(in super::super) enum $name { $( $variant $(($kind))? ),* }
        impl Carry<current::$name> for $name {
            fn carry(self) -> current::$name {
                match self { $( Self::$variant $(($value))? => current::$name::$variant $(($value.carry()))? ),* }
            }
        }
    };
}
head!(ClusterName, String);
head!(NodeName, String);
head!(UserName, String);
head!(ClosurePath, String);
head!(FlakeReference, String);
head!(NixStoreUri, String);
head!(SshDestination, String);
head!(FlakeAttribute, String);
head!(DeploymentOutputSelector, FlakeAttribute);
head!(NixBuilderSpec, String);
head!(ProposalSource, String);
head!(SecretsDirectory, String);
head!(DeploymentIdentifier, u64);
head!(GenerationIdentifier, u64);
head!(EventLogPosition, u64);
head!(CommitSequence, u64);
head!(StateDigest, u64);
record!(DeploymentTransport {
    nix_store_uri: NixStoreUri,
    ssh_destination: SshDestination,
});
variants!(DeploymentInputMode { Direct, Horizon });
variants!(ActivationBackend {
    NixosSystemdBootV1,
    HomeManagerNixProfileV1,
});
variants!(SecretsInput {
    NoSecrets,
    SecretsDirectory(SecretsDirectory => value),
});
variants!(SourceRevisionPolicy {
    RequireImmutable,
    ResolveAndRecord,
    NoFlakeSource,
});
variants!(GenerationSlot {
    Current,
    BootPending,
    Rollback,
    Pinned,
    Recent,
});
record!(StateMarker {
    commit_sequence: CommitSequence,
    state_digest: StateDigest,
});
variants!(HostDeployAction {
    Evaluate,
    Realize,
    SetBootProfile,
    ActivateNow,
    TestActivation,
    ScheduleBootOnce,
});
variants!(HostComposition {
    CompleteHost,
    BaseHost,
});
variants!(UserEnvironmentAction {
    Realize,
    SetProfile,
    ActivateNow,
});
record!(ExtraSubstituter {
    url: String,
    public_key: String,
});
record!(HostDeployment {
    cluster_name: ClusterName,
    node_name: NodeName,
    host_composition: HostComposition,
    proposal_source: ProposalSource,
    secrets_input: SecretsInput,
    flake_reference: FlakeReference,
    deployment_transport: DeploymentTransport,
    deployment_input_mode: DeploymentInputMode,
    horizon_definition_option: Option<writer_021::HorizonDefinition>,
    deployment_output_selector: DeploymentOutputSelector,
    activation_backend: ActivationBackend,
    host_deploy_action: HostDeployAction,
    source_revision_policy: SourceRevisionPolicy,
    optional_nix_builder_spec: Option<NixBuilderSpec>,
    extra_substituter_vector: Vec<ExtraSubstituter>,
});
record!(UserEnvironmentDeployment {
    cluster_name: ClusterName,
    node_name: NodeName,
    user_name: UserName,
    proposal_source: ProposalSource,
    secrets_input: SecretsInput,
    flake_reference: FlakeReference,
    deployment_transport: DeploymentTransport,
    deployment_input_mode: DeploymentInputMode,
    horizon_definition_option: Option<writer_021::HorizonDefinition>,
    deployment_output_selector: DeploymentOutputSelector,
    activation_backend: ActivationBackend,
    user_environment_action: UserEnvironmentAction,
    source_revision_policy: SourceRevisionPolicy,
    optional_nix_builder_spec: Option<NixBuilderSpec>,
    extra_substituter_vector: Vec<ExtraSubstituter>,
});
variants!(DeploySubmission {
    Host(HostDeployment => value),
    UserEnvironment(UserEnvironmentDeployment => value),
});
record!(PhaseReceipt {
    event_log_position: EventLogPosition,
    state_marker: StateMarker,
});
record!(PersistedFlakeInputReference {
    url: String,
    nix_archive_hash: String,
});
record!(PersistedFlakeInputOverride {
    string: String,
    persisted_flake_input_reference: PersistedFlakeInputReference,
});
variants!(DeployResumeStage {
    ResolveFlakeAuth,
    MaterializeHorizon,
    RecordBuilding,
    NixEval,
    NixBuild,
    CopyClosure,
    ActivateGeneration,
    RecordGenerationActivated,
    FinishDeployment,
});
record!(DeployJob {
    deployment_identifier: DeploymentIdentifier,
    generation_identifier: GenerationIdentifier,
    cluster_name: ClusterName,
    node_name: NodeName,
    deploy_job_phase: DeployJobPhase,
    optional_closure_path: Option<ClosurePath>,
    source_revision_policy: SourceRevisionPolicy,
    flake_reference: FlakeReference,
    optional_flake_reference: Option<FlakeReference>,
    resolved_revision: Option<String>,
    deployment_transport: DeploymentTransport,
    deployment_input_mode: DeploymentInputMode,
    deployment_output_selector: DeploymentOutputSelector,
    activation_backend: ActivationBackend,
    optional_nix_builder_spec: Option<NixBuilderSpec>,
    boot_once_unit: Option<String>,
    optional_generation_slot: Option<GenerationSlot>,
    persisted_flake_input_override_vector: Vec<PersistedFlakeInputOverride>,
    deploy_resume_stage: DeployResumeStage,
    optional_phase_receipt: Option<PhaseReceipt>,
    optional_deploy_submission: Option<DeploySubmission>,
});
variants!(DeployJobPhase {
    Submitted,
    Building,
    Built,
    Copying,
    Activating,
    Activated,
    Failed,
});
