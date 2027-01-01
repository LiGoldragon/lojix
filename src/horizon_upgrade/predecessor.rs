//! Frozen readers for the whole archives of the declared predecessors.
//! The older Horizon crates carry no Datom feature.
use crate::{
    NexusConfigurationRecord, NexusConfigurationState, Payload as _, runtime_model as memory,
};
use horizon_lib_023::{self as running, Projecting as _};
use horizon_lib_024::{self as predecessor, Projecting as _};
use horizon_lib_025::{self as main29, Projecting as _};
use horizon_lib_026::{self as main30, Projecting as _};
use memory::{
    ActivationBackend, ClosurePath, ClusterName, DeployJobPhase, DeployResumeStage,
    DeploymentIdentifier, DeploymentInputMode, DeploymentOutputSelector, DeploymentTransport,
    ExtraSubstituter, FlakeReference, GenerationIdentifier, GenerationSlot,
    HistoricalUserEnvironmentAction, HostComposition, HostDeployAction, NixBuilderSpec, NodeName,
    PersistedFlakeInputOverride, PhaseReceipt, ProjectedHorizon, ProposalSource, SecretsInput,
    SourceRevisionPolicy, UserName,
};
use rkyv::{Archive, Deserialize, Serialize, rancor};

// These fields did not change archives across the named Horizon releases.
// Round-trip through a checked reader, never reinterpret the bytes in place.
macro_rules! unchanged_archive {
    ($value:expr) => {
        rkyv::from_bytes::<_, rkyv::rancor::Error>(&rkyv::to_bytes::<rkyv::rancor::Error>(
            &$value,
        )?)?
    };
}

macro_rules! user_without_mounts {
    ($old:ty, |$user:ident| $microphones:expr) => {
        impl Carrying for $old {
            type Current = horizon_lib_027::UserDefinition;

            fn carry(self) -> Result<Self::Current, CarryFailure> {
                let $user = self;
                Ok(Self::Current {
                    user_name: unchanged_archive!($user.user_name),
                    user_role: unchanged_archive!($user.user_role),
                    magnitude: unchanged_archive!($user.magnitude),
                    keyboard: unchanged_archive!($user.keyboard),
                    style: unchanged_archive!($user.style),
                    github_id_option: unchanged_archive!($user.github_id_option),
                    boolean_option: $user.boolean_option,
                    user_pub_key_vector: unchanged_archive!($user.user_pub_key_vector),
                    editor_option: unchanged_archive!($user.editor_option),
                    text_size_option: unchanged_archive!($user.text_size_option),
                    synchronization_vector: unchanged_archive!($user.synchronization_vector),
                    microphone_volume_setters: $microphones,
                    local_mounts: horizon_lib_027::LocalMounts(Vec::new()),
                })
            }
        }
    };
}

// A cluster authored before it had its own root has no value to restore
// there. Keep each deployment's catalog HomeRoot in the catalog, and carry
// the older node and user records with their own readers.
macro_rules! cluster_without_home {
    ($old:ty, |$nodes:ident| $cluster_nodes:expr) => {
        impl Carrying for $old {
            type Current = horizon_lib_027::ClusterDefinition;

            fn carry(self) -> Result<Self::Current, CarryFailure> {
                let $nodes = self.cluster_nodes;
                Ok(Self::Current {
                    cluster_name: unchanged_archive!(self.cluster_name),
                    cluster_nodes: $cluster_nodes,
                    generic_node_names: unchanged_archive!(self.generic_node_names),
                    users: horizon_lib_027::Users(
                        self.users
                            .0
                            .into_iter()
                            .map(Carrying::carry)
                            .collect::<Result<_, _>>()?,
                    ),
                    domains: unchanged_archive!(self.domains),
                    cluster_trust: unchanged_archive!(self.cluster_trust),
                    home_root_option: None,
                })
            }
        }
    };
}

mod main29_configuration;
mod main30_configuration;
mod running_configuration;
mod transport_configuration;

pub(super) type Job026 = DeployJob<running::HorizonDefinition>;
pub(super) type Job0283 = DeployJob<AdmittedHorizon<predecessor::HorizonDefinition>>;
pub(super) type Job02912 = DeployJob<AdmittedHorizon<main29::HorizonDefinition>>;
pub(super) type Job0301 = DeployJob<AdmittedHorizon<main30::HorizonDefinition>>;
pub(super) type Configuration026 = ConfigurationRow<running::HorizonDefinition>;
pub(super) type Configuration0283 = ConfigurationRow<predecessor::HorizonDefinition>;
pub(super) type Configuration02912 = ConfigurationRow<main29::HorizonDefinition>;
pub(super) type Configuration0301 = ConfigurationRow<main30::HorizonDefinition>;

#[derive(Debug, thiserror::Error)]
pub(super) enum CarryFailure {
    #[error("archive is not the identified layout: {0}")]
    Archive(#[from] rancor::Error),
    #[error("the admitted Horizon input cannot be reproduced: {0}")]
    Projection(String),
    #[error("the previous decimal cannot be carried: {0}")]
    Decimal(f64),
    #[error("invalid carried configuration: {0}")]
    Configuration(Box<crate::Error>),
    #[error("the admitted Horizon input cannot be written: {0}")]
    Json(#[from] serde_json::Error),
}

pub(super) trait Carrying {
    type Current;
    fn carry(self) -> Result<Self::Current, CarryFailure>;
}

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(super) enum AdmittedHorizon<Horizon> {
    Definition(Horizon),
    Interpreted(ProjectedHorizon),
}

trait Freezing {
    fn freeze(self, node: &NodeName) -> Result<memory::DeploymentHorizon, CarryFailure>;
}
macro_rules! freeze_definition {
    ($($definition:ty),+ $(,)?) => {$(
        impl Freezing for $definition {
            fn freeze(self, node: &NodeName) -> Result<memory::DeploymentHorizon, CarryFailure> {
                let view = self
                    .project(node.payload())
                    .map_err(|error| CarryFailure::Projection(error.to_string()))?;
                Ok(memory::DeploymentHorizon::Interpreted(ProjectedHorizon {
                    json: serde_json::to_string_pretty(&view)?.into(),
                    architecture: view.node.machine.architecture.into(),
                }))
            }
        }
    )+};
}

freeze_definition!(
    running::HorizonDefinition,
    predecessor::HorizonDefinition,
    main29::HorizonDefinition,
    main30::HorizonDefinition,
);

impl<Horizon: Freezing> Freezing for AdmittedHorizon<Horizon> {
    fn freeze(self, node: &NodeName) -> Result<memory::DeploymentHorizon, CarryFailure> {
        match self {
            Self::Interpreted(projection) => Ok(memory::DeploymentHorizon::Interpreted(projection)),
            Self::Definition(definition) => definition.freeze(node),
        }
    }
}

// The outer records are frozen in declaration order. Each ordinary field is
// carried by name. The inner Horizon payload is the only differing layout.
macro_rules! submission {
    ($record:ident { $($before:ident: $before_type:ty,)+
        @horizon,
        $($after:ident: $after_type:ty,)+
    }) => {
        #[derive(Archive, Serialize, Deserialize, Clone)]
        pub(super) struct $record<Horizon> {
            $($before: $before_type,)+
            horizon_input: Option<Horizon>,
            $($after: $after_type,)+
        }

        impl<Horizon: Freezing> Carrying for $record<Horizon> {
            type Current = memory::$record;

            fn carry(self) -> Result<Self::Current, CarryFailure> {
                Ok(memory::$record {
                    horizon_input: self.horizon_input
                        .map(|input| input.freeze(&self.node_name))
                        .transpose()?,
                    $($before: self.$before,)+
                    $($after: self.$after,)+
                })
            }
        }
    };
}

submission!(HostDeployment {
    cluster_name: ClusterName,
    node_name: NodeName,
    host_composition: HostComposition,
    proposal_source: ProposalSource,
    secrets_input: SecretsInput,
    flake_reference: FlakeReference,
    deployment_transport: DeploymentTransport,
    deployment_input_mode: DeploymentInputMode,
    @horizon,
    deployment_output_selector: DeploymentOutputSelector,
    activation_backend: ActivationBackend,
    host_deploy_action: HostDeployAction,
    source_revision_policy: SourceRevisionPolicy,
    optional_nix_builder_spec: Option<NixBuilderSpec>,
    extra_substituter_vector: Vec<ExtraSubstituter>,
});

submission!(HistoricalUserEnvironmentDeployment {
    cluster_name: ClusterName,
    node_name: NodeName,
    user_name: UserName,
    proposal_source: ProposalSource,
    secrets_input: SecretsInput,
    flake_reference: FlakeReference,
    deployment_transport: DeploymentTransport,
    deployment_input_mode: DeploymentInputMode,
    @horizon,
    deployment_output_selector: DeploymentOutputSelector,
    activation_backend: ActivationBackend,
    user_environment_action: HistoricalUserEnvironmentAction,
    source_revision_policy: SourceRevisionPolicy,
    optional_nix_builder_spec: Option<NixBuilderSpec>,
    extra_substituter_vector: Vec<ExtraSubstituter>,
});

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(super) enum DeploySubmission<Horizon> {
    Host(HostDeployment<Horizon>),
    HistoricalUserEnvironment(HistoricalUserEnvironmentDeployment<Horizon>),
}

impl<Horizon: Freezing> Carrying for DeploySubmission<Horizon> {
    type Current = memory::DeploySubmission;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        Ok(match self {
            Self::Host(host) => memory::DeploySubmission::Host(host.carry()?),
            Self::HistoricalUserEnvironment(user) => {
                memory::DeploySubmission::HistoricalUserEnvironment(user.carry()?)
            }
        })
    }
}

macro_rules! job {
    ($($field:ident: $kind:ty,)+) => {
        #[derive(Archive, Serialize, Deserialize, Clone)]
        pub(super) struct DeployJob<Horizon> {
            $($field: $kind,)+
            optional_deploy_submission: Option<DeploySubmission<Horizon>>,
        }

        impl<Horizon: Freezing> Carrying for DeployJob<Horizon> {
            type Current = memory::DeployJob;

            fn carry(self) -> Result<Self::Current, CarryFailure> {
                Ok(memory::DeployJob {
                    $($field: self.$field,)+
                    optional_deploy_submission: self.optional_deploy_submission
                        .map(Carrying::carry)
                        .transpose()?,
                })
            }
        }
    };
}

job! {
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
}

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(super) struct ConfigurationRow<Horizon> {
    state: ConfigurationState<Horizon>,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct ConfigurationState<Horizon> {
    desired_configuration: Configuration<Horizon>,
    meta_configure_occurred: bool,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct Configuration<Horizon> {
    ordinary_socket_path: signal_lojix::OrdinarySocketPath,
    ordinary_socket_mode: signal_lojix::OrdinarySocketMode,
    owner_socket_path: signal_lojix::OwnerSocketPath,
    owner_socket_mode: signal_lojix::OwnerSocketMode,
    state_directory_path: signal_lojix::StateDirectoryPath,
    daemon_host: signal_lojix::DaemonHost,
    test_defaults_choice: DefaultsChoice<Horizon>,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
enum DefaultsChoice<Horizon> {
    NoTestDefaults,
    TestDefaults(Defaults<Horizon>),
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct Defaults<Horizon> {
    cluster_name: signal_lojix::ClusterName,
    node_name: signal_lojix::NodeName,
    test_mode: signal_lojix::TestMode,
    flake_reference: signal_lojix::FlakeReference,
    nix_system: signal_lojix::NixSystem,
    deployment_output_selector: signal_lojix::DeploymentOutputSelector,
    horizon_definition_option: Option<Horizon>,
}

impl<Horizon: Carrying<Current = horizon_lib_027::HorizonDefinition>> Carrying
    for ConfigurationRow<Horizon>
{
    type Current = NexusConfigurationRecord;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        let configuration = self.state.desired_configuration;
        let test_defaults_choice = match configuration.test_defaults_choice {
            DefaultsChoice::NoTestDefaults => signal_lojix::TestDefaultsChoice::NoTestDefaults,
            DefaultsChoice::TestDefaults(defaults) => {
                signal_lojix::TestDefaultsChoice::TestDefaults(signal_lojix::TestDefaults {
                    cluster_name: defaults.cluster_name,
                    node_name: defaults.node_name,
                    test_mode: defaults.test_mode,
                    flake_reference: defaults.flake_reference,
                    nix_system: defaults.nix_system,
                    deployment_output_selector: defaults.deployment_output_selector,
                    horizon_definition_option: defaults
                        .horizon_definition_option
                        .map(Carrying::carry)
                        .transpose()?,
                })
            }
        };
        let record = NexusConfigurationRecord {
            state: NexusConfigurationState {
                desired_configuration: signal_lojix::LojixNexusConfiguration {
                    ordinary_socket_path: configuration.ordinary_socket_path,
                    ordinary_socket_mode: configuration.ordinary_socket_mode,
                    owner_socket_path: configuration.owner_socket_path,
                    owner_socket_mode: configuration.owner_socket_mode,
                    state_directory_path: configuration.state_directory_path,
                    daemon_host: configuration.daemon_host,
                    test_defaults_choice,
                },
                meta_configure_occurred: self.state.meta_configure_occurred,
            },
        };
        use crate::LojixNexusConfigurable as _;
        record
            .state
            .desired_configuration
            .validate()
            .map_err(|error| CarryFailure::Configuration(Box::new(error)))?;
        Ok(record)
    }
}
