//! Released deploy-job records. The submitted definitions are the only
//! fields with changed layouts, whether the submission is Host or Home.
use super::{CarryRefusal, CarryWithLibrary, PredecessorRow};
use crate::{Payload as _, runtime_model as m};
use horizon_lib::HardwareLibrary;
use rkyv::{Archive, Deserialize, Serialize};

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(in super::super) struct Job<H> {
    deployment_identifier: m::DeploymentIdentifier,
    generation_identifier: m::GenerationIdentifier,
    cluster_name: m::ClusterName,
    node_name: m::NodeName,
    deploy_job_phase: m::DeployJobPhase,
    optional_closure_path: Option<m::ClosurePath>,
    source_revision_policy: m::SourceRevisionPolicy,
    flake_reference: m::FlakeReference,
    optional_flake_reference: Option<m::FlakeReference>,
    resolved_revision: Option<String>,
    deployment_transport: m::DeploymentTransport,
    deployment_input_mode: m::DeploymentInputMode,
    deployment_output_selector: m::DeploymentOutputSelector,
    activation_backend: m::ActivationBackend,
    optional_nix_builder_spec: Option<m::NixBuilderSpec>,
    boot_once_unit: Option<String>,
    optional_generation_slot: Option<m::GenerationSlot>,
    persisted_flake_input_override_vector: Vec<m::PersistedFlakeInputOverride>,
    deploy_resume_stage: m::DeployResumeStage,
    optional_phase_receipt: Option<m::PhaseReceipt>,
    optional_deploy_submission: Option<DeploySubmission<H>>,
}

impl<H> PredecessorRow for Job<H>
where
    H: CarryWithLibrary<Current = horizon_lib::HorizonDefinition>,
{
    type Current = m::DeployJob;

    fn key(&self) -> String {
        self.deployment_identifier.payload().to_string()
    }

    fn has_horizon(&self) -> bool {
        match &self.optional_deploy_submission {
            Some(DeploySubmission::Host(host)) => host.horizon_definition_option.is_some(),
            Some(DeploySubmission::UserEnvironment(home)) => {
                home.horizon_definition_option.is_some()
            }
            None => false,
        }
    }

    fn convert(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        Ok(m::DeployJob {
            deployment_identifier: self.deployment_identifier,
            generation_identifier: self.generation_identifier,
            cluster_name: self.cluster_name,
            node_name: self.node_name,
            deploy_job_phase: self.deploy_job_phase,
            optional_closure_path: self.optional_closure_path,
            source_revision_policy: self.source_revision_policy,
            flake_reference: self.flake_reference,
            optional_flake_reference: self.optional_flake_reference,
            resolved_revision: self.resolved_revision,
            deployment_transport: self.deployment_transport,
            deployment_input_mode: self.deployment_input_mode,
            deployment_output_selector: self.deployment_output_selector,
            activation_backend: self.activation_backend,
            optional_nix_builder_spec: self.optional_nix_builder_spec,
            boot_once_unit: self.boot_once_unit,
            optional_generation_slot: self.optional_generation_slot,
            persisted_flake_input_override_vector: self.persisted_flake_input_override_vector,
            deploy_resume_stage: self.deploy_resume_stage,
            optional_phase_receipt: self.optional_phase_receipt,
            optional_deploy_submission: self.optional_deploy_submission.carry(library)?,
        })
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct HostDeployment<H> {
    cluster_name: m::ClusterName,
    node_name: m::NodeName,
    host_composition: m::HostComposition,
    proposal_source: m::ProposalSource,
    secrets_input: m::SecretsInput,
    flake_reference: m::FlakeReference,
    deployment_transport: m::DeploymentTransport,
    deployment_input_mode: m::DeploymentInputMode,
    horizon_definition_option: Option<H>,
    deployment_output_selector: m::DeploymentOutputSelector,
    activation_backend: m::ActivationBackend,
    host_deploy_action: m::HostDeployAction,
    source_revision_policy: m::SourceRevisionPolicy,
    optional_nix_builder_spec: Option<m::NixBuilderSpec>,
    extra_substituter_vector: Vec<m::ExtraSubstituter>,
}

impl<H> CarryWithLibrary for HostDeployment<H>
where
    H: CarryWithLibrary<Current = horizon_lib::HorizonDefinition>,
{
    type Current = m::HostDeployment;

    fn carry(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        Ok(m::HostDeployment {
            cluster_name: self.cluster_name,
            node_name: self.node_name,
            host_composition: self.host_composition,
            proposal_source: self.proposal_source,
            secrets_input: self.secrets_input,
            flake_reference: self.flake_reference,
            deployment_transport: self.deployment_transport,
            deployment_input_mode: self.deployment_input_mode,
            horizon_definition_option: self.horizon_definition_option.carry(library)?,
            deployment_output_selector: self.deployment_output_selector,
            activation_backend: self.activation_backend,
            host_deploy_action: self.host_deploy_action,
            source_revision_policy: self.source_revision_policy,
            optional_nix_builder_spec: self.optional_nix_builder_spec,
            extra_substituter_vector: self.extra_substituter_vector,
        })
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct UserEnvironmentDeployment<H> {
    cluster_name: m::ClusterName,
    node_name: m::NodeName,
    user_name: m::UserName,
    proposal_source: m::ProposalSource,
    secrets_input: m::SecretsInput,
    flake_reference: m::FlakeReference,
    deployment_transport: m::DeploymentTransport,
    deployment_input_mode: m::DeploymentInputMode,
    horizon_definition_option: Option<H>,
    deployment_output_selector: m::DeploymentOutputSelector,
    activation_backend: m::ActivationBackend,
    user_environment_action: m::UserEnvironmentAction,
    source_revision_policy: m::SourceRevisionPolicy,
    optional_nix_builder_spec: Option<m::NixBuilderSpec>,
    extra_substituter_vector: Vec<m::ExtraSubstituter>,
}

impl<H> CarryWithLibrary for UserEnvironmentDeployment<H>
where
    H: CarryWithLibrary<Current = horizon_lib::HorizonDefinition>,
{
    type Current = m::UserEnvironmentDeployment;

    fn carry(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        Ok(m::UserEnvironmentDeployment {
            cluster_name: self.cluster_name,
            node_name: self.node_name,
            user_name: self.user_name,
            proposal_source: self.proposal_source,
            secrets_input: self.secrets_input,
            flake_reference: self.flake_reference,
            deployment_transport: self.deployment_transport,
            deployment_input_mode: self.deployment_input_mode,
            horizon_definition_option: self.horizon_definition_option.carry(library)?,
            deployment_output_selector: self.deployment_output_selector,
            activation_backend: self.activation_backend,
            user_environment_action: self.user_environment_action,
            source_revision_policy: self.source_revision_policy,
            optional_nix_builder_spec: self.optional_nix_builder_spec,
            extra_substituter_vector: self.extra_substituter_vector,
        })
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
enum DeploySubmission<H> {
    Host(HostDeployment<H>),
    UserEnvironment(UserEnvironmentDeployment<H>),
}

impl<H> CarryWithLibrary for DeploySubmission<H>
where
    H: CarryWithLibrary<Current = horizon_lib::HorizonDefinition>,
{
    type Current = m::DeploySubmission;

    fn carry(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        Ok(match self {
            Self::Host(host) => m::DeploySubmission::Host(host.carry(library)?),
            Self::UserEnvironment(home) => {
                m::DeploySubmission::UserEnvironment(home.carry(library)?)
            }
        })
    }
}
