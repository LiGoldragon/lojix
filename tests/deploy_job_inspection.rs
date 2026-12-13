//! `InspectDeployJobs` reads every in-flight deploy job of a frozen store copy
//! with the types and the decode call of the Lojix that wrote it, and joins
//! each with its deployment record.
//!
//! The store here is written only through Lojix's own admission and phase
//! ledger, never by hand, so the rows are the rows a daemon leaves behind. Two
//! of the jobs carry a complete Horizon definition in the current Horizon
//! layout: one whose users name synchronizations (the `UserDefinition` field
//! Horizon 0.17.2 added), one whose node has `PreferredWiredInternet` (the
//! capability Horizon 0.19.0 added). Setting `LOJIX_DEPLOY_JOB_FIXTURE_COPY`
//! to a path leaves a copy of the written store there, for running an older
//! reader against it.

use std::ffi::OsString;

use horizon_lib::{
    Architecture, ClusterDefinition, ClusterTrust, DomainConfiguration, Hardware,
    HorizonConfiguration, HorizonDefinition, Keyboard, LiveDefinition, MachineDefinition,
    Magnitude, Metal_Data, NodeCapability, NodeDefinition, NodeEnvironment, NodeKeys, NodeNetwork,
    NodeVariant, Style, Synchronization, UserDefinition, UserRole,
};
use lojix::Payload as _;
use lojix::inspection::StoreInspectionCommand;
use lojix::runtime_model as ordinary;
use lojix::{DeploymentLedger as _, DurableStore as _, IdentifierAllocating as _};
use lojix::{OfflineCommand as _, Store};
use tempfile::TempDir;

const REVISION: &str = "0123456789abcdef0123456789abcdef01234567";
const FLAKE: &str =
    "github:fixture-owner/fixture-flake?rev=0123456789abcdef0123456789abcdef01234567";
const CLOSURE: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-inspection-closure";

struct Fixture;

trait HorizonFixture {
    fn horizon(
        &self,
        capabilities: Vec<NodeCapability>,
        users: Vec<UserDefinition>,
    ) -> HorizonDefinition;
    fn synchronized_user(&self, name: &str) -> UserDefinition;
}

impl HorizonFixture for Fixture {
    fn horizon(
        &self,
        capabilities: Vec<NodeCapability>,
        users: Vec<UserDefinition>,
    ) -> HorizonDefinition {
        let node = |name: &str| NodeDefinition {
            node_name: name.to_owned(),
            node_variant: NodeVariant::Live(LiveDefinition {}),
            first_magnitude: Magnitude::Max,
            second_magnitude: Magnitude::Max,
            machine_definition: MachineDefinition::Metal(Metal_Data {
                architecture: Architecture::X86_64,
                hardware: Hardware {
                    integer: 4,
                    model_name_option: None,
                    mother_board_option: None,
                    first_integer_option: None,
                    second_integer_option: None,
                    location_option: None,
                },
            }),
            node_environment: NodeEnvironment {
                keyboard: Keyboard::Qwerty,
                compressed_swap_option: None,
            },
            node_network: NodeNetwork {
                link_local_ip_vector: vec![],
                node_ip_option: None,
                wireguard_pub_key_option: None,
                wireguard_proxy_vector: vec![],
                router_interfaces_option: None,
            },
            node_keys: NodeKeys {
                ssh_pub_key: "ssh-ed25519 AAAAfixture".to_owned(),
                nix_pub_key_option: None,
                yggdrasil_key_option: None,
            },
            boolean_option: Some(true),
            capabilities: capabilities.clone(),
            fixed_location_option: None,
        };
        HorizonDefinition {
            horizon_configuration: HorizonConfiguration {
                generic_nodes: vec![],
                domain_configuration: DomainConfiguration {
                    string: "criome".to_owned(),
                    domain_name_vector: vec![],
                },
            },
            cluster_definition: ClusterDefinition {
                cluster_name: "alpha".to_owned(),
                cluster_nodes: vec![node("node-1"), node("node-2")],
                generic_node_names: vec![],
                users,
                domains: vec![],
                cluster_trust: ClusterTrust {
                    magnitude: Magnitude::Max,
                    cluster_trust_entry_vector: vec![],
                    node_trust_entry_vector: vec![],
                    user_trust_entry_vector: vec![],
                },
            },
        }
    }

    fn synchronized_user(&self, name: &str) -> UserDefinition {
        UserDefinition {
            user_name: name.to_owned(),
            user_role: UserRole::Code,
            magnitude: Magnitude::Max,
            keyboard: Keyboard::Qwerty,
            style: Style::Vim,
            github_id_option: None,
            boolean_option: None,
            user_pub_key_vector: vec![],
            editor_option: None,
            text_size_option: None,
            synchronization_vector: vec![Synchronization {
                master: "node-1".to_owned(),
                replica: "node-2".to_owned(),
                tree: "Documents".to_owned(),
            }],
        }
    }
}

trait DeploymentFixture {
    fn transport(&self) -> ordinary::DeploymentTransport;
    fn host(
        &self,
        node: &str,
        composition: ordinary::HostComposition,
        action: ordinary::HostDeployAction,
        horizon: HorizonDefinition,
    ) -> (ordinary::DeploymentRequestIdentity, ordinary::DeployJob);
    fn user_environment(
        &self,
        node: &str,
        user: &str,
    ) -> (ordinary::DeploymentRequestIdentity, ordinary::DeployJob);
    fn job(
        &self,
        node: &str,
        input: ordinary::DeploymentInputMode,
        submission: ordinary::DeploySubmission,
    ) -> ordinary::DeployJob;
    fn identity(
        &self,
        node: &str,
        environment: ordinary::DeploymentEnvironment,
        artifact: ordinary::GenerationArtifact,
        action: ordinary::RequestedDeploymentAction,
    ) -> ordinary::DeploymentRequestIdentity;
    fn advance(
        &self,
        store: &Store,
        record: &ordinary::DeploymentRecord,
        job: &ordinary::DeployJob,
        phase: ordinary::DeploymentPhase,
        lifecycle: ordinary::DeploymentLifecycle,
    );
}

impl DeploymentFixture for Fixture {
    fn transport(&self) -> ordinary::DeploymentTransport {
        ordinary::DeploymentTransport {
            nix_store_uri: ordinary::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
            ssh_destination: ordinary::SshDestination::from("root@fixture-activate.invalid"),
        }
    }

    fn host(
        &self,
        node: &str,
        composition: ordinary::HostComposition,
        action: ordinary::HostDeployAction,
        horizon: HorizonDefinition,
    ) -> (ordinary::DeploymentRequestIdentity, ordinary::DeployJob) {
        let submission = ordinary::DeploySubmission::Host(ordinary::HostDeployment {
            cluster_name: ordinary::ClusterName::from("alpha"),
            node_name: ordinary::NodeName::from(node),
            host_composition: composition,
            proposal_source: ordinary::ProposalSource::from("/fixture/proposal"),
            secrets_input: ordinary::SecretsInput::NoSecrets,
            flake_reference: ordinary::FlakeReference::from(FLAKE),
            deployment_transport: self.transport(),
            deployment_input_mode: ordinary::DeploymentInputMode::Horizon,
            horizon_definition_option: Some(horizon),
            deployment_output_selector: ordinary::DeploymentOutputSelector::new(
                ordinary::FlakeAttribute::from("nixosConfigurations.target"),
            ),
            activation_backend: ordinary::ActivationBackend::NixosSystemdBootV1,
            host_deploy_action: action,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            optional_nix_builder_spec: None,
            extra_substituter_vector: vec![],
        });
        let artifact = match composition {
            ordinary::HostComposition::CompleteHost => ordinary::GenerationArtifact::CompleteHost,
            ordinary::HostComposition::BaseHost => ordinary::GenerationArtifact::BaseHost,
        };
        (
            self.identity(
                node,
                ordinary::DeploymentEnvironment::HostEnvironment,
                artifact,
                ordinary::RequestedDeploymentAction::Host(action),
            ),
            self.job(node, ordinary::DeploymentInputMode::Horizon, submission),
        )
    }

    fn user_environment(
        &self,
        node: &str,
        user: &str,
    ) -> (ordinary::DeploymentRequestIdentity, ordinary::DeployJob) {
        let action = ordinary::UserEnvironmentAction::ActivateNow;
        let submission =
            ordinary::DeploySubmission::UserEnvironment(ordinary::UserEnvironmentDeployment {
                cluster_name: ordinary::ClusterName::from("alpha"),
                node_name: ordinary::NodeName::from(node),
                user_name: ordinary::UserName::from(user),
                proposal_source: ordinary::ProposalSource::from("/fixture/proposal"),
                secrets_input: ordinary::SecretsInput::NoSecrets,
                flake_reference: ordinary::FlakeReference::from(FLAKE),
                deployment_transport: self.transport(),
                deployment_input_mode: ordinary::DeploymentInputMode::Direct,
                horizon_definition_option: None,
                deployment_output_selector: ordinary::DeploymentOutputSelector::new(
                    ordinary::FlakeAttribute::from("homeConfigurations.operator"),
                ),
                activation_backend: ordinary::ActivationBackend::HomeManagerNixProfileV1,
                user_environment_action: action,
                source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
                optional_nix_builder_spec: None,
                extra_substituter_vector: vec![],
            });
        (
            self.identity(
                node,
                ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from(user)),
                ordinary::GenerationArtifact::UserEnvironment,
                ordinary::RequestedDeploymentAction::UserEnvironment(action),
            ),
            self.job(node, ordinary::DeploymentInputMode::Direct, submission),
        )
    }

    fn job(
        &self,
        node: &str,
        input: ordinary::DeploymentInputMode,
        submission: ordinary::DeploySubmission,
    ) -> ordinary::DeployJob {
        ordinary::DeployJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(0),
            generation_identifier: ordinary::GenerationIdentifier::new(0),
            cluster_name: ordinary::ClusterName::from("alpha"),
            node_name: ordinary::NodeName::from(node),
            deploy_job_phase: ordinary::DeployJobPhase::Submitted,
            optional_closure_path: None,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            flake_reference: ordinary::FlakeReference::from(FLAKE),
            optional_flake_reference: None,
            resolved_revision: None,
            deployment_transport: self.transport(),
            deployment_input_mode: input,
            deployment_output_selector: ordinary::DeploymentOutputSelector::new(
                ordinary::FlakeAttribute::from("fixture-output"),
            ),
            activation_backend: ordinary::ActivationBackend::NixosSystemdBootV1,
            optional_nix_builder_spec: None,
            boot_once_unit: None,
            optional_generation_slot: None,
            persisted_flake_input_override_vector: Vec::new(),
            deploy_resume_stage: ordinary::DeployResumeStage::ResolveFlakeAuth,
            optional_phase_receipt: None,
            optional_deploy_submission: Some(submission),
        }
    }

    fn identity(
        &self,
        node: &str,
        environment: ordinary::DeploymentEnvironment,
        artifact: ordinary::GenerationArtifact,
        action: ordinary::RequestedDeploymentAction,
    ) -> ordinary::DeploymentRequestIdentity {
        ordinary::DeploymentRequestIdentity {
            deployment_environment: environment,
            cluster_name: ordinary::ClusterName::from("alpha"),
            node_name: ordinary::NodeName::from(node),
            generation_artifact: artifact,
            requested_deployment_action: action,
            activation_effect: ordinary::ActivationEffect::LiveActivation,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            optional_immutable_revision: Some(ordinary::ImmutableRevision::from(REVISION)),
        }
    }

    fn advance(
        &self,
        store: &Store,
        record: &ordinary::DeploymentRecord,
        job: &ordinary::DeployJob,
        phase: ordinary::DeploymentPhase,
        lifecycle: ordinary::DeploymentLifecycle,
    ) {
        let identifier = *record.deployment_identifier.payload();
        let position = store
            .allocate_event_log_position()
            .expect("reserve event position");
        let event = ordinary::DeploymentPhaseEvent {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: record.deployment_request_identity.cluster_name.clone(),
            node_name: record.deployment_request_identity.node_name.clone(),
            deployment_phase: phase,
            event_log_position: ordinary::EventLogPosition::new(position),
            state_marker: ordinary::StateMarker {
                commit_sequence: ordinary::CommitSequence::new(0),
                state_digest: ordinary::StateDigest::new(0),
            },
            optional_immutable_revision: Some(ordinary::ImmutableRevision::from(REVISION)),
            optional_deployment_terminal: None,
        };
        store
            .advance_deployment_phase_with_job(identifier, lifecycle, job.clone(), event)
            .expect("advance deployment phase through the ledger");
    }
}

#[test]
fn deploy_jobs_written_by_the_store_decode_and_join_their_records() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("frozen.memory");
    let fixture = Fixture;
    let store = Store::open(&path).expect("open fixture store");

    // Built, waiting to copy: a complete host whose Horizon names two users,
    // each with a synchronization.
    let (identity, job) = fixture.host(
        "node-1",
        ordinary::HostComposition::CompleteHost,
        ordinary::HostDeployAction::ActivateNow,
        fixture.horizon(
            vec![],
            vec![
                fixture.synchronized_user("operator"),
                fixture.synchronized_user("guest"),
            ],
        ),
    );
    let built = store
        .allocate_deployment_record(identity, job)
        .expect("admit the complete host");
    let mut built_job = store
        .deploy_jobs()
        .expect("read jobs")
        .into_iter()
        .find(|job| job.deployment_identifier == built.deployment_identifier)
        .expect("admitted job");
    built_job.deploy_job_phase = ordinary::DeployJobPhase::Built;
    built_job.deploy_resume_stage = ordinary::DeployResumeStage::CopyClosure;
    built_job.optional_closure_path = Some(ordinary::ClosurePath::from(CLOSURE));
    built_job.resolved_revision = Some(REVISION.to_string());
    fixture.advance(
        &store,
        &built,
        &built_job,
        ordinary::DeploymentPhase::Building,
        ordinary::DeploymentLifecycle::Building,
    );

    // Submitted only: a user environment with no Horizon definition.
    let (identity, job) = fixture.user_environment("node-2", "operator");
    let submitted = store
        .allocate_deployment_record(identity, job)
        .expect("admit the user environment");

    // Copied, then failed in activation: the terminal record is written while
    // the job row is still durable, as it is until terminal delivery. The
    // terminal transition rewrites the job to `Failed` at `FinishDeployment`.
    let (identity, job) = fixture.host(
        "node-2",
        ordinary::HostComposition::BaseHost,
        ordinary::HostDeployAction::SetBootProfile,
        fixture.horizon(
            vec![NodeCapability::PreferredWiredInternet("enp1s0".to_owned())],
            vec![],
        ),
    );
    let failed = store
        .allocate_deployment_record(identity, job)
        .expect("admit the base host");
    let mut failed_job = store
        .deploy_jobs()
        .expect("read jobs")
        .into_iter()
        .find(|job| job.deployment_identifier == failed.deployment_identifier)
        .expect("admitted job");
    failed_job.deploy_job_phase = ordinary::DeployJobPhase::Copying;
    failed_job.deploy_resume_stage = ordinary::DeployResumeStage::ActivateGeneration;
    failed_job.optional_closure_path = Some(ordinary::ClosurePath::from(CLOSURE));
    failed_job.optional_generation_slot = Some(ordinary::GenerationSlot::BootPending);
    fixture.advance(
        &store,
        &failed,
        &failed_job,
        ordinary::DeploymentPhase::Copying,
        ordinary::DeploymentLifecycle::Copying,
    );
    store
        .begin_terminal_transition(
            *failed.deployment_identifier.payload(),
            ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
                deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                deployment_terminal_reason: ordinary::DeploymentTerminalReason::ActivationFailed,
                optional_failure_evidence: None,
            }),
        )
        .expect("terminal record beside its durable job");

    let jobs = store.deploy_jobs().expect("the store reads its own jobs");
    assert_eq!(jobs.len(), 3);
    let receipt = |identifier: &ordinary::DeploymentIdentifier| {
        jobs.iter()
            .find(|job| &job.deployment_identifier == identifier)
            .and_then(|job| job.optional_phase_receipt.as_ref())
            .map_or("-".to_string(), |receipt| {
                format!(
                    "{}@{}",
                    receipt.event_log_position.payload(),
                    receipt.state_marker.commit_sequence.payload()
                )
            })
    };
    let marker = |marker: Option<&ordinary::StateMarker>| {
        marker.map_or("-".to_string(), |marker| {
            marker.commit_sequence.payload().to_string()
        })
    };
    let records = store
        .records::<ordinary::DeploymentRecord>()
        .expect("read records");
    let record = |identifier: &ordinary::DeploymentIdentifier| {
        records
            .iter()
            .find(|record| &record.deployment_identifier == identifier)
            .expect("record")
            .clone()
    };
    let (built_record, submitted_record, failed_record) = (
        record(&built.deployment_identifier),
        record(&submitted.deployment_identifier),
        record(&failed.deployment_identifier),
    );
    drop(store);

    if let Some(copy) = std::env::var_os("LOJIX_DEPLOY_JOB_FIXTURE_COPY") {
        std::fs::copy(&path, copy).expect("leave a copy of the written store");
    }

    let original = std::fs::read(&path).expect("read store bytes");
    let command = StoreInspectionCommand::from_arguments([OsString::from(format!(
        "InspectDeployJobs.{{ {} }}",
        path.display()
    ))])
    .expect("deploy-job request");
    let output = command.run().to_string();
    assert_eq!(
        std::fs::read(&path).expect("reread store bytes"),
        original,
        "the reader writes nothing"
    );

    let (b, s, f) = (
        built.deployment_identifier.payload(),
        submitted.deployment_identifier.payload(),
        failed.deployment_identifier.payload(),
    );
    let expected = [
        format!(
            "deploy-job {b} Decoded cluster=alpha node=node-1 generation={} artifact=CompleteHost user=- action=Host.ActivateNow input=Horizon phase=Built resume=CopyClosure done=[SourceResolved Evaluated Built] closure={CLOSURE} slot=- flake={FLAKE} resolved={REVISION} receipt={}",
            built.generation_identifier.payload(),
            receipt(&built.deployment_identifier),
        ),
        format!(
            "deployment-record {b} Decoded cluster=alpha node=node-1 generation={} artifact=CompleteHost action=Host.ActivateNow lifecycle=Building terminal=None revision={REVISION} admitted={} terminated=-",
            built.generation_identifier.payload(),
            marker(built_record.optional_admission_marker.as_ref().map(|marker| marker.payload())),
        ),
        format!(
            "deploy-job {s} Decoded cluster=alpha node=node-2 generation={} artifact=UserEnvironment user=operator action=UserEnvironment.ActivateNow input=Direct phase=Submitted resume=ResolveFlakeAuth done=[] closure=- slot=- flake={FLAKE} resolved=- receipt={}",
            submitted.generation_identifier.payload(),
            receipt(&submitted.deployment_identifier),
        ),
        format!(
            "deployment-record {s} Decoded cluster=alpha node=node-2 generation={} artifact=UserEnvironment action=UserEnvironment.ActivateNow lifecycle=Submitted terminal=None revision={REVISION} admitted={} terminated=-",
            submitted.generation_identifier.payload(),
            marker(submitted_record.optional_admission_marker.as_ref().map(|marker| marker.payload())),
        ),
        format!(
            "deploy-job {f} Decoded cluster=alpha node=node-2 generation={} artifact=BaseHost user=- action=Host.SetBootProfile input=Horizon phase=Failed resume=FinishDeployment done=[PipelineEnded] closure={CLOSURE} slot=BootPending flake={FLAKE} resolved=- receipt={}",
            failed.generation_identifier.payload(),
            receipt(&failed.deployment_identifier),
        ),
        format!(
            "deployment-record {f} Decoded cluster=alpha node=node-2 generation={} artifact=BaseHost action=Host.SetBootProfile lifecycle=Failed terminal=Failed.Activate.ActivationFailed revision={REVISION} admitted={} terminated={}",
            failed.generation_identifier.payload(),
            marker(failed_record.optional_admission_marker.as_ref().map(|marker| marker.payload())),
            marker(failed_record.optional_terminal_marker.as_ref().map(|marker| marker.payload())),
        ),
    ]
    .join("\n")
        + "\n";
    assert_eq!(output, expected);
    assert_eq!(
        failed_record.deployment_lifecycle,
        ordinary::DeploymentLifecycle::Failed
    );
}

#[test]
fn deploy_jobs_report_an_absent_record_and_refuse_a_bad_path() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("frozen.memory");
    let command = StoreInspectionCommand::from_arguments([OsString::from(format!(
        "InspectDeployJobs.{{ {} }}",
        path.display()
    ))])
    .expect("deploy-job request");
    assert_eq!(command.run().to_string(), "deploy-job - InvalidPath\n");
    assert!(!path.exists(), "the reader creates nothing");

    let fixture = Fixture;
    drop(Store::open(&path).expect("open fixture store"));
    assert_eq!(command.run().to_string(), "deploy-job - Empty\n");
    {
        let store = Store::open(&path).expect("reopen fixture store");
        let (_, mut job) = fixture.user_environment("node-2", "operator");
        job.deployment_identifier = ordinary::DeploymentIdentifier::new(41);
        store
            .upsert_deploy_job(job)
            .expect("a job row with no record");
    }
    let output = command.run().to_string();
    assert!(
        output.starts_with("deploy-job 41 Decoded cluster=alpha node=node-2 "),
        "{output}"
    );
    assert!(
        output.ends_with("\ndeployment-record 41 Absent\n"),
        "{output}"
    );
}
