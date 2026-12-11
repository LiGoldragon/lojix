//! One activating deployment to a node at a time.
//!
//! Two activations of one node cannot both run: the switched host revision,
//! the Home unit it starts, the profile it sets and the Current Home the
//! ledger records would come from different deployments (re-audit 5brs,
//! witness 2: installed host B, profile A, Current Home A, both terminals
//! Succeeded). While one activating deployment to a node is in flight, a
//! second is refused at admission with `DeploymentInFlight`. Realize and
//! Evaluate never conflict.
//!
//! These tests run the same submit/drive pipelines the daemon-owned job actor
//! runs, over one shared store, against hermetic fake `nix` and `ssh`.

use datom_codec::Datomizable as _;
use lojix::DeploymentLedger as _;
use lojix::DurableStore as _;
use lojix::GenerationLedger as _;
use lojix::Payload as _;
use lojix::schema_runtime::DaemonRuntime as _;
use lojix::schema_runtime::{DeployDriving as _, RuntimeCore as _};
use lojix::{DeploymentHomesStoring as _, Store, TargetLayoutStoring as _};
use lojix::{TargetToolSetting, TargetToolStoring as _};
use protos::{Protosizable as _, Textualizable as _};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use lojix::runtime_model as meta;
use lojix::runtime_model as ordinary;
use lojix::schema_runtime::{DeploySubmissionOutcome, RuntimeConfiguration, SchemaRuntime};

use lojix_fixtures as common;

const REVISION: &str = "0123456789abcdef0123456789abcdef01234567";
const FLAKE: &str =
    "github:fixture-owner/fixture-flake?rev=0123456789abcdef0123456789abcdef01234567";
const SYSTEM_OUTPUT: &str = "/nix/store/cccccccccccccccccccccccccccccccc-nixos-system-beacon";
const HOME_A: &str = "/nix/store/dddddddddddddddddddddddddddddddd-home-manager-generation-a";
const HOME_B: &str = "/nix/store/ffffffffffffffffffffffffffffffff-home-manager-generation-b";
const NODE: &str = "beacon";

fn write_executable(path: &Path, text: &str) {
    fs::write(path, text).expect("write fake command");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("make fake executable");
}

/// Fake `nix` and `ssh`, each logging its argv to `commands`. The fake
/// closure holds one Homes file, whose text is the file `roster` beside the
/// fakes at the moment it is read.
fn fake_programs(directory: &Path) {
    fs::create_dir_all(directory).expect("create fake command directory");
    let listing = r#"{"type":"directory","entries":{"etc":{"type":"directory","entries":{"lojix":{"type":"directory","entries":{"home-activations.datom":{"type":"regular","size":1}}}}}}}"#;
    write_executable(
        &directory.join("nix"),
        &format!(
            "#!/bin/sh\nset -eu\ndir=$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\nprintf 'nix %s\\n' \"$*\" >> \"$dir/commands\"\ncase \"$1\" in\n  flake) printf '%s\\n' '{{\"url\":\"{FLAKE}\",\"locked\":{{\"rev\":\"{REVISION}\"}}}}' ;;\n  hash) printf '%s\\n' 'sha256-conflict-test=' ;;\n  eval) printf '%s\\n' '/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-generation.drv' ;;\n  build) printf '%s\\n' '{SYSTEM_OUTPUT}' ;;\n  store) case \"$2\" in\n    ls) printf '%s\\n' '{listing}' ;;\n    cat) cat \"$dir/roster\" ;;\n  esac ;;\nesac\n"
        ),
    );
    write_executable(
        &directory.join("ssh"),
        "#!/bin/sh\nset -eu\ndir=$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\nprintf 'ssh %s\\n' \"$*\" >> \"$dir/commands\"\nexit 0\n",
    );
}

/// The Homes file the fake closure holds from now on: bird's Home at `package`.
fn embed_home(programs: &Path, package: &str) {
    let homes = signal_lojix::HomeActivations(vec![signal_lojix::HomeActivation {
        user_name: signal_lojix::UserName("bird".to_string()),
        systemd_unit_name: signal_lojix::SystemdUnitName("home-manager-bird.service".to_string()),
        closure_path: signal_lojix::ClosurePath(package.to_string()),
    }]);
    fs::write(
        programs.join("roster"),
        homes.datomize(Vec::new()).protosize().textualize(),
    )
    .expect("write the Homes file");
}

fn transport() -> ordinary::DeploymentTransport {
    ordinary::DeploymentTransport {
        nix_store_uri: ordinary::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
        ssh_destination: ordinary::SshDestination::from("root@fixture-activate.invalid"),
    }
}

fn complete_host_request(action: ordinary::HostDeployAction) -> meta::DeploySubmission {
    meta::DeploySubmission::Host(meta::HostDeployment {
        cluster_name: ordinary::ClusterName::from("alpha"),
        node_name: ordinary::NodeName::from(NODE),
        host_composition: ordinary::HostComposition::CompleteHost,
        proposal_source: ordinary::ProposalSource::from("/dev/null"),
        secrets_input: ordinary::SecretsInput::NoSecrets,
        flake_reference: ordinary::FlakeReference::from(FLAKE),
        deployment_transport: transport(),
        deployment_input_mode: ordinary::DeploymentInputMode::Direct,
        horizon_definition_option: None,
        deployment_output_selector: ordinary::DeploymentOutputSelector::new(
            ordinary::FlakeAttribute::from(
                "nixosConfigurations.beacon.config.system.build.toplevel",
            ),
        ),
        activation_backend: ordinary::ActivationBackend::NixosSystemdBootV1,
        host_deploy_action: action,
        source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: vec![],
    })
}

fn user_environment_request(source: &Path) -> meta::DeploySubmission {
    meta::DeploySubmission::UserEnvironment(meta::UserEnvironmentDeployment {
        cluster_name: ordinary::ClusterName::from("alpha"),
        node_name: ordinary::NodeName::from(NODE),
        user_name: ordinary::UserName::from("bird"),
        proposal_source: ordinary::ProposalSource::new(source.display().to_string()),
        secrets_input: ordinary::SecretsInput::NoSecrets,
        flake_reference: ordinary::FlakeReference::from(FLAKE),
        deployment_transport: transport(),
        deployment_input_mode: ordinary::DeploymentInputMode::Horizon,
        horizon_definition_option: Some(common::read_horizon(source)),
        deployment_output_selector: ordinary::DeploymentOutputSelector::new(
            ordinary::FlakeAttribute::from("homeConfigurations.bird.activationPackage"),
        ),
        activation_backend: ordinary::ActivationBackend::HomeManagerNixProfileV1,
        user_environment_action: ordinary::UserEnvironmentAction::ActivateNow,
        source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: vec![],
    })
}

/// A store with the six target tools and the Homes layout of a deployed host.
fn store(directory: &Path) -> Arc<Store> {
    let store = Store::open(directory.join("lojix.matrix")).expect("open test store");
    for setting in [
        TargetToolSetting::Loginctl(meta_signal_lojix::generated::signal::LoginctlPath(
            "/run/current-system/sw/bin/loginctl".to_string(),
        )),
        TargetToolSetting::SystemdRun(meta_signal_lojix::generated::signal::SystemdRunPath(
            "/run/current-system/sw/bin/systemd-run".to_string(),
        )),
        TargetToolSetting::Bash(meta_signal_lojix::generated::signal::BashPath(
            "/run/current-system/sw/bin/bash".to_string(),
        )),
        TargetToolSetting::Systemctl(meta_signal_lojix::generated::signal::SystemctlPath(
            "/run/current-system/sw/bin/systemctl".to_string(),
        )),
        TargetToolSetting::Runuser(meta_signal_lojix::generated::signal::RunuserPath(
            "/run/current-system/sw/bin/runuser".to_string(),
        )),
        TargetToolSetting::NixEnv(meta_signal_lojix::generated::signal::NixEnvPath(
            "/run/current-system/sw/bin/nix-env".to_string(),
        )),
    ] {
        store.set_target_tool(setting).expect("set target tool");
    }
    store
        .set_target_layout(lojix::TargetLayout {
            home_activations_path_option: Some(meta_signal_lojix::HomeActivationsPath(
                "etc/lojix/home-activations.datom".to_string(),
            )),
        })
        .expect("set target layout");
    Arc::new(store)
}

/// One more pipeline of a daemon on another node, over the shared store.
fn engine(store: &Arc<Store>, directory: &Path, programs: &Path) -> SchemaRuntime {
    let configuration = Arc::new(
        RuntimeConfiguration::test_with_effect_program_directory(
            directory.join("generated-inputs"),
            programs.to_path_buf(),
        )
        .with_daemon_host(ordinary::NodeName::from("daemon-host")),
    );
    SchemaRuntime::with_store_and_configuration(store.clone(), configuration)
}

/// The pipeline that admitted `request`, its deployment in flight.
fn admitted(
    store: &Arc<Store>,
    directory: &Path,
    programs: &Path,
    request: meta::DeploySubmission,
) -> (SchemaRuntime, ordinary::DeploymentIdentifier) {
    let mut engine = engine(store, directory, programs);
    match engine.submit_deploy(request) {
        DeploySubmissionOutcome::Accepted(handle) => (engine, handle.deployment_identifier),
        other => panic!("the request was not admitted: {other:?}"),
    }
}

/// The record a refused request left, terminal `Rejected(DeploymentInFlight)`.
fn assert_refused_in_flight(
    store: &Arc<Store>,
    directory: &Path,
    programs: &Path,
    request: meta::DeploySubmission,
) {
    let mut engine = engine(store, directory, programs);
    let DeploySubmissionOutcome::Rejected(rejected) = engine.submit_deploy(request) else {
        panic!("a second activation of one node is refused with its record")
    };
    let record = rejected.into_payload();
    assert!(matches!(
        record.optional_deployment_terminal,
        Some(ordinary::DeploymentTerminal::Rejected(
            ordinary::DeploymentTerminalReason::DeploymentInFlight
        ))
    ));
    assert!(
        store
            .deploy_jobs()
            .expect("read jobs")
            .iter()
            .all(|job| job.deployment_identifier != record.deployment_identifier),
        "a refused request leaves no job to resume"
    );
}

fn terminal(store: &Arc<Store>, identifier: &ordinary::DeploymentIdentifier) -> Option<String> {
    store
        .records::<ordinary::DeploymentRecord>()
        .expect("read records")
        .into_iter()
        .find(|record| &record.deployment_identifier == identifier)
        .map(|record| format!("{:?}", record.optional_deployment_terminal))
}

/// The package bird's Current Home holds on the node, if any.
fn current_home(store: &Arc<Store>) -> Option<String> {
    store
        .matching_live_generations(|live| {
            matches!(
                live.generation_artifact,
                ordinary::GenerationArtifact::UserEnvironment
            ) && matches!(live.generation_slot, ordinary::GenerationSlot::Current)
        })
        .expect("read generations")
        .into_iter()
        .map(|live| live.closure_path.payload().clone())
        .next()
}

fn commands(programs: &Path) -> Vec<String> {
    fs::read_to_string(programs.join("commands"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn a_second_activation_of_a_node_is_refused_while_the_first_is_in_flight_and_the_first_is_recorded_true()
 {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let store = store(directory.path());

    // A switches to its closure, which embeds bird's Home A.
    embed_home(&programs, HOME_A);
    let (mut first, first_identifier) = admitted(
        &store,
        directory.path(),
        &programs,
        complete_host_request(ordinary::HostDeployAction::ActivateNow),
    );

    // While A is in flight, B (which would embed Home B) is refused, and so is
    // every other activating action on the node, host or Home.
    embed_home(&programs, HOME_B);
    for action in [
        ordinary::HostDeployAction::ActivateNow,
        ordinary::HostDeployAction::TestActivation,
        ordinary::HostDeployAction::ScheduleBootOnce,
        ordinary::HostDeployAction::SetBootProfile,
    ] {
        assert_refused_in_flight(
            &store,
            directory.path(),
            &programs,
            complete_host_request(action),
        );
    }
    assert_refused_in_flight(
        &store,
        directory.path(),
        &programs,
        user_environment_request(&source),
    );

    // A realize never conflicts with an activation.
    let (mut realize, realize_identifier) = admitted(
        &store,
        directory.path(),
        &programs,
        complete_host_request(ordinary::HostDeployAction::Realize),
    );

    // A is then driven; its outcome is the true one: Home A, and nothing of B.
    embed_home(&programs, HOME_A);
    first.drive_submitted_deploy().await;
    assert_eq!(
        terminal(&store, &first_identifier).as_deref(),
        Some("Some(Succeeded)")
    );
    assert_eq!(current_home(&store).as_deref(), Some(HOME_A));
    let homes = store
        .deployment_homes(&first_identifier)
        .expect("read report")
        .expect("A reported its Homes");
    assert!(
        homes.home_report_vector.iter().all(|report| matches!(
            report.home_outcome_option,
            Some(signal_lojix::HomeOutcome::Activated(_))
        )),
        "{homes:?}"
    );
    let log = commands(&programs);
    assert!(
        log.iter().any(|line| line.contains(HOME_A)),
        "A's Home was set: {log:?}"
    );
    assert!(
        log.iter().all(|line| !line.contains(HOME_B)),
        "no step of B ran: {log:?}"
    );

    // The realize, which ran beside it, ends on its own.
    realize.drive_submitted_deploy().await;
    assert_eq!(
        terminal(&store, &realize_identifier).as_deref(),
        Some("Some(Succeeded)")
    );

    // With A terminal, the node accepts its next activation, and it is
    // recorded true in turn.
    embed_home(&programs, HOME_B);
    let (mut next, next_identifier) = admitted(
        &store,
        directory.path(),
        &programs,
        complete_host_request(ordinary::HostDeployAction::ActivateNow),
    );
    next.drive_submitted_deploy().await;
    assert_eq!(
        terminal(&store, &next_identifier).as_deref(),
        Some("Some(Succeeded)")
    );
    assert_eq!(current_home(&store).as_deref(), Some(HOME_B));
}

#[tokio::test]
async fn a_home_activation_in_flight_refuses_a_host_activation_of_its_node_and_a_realize_passes() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let store = store(directory.path());

    let (_home_activation, _identifier) = admitted(
        &store,
        directory.path(),
        &programs,
        user_environment_request(&source),
    );
    assert_refused_in_flight(
        &store,
        directory.path(),
        &programs,
        complete_host_request(ordinary::HostDeployAction::ActivateNow),
    );
    let _realize = admitted(
        &store,
        directory.path(),
        &programs,
        complete_host_request(ordinary::HostDeployAction::Realize),
    );
}

fn host_activation_identity(node: &str) -> ordinary::DeploymentRequestIdentity {
    ordinary::DeploymentRequestIdentity {
        deployment_environment: ordinary::DeploymentEnvironment::HostEnvironment,
        cluster_name: ordinary::ClusterName::from("alpha"),
        node_name: ordinary::NodeName::from(node),
        generation_artifact: ordinary::GenerationArtifact::BaseHost,
        requested_deployment_action: ordinary::RequestedDeploymentAction::Host(
            ordinary::HostDeployAction::ActivateNow,
        ),
        activation_effect: ordinary::ActivationEffect::LiveActivation,
        source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
        optional_immutable_revision: None,
    }
}

/// A deploy job of `node`, its request stored whole.
fn activating_job(
    node: &str,
    identifier: u64,
    phase: ordinary::DeployJobPhase,
    submission: Option<meta::DeploySubmission>,
) -> ordinary::DeployJob {
    ordinary::DeployJob {
        deployment_identifier: ordinary::DeploymentIdentifier::new(identifier),
        generation_identifier: ordinary::GenerationIdentifier::new(identifier),
        cluster_name: ordinary::ClusterName::from("alpha"),
        node_name: ordinary::NodeName::from(node),
        deploy_job_phase: phase,
        optional_closure_path: None,
        source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
        flake_reference: ordinary::FlakeReference::from(FLAKE),
        optional_flake_reference: None,
        resolved_revision: None,
        deployment_transport: transport(),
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
        optional_deploy_submission: submission,
    }
}

/// Re-audit j5ir finding 1: a surviving Activating job excludes a second
/// activation of its node by its own stored request, though its public
/// deployment record is gone.
#[test]
fn a_surviving_activating_job_without_a_deployment_record_still_excludes_a_cold_opened_store() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    {
        let store = Store::open(&path).expect("open store");
        store
            .upsert_deploy_job(activating_job(
                NODE,
                77,
                ordinary::DeployJobPhase::Activating,
                Some(complete_host_request(
                    ordinary::HostDeployAction::ActivateNow,
                )),
            ))
            .expect("keep the activating job");
        assert!(
            store
                .records::<ordinary::DeploymentRecord>()
                .expect("read records")
                .is_empty(),
            "the job has no public deployment record"
        );
    }
    let store = Store::open(&path).expect("cold open");

    let same_node = store.begin_admission_transition(
        host_activation_identity(NODE),
        activating_job(NODE, 0, ordinary::DeployJobPhase::Submitted, None),
    );
    assert!(
        matches!(same_node, Err(lojix::Error::DeploymentInFlight)),
        "{same_node:?}"
    );
    store
        .begin_admission_transition(
            host_activation_identity("elsewhere"),
            activating_job("elsewhere", 0, ordinary::DeployJobPhase::Submitted, None),
        )
        .expect("a job of another node does not exclude");
}
