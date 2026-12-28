use horizon_lib::Projecting as _;
use lojix::runtime_model as m;
use lojix::schema_runtime::{
    DeployDriving as _, DeploySubmissionOutcome, RuntimeCore as _, SchemaRuntime,
};
use lojix::{
    DeploymentLedger as _, DurableStore as _, GenerationLedger as _, LojixNexusConfigurable as _,
    NexusConfiguration, NexusPersistable as _, Payload as _, Store,
};
use signal_lojix as s;
use std::{path::PathBuf, sync::Arc};

#[test]
fn capture_predecessor() {
    let destination = PathBuf::from(std::env::var_os("CAPTURE_STORE").unwrap());
    let path = destination.join("lojix.matrix");
    assert!(!path.exists());
    let proposal = destination.join("horizon-definition.datom");
    lojix_fixtures::write_single_node(&proposal);
    let mut defaults = lojix_fixtures::read_horizon(&proposal);
    defaults
        .cluster_definition
        .users
        .0
        .push(horizon_lib::UserDefinition {
            user_name: horizon_lib::UserName("fixture-user".into()),
            user_role: horizon_lib::UserRole::Code,
            magnitude: horizon_lib::Magnitude::Medium,
            keyboard: horizon_lib::Keyboard::Colemak,
            style: horizon_lib::Style::Vim,
            github_id_option: Some(horizon_lib::GithubId("fixture-login".into())),
            boolean_option: Some(true),
            user_pub_key_vector: vec![],
            editor_option: Some(horizon_lib::Editor::Codium),
            text_size_option: Some(horizon_lib::TextSize::Large),
            synchronization_vector: vec![],
            microphone_volume_setters: horizon_lib::MicrophoneVolumeSetters(vec![
                horizon_lib::ProgramName("fixture-mixer".into()),
                horizon_lib::ProgramName("fixture-panel".into()),
            ]),
        });
    let media = defaults.clone();
    defaults.horizon_configuration.home_root_option =
        Some(horizon_lib::HomeRoot("/fixture/homes".into()));
    let configured_node = &mut defaults.cluster_definition.cluster_nodes.0[0];
    configured_node.first_magnitude = horizon_lib::Magnitude::Min;
    configured_node.second_magnitude = horizon_lib::Magnitude::Large;
    let horizon_lib::MachineDefinition::Metal(machine) = &mut configured_node.machine_definition
    else {
        panic!("configured fixture is metal");
    };
    machine.hardware.first_integer_option = Some(16);
    machine.hardware.second_integer_option = Some(32);
    let old_projection = media.project("node-1").unwrap();
    let baseline = serde_json::to_string_pretty(&old_projection).unwrap();
    std::fs::write(destination.join("horizon.json"), baseline).unwrap();

    let store = Arc::new(Store::open(&path).unwrap());
    let mut configuration = NexusConfiguration::built_in();
    configuration.ordinary_socket_path =
        s::OrdinarySocketPath("/fixture/ordinary-fixture.sock".into());
    configuration.ordinary_socket_mode = s::OrdinarySocketMode(0o664);
    configuration.owner_socket_path = s::OwnerSocketPath("/fixture/owner-fixture.sock".into());
    configuration.owner_socket_mode = s::OwnerSocketMode(0o640);
    configuration.state_directory_path = s::StateDirectoryPath("/fixture/state-fixture".into());
    configuration.daemon_host = s::DaemonHost("fixture-daemon".into());
    configuration.test_defaults_choice = s::TestDefaultsChoice::TestDefaults(s::TestDefaults {
        cluster_name: s::ClusterName("alpha".into()),
        node_name: s::NodeName("node-1".into()),
        test_mode: s::TestMode::Hermetic,
        flake_reference: s::FlakeReference("github:fixture/configuration".into()),
        nix_system: s::NixSystem("x86_64-linux".into()),
        deployment_output_selector: s::DeploymentOutputSelector {
            flake_attribute: s::FlakeAttribute("checks.configured-default".into()),
        },
        horizon_definition_option: Some(defaults),
    });
    let configured = store.meta_configure(configuration).unwrap();
    assert!(configured.meta_configure_occurred);
    // The predecessor allocates the next generation independently of the
    // deployment identifier, after an already observed generation.
    let prior_reference = m::FlakeReference::from("github:fixture/prior");
    store
        .append_live_generation(m::LiveGeneration {
            deployment_identifier: m::DeploymentIdentifier::new(0),
            generation_identifier: m::GenerationIdentifier::new(40),
            cluster_name: m::ClusterName::from("alpha"),
            node_name: m::NodeName::from("fixture-prior"),
            deployment_environment: m::DeploymentEnvironment::HostEnvironment,
            generation_artifact: m::GenerationArtifact::BaseHost,
            activation_effect: m::ActivationEffect::ProfileOnly,
            generation_slot: m::GenerationSlot::Recent,
            closure_path: "/nix/store/11111111111111111111111111111111-fixture-prior".into(),
            source_revision_record: m::SourceRevisionRecord {
                source_revision_policy: m::SourceRevisionPolicy::ResolveAndRecord,
                requested_ref: prior_reference.clone(),
                resolved_ref: prior_reference,
                string: "1111111111111111111111111111111111111111".into(),
            },
        })
        .unwrap();
    let mut runtime = SchemaRuntime::with_store(store.clone());
    let submitted = m::HostDeployment {
        cluster_name: m::ClusterName::from("alpha"),
        node_name: m::NodeName::from("node-1"),
        host_composition: m::HostComposition::BaseHost,
        proposal_source: m::ProposalSource::from("/fixture/horizon-definition.datom"),
        secrets_input: m::SecretsInput::NoSecrets,
        flake_reference: m::FlakeReference::from(
            "github:fixture/flake?rev=b432377d5ce462fca5c00cef390536ed9b4a84e8",
        ),
        deployment_transport: m::DeploymentTransport {
            nix_store_uri: m::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
            ssh_destination: m::SshDestination::from("fixture-login@fixture-activate.invalid"),
        },
        deployment_input_mode: m::DeploymentInputMode::Horizon,
        horizon_input: Some(m::DeploymentHorizon::Definition(media)),
        deployment_output_selector: m::DeploymentOutputSelector::new(m::FlakeAttribute::from(
            "checks.fixture-a",
        )),
        activation_backend: m::ActivationBackend::NixosSystemdBootV1,
        host_deploy_action: m::HostDeployAction::Realize,
        source_revision_policy: m::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: Vec::new(),
    };
    let DeploySubmissionOutcome::Accepted(handle) =
        runtime.submit_deploy(m::DeploySubmission::Host(submitted))
    else {
        panic!("the old-writer job was not admitted");
    };
    assert_eq!(*handle.deployment_identifier.payload(), 1);
    println!("deployment handle={handle:?}");
    let mut jobs = store.deploy_jobs().unwrap();
    assert_eq!(jobs.len(), 1);
    let mut job = jobs.remove(0);
    // Distinguish every same-representation position in the frozen cursor.
    assert_eq!(*job.generation_identifier.payload(), 41);
    job.optional_closure_path =
        Some("/nix/store/00000000000000000000000000000000-fixture-system".into());
    job.optional_flake_reference =
        Some("github:fixture/flake?rev=0123456789abcdef0123456789abcdef01234567".into());
    job.resolved_revision = Some("0123456789abcdef0123456789abcdef01234567".into());
    job.boot_once_unit = Some("fixture-boot-once.service".into());
    store.upsert_deploy_job(job).unwrap();
    assert!(store.commit_sequence().unwrap() > 0);
}
