use horizon_lib::{MediaCenter, MediaCenterStartup, NodeCapability, Projecting as _};
use lojix::runtime_model as m;
use lojix::schema_runtime::{
    DeployDriving as _, DeploySubmissionOutcome, RuntimeCore as _, SchemaRuntime,
};
use lojix::{
    DeploymentLedger as _, DurableStore as _, LojixNexusConfigurable as _, NexusConfiguration,
    NexusPersistable as _, Payload as _, Store,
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
    let defaults = lojix_fixtures::read_horizon(&proposal);
    let mut media = defaults.clone();
    media.cluster_definition.cluster_nodes.0[0]
        .capabilities
        .0
        .push(NodeCapability::MediaCenter(MediaCenter {
            media_center_startup: MediaCenterStartup::ByHand,
        }));
    let old_projection = media.project("node-1").unwrap();
    let baseline = serde_json::to_string_pretty(&old_projection).unwrap();
    assert!(baseline.contains("\"ByHand\""));
    std::fs::write(destination.join("horizon.json"), baseline).unwrap();

    let store = Arc::new(Store::open(&path).unwrap());
    let mut configuration = NexusConfiguration::built_in();
    configuration.daemon_host = s::DaemonHost("fixture-daemon".into());
    configuration.test_defaults_choice = s::TestDefaultsChoice::TestDefaults(s::TestDefaults {
        cluster_name: s::ClusterName("alpha".into()),
        node_name: s::NodeName("node-1".into()),
        test_mode: s::TestMode::Hermetic,
        flake_reference: s::FlakeReference("github:fixture/flake".into()),
        nix_system: s::NixSystem("x86_64-linux".into()),
        deployment_output_selector: s::DeploymentOutputSelector {
            flake_attribute: s::FlakeAttribute("checks.fixture-a".into()),
        },
        horizon_definition_option: Some(media.clone()),
    });
    let configured = store.meta_configure(configuration).unwrap();
    assert!(configured.meta_configure_occurred);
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
    assert_eq!(store.deploy_jobs().unwrap().len(), 1);
    assert!(store.commit_sequence().unwrap() > 0);
}
