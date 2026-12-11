//! Whole rows captured from the released writer. Expected values are built
//! in successor types, with a separately authored target Horizon definition.
use super::{CarryRefusal, Configuration, Job, PredecessorRow};
use crate::runtime_model as m;
use crate::{NexusConfiguration, NexusConfigurationRecord, NexusConfigurationState};
use rkyv::rancor::Error;
use signal_lojix as s;
macro_rules! released {
    ($name:literal) => {
        include_bytes!(concat!($name, ".rkyv")).as_slice()
    };
}

#[test]
fn nine_whole_rows_equal_their_independently_specified_successors() {
    use datom_codec::{OpenEnumAdded, OpenEnumAdding as _};
    use horizon_lib::DatomDecoding as _;
    let mut expected =
        horizon_lib::HorizonDefinition::decode(include_str!("target.datom")).unwrap();
    let library = horizon_lib::HardwareLibrary::decode(include_str!("chosen.datom")).unwrap();
    let added = OpenEnumAdded::adding("newFixtureRole", ()).unwrap();
    let roles = expected.cluster_definition.cluster_nodes.0[0]
        .capabilities
        .0
        .iter_mut()
        .find_map(|cap| match cap {
            horizon_lib::NodeCapability::PersonaDevelopment(roles) => Some(roles),
            _ => None,
        })
        .unwrap();
    roles.push(horizon_lib::PersonaCapability::Added(added));
    let transport = m::DeploymentTransport {
        nix_store_uri: "ssh-ng://fixture.invalid".into(),
        ssh_destination: "fixture@capture.invalid".into(),
    };
    let selector: m::DeploymentOutputSelector =
        m::FlakeAttribute::from("checks.capture.stage").into();
    let subs = vec![m::ExtraSubstituter {
        url: "https://cache.example.invalid".into(),
        public_key: "fixture-key".into(),
    }];
    let host = m::HostDeployment {
        cluster_name: "alpha".into(),
        node_name: "atlas".into(),
        host_composition: m::HostComposition::CompleteHost,
        proposal_source: "/fixture/host-definition.datom".into(),
        secrets_input: m::SecretsInput::NoSecrets,
        flake_reference: "github:fixture/host".into(),
        deployment_transport: transport.clone(),
        deployment_input_mode: m::DeploymentInputMode::Horizon,
        horizon_definition_option: Some(expected.clone()),
        deployment_output_selector: selector.clone(),
        activation_backend: m::ActivationBackend::NixosSystemdBootV1,
        host_deploy_action: m::HostDeployAction::Evaluate,
        source_revision_policy: m::SourceRevisionPolicy::ResolveAndRecord,
        optional_nix_builder_spec: Some("fixture-builder".into()),
        extra_substituter_vector: subs.clone(),
    };
    let home = m::UserEnvironmentDeployment {
        cluster_name: "alpha".into(),
        node_name: "atlas".into(),
        user_name: "li".into(),
        proposal_source: "/fixture/home-definition.datom".into(),
        secrets_input: m::SecretsInput::SecretsDirectory("/fixture/encrypted-only".into()),
        flake_reference: "github:fixture/home".into(),
        deployment_transport: transport.clone(),
        deployment_input_mode: m::DeploymentInputMode::Horizon,
        horizon_definition_option: Some(expected.clone()),
        deployment_output_selector: selector.clone(),
        activation_backend: m::ActivationBackend::HomeManagerNixProfileV1,
        user_environment_action: m::UserEnvironmentAction::Realize,
        source_revision_policy: m::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: subs,
    };
    for (id, archive, submission, backend) in [
        (
            701_u64,
            released!("deploy-host"),
            Some(m::DeploySubmission::Host(host.clone())),
            m::ActivationBackend::NixosSystemdBootV1,
        ),
        (
            702_u64,
            released!("deploy-home"),
            Some(m::DeploySubmission::UserEnvironment(home.clone())),
            m::ActivationBackend::HomeManagerNixProfileV1,
        ),
        (
            703_u64,
            released!("deploy-no-submission"),
            None,
            m::ActivationBackend::NixosSystemdBootV1,
        ),
        (
            704_u64,
            released!("deploy-host-no-horizon"),
            Some(m::DeploySubmission::Host(m::HostDeployment {
                horizon_definition_option: None,
                ..host
            })),
            m::ActivationBackend::NixosSystemdBootV1,
        ),
        (
            705_u64,
            released!("deploy-home-no-horizon"),
            Some(m::DeploySubmission::UserEnvironment(
                m::UserEnvironmentDeployment {
                    horizon_definition_option: None,
                    ..home
                },
            )),
            m::ActivationBackend::HomeManagerNixProfileV1,
        ),
    ] {
        let job = m::DeployJob {
            deployment_identifier: id.into(),
            generation_identifier: (id + 1000).into(),
            cluster_name: "alpha".into(),
            node_name: "atlas".into(),
            deploy_job_phase: m::DeployJobPhase::Built,
            optional_closure_path: Some(
                "/nix/store/00000000000000000000000000000000-fixture".into(),
            ),
            source_revision_policy: m::SourceRevisionPolicy::RequireImmutable,
            flake_reference: "github:fixture/job-base".into(),
            optional_flake_reference: Some("github:fixture/resolved".into()),
            resolved_revision: Some("abc1234567890abc1234567890abc1234567890a".into()),
            deployment_transport: transport.clone(),
            deployment_input_mode: m::DeploymentInputMode::Horizon,
            deployment_output_selector: selector.clone(),
            activation_backend: backend,
            optional_nix_builder_spec: Some("job-builder".into()),
            boot_once_unit: None,
            optional_generation_slot: Some(m::GenerationSlot::Recent),
            persisted_flake_input_override_vector: vec![m::PersistedFlakeInputOverride {
                string: "horizon".into(),
                persisted_flake_input_reference: m::PersistedFlakeInputReference {
                    url: "path:/fixture/projection".into(),
                    nix_archive_hash: "fixture-hash".into(),
                },
            }],
            deploy_resume_stage: m::DeployResumeStage::CopyClosure,
            optional_phase_receipt: Some(m::PhaseReceipt {
                event_log_position: (id + 2000).into(),
                state_marker: m::StateMarker {
                    commit_sequence: (id + 3000).into(),
                    state_digest: (id + 4000).into(),
                },
            }),
            optional_deploy_submission: submission,
        };
        let frozen = rkyv::from_bytes::<Job, Error>(archive).unwrap();
        let has_horizon = matches!(id, 701 | 702);
        assert_eq!(frozen.has_horizon(), has_horizon);
        assert_eq!(frozen.key(), id.to_string());
        if has_horizon {
            assert!(matches!(
                rkyv::from_bytes::<Job, Error>(archive)
                    .unwrap()
                    .convert(None),
                Err(CarryRefusal::MissingLibrary)
            ));
        }
        assert_eq!(
            frozen.convert(has_horizon.then_some(&library)).unwrap(),
            job
        );
    }
    let defaults = |horizon| {
        s::TestDefaultsChoice::TestDefaults(s::TestDefaults {
            cluster_name: s::ClusterName("alpha".into()),
            node_name: s::NodeName("atlas".into()),
            test_mode: s::TestMode::Hermetic,
            flake_reference: s::FlakeReference("github:fixture/test-defaults".into()),
            nix_system: s::NixSystem("x86_64-linux".into()),
            deployment_output_selector: s::DeploymentOutputSelector {
                flake_attribute: s::FlakeAttribute("checks.capture.defaults".into()),
            },
            horizon_definition_option: horizon,
        })
    };
    for (archive, closed, choice) in [
        (
            released!("configuration-no-defaults"),
            true,
            s::TestDefaultsChoice::NoTestDefaults,
        ),
        (
            released!("configuration-defaults-no-horizon"),
            true,
            defaults(None),
        ),
        (
            released!("configuration-defaults-horizon"),
            true,
            defaults(Some(expected.clone())),
        ),
        (
            released!("configuration-open-horizon"),
            false,
            defaults(Some(expected)),
        ),
    ] {
        let record = NexusConfigurationRecord {
            state: NexusConfigurationState {
                desired_configuration: NexusConfiguration {
                    ordinary_socket_path: s::OrdinarySocketPath(
                        "/fixture/sockets/ordinary.sock".into(),
                    ),
                    ordinary_socket_mode: s::OrdinarySocketMode(0o640),
                    owner_socket_path: s::OwnerSocketPath("/fixture/sockets/owner.sock".into()),
                    owner_socket_mode: s::OwnerSocketMode(0o600),
                    state_directory_path: s::StateDirectoryPath("/fixture/state".into()),
                    daemon_host: s::DaemonHost("capture-host".into()),
                    test_defaults_choice: choice,
                },
                meta_configure_occurred: closed,
            },
        };
        let has_horizon = matches!(&record.state.desired_configuration.test_defaults_choice,
                s::TestDefaultsChoice::TestDefaults(defaults) if defaults.horizon_definition_option.is_some());
        let frozen = rkyv::from_bytes::<Configuration, Error>(archive).unwrap();
        assert_eq!(frozen.has_horizon(), has_horizon);
        assert_eq!(frozen.key(), "desired");
        if has_horizon {
            assert!(matches!(
                rkyv::from_bytes::<Configuration, Error>(archive)
                    .unwrap()
                    .convert(None),
                Err(CarryRefusal::MissingLibrary)
            ));
        }
        assert_eq!(
            frozen.convert(has_horizon.then_some(&library)).unwrap(),
            record
        );
    }
}

#[test]
fn identical_source_carries_only_the_library_it_was_given() {
    use horizon_lib::DatomDecoding as _;
    let mut first = horizon_lib::HardwareLibrary::decode(include_str!("chosen.datom")).unwrap();
    let second = first.clone();
    first.model_identity_vector.remove(0);
    assert_ne!(first, second);

    let carry = |library: &horizon_lib::HardwareLibrary| {
        let row = rkyv::from_bytes::<Configuration, Error>(released!("configuration-open-horizon"))
            .unwrap();
        let choice = row
            .convert(Some(library))
            .unwrap()
            .state
            .desired_configuration
            .test_defaults_choice;
        let s::TestDefaultsChoice::TestDefaults(defaults) = choice else {
            panic!("test defaults lost")
        };
        defaults.horizon_definition_option.unwrap()
    };

    let mut first_result = carry(&first);
    let second_result = carry(&second);
    assert_eq!(first_result.hardware_library, first);
    assert_eq!(second_result.hardware_library, second);
    first_result.hardware_library = second;
    assert_eq!(first_result, second_result);
}
