#[cfg(test)]
mod capture_predecessor_rows {
    use crate::runtime_model as m;
    use crate::{NexusConfiguration, NexusConfigurationRecord, NexusConfigurationState};
    use rkyv::rancor::Error;
    use signal_lojix as s;
    use std::path::PathBuf;

    #[test]
    fn publish_six_archives_without_opening_a_store() {
        let dest = PathBuf::from(std::env::var_os("CAPTURE_DIRECTORY").unwrap());
        let old = rkyv::from_bytes::<horizon_lib::HorizonDefinition, Error>(include_bytes!(
            "whole021-horizon.rkyv"
        ))
        .unwrap();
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
        let host = m::DeploySubmission::Host(m::HostDeployment {
            cluster_name: "alpha".into(),
            node_name: "atlas".into(),
            host_composition: m::HostComposition::CompleteHost,
            proposal_source: "/fixture/host-definition.datom".into(),
            secrets_input: m::SecretsInput::NoSecrets,
            flake_reference: "github:fixture/host".into(),
            deployment_transport: transport.clone(),
            deployment_input_mode: m::DeploymentInputMode::Horizon,
            horizon_definition_option: Some(old.clone()),
            deployment_output_selector: selector.clone(),
            activation_backend: m::ActivationBackend::NixosSystemdBootV1,
            host_deploy_action: m::HostDeployAction::Evaluate,
            source_revision_policy: m::SourceRevisionPolicy::ResolveAndRecord,
            optional_nix_builder_spec: Some("fixture-builder".into()),
            extra_substituter_vector: subs.clone(),
        });
        let home = m::DeploySubmission::UserEnvironment(m::UserEnvironmentDeployment {
            cluster_name: "alpha".into(),
            node_name: "atlas".into(),
            user_name: "li".into(),
            proposal_source: "/fixture/home-definition.datom".into(),
            secrets_input: m::SecretsInput::SecretsDirectory("/fixture/encrypted-only".into()),
            flake_reference: "github:fixture/home".into(),
            deployment_transport: transport.clone(),
            deployment_input_mode: m::DeploymentInputMode::Horizon,
            horizon_definition_option: Some(old.clone()),
            deployment_output_selector: selector.clone(),
            activation_backend: m::ActivationBackend::HomeManagerNixProfileV1,
            user_environment_action: m::UserEnvironmentAction::Realize,
            source_revision_policy: m::SourceRevisionPolicy::RequireImmutable,
            optional_nix_builder_spec: None,
            extra_substituter_vector: subs,
        });
        for (id, name, submission, backend) in [
            (
                701_u64,
                "deploy-host",
                Some(host),
                m::ActivationBackend::NixosSystemdBootV1,
            ),
            (
                702_u64,
                "deploy-home",
                Some(home),
                m::ActivationBackend::HomeManagerNixProfileV1,
            ),
            (
                703_u64,
                "deploy-no-submission",
                None,
                m::ActivationBackend::NixosSystemdBootV1,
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
            let bytes = rkyv::to_bytes::<Error>(&job).unwrap();
            assert_eq!(
                rkyv::from_bytes::<m::DeployJob, Error>(&bytes).unwrap(),
                job
            );
            std::fs::write(dest.join(format!("{name}.rkyv")), &bytes).unwrap();
        }
        let defaults = |horizon| {
            s::TestDefaultsChoice::TestDefaults(s::TestDefaults {
                cluster_name: "alpha".into(),
                node_name: "atlas".into(),
                test_mode: s::TestMode::Hermetic,
                flake_reference: "github:fixture/test-defaults".into(),
                nix_system: "x86_64-linux".into(),
                deployment_output_selector: s::DeploymentOutputSelector {
                    flake_attribute: "checks.capture.defaults".into(),
                },
                horizon_definition_option: horizon,
            })
        };
        for (name, choice) in [
            (
                "configuration-no-defaults",
                s::TestDefaultsChoice::NoTestDefaults,
            ),
            ("configuration-defaults-no-horizon", defaults(None)),
            ("configuration-defaults-horizon", defaults(Some(old))),
        ] {
            let record = NexusConfigurationRecord {
                state: NexusConfigurationState {
                    desired_configuration: NexusConfiguration {
                        ordinary_socket_path: "/fixture/sockets/ordinary.sock".into(),
                        ordinary_socket_mode: 0o640,
                        owner_socket_path: "/fixture/sockets/owner.sock".into(),
                        owner_socket_mode: 0o600,
                        state_directory_path: "/fixture/state".into(),
                        daemon_host: "capture-host".into(),
                        test_defaults_choice: choice,
                    },
                    meta_configure_occurred: true,
                },
            };
            let bytes = rkyv::to_bytes::<Error>(&record).unwrap();
            assert_eq!(
                rkyv::from_bytes::<NexusConfigurationRecord, Error>(&bytes).unwrap(),
                record
            );
            std::fs::write(dest.join(format!("{name}.rkyv")), &bytes).unwrap();
        }
    }
}
