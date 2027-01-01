//! Generated Datom and portable Signal smoke witnesses for Lojix's owner contract.

use lojix::DurableStore as _;
use lojix::Payload as _;
use lojix::adapters::{Lowerable as _, Raisable as _};
use lojix::schema_runtime::{DeployDriving as _, RuntimeCore as _};
use lojix::schema_runtime::{DeploySubmissionOutcome, SchemaRuntime};
use signal::{ByteViewable, Restorable, Signal, Signalizable};

fn text(value: &str) -> String {
    value.to_owned()
}

fn host_deploy(action: signal_lojix::HostDeployAction) -> meta_signal_lojix::Input {
    host_deploy_with_secrets(action, signal_lojix::SecretsInput::NoSecrets)
}

fn host_deploy_with_secrets(
    action: signal_lojix::HostDeployAction,
    secrets_input: signal_lojix::SecretsInput,
) -> meta_signal_lojix::Input {
    meta_signal_lojix::Input::Deploy(meta_signal_lojix::ActualizedDeployment {
        host_deployment: meta_signal_lojix::HostDeployment {
            cluster_name: signal_lojix::ClusterName(text("fixture-cluster")),
            node_name: signal_lojix::NodeName(text("fixture-node")),
            host_composition: signal_lojix::HostComposition::BaseHost,
            proposal_source: signal_lojix::ProposalSource(text("/dev/null")),
            secrets_input,
            flake_reference: signal_lojix::FlakeReference(text(
                "github:fixture-owner/fixture-flake",
            )),
            deployment_transport: signal_lojix::DeploymentTransport {
                nix_store_uri: signal_lojix::NixStoreUri(text("ssh-ng://fixture-copy.invalid")),
                ssh_destination: signal_lojix::SshDestination(text(
                    "fixture-login@fixture-activate.invalid",
                )),
            },
            deployment_input_mode: signal_lojix::DeploymentInputMode::Direct,
            deployment_output_selector: signal_lojix::DeploymentOutputSelector {
                flake_attribute: signal_lojix::FlakeAttribute(text("checks.fixture-a")),
            },
            host_deploy_action: action,
            source_revision_policy: signal_lojix::SourceRevisionPolicy::ResolveAndRecord,
            nix_builder_spec_option: None,
            extra_substituter_vector: Vec::new(),
        },
        authored_horizon_definition_option: None,
    })
}

#[test]
fn owner_deploy_lowers_nonempty_secret_reference_without_reading_it() {
    let input = host_deploy_with_secrets(
        signal_lojix::HostDeployAction::Realize,
        signal_lojix::SecretsInput::SecretsDirectory(signal_lojix::SecretsDirectory(
            "fixture-secret-directory".into(),
        )),
    );
    let lojix::runtime_model::MetaIngress::Deploy(lojix::runtime_model::DeploySubmission::Host(
        host,
    )) = input.lower().expect("generated owner request lowers")
    else {
        panic!("owner Host deploy must lower to a runtime Host submission");
    };
    assert!(matches!(
        host.secrets_input,
        lojix::runtime_model::SecretsInput::SecretsDirectory(_)
    ));
}

#[test]
fn owner_deploy_lowers_to_runtime_shape_with_explicit_no_secrets() {
    let input = host_deploy(signal_lojix::HostDeployAction::ActivateNow);
    let lojix::runtime_model::MetaIngress::Deploy(lojix::runtime_model::DeploySubmission::Host(
        host,
    )) = input.lower().expect("generated owner request lowers")
    else {
        panic!("owner Host deploy must lower to a runtime Host submission");
    };
    assert_eq!(
        host.deployment_output_selector.payload().payload(),
        "checks.fixture-a"
    );
    assert!(matches!(
        host.secrets_input,
        lojix::runtime_model::SecretsInput::NoSecrets
    ));
}

#[test]
fn owner_deploy_rejection_lowers_to_public_shape() {
    let mut input = host_deploy(signal_lojix::HostDeployAction::ActivateNow);
    let meta_signal_lojix::Input::Deploy(actualized) = &mut input else {
        unreachable!()
    };
    let host = &mut actualized.host_deployment;
    host.deployment_input_mode = signal_lojix::DeploymentInputMode::Horizon;
    let lojix::runtime_model::MetaIngress::Deploy(request) =
        input.lower().expect("generated owner request lowers")
    else {
        panic!("owner Host deploy must lower to a runtime Host submission");
    };
    let mut engine = SchemaRuntime::new();
    let DeploySubmissionOutcome::Rejected(record) = engine.submit_deploy(request) else {
        panic!("fixture Horizon source must produce a typed rejection");
    };
    lojix::runtime_model::MetaEgress::DeployRejected(record)
        .raise()
        .expect("typed owner rejection must match the public egress shape");
}

#[test]
fn owner_request_round_trips_fresh_portable_signal_bytes() {
    let input = host_deploy(signal_lojix::HostDeployAction::Evaluate);
    let bytes = input.signalize().expect("signalize query").bytes().to_vec();
    let received = Signal::<meta_signal_lojix::Input>::from(bytes);
    assert_eq!(received.restore().expect("restore peer bytes"), input);
}

#[tokio::test]
#[ignore = "hits the network and runs nix evaluation; run with --ignored"]
async fn fixture_eval_reserves_a_durable_deployment_before_effects() {
    let input = host_deploy(signal_lojix::HostDeployAction::Evaluate);
    let lojix::runtime_model::MetaIngress::Deploy(request) =
        input.lower().expect("generated owner request lowers")
    else {
        panic!("fixture must lower to Deploy");
    };
    let mut engine = SchemaRuntime::new();

    let handle = match engine.submit_deploy(request) {
        DeploySubmissionOutcome::Accepted(handle) => handle,
        other => panic!("fixture deploy was not accepted: {other:?}"),
    };
    let records = engine
        .store()
        .records::<lojix::runtime_model::DeploymentRecord>()
        .expect("read durable deployment records");
    assert!(
        records
            .iter()
            .any(|record| record.deployment_identifier == handle.deployment_identifier),
        "accepted handle must name a durable correlation record before effects begin"
    );
}

#[test]
fn owner_admission_projects_hardware_and_budgets_independently() {
    use horizon_lib::{AuthoredHorizonDefinition, DatomDecoding};
    use lojix::DeploymentLedger as _;
    use lojix::runtime_model::{DeploySubmission, DeploymentHorizon};

    let cluster = "{ fixture-cluster [
        { fixture-node Live.{} Min Min
          Metal.{ X86_64 { 2 Some.fixture-model None None None } }
          { Qwerty None } { [] None None [] None } { fixture-key None None }
          Some.True [] None }
        ] [] [] [] { Max [] [] [] } None }";
    for (configuration, hardware) in [
        ("{ [] { fixture.invalid [] } None None }", false),
        (
            "{ [] { fixture.invalid [] } None None Some.{
              [ { PartName.fixture-gpu [ DecodesH264 ] [] } ]
              [ { fixture-model [ fixture-gpu ] } ] } }",
            true,
        ),
    ] {
        for budget in [false, true] {
            let membership = if budget {
                format!(
                    "{} Some.[ {{ fixture-node 70 20 None None None [] None }} ] }}",
                    cluster.trim_end_matches('}')
                )
            } else {
                cluster.to_owned()
            };
            let authored = format!("{{ {configuration} {membership} }}");
            let meta_signal_lojix::Input::Deploy(mut deploy) =
                host_deploy(signal_lojix::HostDeployAction::Evaluate)
            else {
                panic!("fixture should be a deploy");
            };
            deploy.host_deployment.deployment_input_mode =
                signal_lojix::DeploymentInputMode::Horizon;
            deploy.authored_horizon_definition_option =
                Some(AuthoredHorizonDefinition::decode(&authored).expect("proposal"));
            let sent = meta_signal_lojix::Input::Deploy(deploy)
                .signalize()
                .expect("serialize owner request");
            let received = Signal::<meta_signal_lojix::Input>::from(sent.bytes().to_vec())
                .restore()
                .expect("restore owner request");
            let meta_signal_lojix::Input::Deploy(received) = received else {
                panic!("fixture must remain a deploy");
            };
            let mut runtime = SchemaRuntime::new();
            let outcome =
                runtime.submit_owner_deploy(received.lower().expect("lower owner deployment"));
            assert!(
                matches!(outcome, DeploySubmissionOutcome::Accepted(_)),
                "{outcome:?}"
            );
            let stored = runtime.store().deploy_jobs().unwrap().remove(0);
            let Some(DeploySubmission::Host(host)) = stored.optional_deploy_submission else {
                panic!("fresh submission must be a host");
            };
            match (hardware || budget, host.horizon_input) {
                (false, Some(DeploymentHorizon::Definition(_))) => {}
                (true, Some(DeploymentHorizon::Interpreted(projected))) => {
                    let json: serde_json::Value =
                        serde_json::from_str(projected.json.payload()).expect("Horizon JSON");
                    let node = &json["node"];
                    if hardware {
                        assert_eq!(node["videoDecoders"]["h264"], true);
                        assert_eq!(node["videoDecoders"]["av1"], false);
                    } else {
                        assert!(node.get("videoDecoders").is_none());
                    }
                    if budget {
                        assert_eq!(node["workMemoryBudget"]["sharedPercent"], 70);
                        assert_eq!(node["workMemoryBudget"]["jobPercent"], 20);
                    } else {
                        assert!(node.get("workMemoryBudget").is_none());
                    }
                }
                (_, other) => panic!("unexpected durable projection: {other:?}"),
            }
        }
    }
}
