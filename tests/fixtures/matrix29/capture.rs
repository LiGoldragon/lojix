// Compile as tests/capture_matrix29.rs with the *0.29.9* writer, never with the reader.
use lojix::runtime_model as m;
use lojix::schema_runtime::{
    DeployDriving as _, DeploySubmissionOutcome, RuntimeCore as _, SchemaRuntime,
};
use lojix::{
    DeploymentLedger as _, DurableStore as _, Payload as _, Store, TargetToolSetting,
    TargetToolStoring as _,
};
use std::{path::PathBuf, sync::Arc};

#[test]
fn capture_matrix29() {
    let path = PathBuf::from(std::env::var_os("CAPTURE_STORE").expect("CAPTURE_STORE"));
    assert!(!path.exists());
    let store = Arc::new(Store::open(&path).unwrap());
    store
        .set_target_tool(TargetToolSetting::SystemdRun(
            meta_signal_lojix::SystemdRunPath("/fixture/bin/systemd-run".into()),
        ))
        .unwrap();
    store
        .set_target_tool(TargetToolSetting::Bash(meta_signal_lojix::BashPath(
            "/fixture/bin/bash".into(),
        )))
        .unwrap();
    let mut runtime = SchemaRuntime::with_store(store.clone());
    let host = m::HostDeployment {
        cluster_name: "alpha".into(),
        node_name: "fixture-node".into(),
        host_composition: m::HostComposition::CompleteHost,
        proposal_source: "/fixture/horizon-definition.datom".into(),
        secrets_input: m::SecretsInput::NoSecrets,
        flake_reference: "github:fixture/flake?rev=0123456789abcdef0123456789abcdef01234567".into(),
        deployment_transport: m::DeploymentTransport {
            nix_store_uri: "ssh-ng://root@fixture.invalid".into(),
            ssh_destination: "root@fixture.invalid".into(),
        },
        deployment_input_mode: m::DeploymentInputMode::Direct,
        horizon_input: None,
        deployment_output_selector: m::DeploymentOutputSelector::new(
            "packages.x86_64-linux.fixture".into(),
        ),
        activation_backend: m::ActivationBackend::NixosSystemdBootV1,
        host_deploy_action: m::HostDeployAction::ActivateNow,
        source_revision_policy: m::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: Vec::new(),
    };
    let DeploySubmissionOutcome::Accepted(_) =
        runtime.submit_deploy(m::DeploySubmission::Host(host))
    else {
        panic!("the Matrix 29 writer must admit the fixture request");
    };
    let mut job = store.deploy_jobs().unwrap().pop().unwrap();
    job.deploy_job_phase = m::DeployJobPhase::Activating;
    job.deploy_resume_stage = m::DeployResumeStage::ActivateGeneration;
    job.optional_closure_path =
        Some("/nix/store/00000000000000000000000000000000-fixture-system".into());
    job.optional_flake_reference = Some(job.flake_reference.clone());
    job.resolved_revision = Some("0123456789abcdef0123456789abcdef01234567".into());
    store.upsert_deploy_job(job).unwrap();
}
