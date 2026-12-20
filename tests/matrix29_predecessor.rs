//! The exact predecessor documents the archive boundary, not a re-encoded
//! simulation of it. It was written by Lojix main at 0.29.9.
use lojix::quarantine::{OpenedStore as _, OpeningReport as _};
use lojix::runtime_model as memory;
use lojix::{
    DeploymentLedger as _, DurableStore as _, LojixNexusConfigurable as _, NexusPersistable as _,
    Payload as _, Store, TargetToolStoring as _,
};

#[test]
fn matrix29_opens_on_the_additive_home_layout_without_reinterpreting_the_job() {
    let directory = tempfile::tempdir().expect("private copy");
    let path = directory.path().join("lojix.matrix");
    std::fs::write(&path, include_bytes!("fixtures/matrix29/0299.matrix"))
        .expect("copy original writer");
    let store = Store::open(&path).expect("Matrix 29 opens without a writer declaration");
    assert!(store.opening().report_lines().is_empty());
    let tools = store.target_tools().unwrap();
    assert_eq!(tools.bash_path_option.unwrap().0, "/fixture/bin/bash");
    assert_eq!(
        tools.systemd_run_path_option.unwrap().0,
        "/fixture/bin/systemd-run"
    );
    assert!(
        tools.systemctl_path_option.is_none()
            && tools.runuser_path_option.is_none()
            && tools.nix_env_path_option.is_none()
    );
    let state = store.nexus_configuration_state().unwrap();
    assert_eq!(
        state.desired_configuration,
        lojix::NexusConfiguration::built_in()
    );
    let jobs = store.deploy_jobs().unwrap();
    let [job] = jobs.as_slice() else {
        panic!("expected one retained cursor");
    };
    assert_eq!(job.deploy_job_phase, memory::DeployJobPhase::Activating);
    assert_eq!(
        job.deploy_resume_stage,
        memory::DeployResumeStage::ActivateGeneration
    );
    assert_eq!(*job.deployment_identifier.payload(), 1);
    assert_eq!(*job.generation_identifier.payload(), 1);
    assert_eq!(
        job.resolved_revision.as_deref(),
        Some("0123456789abcdef0123456789abcdef01234567")
    );
    assert_eq!(
        job.deployment_transport.ssh_destination.payload(),
        "root@fixture.invalid"
    );
    assert!(matches!(&job.optional_deploy_submission,
        Some(memory::DeploySubmission::Host(host)) if host.host_composition == memory::HostComposition::CompleteHost && host.host_deploy_action == memory::HostDeployAction::ActivateNow
    ));
}
