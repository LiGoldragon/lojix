use super::*;
use crate::{
    DeploymentLedger as _, DurableStore as _, EventHistory as _, LojixNexusConfigurable as _,
    NexusConfiguration, NexusConfigurationState, NexusPersistable as _, OpeningLojixMatrix as _,
    Payload as _, Store, TargetToolStoring as _,
    ingress::{StartupBashPath, StartupSystemdRunPath, StartupTargetTools, StoreStartup},
    runtime_model as memory,
    schema_runtime::{
        DaemonRuntime as _, DeployDriving as _, RuntimeConfiguration, RuntimeCore as _,
        SchemaRuntime,
    },
    store_trial::{ColdStoreInspection, OpeningColdInspection as _, StoreTrial, TrialOpening as _},
};
use horizon_lib_027 as horizon;
use horizon_lib_027::DatomDecoding as _;
use redb::ReadableDatabase as _;
use signal_lojix as signal;
use std::{
    fs,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::Arc,
};

const REVISION: &str = "b432377d5ce462fca5c00cef390536ed9b4a84e8";
const RESOLVED_REVISION: &str = "0123456789abcdef0123456789abcdef01234567";
const FLAKE: &str = "github:fixture/flake";
const SELECTOR: &str = "checks.fixture-a";
const SYSTEMD_RUN: &str = "/fixture/tool selection/systemd-run";
const BASH: &str = "/fixture/tool selection/bash";

struct ColdWriter {
    archive: &'static [u8],
    projection: &'static str,
    writer: PredecessorWriter,
    admission: u64,
}

const RUNNING: ColdWriter = ColdWriter {
    archive: include_bytes!("02620.matrix"),
    projection: include_str!("02620.json"),
    writer: PredecessorWriter::Writer02620,
    admission: 5,
};
const TRANSPORT: ColdWriter = ColdWriter {
    archive: include_bytes!("0283.matrix"),
    projection: include_str!("0283.json"),
    writer: PredecessorWriter::Writer0283(RetainedJobSource::NoRetainedJobs),
    admission: 6,
};
const SERVING: ColdWriter = ColdWriter {
    archive: include_bytes!("02623.matrix"),
    projection: include_str!("02623.json"),
    writer: PredecessorWriter::Writer02623,
    admission: 5,
};
const MAIN29: ColdWriter = ColdWriter {
    archive: include_bytes!("02912.matrix"),
    projection: include_str!("02912.json"),
    writer: PredecessorWriter::Writer02912,
    admission: 6,
};
const MAIN30: ColdWriter = ColdWriter {
    archive: include_bytes!("0301.matrix"),
    projection: include_str!("0301.json"),
    writer: PredecessorWriter::Writer0301,
    admission: 6,
};

impl ColdWriter {
    // The current fixture authoring API supplies the unchanged node defaults.
    // All changed/defaulted fields are specified here rather than carried
    // through the reader under test.
    fn expected_configuration(&self, directory: &Path) -> NexusConfigurationState {
        let proposal = directory.join("configured-defaults.datom");
        lojix_fixtures::write_single_node(&proposal);
        let mut definition =
            horizon::HorizonDefinition::decode(&std::fs::read_to_string(&proposal).unwrap())
                .unwrap();
        if matches!(
            self.writer,
            PredecessorWriter::Writer02623
                | PredecessorWriter::Writer02912
                | PredecessorWriter::Writer0301
        ) {
            definition
                .cluster_definition
                .users
                .0
                .push(horizon::UserDefinition {
                    user_name: horizon::UserName("fixture-user".into()),
                    user_role: horizon::UserRole::Code,
                    magnitude: horizon::Magnitude::Medium,
                    keyboard: horizon::Keyboard::Colemak,
                    style: horizon::Style::Vim,
                    github_id_option: Some(horizon::GithubId("fixture-login".into())),
                    boolean_option: Some(true),
                    user_pub_key_vector: vec![],
                    editor_option: Some(horizon::Editor::Codium),
                    text_size_option: Some(horizon::TextSize::Large),
                    synchronization_vector: vec![],
                    microphone_volume_setters: horizon::MicrophoneVolumeSetters(
                        if matches!(self.writer, PredecessorWriter::Writer0301) {
                            vec![
                                horizon::ProgramName("fixture-mixer".into()),
                                horizon::ProgramName("fixture-panel".into()),
                            ]
                        } else {
                            vec![]
                        },
                    ),
                    local_mounts: horizon::LocalMounts(vec![]),
                });
        }
        if matches!(
            self.writer,
            PredecessorWriter::Writer02912 | PredecessorWriter::Writer0301
        ) {
            definition.horizon_configuration.home_root_option =
                Some(horizon::HomeRoot("/fixture/homes".into()));
        }
        let node = &mut definition.cluster_definition.cluster_nodes.0[0];
        if matches!(self.writer, PredecessorWriter::Writer0283(_)) {
            let mut generic = node.clone();
            generic.node_name = horizon::NodeName("fixture-generic".into());
            generic.capabilities.0 = vec![horizon::NodeCapability::MediaCenter(
                horizon::MediaCenter::Resident,
            )];
            definition
                .horizon_configuration
                .generic_nodes
                .0
                .push(generic);
            node.capabilities.0 = vec![horizon::NodeCapability::MediaCenter(
                horizon::MediaCenter::Auxiliary,
            )];
        } else if !matches!(
            self.writer,
            PredecessorWriter::Writer02912 | PredecessorWriter::Writer0301
        ) {
            node.capabilities.0 = vec![horizon::NodeCapability::MediaCenter(
                horizon::MediaCenter::Resident,
            )];
        }
        node.first_magnitude = horizon::Magnitude::Min;
        node.second_magnitude = horizon::Magnitude::Large;
        let horizon::MachineDefinition::Metal(machine) = &mut node.machine_definition else {
            panic!("configured fixture is metal");
        };
        machine.hardware.first_integer_option = Some(16);
        machine.hardware.second_integer_option = Some(32);
        NexusConfigurationState {
            desired_configuration: NexusConfiguration {
                ordinary_socket_path: signal::OrdinarySocketPath(
                    "/fixture/ordinary-fixture.sock".into(),
                ),
                ordinary_socket_mode: signal::OrdinarySocketMode(0o664),
                owner_socket_path: signal::OwnerSocketPath("/fixture/owner-fixture.sock".into()),
                owner_socket_mode: signal::OwnerSocketMode(0o640),
                state_directory_path: signal::StateDirectoryPath("/fixture/state-fixture".into()),
                daemon_host: signal::DaemonHost("fixture-daemon".into()),
                test_defaults_choice: signal::TestDefaultsChoice::TestDefaults(
                    signal::TestDefaults {
                        cluster_name: signal::ClusterName("alpha".into()),
                        node_name: signal::NodeName("node-1".into()),
                        test_mode: signal::TestMode::Hermetic,
                        flake_reference: signal::FlakeReference(
                            "github:fixture/configuration".into(),
                        ),
                        nix_system: signal::NixSystem("x86_64-linux".into()),
                        deployment_output_selector: signal::DeploymentOutputSelector {
                            flake_attribute: signal::FlakeAttribute(
                                "checks.configured-default".into(),
                            ),
                        },
                        horizon_definition_option: Some(definition),
                    },
                ),
            },
            meta_configure_occurred: true,
        }
    }

    fn expected_job(&self) -> DeployJob {
        let reference = memory::FlakeReference::from(format!("{FLAKE}?rev={REVISION}"));
        let transport = memory::DeploymentTransport {
            nix_store_uri: memory::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
            ssh_destination: memory::SshDestination::from("fixture-login@fixture-activate.invalid"),
        };
        let selector =
            memory::DeploymentOutputSelector::new(memory::FlakeAttribute::from(SELECTOR));
        DeployJob {
            deployment_identifier: memory::DeploymentIdentifier::new(1),
            generation_identifier: memory::GenerationIdentifier::new(41),
            cluster_name: memory::ClusterName::from("alpha"),
            node_name: memory::NodeName::from("node-1"),
            deploy_job_phase: memory::DeployJobPhase::Submitted,
            optional_closure_path: Some(
                "/nix/store/00000000000000000000000000000000-fixture-system".into(),
            ),
            source_revision_policy: memory::SourceRevisionPolicy::RequireImmutable,
            flake_reference: reference.clone(),
            optional_flake_reference: Some(format!("{FLAKE}?rev={RESOLVED_REVISION}").into()),
            resolved_revision: Some(RESOLVED_REVISION.into()),
            deployment_transport: transport.clone(),
            deployment_input_mode: memory::DeploymentInputMode::Horizon,
            deployment_output_selector: selector.clone(),
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            optional_nix_builder_spec: None,
            boot_once_unit: Some("fixture-boot-once.service".into()),
            optional_generation_slot: None,
            persisted_flake_input_override_vector: Vec::new(),
            deploy_resume_stage: memory::DeployResumeStage::ResolveFlakeAuth,
            optional_phase_receipt: None,
            optional_deploy_submission: Some(memory::DeploySubmission::Host(
                memory::HostDeployment {
                    cluster_name: memory::ClusterName::from("alpha"),
                    node_name: memory::NodeName::from("node-1"),
                    host_composition: memory::HostComposition::BaseHost,
                    proposal_source: memory::ProposalSource::from(
                        "/fixture/horizon-definition.datom",
                    ),
                    secrets_input: memory::SecretsInput::NoSecrets,
                    flake_reference: reference,
                    deployment_transport: transport,
                    deployment_input_mode: memory::DeploymentInputMode::Horizon,
                    horizon_input: Some(memory::DeploymentHorizon::Interpreted(
                        memory::ProjectedHorizon {
                            json: self.projection.into(),
                            architecture: "x86_64".into(),
                        },
                    )),
                    deployment_output_selector: selector,
                    activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
                    host_deploy_action: memory::HostDeployAction::Realize,
                    source_revision_policy: memory::SourceRevisionPolicy::RequireImmutable,
                    optional_nix_builder_spec: None,
                    extra_substituter_vector: Vec::new(),
                },
            )),
        }
    }
}

struct Rehearsal {
    directory: tempfile::TempDir,
    source: PathBuf,
}

impl Rehearsal {
    fn new(writer: &ColdWriter) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("lojix.matrix");
        fs::write(&source, writer.archive).unwrap();
        Self { directory, source }
    }

    fn open(&self, writer: PredecessorWriter) -> Result<Store> {
        Store::open_with_startup(
            &self.source,
            NexusConfiguration::built_in(),
            &Self::startup(writer),
        )
    }

    fn startup(writer: PredecessorWriter) -> StoreStartup {
        StoreStartup {
            predecessor_writer_option: Some(writer),
            startup_target_tools: StartupTargetTools {
                startup_systemd_run_path: StartupSystemdRunPath(SYSTEMD_RUN.into()),
                startup_bash_path: StartupBashPath(BASH.into()),
            },
        }
    }

    fn verify_row_boundaries(&self, writer: &ColdWriter, wrong_writer: PredecessorWriter) {
        let InterpretationOutcome::InterpretationRequired(report) =
            HorizonArchiveUpgrade.inspect_cases(&self.source).unwrap()
        else {
            panic!("unknown archives need positive writer identification")
        };
        assert_eq!(report.interpretation_case_vector.len(), 2);
        let Error::InterpretationRequired(required) = Store::open(&self.source).unwrap_err() else {
            panic!("a missing writer declaration must not carry ambiguous families")
        };
        assert_eq!(required.0, report.interpretation_case_vector);
        let refused = self.open(wrong_writer);
        assert!(
            matches!(refused, Err(Error::StoreMaintenance(ref message))
            if message.contains("does not match the registered family")),
            "{refused:?}"
        );
        assert_eq!(fs::read(&self.source).unwrap(), writer.archive);

        StoreTrial::for_open(&self.source)
            .unwrap()
            .unwrap()
            .on_copy(
                NexusConfiguration::built_in(),
                Some(&Self::startup(writer.writer.clone())),
                |store| {
                    assert_eq!(store.deploy_jobs()?, vec![writer.expected_job()]);
                    assert_eq!(
                        store.nexus_configuration_state()?,
                        writer.expected_configuration(self.directory.path())
                    );
                    let tools = store.target_tools()?;
                    assert_eq!(tools.systemd_run_path_option.unwrap().0, SYSTEMD_RUN);
                    assert_eq!(tools.bash_path_option.unwrap().0, BASH);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(fs::read(&self.source).unwrap(), writer.archive);
    }

    async fn verify_continuation(&self, writer: &ColdWriter) {
        let prior_correlation = raw(&self.source, memory::DeploymentRecord::TABLE, "1");
        let store = self.open(writer.writer.clone()).unwrap();
        let tools = store.target_tools().unwrap();
        assert_eq!(tools.systemd_run_path_option.unwrap().0, SYSTEMD_RUN);
        assert_eq!(tools.bash_path_option.unwrap().0, BASH);
        let before = store.commit_sequence().unwrap();
        let configuration = store.nexus_configuration_state().unwrap();
        assert_eq!(
            configuration,
            writer.expected_configuration(self.directory.path())
        );
        assert!(matches!(
            store.ordinary_configure(configuration.desired_configuration.clone()),
            Err(Error::OrdinaryConfigureClosed)
        ));
        let job = writer.expected_job();
        assert_eq!(store.deploy_jobs().unwrap(), vec![job.clone()]);
        let correlation = store
            .records::<memory::DeploymentRecord>()
            .unwrap()
            .remove(0);
        assert_eq!(correlation.generation_identifier, job.generation_identifier);
        let marker = correlation
            .optional_admission_marker
            .clone()
            .unwrap()
            .into_payload();
        assert_eq!(
            (
                *marker.commit_sequence.payload(),
                *marker.state_digest.payload()
            ),
            (writer.admission, writer.admission)
        );
        drop(store);
        assert_eq!(
            raw(&self.source, memory::DeploymentRecord::TABLE, "1"),
            prior_correlation
        );
        assert_eq!(
            HorizonArchiveUpgrade.inspect_cases(&self.source).unwrap(),
            InterpretationOutcome::NoInterpretationRequired
        );

        // A unit may still declare the same writer on restart until its
        // cutover data is retired; tool reassertion is also idempotent.
        let store = self.open(writer.writer.clone()).unwrap();
        assert_eq!(store.commit_sequence().unwrap(), before);
        drop(store);
        let store = Arc::new(Store::open(&self.source).unwrap());
        assert_eq!(store.commit_sequence().unwrap(), before);
        assert_eq!(store.nexus_configuration_state().unwrap(), configuration);
        assert_eq!(store.deploy_jobs().unwrap(), vec![job.clone()]);

        let bin = self.directory.path().join("bin");
        let effects = self.directory.path().join("effects");
        let output = self.directory.path().join("generated");
        fs::create_dir(&bin).unwrap();
        let nix = bin.join("nix");
        let shell = std::env::var("SHELL")
            .ok()
            .filter(|path| Path::new(path).is_file())
            .unwrap_or_else(|| "/bin/sh".into());
        fs::write(&nix, format!(
            "#!{shell}\nprintf '%s\\n' \"$*\" >> '{}'\ncase \"$1 $2\" in\n  'flake metadata') printf '%s\\n' '{{\"locked\":{{\"rev\":\"{REVISION}\"}}}}' ;;\n  'hash path') printf '%s\\n' 'sha256-fixture=' ;;\n  eval\\ *) exit 41 ;;\n  *) exit 99 ;;\nesac\n",
            effects.display(),
        )).unwrap();
        fs::set_permissions(&nix, fs::Permissions::from_mode(0o755)).unwrap();
        let mut runtime = SchemaRuntime::with_store_and_configuration(
            store.clone(),
            Arc::new(RuntimeConfiguration::test_with_effect_program_directory(
                output.clone(),
                bin,
            )),
        );
        assert!(runtime.resume_deploy_job(job).unwrap());
        let _ = runtime.drive_submitted_deploy().await;
        let horizon_path = output.join("alpha/node-1/base-host/horizon/horizon.json");
        assert_eq!(fs::read_to_string(horizon_path).unwrap(), writer.projection);
        let effect_log = fs::read_to_string(effects).unwrap();
        assert_eq!(effect_log.lines().count(), 6);
        assert_eq!(
            effect_log
                .lines()
                .filter(|line| line.starts_with("hash path "))
                .count(),
            4
        );
        assert!(
            effect_log.lines().last().unwrap().ends_with(&format!(
                "{FLAKE}?rev={RESOLVED_REVISION}#{SELECTOR}.drvPath"
            )),
            "{effect_log}"
        );
        let record = store
            .records::<memory::DeploymentRecord>()
            .unwrap()
            .remove(0);
        assert_eq!(
            record.deployment_request_identity,
            correlation.deployment_request_identity
        );
        assert_eq!(
            record.optional_admission_marker,
            correlation.optional_admission_marker
        );
        let Some(memory::DeploymentTerminal::Failed(failure)) = record.optional_deployment_terminal
        else {
            panic!("the controlled eval stop must be the only terminal")
        };
        assert_eq!(
            failure.deployment_failure_stage,
            memory::DeploymentFailureStage::Eval
        );
        assert!(!store.event_log_in_range(0, u64::MAX).unwrap().is_empty());
        assert!(store.deploy_jobs().unwrap().is_empty());
        assert_eq!(store.nexus_configuration_state().unwrap(), configuration);
    }
}

fn raw(source: &Path, table: &str, key: &str) -> Vec<u8> {
    let database = ColdStoreInspection::open(source).unwrap();
    let read = database.begin_read().unwrap();
    read.open_table(TableDefinition::<String, &[u8]>::new(table))
        .unwrap()
        .get(key.to_owned())
        .unwrap()
        .unwrap()
        .value()
        .to_vec()
}

#[tokio::test]
async fn the_running_writer_upgrades_on_open_and_preserves_the_whole_records() {
    let trial = Rehearsal::new(&RUNNING);
    trial.verify_row_boundaries(&RUNNING, TRANSPORT.writer.clone());
    trial.verify_continuation(&RUNNING).await;
}

#[tokio::test]
async fn the_transport_writer_upgrades_on_open_and_maps_at_boot_and_by_hand() {
    let trial = Rehearsal::new(&TRANSPORT);
    trial.verify_row_boundaries(&TRANSPORT, RUNNING.writer.clone());
    trial.verify_continuation(&TRANSPORT).await;
}

#[tokio::test]
async fn the_declared_02623_writer_carries_actual_archives_without_granting_microphone_access() {
    let trial = Rehearsal::new(&SERVING);
    trial.verify_row_boundaries(&SERVING, PredecessorWriter::Writer02912);
    trial.verify_continuation(&SERVING).await;
}

#[tokio::test]
async fn published_main29_carries_the_complete_job_and_user_configuration() {
    let trial = Rehearsal::new(&MAIN29);
    trial.verify_row_boundaries(&MAIN29, PredecessorWriter::Writer02623);
    trial.verify_continuation(&MAIN29).await;
}

#[tokio::test]
async fn published_main30_preserves_the_catalog_root_and_ordered_microphone_setters() {
    let trial = Rehearsal::new(&MAIN30);
    trial.verify_row_boundaries(&MAIN30, PredecessorWriter::Writer02912);
    trial.verify_continuation(&MAIN30).await;
}

enum ActiveJob {
    Keep,
    Retract,
}

fn retain_running_job(trial: &Rehearsal, running: &Rehearsal, active: ActiveJob) {
    let original = raw(&running.source, DeployJob::TABLE, "1");
    let mut database = MatrixDatabase::open_lojix(&trial.source).unwrap();
    let evidence = UncarriedArchive::register(&mut database, &trial.source).unwrap();
    let mut commit = database.begin_atomic_commit().assert(
        evidence,
        UncarriedArchive {
            case: InterpretationCase {
                embedded_family: EmbeddedFamily::DeployJob,
                stored_key: StoredKey("1".into()),
                interpretation_reason: InterpretationReason::UnidentifiedWriter,
            },
            archive: original,
        },
    );
    if matches!(active, ActiveJob::Retract) {
        let jobs = TableReference::<crate::quarantine::UnreadRow>::new(
            matrix_engine::TableName::new(DeployJob::TABLE),
        );
        commit = commit.retract(jobs, RecordKey::new("1"));
    }
    database.commit_atomic(commit).unwrap();
}

#[test]
fn the_same_open_carries_retained_02620_jobs_and_resumes_an_interrupted_upgrade() {
    let running = Rehearsal::new(&RUNNING);
    let trial = Rehearsal::new(&TRANSPORT);
    retain_running_job(&trial, &running, ActiveJob::Retract);
    let before = fs::read(&trial.source).unwrap();
    assert!(matches!(
        trial.open(TRANSPORT.writer.clone()),
        Err(Error::InterpretationRequired(_))
    ));
    assert_eq!(fs::read(&trial.source).unwrap(), before);

    // Stop immediately after the first family commit, before moving any job.
    let mut database = MatrixDatabase::open_lojix(&trial.source).unwrap();
    EmbeddedFamily::NexusConfiguration
        .transition(&mut database)
        .unwrap();
    drop(database);
    let store = trial
        .open(PredecessorWriter::Writer0283(
            RetainedJobSource::Writer02620,
        ))
        .unwrap();
    assert_eq!(store.deploy_jobs().unwrap(), vec![RUNNING.expected_job()]);
    assert_eq!(
        store.nexus_configuration_state().unwrap(),
        TRANSPORT.expected_configuration(trial.directory.path())
    );
    assert!(store.records::<UncarriedArchive>().unwrap().is_empty());
    drop(store);
    assert_eq!(
        Store::open(&trial.source).unwrap().deploy_jobs().unwrap(),
        vec![RUNNING.expected_job()]
    );
}

#[test]
fn occupied_retained_key_refuses_before_changing_any_bytes() {
    let running = Rehearsal::new(&RUNNING);
    let trial = Rehearsal::new(&TRANSPORT);
    retain_running_job(&trial, &running, ActiveJob::Keep);
    let before = fs::read(&trial.source).unwrap();
    let refused = trial.open(PredecessorWriter::Writer0283(
        RetainedJobSource::Writer02620,
    ));
    assert!(
        matches!(refused, Err(Error::StoreMaintenance(ref detail))
        if detail.contains("a live job already occupies")),
        "{refused:?}"
    );
    assert_eq!(fs::read(&trial.source).unwrap(), before);
}

#[test]
fn retained_restoration_asserts_and_retracts_in_one_matrix_commit() {
    let running = Rehearsal::new(&RUNNING);
    let trial = Rehearsal::new(&TRANSPORT);
    retain_running_job(&trial, &running, ActiveJob::Retract);
    let mut database = MatrixDatabase::open_lojix(&trial.source).unwrap();
    EmbeddedFamily::NexusConfiguration
        .transition(&mut database)
        .unwrap();
    EmbeddedFamily::DeployJob.transition(&mut database).unwrap();
    let before = database.current_commit_sequence().unwrap().value();
    HorizonArchiveUpgrade
        .upgrade(
            &mut database,
            &trial.source,
            Some(&PredecessorWriter::Writer0283(
                RetainedJobSource::Writer02620,
            )),
        )
        .unwrap();
    assert_eq!(
        database.current_commit_sequence().unwrap().value(),
        before + 1
    );
    drop(database);
    let store = Store::open(&trial.source).unwrap();
    assert_eq!(store.deploy_jobs().unwrap(), vec![RUNNING.expected_job()]);
    assert!(store.records::<UncarriedArchive>().unwrap().is_empty());
}

#[test]
fn a_family_interrupted_after_writing_rows_keeps_its_predecessor_rows_and_identity() {
    let trial = Rehearsal::new(&RUNNING);
    let initial_job = raw(&trial.source, DeployJob::TABLE, "1");
    let family = EmbeddedFamily::DeployJob;
    let mut database = MatrixDatabase::open_lojix(&trial.source).unwrap();
    EmbeddedFamily::NexusConfiguration
        .transition(&mut database)
        .unwrap();
    let before = database.current_commit_sequence().unwrap();
    database.interrupt_upgrade_at(matrix_engine::UpgradeFault::AfterRowsWritten);
    let failure =
        HorizonArchiveUpgrade.upgrade(&mut database, &trial.source, Some(&RUNNING.writer));
    assert!(
        matches!(failure, Err(Error::HorizonFamilyUpgrade(ref fault))
            if fault.phase() == matrix_engine::StoragePhase::Commit && fault.is_unchanged()),
        "{failure:?}"
    );
    assert_eq!(database.current_commit_sequence().unwrap(), before);
    drop(database);
    assert_eq!(raw(&trial.source, DeployJob::TABLE, "1"), initial_job);
    {
        let snapshot = ColdStoreInspection::open(&trial.source).unwrap();
        let registration = snapshot
            .begin_read()
            .unwrap()
            .registration(family.table())
            .unwrap()
            .unwrap();
        assert_eq!(registration.identity().schema_hash(), Job026::schema_hash());
    }
    let store = trial.open(RUNNING.writer.clone()).unwrap();
    assert_eq!(store.deploy_jobs().unwrap(), vec![RUNNING.expected_job()]);
}

#[test]
fn a_carried_job_must_match_its_stored_key() {
    let trial = Rehearsal::new(&RUNNING);
    let archive = raw(&trial.source, DeployJob::TABLE, "1");
    let forged = "44";
    {
        let database = redb::Database::open(&trial.source).unwrap();
        let write = database.begin_write().unwrap();
        {
            let mut jobs = write
                .open_table(TableDefinition::<String, &[u8]>::new(DeployJob::TABLE))
                .unwrap();
            jobs.remove("1".to_owned()).unwrap();
            jobs.insert(forged.to_owned(), archive.as_slice()).unwrap();
        }
        write.commit().unwrap();
    }
    let before = fs::read(&trial.source).unwrap();
    let refused = trial.open(RUNNING.writer.clone());
    assert!(
        matches!(refused, Err(Error::StoreMaintenance(ref detail))
            if detail == &format!("carried record does not match its stored key: deploy-job/{forged}")),
        "{refused:?}"
    );
    assert_eq!(fs::read(&trial.source).unwrap(), before);
}

#[test]
fn a_retained_archive_must_match_its_stored_key() {
    let running = Rehearsal::new(&RUNNING);
    let trial = Rehearsal::new(&TRANSPORT);
    retain_running_job(&trial, &running, ActiveJob::Retract);
    let key = "deploy-job/1";
    let archive = raw(&trial.source, UncarriedArchive::TABLE, key);
    let forged = "deploy-job/44";
    {
        let database = redb::Database::open(&trial.source).unwrap();
        let write = database.begin_write().unwrap();
        {
            let mut rows = write
                .open_table(TableDefinition::<String, &[u8]>::new(
                    UncarriedArchive::TABLE,
                ))
                .unwrap();
            rows.remove(key.to_owned()).unwrap();
            rows.insert(forged.to_owned(), archive.as_slice()).unwrap();
        }
        write.commit().unwrap();
    }
    let before = fs::read(&trial.source).unwrap();
    let refused = trial.open(PredecessorWriter::Writer0283(
        RetainedJobSource::Writer02620,
    ));
    assert!(
        matches!(refused, Err(Error::StoreMaintenance(ref detail))
            if detail == &format!("retained archive does not match its stored key: {forged}")),
        "{refused:?}"
    );
    assert_eq!(fs::read(&trial.source).unwrap(), before);
}

#[test]
fn unknown_family_is_refused_without_changing_the_source() {
    let trial = Rehearsal::new(&RUNNING);
    let family = EmbeddedFamily::DeployJob;
    let current = family.current_identity();
    let unknown = matrix_engine::TableRegistration::new(FamilyIdentity::new(
        current.family().clone(),
        SchemaHash::new([99; 32]),
        matrix_engine::TableName::new(family.table()),
    ));
    {
        let database = redb::Database::open(&trial.source).unwrap();
        let write = database.begin_write().unwrap();
        {
            let mut catalog = write.open_table(CATALOG).unwrap();
            let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&unknown).unwrap();
            catalog.insert(family.table(), archive.as_slice()).unwrap();
        }
        write.commit().unwrap();
    }
    let before = fs::read(&trial.source).unwrap();
    let refused = trial.open(RUNNING.writer.clone());
    assert!(
        matches!(refused, Err(Error::Database(matrix_engine::Error::FamilyIdentityMismatch { ref table, .. }))
            if table == family.table()),
        "{refused:?}"
    );
    assert_eq!(
        HorizonArchiveUpgrade.inspect_cases(&trial.source).unwrap(),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::UnsupportedFamily)
    );
    assert_eq!(fs::read(&trial.source).unwrap(), before);
}

#[test]
fn horizon_inventory_repairs_the_private_copy_of_an_unclean_writer() {
    use std::process::Command;

    const FIXTURE: &str = "LOJIX_TEST_UNCLEAN_HORIZON_STORE";
    if let Some(path) = std::env::var_os(FIXTURE) {
        let database = redb::Database::open(path).unwrap();
        let write = database.begin_write().unwrap();
        write
            .open_table(TableDefinition::<&str, u64>::new("unclean-writer-witness"))
            .unwrap();
        write.commit().unwrap();
        // Exit without closing redb. Its recovery flag is still set.
        std::process::exit(0);
    }

    let trial = Rehearsal::new(&RUNNING);
    let expected = HorizonArchiveUpgrade.inspect_cases(&trial.source).unwrap();
    assert!(matches!(
        expected,
        InterpretationOutcome::InterpretationRequired(_)
    ));
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "horizon_upgrade::tests::horizon_inventory_repairs_the_private_copy_of_an_unclean_writer"])
        .env(FIXTURE, &trial.source)
        .output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let before = fs::read(&trial.source).unwrap();
    assert!(matches!(
        ColdStoreInspection::open(&trial.source),
        Err(redb::DatabaseError::RepairAborted)
    ));
    assert_eq!(
        HorizonArchiveUpgrade.inspect_cases(&trial.source).unwrap(),
        expected
    );
    assert_eq!(fs::read(&trial.source).unwrap(), before);
}

#[test]
fn a_malformed_archive_refuses_before_the_other_family_advances() {
    let trial = Rehearsal::new(&RUNNING);
    {
        let database = redb::Database::open(&trial.source).unwrap();
        let write = database.begin_write().unwrap();
        {
            let mut jobs = write
                .open_table(TableDefinition::<String, &[u8]>::new(DeployJob::TABLE))
                .unwrap();
            jobs.insert("1".to_owned(), &b"not the archive"[..])
                .unwrap();
        }
        write.commit().unwrap();
    }
    let before = fs::read(&trial.source).unwrap();
    let refused = trial.open(RUNNING.writer.clone());
    assert!(
        matches!(refused, Err(Error::StoreMaintenance(ref detail))
        if detail.contains("cannot carry deploy-job/1")),
        "{refused:?}"
    );
    assert_eq!(fs::read(&trial.source).unwrap(), before);
}

#[test]
fn fresh_admission_keeps_the_current_media_session_and_refuses_frozen_input() {
    use crate::schema_runtime::DeploySubmissionOutcome;
    use horizon_lib::Projecting as _;

    let trial = Rehearsal::new(&RUNNING);
    let carried = trial.open(RUNNING.writer.clone()).unwrap();
    let job = carried.deploy_jobs().unwrap().remove(0);
    let Some(memory::DeploySubmission::Host(mut host)) = job.optional_deploy_submission else {
        panic!("the predecessor fixture carries one host")
    };
    let current = trial.directory.path().join("fresh.matrix");
    let store = Arc::new(Store::open(&current).unwrap());
    let mut runtime = SchemaRuntime::with_store(store.clone());
    assert!(!matches!(
        runtime.submit_deploy(memory::DeploySubmission::Host(host.clone())),
        DeploySubmissionOutcome::Accepted(_)
    ));
    assert!(store.deploy_jobs().unwrap().is_empty());

    let proposal = trial.directory.path().join("horizon-definition.datom");
    lojix_fixtures::write_single_node(&proposal);
    let mut definition = lojix_fixtures::read_horizon(&proposal);
    definition.cluster_definition.cluster_nodes.0[0]
        .capabilities
        .0
        .push(horizon_lib::NodeCapability::MediaCenter(
            horizon_lib::MediaCenter::Auxiliary,
        ));
    definition
        .horizon_configuration
        .media_center_configuration_option = Some(horizon_lib::MediaCenterConfiguration {
        user_name: horizon_lib::UserName("media-center".into()),
        resident_terminal: horizon_lib::ResidentTerminal(1),
        auxiliary_terminal: horizon_lib::AuxiliaryTerminal(8),
        media_directory: horizon_lib::MediaDirectory(horizon_lib::HomePath("Media".into())),
    });
    definition.horizon_configuration.home_root_option = Some(horizon_lib::HomeRoot("/home".into()));
    let view = serde_json::to_value(definition.project("node-1").unwrap()).unwrap();
    assert_eq!(view["node"]["mediaCenter"]["startup"], "Auxiliary");
    assert_eq!(view["node"]["mediaCenter"]["userName"], "media-center");
    assert_eq!(view["node"]["mediaCenter"]["terminal"], 8);
    assert_eq!(
        view["node"]["mediaCenter"]["mediaDirectory"],
        "/home/media-center/Media"
    );
    host.proposal_source = memory::ProposalSource::from(proposal.to_str().unwrap());
    host.horizon_input = Some(memory::DeploymentHorizon::Definition(definition.clone()));
    assert!(matches!(
        runtime.submit_deploy(memory::DeploySubmission::Host(host)),
        DeploySubmissionOutcome::Accepted(_)
    ));
    let stored = store.deploy_jobs().unwrap().remove(0);
    let Some(memory::DeploySubmission::Host(submitted)) = stored.optional_deploy_submission else {
        panic!("fresh submission must be a host")
    };
    assert_eq!(
        submitted.horizon_input,
        Some(memory::DeploymentHorizon::Definition(definition))
    );
}
