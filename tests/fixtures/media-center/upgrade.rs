use super::*;
use crate::{
    DeploymentLedger as _, DurableStore as _, Error, EventHistory as _, NexusPersistable as _,
    Payload as _, Store, TargetToolStoring as _,
    ingress::{
        CarriedTargetToolSelection, CarryBashPath, CarrySystemdRunPath, DestinationPath,
        InterpretHorizon, OriginalArchive, RowInterpretation, RowResolution, StorePath,
    },
    runtime_model as memory,
    schema_runtime::{
        DaemonRuntime as _, DeployDriving as _, RuntimeConfiguration, RuntimeCore as _,
        SchemaRuntime,
    },
};
use redb::ReadableDatabase as _;
use std::{
    fs,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::Arc,
};

const REVISION: &str = "b432377d5ce462fca5c00cef390536ed9b4a84e8";
const FLAKE: &str = "github:fixture/flake";
const SELECTOR: &str = "checks.fixture-a";
const SYSTEMD_RUN: &str = "/fixture/tool selection/systemd-run";
const BASH: &str = "/fixture/tool selection/bash";

struct ColdWriter {
    archive: &'static [u8],
    projection: &'static str,
    resolution: RowResolution,
    admission: u64,
}

const RUNNING: ColdWriter = ColdWriter {
    archive: include_bytes!("02620.matrix"),
    projection: include_str!("02620.json"),
    resolution: RowResolution::IdentifiedWriter02620,
    admission: 4,
};
const TRANSPORT: ColdWriter = ColdWriter {
    archive: include_bytes!("0283.matrix"),
    projection: include_str!("0283.json"),
    resolution: RowResolution::IdentifiedWriter0283,
    admission: 5,
};

struct Rehearsal {
    directory: tempfile::TempDir,
    source: PathBuf,
    destination: PathBuf,
    decisions: Vec<RowInterpretation>,
}

impl Rehearsal {
    fn new(writer: &ColdWriter) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("prior.matrix");
        fs::write(&source, writer.archive).unwrap();
        let decisions = [
            (EmbeddedFamily::DeployJob, memory::DeployJob::TABLE, "1"),
            (
                EmbeddedFamily::NexusConfiguration,
                NexusConfigurationRecord::TABLE,
                "desired",
            ),
        ]
        .into_iter()
        .map(|(embedded_family, table, key)| {
            let path = directory.path().join(format!("{table}.rkyv"));
            fs::write(&path, raw(&source, table, key)).unwrap();
            RowInterpretation {
                embedded_family,
                stored_key: StoredKey(key.into()),
                original_archive: OriginalArchive(path.to_str().unwrap().into()),
                row_resolution: writer.resolution.clone(),
            }
        })
        .collect();
        let destination = directory.path().join("carried.matrix");
        Self {
            directory,
            source,
            destination,
            decisions,
        }
    }

    fn apply(&self, decisions: Vec<RowInterpretation>) -> Result<InterpretationOutcome> {
        InterpretHorizon {
            store_path: StorePath(self.source.to_str().unwrap().into()),
            destination_path: DestinationPath(self.destination.to_str().unwrap().into()),
            carried_target_tool_selection: CarriedTargetToolSelection {
                carry_systemd_run_path: CarrySystemdRunPath(SYSTEMD_RUN.into()),
                carry_bash_path: CarryBashPath(BASH.into()),
            },
            row_interpretation_vector: decisions,
        }
        .apply()
    }

    fn verify_row_boundaries(&self, writer: &ColdWriter) {
        let InterpretationOutcome::InterpretationRequired(report) =
            HorizonArchiveUpgrade.inspect_cases(&self.source).unwrap()
        else {
            panic!("unknown archives need positive identification")
        };
        assert_eq!(report.interpretation_case_vector.len(), 2);
        let Error::InterpretationRequired(required) = Store::open(&self.source).unwrap_err() else {
            panic!("startup must not carry old families")
        };
        assert_eq!(required.0, report.interpretation_case_vector);
        assert_eq!(fs::read(&self.source).unwrap(), writer.archive);

        for decision in self.decisions.clone() {
            assert!(matches!(
                self.apply(vec![decision]),
                Err(Error::InterpretationRequired(_))
            ));
            assert!(!self.destination.exists());
        }

        let mut wrong_writer = self.decisions.clone();
        wrong_writer[0].row_resolution =
            if writer.resolution == RowResolution::IdentifiedWriter02620 {
                RowResolution::IdentifiedWriter0283
            } else {
                RowResolution::IdentifiedWriter02620
            };
        let refused = self.apply(wrong_writer);
        assert!(
            matches!(
                refused,
                Err(Error::RowDecision(RowDecisionFailure::WriterMismatch(_)))
            ),
            "{refused:?}"
        );
        assert!(!self.destination.exists());

        let mut wrong_bytes = self.decisions.clone();
        wrong_bytes[0].original_archive = wrong_bytes[1].original_archive.clone();
        assert!(matches!(
            self.apply(wrong_bytes),
            Err(Error::RowDecision(RowDecisionFailure::OriginalMismatch(_)))
        ));
        assert!(!self.destination.exists());

        assert_eq!(
            self.apply(self.decisions.clone()).unwrap(),
            InterpretationOutcome::NoInterpretationRequired
        );
        assert_eq!(
            HorizonArchiveUpgrade
                .inspect_cases(&self.destination)
                .unwrap(),
            InterpretationOutcome::NoInterpretationRequired
        );
        assert_eq!(fs::read(&self.source).unwrap(), writer.archive);
        assert_eq!(
            raw(&self.source, memory::DeploymentRecord::TABLE, "1"),
            raw(&self.destination, memory::DeploymentRecord::TABLE, "1"),
        );
    }

    async fn verify_continuation(&self, writer: &ColdWriter) {
        let store = Store::open(&self.destination).unwrap();
        let tools = store.target_tools().unwrap();
        assert_eq!(tools.systemd_run_path_option.unwrap().0, SYSTEMD_RUN);
        assert_eq!(tools.bash_path_option.unwrap().0, BASH);
        let before = store.commit_sequence().unwrap();
        let configuration = store.nexus_configuration_state().unwrap();
        assert!(configuration.meta_configure_occurred);
        assert_eq!(
            configuration.desired_configuration.daemon_host.0,
            "fixture-daemon"
        );
        let signal_lojix::TestDefaultsChoice::TestDefaults(defaults) =
            &configuration.desired_configuration.test_defaults_choice
        else {
            panic!("test defaults lost")
        };
        assert_eq!(
            defaults.deployment_output_selector.flake_attribute.0,
            SELECTOR
        );
        let definition = defaults
            .horizon_definition_option
            .as_ref()
            .expect("retained configured definition");
        assert!(definition.horizon_configuration.home_root_option.is_none());
        assert!(
            definition
                .horizon_configuration
                .media_center_configuration_option
                .is_none()
        );
        assert_eq!(definition.cluster_definition.cluster_name.0, "alpha");
        if writer.resolution == RowResolution::IdentifiedWriter0283 {
            let capability = &definition.cluster_definition.cluster_nodes.0[0]
                .capabilities
                .0[0];
            assert_eq!(
                *capability,
                horizon_lib::NodeCapability::MediaCenter(horizon_lib::MediaCenter::Auxiliary)
            );
        }
        assert!(matches!(
            store.ordinary_configure(configuration.desired_configuration.clone()),
            Err(Error::OrdinaryConfigureClosed)
        ));
        let job = store.deploy_jobs().unwrap().remove(0);
        assert_eq!(
            job.deploy_resume_stage,
            memory::DeployResumeStage::ResolveFlakeAuth
        );
        let Some(memory::DeploySubmission::Host(host)) = job.optional_deploy_submission.as_ref()
        else {
            panic!("original submission lost")
        };
        let Some(memory::DeploymentHorizon::Interpreted(projection)) = host.horizon_input.as_ref()
        else {
            panic!("cannot reinterpret an admitted proposal as a fresh definition")
        };
        assert_eq!(projection.json.payload(), writer.projection);
        assert_eq!(projection.architecture.payload(), "x86_64");
        let correlation = store
            .records::<memory::DeploymentRecord>()
            .unwrap()
            .remove(0);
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

        let store = Arc::new(Store::open(&self.destination).unwrap());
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
            effect_log
                .lines()
                .last()
                .unwrap()
                .ends_with(&format!("{FLAKE}?rev={REVISION}#{SELECTOR}.drvPath"))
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
    let database = redb::ReadOnlyDatabase::open(source).unwrap();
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
async fn the_exact_running_writer_continues_without_a_replacement_blob() {
    let trial = Rehearsal::new(&RUNNING);
    trial.verify_row_boundaries(&RUNNING);
    trial.verify_continuation(&RUNNING).await;
}

#[tokio::test]
async fn the_exact_transport_writer_keeps_its_own_old_projection_and_defaults() {
    let trial = Rehearsal::new(&TRANSPORT);
    trial.verify_row_boundaries(&TRANSPORT);
    trial.verify_continuation(&TRANSPORT).await;
}

#[test]
fn fresh_admission_keeps_the_current_media_session_and_refuses_frozen_input() {
    use crate::schema_runtime::DeploySubmissionOutcome;
    use horizon_lib::Projecting as _;

    let trial = Rehearsal::new(&RUNNING);
    assert_eq!(
        trial.apply(trial.decisions.clone()).unwrap(),
        InterpretationOutcome::NoInterpretationRequired
    );
    let carried = Store::open(&trial.destination).unwrap();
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
