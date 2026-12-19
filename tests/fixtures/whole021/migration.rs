use super::*;
use crate::runtime_model as m;
use crate::{DeploymentLedger as _, DurableStore as _, NexusPersistable as _, Store};
use matrix_engine::{
    EngineOpen, FamilyName, TableDescriptor, VersionedHistoryRetention, VersionedStoreName,
    VersioningPolicy,
};
use redb::{Database, ReadableDatabase as _};

#[cfg(feature = "tools")]
mod interpretation_receipts;

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/whole021")
            .join(format!("{name}.rkyv")),
    )
    .unwrap()
}

#[cfg(feature = "tools")]
fn expected_horizon() -> horizon_lib::HorizonDefinition {
    use horizon_lib::DatomDecoding as _;
    horizon_lib::HorizonDefinition::decode(include_str!("expected.datom")).unwrap()
}

// Independent oracle: values recorded by the released writer's capture,
// with the expected Horizon read from authored target-version data.
#[cfg(feature = "tools")]
fn expected_jobs(old: horizon_lib::HorizonDefinition) -> [(&'static str, m::DeployJob); 3] {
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
        horizon_input: Some(m::DeploymentHorizon::Definition(old.clone())),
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
        horizon_input: Some(m::DeploymentHorizon::Definition(old.clone())),
        deployment_output_selector: selector.clone(),
        activation_backend: m::ActivationBackend::HomeManagerNixProfileV1,
        user_environment_action: m::UserEnvironmentAction::Realize,
        source_revision_policy: m::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: subs,
    });
    [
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
    ]
    .map(|(id, name, submission, backend)| {
        (
            name,
            m::DeployJob {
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
            },
        )
    })
}

fn db(path: &Path) -> MatrixDatabase {
    MatrixDatabase::open(
        EngineOpen::new(path, crate::LOJIX_SCHEMA_VERSION).with_versioning(
            VersioningPolicy::new(VersionedStoreName::new("lojix"))
                .with_retention(VersionedHistoryRetention::new(4096)),
        ),
    )
    .unwrap()
}
fn write_predecessor(path: &Path, rows: &[(EmbeddedFamily, &str, &[u8])]) {
    let mut matrix = db(path);
    for family in [
        EmbeddedFamily::DeployJob,
        EmbeddedFamily::NexusConfiguration,
    ] {
        let id = family.reused_identity();
        matrix
            .register_table(TableDescriptor::<()>::new(
                TableName::new(family.table()),
                FamilyName::new(id.family().as_str()),
                id.schema_hash(),
            ))
            .unwrap();
    }
    drop(matrix);
    let database = Database::open(path).unwrap();
    let tx = database.begin_write().unwrap();
    for (family, key, bytes) in rows {
        tx.open_table(TableDefinition::<String, &[u8]>::new(family.table()))
            .unwrap()
            .insert((*key).to_string(), *bytes)
            .unwrap();
    }
    tx.commit().unwrap();
}
fn claims<'a>(rows: &'a [(EmbeddedFamily, &'a str, &'a [u8])]) -> Vec<IdentifiedWriter021Row<'a>> {
    rows.iter()
        .map(|(family, key, archive)| IdentifiedWriter021Row {
            family: family.clone(),
            stored_key: key,
            archive,
        })
        .collect()
}
fn raw(path: &Path, table: &str, key: &str) -> Option<Vec<u8>> {
    let db = redb::ReadOnlyDatabase::open(path).unwrap();
    let tx = db.begin_read().unwrap();
    tx.open_table(TableDefinition::<String, &[u8]>::new(table))
        .ok()?
        .get(key.to_owned())
        .unwrap()
        .map(|value| value.value().to_vec())
}
fn case(
    embedded_family: EmbeddedFamily,
    key: &str,
    interpretation_reason: InterpretationReason,
) -> InterpretationCase {
    InterpretationCase {
        embedded_family,
        stored_key: StoredKey(key.into()),
        interpretation_reason,
    }
}

#[cfg(feature = "tools")]
#[test]
fn six_released_archives_carry_every_job_field_and_configuration_authority() {
    use signal_lojix as s;
    let horizon = expected_horizon();
    let expected = expected_jobs(horizon.clone());
    let jobs = expected.each_ref().map(|(name, _)| fixture(name));
    for (name, defaults) in [
        ("configuration-no-defaults", None),
        ("configuration-defaults-no-horizon", Some(None)),
        (
            "configuration-defaults-horizon",
            Some(Some(horizon.clone())),
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(crate::STORE_FILE_NAME);
        let configuration = fixture(name);
        let rows = [
            (EmbeddedFamily::DeployJob, "701", jobs[0].as_slice()),
            (EmbeddedFamily::DeployJob, "702", jobs[1].as_slice()),
            (EmbeddedFamily::DeployJob, "703", jobs[2].as_slice()),
            (
                EmbeddedFamily::NexusConfiguration,
                "desired",
                configuration.as_slice(),
            ),
        ];
        write_predecessor(&path, &rows);
        let mut database = db(&path);
        let identified = claims(&rows);
        assert!(
            HorizonArchiveUpgrade {
                identified: &identified
            }
            .upgrade(&mut database, &path)
            .unwrap()
            .is_empty()
        );
        drop(database);
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.deploy_jobs().unwrap(),
            expected.each_ref().map(|(_, job)| job.clone())
        );
        let state = store.nexus_configuration_state().unwrap();
        assert!(state.meta_configure_occurred);
        assert_eq!(
            state.desired_configuration,
            s::LojixNexusConfiguration {
                ordinary_socket_path: s::OrdinarySocketPath(
                    "/fixture/sockets/ordinary.sock".into()
                ),
                ordinary_socket_mode: s::OrdinarySocketMode(0o640),
                owner_socket_path: s::OwnerSocketPath("/fixture/sockets/owner.sock".into()),
                owner_socket_mode: s::OwnerSocketMode(0o600),
                state_directory_path: s::StateDirectoryPath("/fixture/state".into()),
                daemon_host: s::DaemonHost("capture-host".into()),
                test_defaults_choice: match defaults {
                    None => s::TestDefaultsChoice::NoTestDefaults,
                    Some(horizon_definition_option) =>
                        s::TestDefaultsChoice::TestDefaults(s::TestDefaults {
                            cluster_name: s::ClusterName("alpha".into()),
                            node_name: s::NodeName("atlas".into()),
                            test_mode: s::TestMode::Hermetic,
                            flake_reference: s::FlakeReference(
                                "github:fixture/test-defaults".into()
                            ),
                            nix_system: s::NixSystem("x86_64-linux".into()),
                            deployment_output_selector: s::DeploymentOutputSelector {
                                flake_attribute: s::FlakeAttribute(
                                    "checks.capture.defaults".into()
                                )
                            },
                            horizon_definition_option,
                        }),
                }
            }
        );
    }
}

#[test]
fn unresolved_configuration_refuses_the_entire_open_without_mutating_the_source() {
    use EmbeddedFamily::{DeployJob as Job, NexusConfiguration as Config};
    use InterpretationReason::UnidentifiedWriter;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(crate::STORE_FILE_NAME);
    let job = fixture("deploy-no-submission");
    let config = fixture("configuration-no-defaults");
    write_predecessor(&path, &[(Job, "703", &job), (Config, "desired", &config)]);
    let before = std::fs::read(&path).unwrap();
    let Err(Error::InterpretationRequired(InterpretationRequired(cases))) = Store::open(&path)
    else {
        panic!("must require interpretation")
    };
    assert_eq!(
        cases,
        [
            case(Job, "703", UnidentifiedWriter),
            case(Config, "desired", UnidentifiedWriter)
        ]
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(raw(&path, UncarriedArchive::TABLE, "deploy-job/703").is_none());
}

#[test]
fn only_exact_claims_carry_and_unresolved_jobs_survive_interruption_and_reopen() {
    use EmbeddedFamily::{DeployJob as Job, NexusConfiguration as Config};
    use InterpretationReason::{InvalidIdentifiedArchive, UnidentifiedWriter};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(crate::STORE_FILE_NAME);
    let job = fixture("deploy-no-submission");
    let host = fixture("deploy-host");
    let config = fixture("configuration-no-defaults");
    let rows = [
        (Job, "703", job.as_slice()),
        (Job, "701", host.as_slice()),
        (Job, "broken", &[1, 2, 3][..]),
        (Config, "desired", config.as_slice()),
    ];
    let evidence = [
        (Job, "703", job.as_slice()),
        (Config, "desired", config.as_slice()),
        (Job, "broken", &[1, 2, 3][..]),
        (Job, "701", job.as_slice()),
        (Job, "other-key", host.as_slice()),
        (Config, "701", host.as_slice()),
    ];
    let identified = claims(&evidence);
    let upgrade = HorizonArchiveUpgrade {
        identified: &identified,
    };
    write_predecessor(&path, &rows);
    let mut database = db(&path);
    database.interrupt_upgrade_at(matrix_engine::UpgradeFault::AfterRowsWritten);
    assert!(matches!(
        upgrade.upgrade(&mut database, &path),
        Err(Error::HorizonFamilyUpgrade(_))
    ));
    drop(database);
    assert_eq!(
        raw(&path, Job.table(), "703").as_deref(),
        Some(job.as_slice())
    );
    assert_eq!(
        raw(&path, Config.table(), "desired").as_deref(),
        Some(config.as_slice())
    );
    let mut database = db(&path);
    let expected = [
        case(Job, "701", UnidentifiedWriter),
        case(Job, "broken", InvalidIdentifiedArchive),
    ];
    assert_eq!(upgrade.upgrade(&mut database, &path).unwrap(), expected);
    drop(database);
    let store = Store::open(&path).unwrap();
    assert_eq!(store.deploy_jobs().unwrap().len(), 1);
    assert_eq!(store.opening.interpretation_cases, expected);
    let held = store.records::<UncarriedArchive>().unwrap();
    assert_eq!(held.len(), 2);
    assert_eq!(held[0].archive, host);
    assert_eq!(held[1].archive, [1, 2, 3]);
    let seq = store.commit_sequence().unwrap();
    drop(store);
    assert_eq!(Store::open(&path).unwrap().commit_sequence().unwrap(), seq);
}

#[test]
fn a_restart_between_family_edges_preserves_the_finished_family() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(crate::STORE_FILE_NAME);
    let job = fixture("deploy-no-submission");
    let configuration = fixture("configuration-defaults-no-horizon");
    let rows = [
        (EmbeddedFamily::DeployJob, "703", job.as_slice()),
        (
            EmbeddedFamily::NexusConfiguration,
            "desired",
            configuration.as_slice(),
        ),
    ];
    write_predecessor(&path, &rows);
    let mut database = db(&path);
    // This commit models the exact boundary after the first authenticated
    // family and before the second. Never infer provenance on the retry.
    database
        .upgrade_table::<previous::DeployJob, DeployJob>(
            DeployJob::descriptor().with_predecessor::<previous::DeployJob>(),
        )
        .finish()
        .unwrap();
    drop(database);
    let converted = raw(&path, EmbeddedFamily::DeployJob.table(), "703").unwrap();
    let Err(Error::InterpretationRequired(InterpretationRequired(pending))) = Store::open(&path)
    else {
        panic!("still requires configuration evidence")
    };
    assert_eq!(
        pending,
        [case(
            EmbeddedFamily::NexusConfiguration,
            "desired",
            InterpretationReason::UnidentifiedWriter
        )]
    );
    let mut database = db(&path);
    let remaining = claims(&rows[1..]);
    assert!(
        HorizonArchiveUpgrade {
            identified: &remaining
        }
        .upgrade(&mut database, &path)
        .unwrap()
        .is_empty()
    );
    drop(database);
    assert_eq!(
        raw(&path, EmbeddedFamily::DeployJob.table(), "703"),
        Some(converted)
    );
    assert_eq!(Store::open(&path).unwrap().deploy_jobs().unwrap().len(), 1);
}

#[test]
fn an_unrecovered_compaction_is_not_replayed_by_the_successor_reader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(crate::STORE_FILE_NAME);
    let job = fixture("deploy-no-submission");
    write_predecessor(&path, &[(EmbeddedFamily::DeployJob, "703", &job)]);
    let database = db(&path);
    database.begin_compaction().unwrap();
    let table = TableReference::<UnreadRow>::new(TableName::new(EmbeddedFamily::DeployJob.table()));
    database
        .retract(matrix_engine::Retraction::new(table, RecordKey::new("703")))
        .unwrap();
    database.inject_compaction_fault(matrix_engine::CompactionFault::AfterPlanPersisted);
    assert!(database.park_compaction().is_err());
    drop(database);
    let before = std::fs::read(&path).unwrap();
    let Err(Error::StoreStartupCompatibility { source, .. }) = Store::open(&path) else {
        panic!("parked compaction must not replay")
    };
    assert!(matches!(
        *source,
        matrix_engine::Error::CompactionRecoveryRequired { .. }
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(
        raw(&path, EmbeddedFamily::DeployJob.table(), "703").as_deref(),
        Some(job.as_slice())
    );
}

#[cfg(feature = "tools")]
fn inspection_outcome(path: &Path) -> InterpretationOutcome {
    HorizonArchiveUpgrade { identified: &[] }
        .inspect_cases(path)
        .unwrap()
}

#[cfg(feature = "tools")]
#[test]
fn offline_inspection_types_lock_invalid_and_unreadable_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let held = dir.path().join("held.matrix");
    let writer = db(&held);
    let before = std::fs::read(&held).unwrap();
    assert_eq!(
        inspection_outcome(&held),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::WriterHoldingFile)
    );
    assert_eq!(std::fs::read(&held).unwrap(), before);
    drop(writer);

    let invalid = dir.path().join("unrelated.redb");
    drop(Database::create(&invalid).unwrap());
    let before = std::fs::read(&invalid).unwrap();
    assert_eq!(
        inspection_outcome(&invalid),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::InvalidStore)
    );
    assert_eq!(std::fs::read(&invalid).unwrap(), before);

    let missing = dir.path().join("missing.matrix");
    assert_eq!(
        inspection_outcome(&missing),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::UnreadableStore)
    );
    assert!(!missing.exists());
}

#[cfg(feature = "tools")]
#[test]
fn offline_inspection_types_unsupported_schema_and_missing_family_without_writing() {
    use matrix_engine::{FamilyIdentity, SchemaHash, TableRegistration};

    let dir = tempfile::tempdir().unwrap();
    let schema_path = dir.path().join("schema.matrix");
    let database = Database::create(&schema_path).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(crate::inspection::META_TABLE)
        .unwrap()
        .insert(crate::inspection::SCHEMA_VERSION_KEY, 99)
        .unwrap();
    write.commit().unwrap();
    drop(database);
    let before = std::fs::read(&schema_path).unwrap();
    assert_eq!(
        inspection_outcome(&schema_path),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::UnsupportedSchema)
    );
    assert_eq!(std::fs::read(&schema_path).unwrap(), before);

    let family_path = dir.path().join("family.matrix");
    let database = Database::create(&family_path).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(crate::inspection::META_TABLE)
        .unwrap()
        .insert(
            crate::inspection::SCHEMA_VERSION_KEY,
            u64::from(crate::LOJIX_SCHEMA_VERSION.value()),
        )
        .unwrap();
    write.commit().unwrap();
    drop(database);
    let before = std::fs::read(&family_path).unwrap();
    assert_eq!(
        inspection_outcome(&family_path),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::UnsupportedFamily)
    );
    assert_eq!(std::fs::read(&family_path).unwrap(), before);

    let foreign_path = dir.path().join("foreign-family.matrix");
    let database = Database::create(&foreign_path).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(crate::inspection::META_TABLE)
        .unwrap()
        .insert(
            crate::inspection::SCHEMA_VERSION_KEY,
            u64::from(crate::LOJIX_SCHEMA_VERSION.value()),
        )
        .unwrap();
    let family = EmbeddedFamily::DeployJob;
    let registration = TableRegistration::new(FamilyIdentity::new(
        FamilyName::new("ForeignDeployJobFamily"),
        SchemaHash::new([99; 32]),
        TableName::new(family.table()),
    ));
    let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&registration).unwrap();
    write
        .open_table(CATALOG)
        .unwrap()
        .insert(family.table(), archive.as_slice())
        .unwrap();
    write.commit().unwrap();
    drop(database);
    let before = std::fs::read(&foreign_path).unwrap();
    assert_eq!(
        inspection_outcome(&foreign_path),
        InterpretationOutcome::InspectionRefused(HorizonInspectionRefusal::UnsupportedFamily)
    );
    assert_eq!(std::fs::read(&foreign_path).unwrap(), before);
}

#[cfg(feature = "tools")]
#[test]
fn offline_inspection_enumerates_a_job_row_without_a_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalogless-job.matrix");
    let database = Database::create(&path).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(crate::inspection::META_TABLE)
        .unwrap()
        .insert(
            crate::inspection::SCHEMA_VERSION_KEY,
            u64::from(crate::LOJIX_SCHEMA_VERSION.value()),
        )
        .unwrap();
    write
        .open_table(TableDefinition::<String, &[u8]>::new(
            EmbeddedFamily::DeployJob.table(),
        ))
        .unwrap()
        .insert(
            "703".to_string(),
            fixture("deploy-no-submission").as_slice(),
        )
        .unwrap();
    write.commit().unwrap();
    drop(database);
    let before = std::fs::read(&path).unwrap();
    assert_eq!(
        inspection_outcome(&path),
        InterpretationOutcome::InterpretationRequired(InterpretationReport {
            interpretation_case_vector: vec![case(
                EmbeddedFamily::DeployJob,
                "703",
                InterpretationReason::UnidentifiedWriter,
            )],
        })
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn predecessor_configuration_identity_is_gone_before_the_queue_is_thinned() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join(crate::STORE_FILE_NAME);
    let job = fixture("deploy-no-submission");
    let config = fixture("configuration-defaults-horizon");
    let rows = [
        (EmbeddedFamily::DeployJob, "703", job.as_slice()),
        (
            EmbeddedFamily::NexusConfiguration,
            "desired",
            config.as_slice(),
        ),
    ];
    write_predecessor(&path, &rows);
    let claims = claims(&rows[1..]);
    let mut database = db(&path);
    // Run precisely the real upgrade up to its final job-family transaction.
    HorizonArchiveUpgrade {
        identified: &claims,
    }
    .prepare_jobs(&mut database, &path)
    .unwrap();
    let job_table = TableDefinition::<String, &[u8]>::new(EmbeddedFamily::DeployJob.table());
    assert!(
        database
            .storage_reader()
            .read(|transaction| Ok(transaction
                .open_table(job_table)?
                .get("703".to_owned())?
                .is_none()))
            .unwrap()
    );
    let old = EmbeddedFamily::NexusConfiguration.reused_identity();
    let old_descriptor = TableDescriptor::<()>::new(
        TableName::new(EmbeddedFamily::NexusConfiguration.table()),
        FamilyName::new(old.family().as_str()),
        old.schema_hash(),
    );
    assert!(matches!(
        database.register_table(old_descriptor),
        Err(matrix_engine::Error::FamilyIdentityMismatch { .. })
    ));
    drop(database);
    // The restarted process sees the exact committed crash image without
    // sharing this process's file descriptor or lock.
    let reopened = temp.path().join("reopened.matrix");
    std::fs::copy(&path, &reopened).unwrap();
    let store = Store::open(&reopened).unwrap();
    assert!(store.deploy_jobs().unwrap().is_empty());
    assert_eq!(
        store.opening.interpretation_cases,
        [case(
            EmbeddedFamily::DeployJob,
            "703",
            InterpretationReason::UnidentifiedWriter
        )]
    );
    assert_eq!(store.records::<UncarriedArchive>().unwrap()[0].archive, job);
}
