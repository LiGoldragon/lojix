use lojix::DurableStore as _;
use std::fs;
use std::process::Command;

use lojix::{
    LegacyConfigurationArchivable as _, LegacyConfigurationMigratable as _,
    LegacyStartupConfiguration, NexusConfiguration, NexusConfigurationState, NexusPersistable as _,
    Store, TestDefaults, TestMode,
};
use signal_lojix::{
    DeploymentOutputSelector, LojixNexusConfiguration, TestDefaults as WireTestDefaults,
    TestDefaultsChoice,
};

fn configuration(directory: &std::path::Path, name: &str) -> NexusConfiguration {
    LojixNexusConfiguration {
        ordinary_socket_path: directory
            .join(format!("{name}-ordinary.sock"))
            .display()
            .to_string(),
        ordinary_socket_mode: 0o660,
        owner_socket_path: directory
            .join(format!("{name}-meta.sock"))
            .display()
            .to_string(),
        owner_socket_mode: 0o600,
        state_directory_path: directory
            .join(format!("{name}-state"))
            .display()
            .to_string(),
        daemon_host: format!("{name}-host"),
        test_defaults_choice: TestDefaultsChoice::NoTestDefaults,
    }
}

fn startup_archive(
    directory: &std::path::Path,
    source: &std::path::Path,
) -> LegacyStartupConfiguration {
    LegacyStartupConfiguration {
        ordinary_socket_path: directory.join("ordinary.sock").display().to_string(),
        ordinary_socket_mode: 0o660,
        owner_socket_path: directory.join("meta.sock").display().to_string(),
        owner_socket_mode: 0o600,
        state_directory_path: directory.join("state").display().to_string(),
        store_path: source.display().to_string(),
        daemon_host: "legacy-host".to_string(),
        test_defaults: None,
    }
}

#[test]
fn configuration_lifecycle_persists_the_meta_marker_and_desired_state() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("lojix.memory");
    let default = configuration(directory.path(), "default");
    let ordinary = configuration(directory.path(), "ordinary");
    let meta = configuration(directory.path(), "meta");

    let store =
        Store::open_with_default_configuration(&path, default.clone()).expect("fresh store");
    assert_eq!(
        store.nexus_configuration_state().expect("default state"),
        NexusConfigurationState {
            desired_configuration: default,
            meta_configure_occurred: false,
        }
    );

    let ordinary_state = store
        .ordinary_configure(ordinary.clone())
        .expect("ordinary configure");
    assert_eq!(ordinary_state.desired_configuration, ordinary);
    assert!(!ordinary_state.meta_configure_occurred);

    let meta_state = store.meta_configure(meta.clone()).expect("meta configure");
    assert_eq!(meta_state.desired_configuration, meta);
    assert!(meta_state.meta_configure_occurred);
    assert!(
        store
            .ordinary_configure(configuration(directory.path(), "refused"))
            .is_err()
    );

    let reversed = store.reverse_meta_configuration().expect("meta reversal");
    assert!(!reversed.meta_configure_occurred);
    assert_eq!(reversed.desired_configuration, meta);
    drop(store);

    let reopened = Store::open_with_default_configuration(
        &path,
        configuration(directory.path(), "ignored-default"),
    )
    .expect("reopen store");
    assert_eq!(
        reopened
            .nexus_configuration_state()
            .expect("reopened state"),
        reversed
    );
    reopened
        .ordinary_configure(configuration(directory.path(), "after-reversal"))
        .expect("ordinary Configure reopens only after meta reversal");
}

#[test]
fn exact_pre_nexus_store_is_never_opened_in_place_and_migrates_on_a_copy() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let source = directory.path().join("legacy.memory");
    let target = directory.path().join("migrated.memory");
    fs::write(
        &source,
        include_bytes!("../../tests/fixtures/lojix-v5-pre-nexus-cf231859.sema"),
    )
    .expect("materialize exact historical fixture");
    let before = fs::read(&source).expect("read source before probe");

    assert!(
        Store::open_with_default_configuration(
            &source,
            configuration(directory.path(), "untrusted-default"),
        )
        .is_err(),
        "normal startup must require explicit migration"
    );
    assert_eq!(
        fs::read(&source).expect("read source after rejected probe"),
        before,
        "startup compatibility discovery must not mutate the legacy source"
    );

    let legacy = LegacyStartupConfiguration {
        ordinary_socket_path: directory.path().join("ordinary.sock").display().to_string(),
        ordinary_socket_mode: 0o660,
        owner_socket_path: directory.path().join("meta.sock").display().to_string(),
        owner_socket_mode: 0o600,
        state_directory_path: directory.path().join("state").display().to_string(),
        store_path: source.display().to_string(),
        daemon_host: "legacy-host".to_string(),
        test_defaults: Some(TestDefaults {
            cluster: "legacy-cluster".to_string(),
            default_vm_host: "legacy-node".to_string(),
            default_mode: TestMode::Hermetic,
            test_flake: "github:example/test".to_string(),
            test_nix_system: "x86_64-linux".to_string(),
            test_output_selector: "checks.fixture".to_string(),
            horizon_definition: None,
        }),
    };
    let migrated = Store::migrate_configuration_copy(&source, &target, &legacy)
        .expect("migrate disposable copy");
    assert_eq!(fs::read(&source).expect("source after migration"), before);
    assert_eq!(migrated.path(), target);
    let state = migrated
        .nexus_configuration_state()
        .expect("migrated config");
    assert!(!state.meta_configure_occurred);
    assert_eq!(
        state.desired_configuration,
        NexusConfiguration::from(&legacy)
    );
    assert!(matches!(
        state.desired_configuration.test_defaults_choice,
        TestDefaultsChoice::TestDefaults(WireTestDefaults {
            deployment_output_selector: DeploymentOutputSelector { ref flake_attribute },
            ..
        }) if flake_attribute == "checks.fixture"
    ));
    // Independent inspection of the published historical blob found a
    // single allocator (1, 1, 0) and no deployment, generation or event rows.
    use lojix::runtime_model::{
        ContainerLifecycleRecord, DeployJob, DeploymentOutboxRecord, DeploymentRecord,
        EventLogEntry, GcRoot, IdentifierAllocation, LiveGeneration, PendingTransitionIntent,
        StoredTestRun,
    };
    assert_eq!(
        migrated.records::<IdentifierAllocation>().unwrap(),
        vec![IdentifierAllocation {
            next_deployment_identifier: 1,
            next_generation_identifier: 1,
            next_event_log_position: 0,
        }]
    );
    assert!(migrated.records::<LiveGeneration>().unwrap().is_empty());
    assert!(migrated.records::<GcRoot>().unwrap().is_empty());
    assert!(migrated.records::<EventLogEntry>().unwrap().is_empty());
    assert!(
        migrated
            .records::<ContainerLifecycleRecord>()
            .unwrap()
            .is_empty()
    );
    assert!(migrated.records::<DeployJob>().unwrap().is_empty());
    assert!(migrated.records::<StoredTestRun>().unwrap().is_empty());
    assert!(migrated.records::<DeploymentRecord>().unwrap().is_empty());
    assert!(
        migrated
            .records::<DeploymentOutboxRecord>()
            .unwrap()
            .is_empty()
    );
    assert!(
        migrated
            .records::<PendingTransitionIntent>()
            .unwrap()
            .is_empty()
    );
    let migrated_sequence = migrated.commit_sequence().expect("migrated sequence");
    drop(migrated);

    let reopened =
        Store::open_with_default_configuration(&target, configuration(directory.path(), "ignored"))
            .expect("reopen migrated store");
    assert_eq!(reopened.nexus_configuration_state().expect("state"), state);
    assert_eq!(
        reopened.commit_sequence().expect("sequence"),
        migrated_sequence
    );
}

#[test]
fn offline_migration_executable_uses_the_legacy_archive_as_its_source_authority() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let source = directory.path().join("legacy.memory");
    let target = directory.path().join("migrated.memory");
    let archive = directory.path().join("legacy.rkyv");
    fs::write(
        &source,
        include_bytes!("../../tests/fixtures/lojix-v5-pre-nexus-cf231859.sema"),
    )
    .expect("materialize historical store");
    let legacy = startup_archive(directory.path(), &source);
    legacy
        .write_rkyv_file(&archive)
        .expect("write legacy archive");
    let output = Command::new(env!("CARGO_BIN_EXE_lojix-migrate-configuration"))
        .arg(&archive)
        .arg(&target)
        .output()
        .expect("run one-shot migration executable");
    assert!(
        output.status.success(),
        "migration executable failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let store =
        Store::open_with_default_configuration(&target, configuration(directory.path(), "ignored"))
            .expect("open executable output");
    assert_eq!(
        store
            .nexus_configuration_state()
            .expect("migrated state")
            .desired_configuration,
        NexusConfiguration::from(&legacy)
    );
}

#[test]
fn mixed_catalogues_are_refused_without_installing_or_changing_the_source() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("hybrid.memory");
    let target = directory.path().join("out.memory");
    // Retained for the schema-one reset witness. This later fixture has both
    // catalogues and is not the archived pre-Nexus store.
    let bytes = include_bytes!("../../tests/fixtures/lojix-v5-pre-nexus-cf231859.memory");
    fs::write(&source, bytes).unwrap();
    let result = Store::migrate_configuration_copy(
        &source,
        &target,
        &startup_archive(directory.path(), &source),
    );
    assert!(matches!(
        result,
        Err(lojix::Error::LegacyStoreConversion {
            stage: lojix::legacy_store::LegacyConversionStage::ConvertingCopy,
            ..
        })
    ));
    assert_eq!(fs::read(&source).unwrap(), bytes.as_slice());
    assert!(!target.exists());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
fn migration_does_not_replace_an_existing_destination_entry() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("original.sema");
    let target = directory.path().join("out.memory");
    let absent = directory.path().join("absent");
    let bytes = include_bytes!("../../tests/fixtures/lojix-v5-pre-nexus-cf231859.sema");
    fs::write(&source, bytes).unwrap();
    // Path::exists follows this link and reports false. Publication must
    // still refuse the name, as it must a file created during conversion.
    std::os::unix::fs::symlink(&absent, &target).unwrap();
    assert!(
        Store::migrate_configuration_copy(
            &source,
            &target,
            &startup_archive(directory.path(), &source)
        )
        .is_err()
    );
    assert_eq!(fs::read_link(&target).unwrap(), absent);
    assert!(!absent.exists());
    assert_eq!(fs::read(&source).unwrap(), bytes.as_slice());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
}

#[test]
fn an_existing_memory_store_remains_readable_without_sema_conversion() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("original.memory");
    let target = directory.path().join("out.memory");
    let original = Store::open_with_default_configuration(
        &source,
        configuration(directory.path(), "original"),
    )
    .unwrap();
    let state = original.nexus_configuration_state().unwrap();
    let sequence = original.commit_sequence().unwrap();
    drop(original);
    let before = fs::read(&source).unwrap();
    let migrated = Store::migrate_configuration_copy(
        &source,
        &target,
        &startup_archive(directory.path(), &source),
    )
    .unwrap();
    assert_eq!(migrated.nexus_configuration_state().unwrap(), state);
    assert_eq!(migrated.commit_sequence().unwrap(), sequence);
    assert_eq!(fs::read(&source).unwrap(), before);
}
