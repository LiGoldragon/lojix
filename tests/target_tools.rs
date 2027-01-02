//! The target tools a store keeps: what an open seeds them with, and the two
//! owner requests that set one and read them back.
//!
//! An unidentified predecessor configuration stops the open before tools are
//! seeded. A missing tools row never gets guessed paths, regardless of the
//! configuration. Reopen keeps the explicit selection.
//!
//! The 295-byte fixture `fixtures/lojix-0.26.4-desired.rkyv` is the exact value
//! of `nexus-configuration/desired` after an isolated Lojix 0.26.4 Nexus
//! accepted an owner configuration. It was read directly from the stopped
//! daemon's Matrix, not encoded by the current writer or by the current Signal
//! contract.

use std::path::Path;
use std::sync::Arc;

use lojix::quarantine::OpenedStore as _;
use lojix::runtime_flow::{
    self as nexus, NexusEngine as _, OriginRoute, Routable as _, Routed as _,
};
use lojix::runtime_model as memory;
use lojix::schema_runtime::{RuntimeCore as _, SchemaRuntime};
use lojix::{
    DurableStore as _, Payload as _, Store, TargetToolSetting, TargetToolStoring as _, TargetTools,
};
use matrix_engine::{
    Engine, EngineOpen, FamilyName, SchemaHash, SchemaVersion, TableDescriptor, TableName,
    VersionedHistoryRetention, VersionedStoreName, VersioningPolicy,
};
use redb::{Database, ReadableDatabase as _, ReadableTableMetadata as _, TableDefinition};
use tempfile::TempDir;

const RAW_TARGET_TOOLS: TableDefinition<String, &[u8]> = TableDefinition::new("target-tools");
const RAW_CONFIGURATION: TableDefinition<String, &[u8]> =
    TableDefinition::new("nexus-configuration");

/// The value of `nexus-configuration/desired` a released 0.26.4 wrote.
const RELEASED_ROW: &[u8] = include_bytes!("fixtures/lojix-0.26.4-desired.rkyv");

/// The key of the one row of the `target-tools` table.
const TOOLS_KEY: &str = "configured";

/// The key of the one row of the `nexus-configuration` table.
const CONFIGURATION_KEY: &str = "desired";

/// A store as a released 0.26.4 left it: the Matrix with the
/// `nexus-configuration` family registered under its released identity and the
/// given bytes beneath its key. No current writer creates the row.
fn previous_store(path: &Path, bytes: &[u8]) {
    let mut engine = Engine::open(
        EngineOpen::new(path.to_owned(), SchemaVersion::new(5)).with_versioning(
            VersioningPolicy::new(VersionedStoreName::new("lojix"))
                .with_retention(VersionedHistoryRetention::new(4_096)),
        ),
    )
    .expect("open previous Matrix");
    engine
        .register_table(TableDescriptor::<()>::new(
            TableName::new("nexus-configuration"),
            FamilyName::new("NexusConfigurationFamily"),
            SchemaHash::new([12; 32]),
        ))
        .expect("register the released family");
    drop(engine);
    let database = Database::open(path).expect("open redb to insert the released row");
    let transaction = database.begin_write().expect("begin write");
    {
        let mut table = transaction
            .open_table(RAW_CONFIGURATION)
            .expect("nexus-configuration table");
        table
            .insert(CONFIGURATION_KEY.to_owned(), bytes)
            .expect("insert the released row");
    }
    transaction.commit().expect("commit");
}

/// The bytes beneath a key of a table, read by raw redb; `None` for a table
/// or a key that is absent.
fn raw_row(path: &Path, table: TableDefinition<String, &[u8]>, key: &str) -> Option<Vec<u8>> {
    let database = Database::open(path).expect("open redb to read a row");
    let transaction = database.begin_read().expect("begin read");
    let table = transaction.open_table(table).ok()?;
    let row = table.get(key.to_owned()).expect("read the row");
    row.map(|value| value.value().to_vec())
}

/// Replace the bytes beneath a key of a table, by raw redb.
fn overwrite_row(path: &Path, table: TableDefinition<String, &[u8]>, key: &str, bytes: &[u8]) {
    let database = Database::open(path).expect("open redb to overwrite a row");
    let transaction = database.begin_write().expect("begin write");
    {
        let mut table = transaction.open_table(table).expect("table");
        table.insert(key.to_owned(), bytes).expect("overwrite");
    }
    transaction.commit().expect("commit");
}

/// Remove every row of a table, by raw redb.
fn remove_every_row(path: &Path, name: &'static str) {
    let database = Database::open(path).expect("open redb to remove rows");
    let transaction = database.begin_write().expect("begin write");
    {
        let mut table = transaction
            .open_table(TableDefinition::<String, &[u8]>::new(name))
            .expect("table");
        let keys: Vec<String> = redb::ReadableTable::iter(&table)
            .expect("iterate")
            .map(|entry| entry.expect("row").0.value())
            .collect();
        for key in keys {
            table.remove(key).expect("remove a row");
        }
        assert!(table.is_empty().expect("table emptiness"));
    }
    transaction.commit().expect("commit");
}

/// How many rows a table holds, by raw redb; none for a table that is absent.
fn raw_row_count(path: &Path, name: &'static str) -> u64 {
    let database = Database::open(path).expect("open redb to count rows");
    let transaction = database.begin_read().expect("begin read");
    match transaction.open_table(TableDefinition::<String, &[u8]>::new(name)) {
        Ok(table) => table.len().expect("row count"),
        Err(_) => 0,
    }
}

fn unset() -> TargetTools {
    TargetTools {
        systemd_run_path_option: None,
        bash_path_option: None,
        systemctl_path_option: None,
        runuser_path_option: None,
        nix_env_path_option: None,
    }
}

fn reopens_unchanged(path: &Path, tools: &TargetTools) {
    let reopened = Store::open(path).expect("reopen");
    assert_eq!(&reopened.target_tools().expect("read tools"), tools);
}

/// The frozen store has an old configuration and no target-tools family.
/// Its writer is not established by the row: the trial refuses before
/// installing the new store or seeding any tools.
#[test]
fn a_store_from_before_0_27_requires_interpretation_before_tools_upgrade() {
    let directory = TempDir::new().expect("tempdir");
    std::fs::write(
        directory.path().join("lojix.memory"),
        lojix_fixtures::HORIZON_0_18_STORE,
    )
    .expect("copy frozen old-writer store");
    let path = directory.path().join("lojix.matrix");

    let error = Store::open(&path).expect_err("ambiguous old-writer store");
    assert!(matches!(error, lojix::Error::InterpretationRequired(_)));
    assert!(!path.exists());
}

#[test]
fn a_configured_store_without_the_tools_row_infers_no_paths() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    drop(Store::open(&path).expect("create store"));
    remove_every_row(&path, "target-tools");

    let store = Store::open(&path).expect("open the configured store without a tools row");
    assert_eq!(store.target_tools().expect("read tools"), unset());
    drop(store);
    reopens_unchanged(&path, &unset());
}

#[test]
fn a_new_store_opens_with_every_tool_unset_and_stays_so() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");

    let store = Store::open(&path).expect("create store");
    assert_eq!(store.target_tools().expect("read tools"), unset());
    drop(store);

    reopens_unchanged(&path, &unset());
}

async fn meta_reply(engine: &mut SchemaRuntime, input: memory::MetaIngress) -> memory::MetaEgress {
    let work = nexus::NexusWork::SignalArrived(nexus::SignalInput::MetaInput(input))
        .with_origin_route(OriginRoute::new(0));
    match engine.execute(work).await.into_root() {
        nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(output)) => output,
        other => panic!("expected a meta reply, got {other:?}"),
    }
}

#[tokio::test]
async fn set_target_tool_sets_one_and_answers_the_selection_and_reading_writes_nothing() {
    let directory = TempDir::new().expect("tempdir");
    let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
    let mut engine = SchemaRuntime::with_store(store.clone());

    let set = meta_reply(
        &mut engine,
        memory::MetaIngress::SetTargetTool(TargetToolSetting::Bash(
            meta_signal_lojix::generated::signal::BashPath("/fixture/tools/bin/bash".to_string()),
        )),
    )
    .await;
    let after_bash = TargetTools {
        bash_path_option: Some(meta_signal_lojix::generated::signal::BashPath(
            "/fixture/tools/bin/bash".to_string(),
        )),
        ..unset()
    };
    assert_eq!(set, memory::MetaEgress::TargetToolSet(after_bash.clone()));

    let set = meta_reply(
        &mut engine,
        memory::MetaIngress::SetTargetTool(TargetToolSetting::SystemdRun(
            meta_signal_lojix::generated::signal::SystemdRunPath(
                "relative/systemd-run as given".to_string(),
            ),
        )),
    )
    .await;
    let after_both = TargetTools {
        systemd_run_path_option: Some(meta_signal_lojix::generated::signal::SystemdRunPath(
            "relative/systemd-run as given".to_string(),
        )),
        ..after_bash
    };
    assert_eq!(
        set,
        memory::MetaEgress::TargetToolSet(after_both.clone()),
        "the path is stored as given"
    );

    let marker = store.commit_sequence().expect("marker before read");
    let read = meta_reply(&mut engine, memory::MetaIngress::ReadTargetTools).await;
    assert_eq!(
        read,
        memory::MetaEgress::TargetToolsRead(after_both.clone())
    );
    assert_eq!(
        store.commit_sequence().expect("marker after read"),
        marker,
        "reading the tools writes nothing"
    );
    assert_eq!(store.target_tools().expect("stored"), after_both);
}

/// A released 0.26.4 configuration has the reused [12] identity.  Its shape
/// does not identify its writer, so opening stops for interpretation before
/// target-tools defaults or a configuration replacement can be written.
#[test]
fn a_released_0_26_4_owner_row_requires_interpretation_and_is_left_as_it_was() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    previous_store(&path, RELEASED_ROW);

    let error = Store::open(&path).expect_err("unidentified configuration must stop");
    assert!(matches!(error, lojix::Error::InterpretationRequired(_)));
    assert_eq!(
        raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY).as_deref(),
        Some(RELEASED_ROW)
    );
}

/// A current configuration whose tools row is damaged still uses the scoped
/// quarantine path; this is not historical interpretation.
#[test]
fn a_lost_selection_opens_with_every_tool_unset_and_not_the_old_values() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    drop(Store::open(&path).expect("create current store"));
    let configuration = raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY);
    overwrite_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY, b"x");
    let store = Store::open(&path).expect("open with tools row lost");
    assert!(
        store
            .opening()
            .quarantined_rows
            .iter()
            .any(|row| row.table == "target-tools")
    );
    assert_eq!(store.target_tools().expect("read tools"), unset());
    drop(store);

    assert_eq!(
        raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY).as_deref(),
        configuration.as_deref()
    );
}

/// An open that stops after the tools row leaves the tools row and nothing
/// the open wrote after it: the configuration row and the identifier
/// allocation are gone, the rest is the Matrix's own. The next open keeps the
/// tools and seeds the configuration as for a new store.
#[test]
fn a_fresh_open_interrupted_after_the_tools_row_is_completed_as_a_new_store() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    drop(Store::open(&path).expect("create store"));
    let tools_row = raw_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY).expect("the tools row");
    remove_every_row(&path, "nexus-configuration");
    remove_every_row(&path, "identifier-allocation");
    assert_eq!(raw_row_count(&path, "nexus-configuration"), 0);
    assert_eq!(raw_row_count(&path, "identifier-allocation"), 0);
    assert_eq!(raw_row_count(&path, "target-tools"), 1);
    for other in [
        "live-set",
        "gc-roots",
        "event-log",
        "container-lifecycle",
        "deploy-job",
        "test-run",
        "deployment-record",
        "deployment-outbox",
        "pending-transition-intent",
        "user-environment-retirement-job",
        "quarantined-row",
    ] {
        assert_eq!(raw_row_count(&path, other), 0, "{other}");
    }

    let store = Store::open(&path).expect("open the interrupted store");
    assert!(store.opening().quarantined_rows.is_empty());
    assert_eq!(store.target_tools().expect("read tools"), unset());
    drop(store);

    assert_eq!(
        raw_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY).as_deref(),
        Some(tools_row.as_slice())
    );
    assert_eq!(raw_row_count(&path, "nexus-configuration"), 1);
    assert_eq!(raw_row_count(&path, "identifier-allocation"), 1);
    reopens_unchanged(&path, &unset());
}

/// These three values are whole target-tools/configured rows extracted read-only
/// from stopped synthetic stores written by 3fa6ca28's released 0.27.1 binary.
/// They are not serialized by this test. The new tuple heads are allowed to
/// keep this family identity only because the read proves both their meanings
/// and the preservation of the original row bytes.
#[test]
fn released_0271_target_tool_selections_keep_their_values_and_bytes_on_open() {
    let bash = meta_signal_lojix::BashPath("/tools/δ's bash".into());
    let empty = TargetTools {
        systemd_run_path_option: None,
        bash_path_option: None,
        ..unset()
    };
    let mixed = TargetTools {
        bash_path_option: Some(bash),
        ..empty.clone()
    };
    let all = TargetTools {
        systemd_run_path_option: Some(meta_signal_lojix::SystemdRunPath(
            "/tools/systemd-run (selected)".into(),
        )),
        ..mixed.clone()
    };
    for (bytes, expected) in [
        (
            &include_bytes!("fixtures/lojix-0.27.1-target-tools-empty.rkyv")[..],
            empty,
        ),
        (
            &include_bytes!("fixtures/lojix-0.27.1-target-tools-mixed.rkyv")[..],
            mixed,
        ),
        (
            &include_bytes!("fixtures/lojix-0.27.1-target-tools-all.rkyv")[..],
            all,
        ),
    ] {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("lojix.matrix");
        drop(Store::open(&path).expect("make the other families"));
        overwrite_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY, bytes);
        {
            let store = Store::open(&path).expect("open with the released target-tools row");
            assert!(store.opening().quarantined_rows.is_empty());
            assert_eq!(store.target_tools().expect("read the selections"), expected);
        }
        assert_eq!(
            raw_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY).as_deref(),
            Some(bytes)
        );
    }
}

#[tokio::test]
async fn the_three_additional_paths_survive_restart_without_rewriting_the_original_row() {
    use meta_signal_lojix::{NixEnvPath, RunuserPath, SystemctlPath};
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("lojix.matrix");
    drop(Store::open(&path).unwrap());
    let original = raw_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY);
    let systemctl = SystemctlPath("/host tools/systemctl".into());
    let runuser = RunuserPath("/host tools/runuser".into());
    let nix_env = NixEnvPath("/host tools/nix-env".into());
    let mut expected = unset();
    for setting in [
        TargetToolSetting::Systemctl(systemctl.clone()),
        TargetToolSetting::Runuser(runuser.clone()),
        TargetToolSetting::NixEnv(nix_env.clone()),
        TargetToolSetting::Systemctl(SystemctlPath("/updated path".into())),
    ] {
        let store = Arc::new(Store::open(&path).unwrap());
        let mut engine = SchemaRuntime::with_store(store.clone());
        match &setting {
            TargetToolSetting::Systemctl(path) => {
                expected.systemctl_path_option = Some(path.clone())
            }
            TargetToolSetting::Runuser(path) => expected.runuser_path_option = Some(path.clone()),
            TargetToolSetting::NixEnv(path) => expected.nix_env_path_option = Some(path.clone()),
            _ => unreachable!(),
        }
        assert_eq!(
            meta_reply(&mut engine, memory::MetaIngress::SetTargetTool(setting)).await,
            memory::MetaEgress::TargetToolSet(expected.clone())
        );
        let before = store.commit_sequence().unwrap();
        assert_eq!(
            meta_reply(&mut engine, memory::MetaIngress::ReadTargetTools).await,
            memory::MetaEgress::TargetToolsRead(expected.clone())
        );
        assert_eq!(store.commit_sequence().unwrap(), before);
        drop(engine);
        drop(store);
        reopens_unchanged(&path, &expected);
        assert_eq!(raw_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY), original);
    }
    assert_eq!(raw_row_count(&path, "host-tools"), 1);
}
