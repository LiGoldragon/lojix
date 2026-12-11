//! The target tools a store keeps: what an open seeds them with, and the two
//! owner requests that set one and read them back.
//!
//! A store that existed before 0.27 opens with the paths the code held then
//! for loginctl and systemd-run, and bash unset; a store this Lojix creates
//! opens with all three unset. Neither is mistaken for the other on a later
//! open.
//!
//! The 295-byte fixture `fixtures/lojix-0.26.4-desired.rkyv` is the exact value
//! of `nexus-configuration/desired` after an isolated Lojix 0.26.4 Nexus
//! accepted an owner configuration. It was read directly from the stopped
//! daemon's Matrix, not encoded by the current writer or by the current Signal
//! contract.

use std::path::Path;
use std::sync::Arc;

use lojix::quarantine::{OpenedStore as _, OpeningReport as _};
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

fn held_before_0_27() -> TargetTools {
    TargetTools {
        loginctl_path_option: Some("/run/current-system/sw/bin/loginctl".to_string()),
        systemd_run_path_option: Some("/run/current-system/sw/bin/systemd-run".to_string()),
        bash_path_option: None,
    }
}

fn unset() -> TargetTools {
    TargetTools {
        loginctl_path_option: None,
        systemd_run_path_option: None,
        bash_path_option: None,
    }
}

const UPGRADE_LINE: &str = "TargetToolsUpgraded.{ /run/current-system/sw/bin/loginctl /run/current-system/sw/bin/systemd-run None }";

/// Open a store whose first open already happened, then check the second open
/// changes nothing and reports nothing about the tools.
fn reopens_unchanged(path: &Path, tools: &TargetTools) {
    let reopened = Store::open(path).expect("reopen");
    assert_eq!(reopened.opening().target_tools_upgrade, None);
    assert!(
        reopened
            .opening()
            .report_lines()
            .iter()
            .all(|line| !line.starts_with("TargetToolsUpgraded")),
        "{:?}",
        reopened.opening()
    );
    assert_eq!(&reopened.target_tools().expect("read tools"), tools);
}

/// A store a 0.26 Lojix wrote: a frozen old-writer store carrying its Nexus
/// configuration row and no target-tools family, upgraded on open.
#[test]
fn a_store_from_before_0_27_opens_with_the_tools_the_code_held() {
    let directory = TempDir::new().expect("tempdir");
    std::fs::write(
        directory.path().join("lojix.memory"),
        lojix_fixtures::HORIZON_0_18_STORE,
    )
    .expect("copy frozen old-writer store");
    let path = directory.path().join("lojix.matrix");

    let store = Store::open(&path).expect("open old-writer store");
    assert_eq!(
        store.opening().target_tools_upgrade,
        Some(held_before_0_27())
    );
    assert!(
        store
            .opening()
            .report_lines()
            .contains(&UPGRADE_LINE.to_string()),
        "{:?}",
        store.opening().report_lines()
    );
    assert_eq!(
        store.target_tools().expect("read tools"),
        held_before_0_27()
    );
    drop(store);

    reopens_unchanged(&path, &held_before_0_27());
}

/// The 0.26 shape with nothing else in it: a store whose configuration row is
/// all it holds, the target-tools row absent. It existed, so it is upgraded
/// rather than taken for a new store.
#[test]
fn a_configured_store_without_the_tools_row_is_upgraded_not_taken_for_new() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    drop(Store::open(&path).expect("create store"));
    {
        let database = Database::open(&path).expect("open redb to remove the tools row");
        let transaction = database.begin_write().expect("begin write");
        {
            let mut table = transaction
                .open_table(RAW_TARGET_TOOLS)
                .expect("target-tools table");
            let keys: Vec<String> = redb::ReadableTable::iter(&table)
                .expect("iterate")
                .map(|entry| entry.expect("row").0.value())
                .collect();
            assert_eq!(keys.len(), 1);
            for key in keys {
                table.remove(key).expect("remove the tools row");
            }
            assert!(table.is_empty().expect("table emptiness"));
        }
        transaction.commit().expect("commit");
    }

    let store = Store::open(&path).expect("open the 0.26-shaped store");
    assert_eq!(
        store.opening().target_tools_upgrade,
        Some(held_before_0_27())
    );
    assert!(
        store
            .opening()
            .report_lines()
            .contains(&UPGRADE_LINE.to_string())
    );
    assert_eq!(
        store.target_tools().expect("read tools"),
        held_before_0_27()
    );
    drop(store);

    reopens_unchanged(&path, &held_before_0_27());
}

#[test]
fn a_new_store_opens_with_every_tool_unset_and_stays_so() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");

    let store = Store::open(&path).expect("create store");
    assert_eq!(store.opening().target_tools_upgrade, None);
    assert!(
        store
            .opening()
            .report_lines()
            .iter()
            .all(|line| !line.starts_with("TargetToolsUpgraded"))
    );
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
async fn set_target_tool_sets_one_and_answers_all_three_and_reading_writes_nothing() {
    let directory = TempDir::new().expect("tempdir");
    let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
    let mut engine = SchemaRuntime::with_store(store.clone());

    let set = meta_reply(
        &mut engine,
        memory::MetaIngress::SetTargetTool(TargetToolSetting::Bash(
            "/fixture/tools/bin/bash".to_string(),
        )),
    )
    .await;
    let after_bash = TargetTools {
        bash_path_option: Some("/fixture/tools/bin/bash".to_string()),
        ..unset()
    };
    assert_eq!(set, memory::MetaEgress::TargetToolSet(after_bash.clone()));

    let set = meta_reply(
        &mut engine,
        memory::MetaIngress::SetTargetTool(TargetToolSetting::SystemdRun(
            "relative/systemd-run as given".to_string(),
        )),
    )
    .await;
    let after_both = TargetTools {
        systemd_run_path_option: Some("relative/systemd-run as given".to_string()),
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

/// A row of the shape a released 0.26.4 wrote, beneath a store with no tools
/// family at all: the open gives it the tools the code held, reports it, sets
/// nothing aside, and leaves the configuration row's bytes as they were.
#[test]
fn a_released_0_26_4_owner_row_opens_with_the_old_tools_and_is_left_as_it_was() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    previous_store(&path, RELEASED_ROW);

    let store = Store::open(&path).expect("open the 0.26.4 store");
    assert_eq!(
        store.opening().target_tools_upgrade,
        Some(held_before_0_27())
    );
    assert!(
        store
            .opening()
            .report_lines()
            .contains(&UPGRADE_LINE.to_string()),
        "{:?}",
        store.opening().report_lines()
    );
    assert!(
        store.opening().quarantined_rows.is_empty(),
        "{:?}",
        store.opening().quarantined_rows
    );
    assert!(!store.opening().configuration_rebuilt);
    assert_eq!(
        store.target_tools().expect("read tools"),
        held_before_0_27()
    );
    drop(store);

    assert_eq!(
        raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY).as_deref(),
        Some(RELEASED_ROW)
    );
    reopens_unchanged(&path, &held_before_0_27());
    assert_eq!(
        raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY).as_deref(),
        Some(RELEASED_ROW)
    );
}

/// A 0.27 store whose tools row no longer decodes has lost its selection: it
/// opens with every tool unset, never the old values, though its configuration
/// row exists and is a 0.26.4 row.
#[test]
fn a_lost_selection_opens_with_every_tool_unset_and_not_the_old_values() {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    previous_store(&path, RELEASED_ROW);
    let store = Store::open(&path).expect("open the 0.26.4 store");
    assert_eq!(
        store.target_tools().expect("read tools"),
        held_before_0_27()
    );
    drop(store);
    overwrite_row(&path, RAW_TARGET_TOOLS, TOOLS_KEY, b"x");

    let store = Store::open(&path).expect("open with the tools row lost");
    assert!(
        store
            .opening()
            .quarantined_rows
            .iter()
            .any(|row| row.table == "target-tools"),
        "{:?}",
        store.opening().quarantined_rows
    );
    assert!(
        store
            .opening()
            .report_lines()
            .iter()
            .any(|line| line.contains("target-tools")),
        "{:?}",
        store.opening().report_lines()
    );
    assert_eq!(store.opening().target_tools_upgrade, None);
    assert!(
        store
            .opening()
            .report_lines()
            .iter()
            .all(|line| !line.starts_with("TargetToolsUpgraded")),
        "{:?}",
        store.opening().report_lines()
    );
    assert_eq!(store.target_tools().expect("read tools"), unset());
    drop(store);
    assert_eq!(
        raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY).as_deref(),
        Some(RELEASED_ROW)
    );

    reopens_unchanged(&path, &unset());
    assert_eq!(
        raw_row(&path, RAW_CONFIGURATION, CONFIGURATION_KEY).as_deref(),
        Some(RELEASED_ROW)
    );
    let again = Store::open(&path).expect("reopen once more");
    assert!(again.opening().quarantined_rows.is_empty());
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
    assert_eq!(store.opening().target_tools_upgrade, None);
    assert!(store.opening().quarantined_rows.is_empty());
    assert!(
        store
            .opening()
            .report_lines()
            .iter()
            .all(|line| !line.starts_with("TargetToolsUpgraded")),
        "{:?}",
        store.opening().report_lines()
    );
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
