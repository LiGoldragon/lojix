//! The edge from the released 0.29 target-tools row to the six-tool row, over
//! a store the released 0.29.0 writer made (`lojix-0.29.0-target-tools-mixed.matrix`,
//! see README.md). Each test works on a copy; the checked-in file is never opened.
use super::*;
#[cfg(feature = "tools")]
use crate::quarantine::{OpenedStore as _, OpeningReport as _};
#[cfg(feature = "tools")]
use crate::{DurableStore as _, Store, TargetToolSetting, TargetToolStoring as _};
use redb::{Database, ReadableDatabase as _, TableDefinition};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// The whole store as Lojix 0.29.0 left it, with loginctl and bash set and
/// systemd-run unset.
const RELEASED_STORE: &[u8] = include_bytes!("lojix-0.29.0-target-tools-mixed.matrix");

const RAW_TARGET_TOOLS: TableDefinition<String, &[u8]> = TableDefinition::new("target-tools");
const TOOLS_KEY: &str = "configured";

const LOGINCTL: &str = "/tools/with None and spaces/loginctl";
const BASH: &str = "/tools/δ's bash";

/// A copy of the released store in a directory of its own.
fn copy_of_released_store() -> (TempDir, PathBuf) {
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("lojix.matrix");
    std::fs::write(&path, RELEASED_STORE).expect("copy the released store");
    (directory, path)
}

/// Migrate the two frozen Horizon-bearing families offline first. The original
/// target-tools row must survive unchanged until the first serving-format open.
#[cfg(feature = "tools")]
fn prepared_released_store() -> (TempDir, PathBuf) {
    use crate::hardware_upgrade::InterpretingHardware as _;
    use crate::ingress::{
        DestinationPath, HardwareOutcome, HardwareWriter, InterpretHardware, StorePath,
    };

    let (directory, source) = copy_of_released_store();
    let target = directory.path().join("prepared.matrix");
    let outcome = InterpretHardware {
        store_path: StorePath(source.display().to_string()),
        destination_path: DestinationPath(target.display().to_string()),
        hardware_writer: HardwareWriter::Released030,
        hardware_row_decision_vector: Vec::new(),
    }
    .interpret()
    .expect("interpret the predecessor's hardware families");
    assert!(
        matches!(outcome, HardwareOutcome::Interpreted(_)),
        "{outcome:?}"
    );
    assert_eq!(std::fs::read(&source).unwrap(), RELEASED_STORE);
    assert_eq!(raw_tools_row(&source), raw_tools_row(&target));
    (directory, target)
}

fn raw_tools_row(path: &Path) -> Vec<u8> {
    let database = Database::open(path).expect("open redb to read the row");
    let transaction = database.begin_read().expect("begin read");
    let table = transaction
        .open_table(RAW_TARGET_TOOLS)
        .expect("target-tools table");
    let row = table.get(TOOLS_KEY.to_owned()).expect("read the row");
    row.expect("the tools row").value().to_vec()
}

#[cfg(feature = "tools")]
fn as_captured() -> TargetTools {
    TargetTools {
        loginctl_path_option: Some(meta_signal_lojix::LoginctlPath(LOGINCTL.into())),
        systemd_run_path_option: None,
        bash_path_option: Some(meta_signal_lojix::BashPath(BASH.into())),
        systemctl_path_option: None,
        runuser_path_option: None,
        nix_env_path_option: None,
    }
}

#[cfg(feature = "tools")]
fn carried_lines(store: &Store) -> Vec<String> {
    store
        .opening()
        .report_lines()
        .into_iter()
        .filter(|line| line.starts_with("TargetToolsCarried"))
        .collect()
}

/// The fixture holds the released row, not a current one: the previous
/// three-tool layout is what stands in the file.
#[test]
fn the_released_store_holds_the_three_tool_row() {
    let (_directory, path) = copy_of_released_store();
    let row = raw_tools_row(&path);
    assert!(!row.is_empty());
    let previous = rkyv::from_bytes::<PreviousTargetToolsRecord, rkyv::rancor::Error>(&row)
        .expect("the stored row decodes as the three-tool layout");
    assert_eq!(
        previous.tools.loginctl_path_option,
        Some(meta_signal_lojix::LoginctlPath(LOGINCTL.into()))
    );
    assert_eq!(previous.tools.systemd_run_path_option, None);
    assert_eq!(
        previous.tools.bash_path_option,
        Some(meta_signal_lojix::BashPath(BASH.into()))
    );
}

#[cfg(feature = "tools")]
#[test]
fn opening_the_released_store_carries_the_row_and_reports_it() {
    let (_directory, path) = prepared_released_store();
    let released_bytes = raw_tools_row(&path);

    let store = Store::open(&path).expect("open the released store");
    assert_eq!(
        store.opening().target_tools_carrying,
        TargetToolsCarrying::Carried
    );
    assert_eq!(
        carried_lines(&store),
        vec![format!(
            "TargetToolsCarried.{{ {} }}",
            TargetToolsRecord::TABLE
        )]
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
    assert!(store.opening().quarantined_rows.is_empty());
    assert_eq!(store.target_tools().expect("read tools"), as_captured());
    drop(store);

    let carried_bytes = raw_tools_row(&path);
    assert_ne!(carried_bytes, released_bytes);
    assert!(
        carried_bytes.len() > released_bytes.len(),
        "the carried row holds three more tools than the released one"
    );
}

/// The carried row is the row a current writer makes for the same selection.
#[cfg(feature = "tools")]
#[test]
fn the_carried_row_is_the_row_the_current_writer_makes() {
    let (_directory, path) = prepared_released_store();
    drop(Store::open(&path).expect("open the released store"));
    let carried = raw_tools_row(&path);

    let current_directory = TempDir::new().expect("tempdir");
    let current_path = current_directory.path().join("lojix.matrix");
    let current = Store::open(&current_path).expect("create a current store");
    current
        .set_target_tool(TargetToolSetting::Loginctl(
            meta_signal_lojix::LoginctlPath(LOGINCTL.into()),
        ))
        .expect("set loginctl");
    current
        .set_target_tool(TargetToolSetting::Bash(meta_signal_lojix::BashPath(
            BASH.into(),
        )))
        .expect("set bash");
    drop(current);
    assert_eq!(raw_tools_row(&current_path), carried);
}

#[cfg(feature = "tools")]
#[test]
fn a_second_open_reports_the_tools_current_and_reads_the_same_six() {
    let (_directory, path) = prepared_released_store();
    drop(Store::open(&path).expect("first open carries"));
    let carried = raw_tools_row(&path);

    let store = Store::open(&path).expect("second open");
    assert_eq!(
        store.opening().target_tools_carrying,
        TargetToolsCarrying::Current
    );
    assert!(carried_lines(&store).is_empty());
    assert_eq!(store.opening().target_tools_upgrade, None);
    assert!(store.opening().quarantined_rows.is_empty());
    assert_eq!(store.target_tools().expect("read tools"), as_captured());
    drop(store);
    assert_eq!(raw_tools_row(&path), carried);
}
