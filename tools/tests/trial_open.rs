use std::{fs, path::Path, process::Command};

use datom_codec::{Actualizing as _, Datomizable as _, Potential};
use lojix::ingress::{
    InspectionRequest, QuarantineCount, StoreUpgrade, TrialOpen, TrialOutcome, TrialReport,
};
use lojix::{Budgeted as _, DurableStore as _, Ingress, Store};
use lojix_fixtures::{HORIZON_0_12_STORE, HORIZON_0_18_STORE};
use protos::{Compactable as _, Protosizable as _};

fn trial(path: &Path) -> std::process::Output {
    let request = InspectionRequest::TrialOpen(TrialOpen {
        store_path: path.display().to_string(),
    });
    Command::new(env!("CARGO_BIN_EXE_lojix-inspect-store"))
        .arg(request.datomize(vec![]).protosize().compact())
        .output()
        .expect("run trial")
}

fn receipt(source: &Path) -> TrialReport {
    let output = trial(source);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    let TrialOutcome::TrialOpened(report) = Potential::from(text)
        .actualize(&mut Ingress::budget())
        .expect("a typed trial receipt");
    report
}

#[test]
fn old_store_is_upgraded_on_the_copy_even_if_a_matrix_sibling_exists() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("retained snapshot.memory");
    let sibling = source.with_extension("matrix");
    fs::write(&source, HORIZON_0_18_STORE).unwrap();
    fs::write(&sibling, b"unrelated").unwrap();
    assert_eq!(
        receipt(&source),
        TrialReport {
            store_upgrade_option: Some(StoreUpgrade {
                source_path: source.display().to_string(),
                target_path: sibling.display().to_string(),
                byte_count: HORIZON_0_18_STORE.len() as i64,
            }),
            quarantine_count_vector: vec![],
            configuration_rebuilt: false,
            deploy_job_count: 1,
        }
    );
    assert_eq!(fs::read(source).unwrap(), HORIZON_0_18_STORE);
    assert_eq!(fs::read(sibling).unwrap(), b"unrelated");
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
}

#[test]
fn matrix_trial_counts_only_the_rows_quarantined_by_this_open() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("cold.matrix");
    fs::write(&source, HORIZON_0_12_STORE).unwrap();
    assert_eq!(
        receipt(&source),
        TrialReport {
            store_upgrade_option: None,
            quarantine_count_vector: vec![QuarantineCount {
                table_name: "deploy-job".into(),
                row_count: 1
            }],
            configuration_rebuilt: false,
            deploy_job_count: 0,
        }
    );
    assert_eq!(fs::read(source).unwrap(), HORIZON_0_12_STORE);
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
fn trial_will_not_create_a_missing_source_or_copy_a_store_held_by_a_writer() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("active.matrix");
    assert!(!trial(&source).status.success());
    assert!(!source.exists());
    let _writer = Store::open(&source).unwrap();
    assert!(!trial(&source).status.success());
}
