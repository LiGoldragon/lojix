use std::{fs, path::Path, process::Command};

use datom_codec::{Actualizing as _, Datomizable as _, Potential};
use lojix::ingress::{
    self as i, EmbeddedFamily, InspectHorizon, InspectionRequest, InterpretationOutcome, TrialOpen,
};
use lojix::{Budgeted as _, DurableStore as _, Ingress, Store};
use lojix_fixtures::{HORIZON_0_12_STORE, HORIZON_0_18_STORE};
use protos::{Compactable as _, Protosizable as _};

fn invoke(request: InspectionRequest) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_lojix-inspect-store"))
        .arg(request.datomize(vec![]).protosize().compact())
        .output()
        .expect("run offline observation")
}
fn source(path: &Path) -> i::StorePath {
    i::StorePath(path.display().to_string())
}

#[test]
fn offline_inventory_and_private_trial_agree_on_all_historical_rows_and_leave_the_source_alone() {
    for bytes in [HORIZON_0_18_STORE, HORIZON_0_12_STORE] {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("retained snapshot.memory");
        let sibling = file.with_extension("matrix");
        fs::write(&file, bytes).unwrap();
        fs::write(&sibling, b"unrelated").unwrap();
        let inventory = invoke(InspectionRequest::InspectHorizon(InspectHorizon {
            store_path: source(&file),
        }));
        let trial = invoke(InspectionRequest::TrialOpen(TrialOpen {
            store_path: source(&file),
            predecessor_writer_option: None,
        }));
        assert!(
            inventory.status.success(),
            "{}",
            String::from_utf8_lossy(&inventory.stderr)
        );
        assert!(!trial.status.success());
        let parse = |data: Vec<u8>| {
            Potential::<InterpretationOutcome>::from(String::from_utf8(data).unwrap())
                .actualize(&mut Ingress::budget())
                .unwrap()
        };
        let expected = [
            (EmbeddedFamily::DeployJob, "1"),
            (EmbeddedFamily::NexusConfiguration, "desired"),
        ]
        .map(|(embedded_family, key)| i::InterpretationCase {
            embedded_family,
            stored_key: i::StoredKey(key.into()),
            interpretation_reason: i::InterpretationReason::UnidentifiedWriter,
        });
        let outcome = InterpretationOutcome::InterpretationRequired(i::InterpretationReport {
            interpretation_case_vector: expected.to_vec(),
        });
        assert_eq!(parse(inventory.stdout), outcome);
        assert_eq!(parse(trial.stderr), outcome);
        assert_eq!(fs::read(file).unwrap(), bytes);
        assert_eq!(fs::read(sibling).unwrap(), b"unrelated");
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
    }
}

#[test]
fn a_current_store_reports_zero_without_rewriting_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cold.matrix");
    drop(Store::open(&path).unwrap());
    let before = fs::read(&path).unwrap();
    let inventory = invoke(InspectionRequest::InspectHorizon(InspectHorizon {
        store_path: source(&path),
    }));
    let trial = invoke(InspectionRequest::TrialOpen(TrialOpen {
        store_path: source(&path),
        predecessor_writer_option: None,
    }));
    assert!(inventory.status.success());
    assert_eq!(
        String::from_utf8(inventory.stdout).unwrap().trim(),
        "NoInterpretationRequired"
    );
    assert!(
        trial.status.success(),
        "{}",
        String::from_utf8_lossy(&trial.stderr)
    );
    let outcome = Potential::<i::TrialOutcome>::from(String::from_utf8(trial.stdout).unwrap())
        .actualize(&mut Ingress::budget())
        .unwrap();
    let i::TrialOutcome::TrialOpened(report) = outcome else {
        panic!("unknown trial outcome")
    };
    assert!(report.quarantine_count_vector.is_empty());
    assert!(!report.configuration_rebuilt.0);
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn trial_will_not_create_a_missing_source_or_copy_a_store_held_by_a_writer() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("active.matrix");
    assert!(
        !invoke(InspectionRequest::TrialOpen(TrialOpen {
            store_path: source(&file),
            predecessor_writer_option: None,
        }))
        .status
        .success()
    );
    assert!(!file.exists());
    let _writer = Store::open(&file).unwrap();
    assert!(
        !invoke(InspectionRequest::TrialOpen(TrialOpen {
            store_path: source(&file),
            predecessor_writer_option: None,
        }))
        .status
        .success()
    );
}
